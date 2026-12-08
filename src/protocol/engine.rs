use crate::protocol::queue::{BoundedFifoQueue, EnqueueOutcome};
use crate::protocol::types::{
    ConnectionState, EgressState, HttpExchange, IngressState, ProtocolEvent, RequestState,
};
use bytes::Bytes;

const BAD_REQUEST_400: &[u8] =
    b"HTTP/1.1 400 Bad Request\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 12\r\nConnection: close\r\n\r\nBad Request\n";

#[derive(Debug, PartialEq, Eq)]
pub enum EngineAction {
    SpawnRequestExecution { id: u64, raw_request: Bytes },

    WriteResponseHeaders { id: u64, headers: Bytes },

    WriteResponseBody { id: u64, body: Bytes },

    WriteErrorResponse(Bytes),

    CloseTransport,
}

#[derive(Debug, PartialEq, Eq)]
pub enum TransitionError {
    InvalidTransition {
        conn: ConnectionState,
        ingress: IngressState,
        egress: EgressState,
        event: ProtocolEvent,
    },

    InvariantViolation(&'static str),
}

pub struct ProtocolEngine<const N: usize> {
    pub tick: u64,
    pub conn: ConnectionState,
    pub ingress: IngressState,
    pub egress: EgressState,
    pub queue: BoundedFifoQueue<HttpExchange, N>,
    next_request_id: u64,
}

impl<const N: usize> ProtocolEngine<N> {
    pub fn new() -> Self {
        let engine: ProtocolEngine<N> = Self {
            tick: 0,
            conn: ConnectionState::Listening,
            ingress: IngressState::IngressIdle,
            egress: EgressState::EgressIdle,
            queue: BoundedFifoQueue::new(),
            next_request_id: 1,
        };
        engine.assert_invariants();
        engine
    }

    fn assert_invariants(&self) {
        assert!(
            self.queue.len() <= N,
            "Violazione del Teorema 5.1: cardinalità della coda eccedente la capacità N"
        );

        if self.queue.is_full() {
            assert_ne!(
                self.ingress,
                IngressState::Enqueuing,
                "Violazione dell'Assioma 4.19: stato Enqueuing attivo in presenza di coda satura"
            );
        }

        if N == 1 && !self.queue.is_empty() {
            assert_eq!(
                self.queue.len(),
                1,
                "Violazione del Corollario 5.5.1: cardinalità non unitaria nel regime sequenziale N = 1"
            );
        }
    }

    pub fn step(&mut self, event: ProtocolEvent) -> Result<Vec<EngineAction>, TransitionError> {
        let mut actions = Vec::new();
        self.tick += 1;

        match event {
            ProtocolEvent::TcpSynAck if self.conn == ConnectionState::Listening => {
                self.conn = ConnectionState::Handshaking;
            }

            ProtocolEvent::TlsOk | ProtocolEvent::NoTls
                if self.conn == ConnectionState::Handshaking =>
            {
                self.conn = ConnectionState::Active;
            }

            ProtocolEvent::TlsErr if self.conn == ConnectionState::Handshaking => {
                self.conn = ConnectionState::Closed;
                actions.push(EngineAction::CloseTransport);
            }

            ProtocolEvent::CloseReq if self.conn == ConnectionState::Active => {
                self.conn = ConnectionState::Draining;
            }

            ProtocolEvent::Timeout | ProtocolEvent::TcpFinRst
                if self.conn != ConnectionState::Closed =>
            {
                self.conn = ConnectionState::Closed;
                actions.push(EngineAction::CloseTransport);
            }

            ProtocolEvent::NewBytes
                if self.conn == ConnectionState::Active
                    && self.ingress == IngressState::IngressIdle =>
            {
                self.ingress = IngressState::ReadingReqLine;
            }

            ProtocolEvent::CrlfOk if self.ingress == IngressState::ReadingReqLine => {
                self.ingress = IngressState::ReadingHeaders;
            }

            ProtocolEvent::HasBody if self.ingress == IngressState::ReadingHeaders => {
                self.ingress = IngressState::ReadingBody;
            }

            ProtocolEvent::NoBody if self.ingress == IngressState::ReadingHeaders => {
                self.ingress = IngressState::Enqueuing;
            }

            ProtocolEvent::BodyOk if self.ingress == IngressState::ReadingBody => {
                self.ingress = IngressState::Enqueuing;
            }

            ProtocolEvent::ErrSyn
                if matches!(
                    self.ingress,
                    IngressState::ReadingReqLine
                        | IngressState::ReadingHeaders
                        | IngressState::ReadingBody
                ) =>
            {
                self.ingress = IngressState::StreamCorrupted;
                if self.conn == ConnectionState::Active {
                    self.conn = ConnectionState::Draining;
                }
                if !matches!(
                    self.egress,
                    EgressState::WritingHeaders | EgressState::WritingBody
                ) {
                    actions.push(EngineAction::WriteErrorResponse(Bytes::from_static(
                        BAD_REQUEST_400,
                    )));
                }
            }

            _ => {
                return Err(TransitionError::InvalidTransition {
                    conn: self.conn,
                    ingress: self.ingress,
                    egress: self.egress,
                    event,
                });
            }
        }

        self.advance_internal(&mut actions)?;
        self.assert_invariants();
        Ok(actions)
    }

    fn advance_internal(&mut self, actions: &mut Vec<EngineAction>) -> Result<(), TransitionError> {
        if matches!(
            self.egress,
            EgressState::EgressIdle | EgressState::WaitingHeadOfLine
        ) {
            if let Some(head) = self.queue.head() {
                if head.state == RequestState::ReadyToSend {
                    self.egress = EgressState::WritingHeaders;
                    if let Some(headers) = head.response_headers.clone() {
                        actions.push(EngineAction::WriteResponseHeaders {
                            id: head.id,
                            headers,
                        });
                    }
                    self.egress = EgressState::WritingBody;
                    if let Some(body) = head.response_body.clone() {
                        actions.push(EngineAction::WriteResponseBody { id: head.id, body });
                    }
                } else {
                    self.egress = EgressState::WaitingHeadOfLine;
                }
            }
        }

        if self.conn == ConnectionState::Draining
            && self.queue.is_empty()
            && self.egress == EgressState::EgressIdle
        {
            self.conn = ConnectionState::Closed;
            actions.push(EngineAction::CloseTransport);
        }

        Ok(())
    }

    pub fn complete_request_execution(
        &mut self,
        id: u64,
        headers: Bytes,
        body: Bytes,
    ) -> Result<Vec<EngineAction>, TransitionError> {
        let mut actions = Vec::new();
        self.tick += 1;

        let req = self
            .queue
            .iter_mut()
            .find(|r| r.id == id)
            .ok_or(TransitionError::InvariantViolation(
                "Completamento notificato per un identificativo assente dalla coda FIFO",
            ))?;

        req.response_headers = Some(headers);
        req.response_body = Some(body);
        req.state = RequestState::ReadyToSend;

        self.advance_internal(&mut actions)?;
        self.assert_invariants();
        Ok(actions)
    }

    pub fn notify_response_sent(&mut self) -> Result<Vec<EngineAction>, TransitionError> {
        if self.egress != EgressState::WritingBody {
            return Err(TransitionError::InvariantViolation(
                "Notifica di trasmissione completata invocata al di fuori dello stato WritingBody",
            ));
        }

        let mut actions = Vec::new();
        self.tick += 1;

        self.egress = EgressState::Dequeuing;

        self.queue.dequeue().map_err(|_| {
            TransitionError::InvariantViolation("Tentativo di estrazione su coda FIFO vuota")
        })?;

        self.egress = EgressState::EgressIdle;

        if self.ingress == IngressState::BackpressurePaused && !self.queue.is_full() {
            self.ingress = IngressState::IngressIdle;
        }

        self.advance_internal(&mut actions)?;
        self.assert_invariants();
        Ok(actions)
    }

    pub fn commit_parsed_request(
        &mut self,
        raw_request: Bytes,
        keep_alive: bool,
    ) -> Result<Vec<EngineAction>, TransitionError> {
        if self.ingress != IngressState::Enqueuing {
            return Err(TransitionError::InvariantViolation(
                "Operazione di accodamento invocata al di fuori dello stato Enqueuing",
            ));
        }

        let mut actions = Vec::new();
        self.tick += 1;

        let id = self.next_request_id;
        self.next_request_id += 1;

        let exchange = HttpExchange {
            id,
            state: RequestState::Executing,
            response_headers: None,
            response_body: None,
        };

        let outcome = self.queue.enqueue(exchange).map_err(|_| {
            TransitionError::InvariantViolation("Superamento della capacità massima N della coda")
        })?;

        match outcome {
            EnqueueOutcome::HasRemainingCapacity => {
                self.ingress = IngressState::IngressIdle;
            }

            EnqueueOutcome::CapacityReached => {
                self.ingress = IngressState::BackpressurePaused;
            }
        }

        actions.push(EngineAction::SpawnRequestExecution { id, raw_request });

        if !keep_alive && self.conn == ConnectionState::Active {
            self.conn = ConnectionState::Draining;
        }

        self.advance_internal(&mut actions)?;
        self.assert_invariants();
        Ok(actions)
    }

}

impl<const N: usize> Default for ProtocolEngine<N> {
    fn default() -> Self {
        Self::new()
    }
}
