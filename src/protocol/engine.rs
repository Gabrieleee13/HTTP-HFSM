use bytes::Bytes;
use crate::protocol::types::{
    ConnectionState, EgressState, IngressState, ProtocolEvent, HttpExchange
};
use crate::protocol::queue::BoundedFifoQueue;

#[derive(Debug, PartialEq, Eq)]
pub enum EngineAction {

    SpawnRequestExecution {
        id: u64,
        raw_request: Bytes,
    },

    WriteResponseHeaders {
        id: u64,
        headers: Bytes,
    },

    WriteResponseBody {
        id: u64,
        body: Bytes,
    },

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
        let engine = Self {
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
        let mut actions: Vec<EngineAction> = Vec::new();
        self.tick += 1;
        todo!()
    }
}