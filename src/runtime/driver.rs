use bytes::{Bytes, BytesMut};
use tokio::net::TcpStream;
use std::time::Duration;
use tokio::sync::mpsc;
use std::sync::Arc;
use std::pin::Pin;
use std::future::Future;
use crate::protocol::engine::{ProtocolEngine, TransitionError, EngineAction};
use crate::protocol::parser::{IncrementalHttpParser, ParseStep};
use crate::protocol::types::{ProtocolEvent, IngressState, ConnectionState};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::sleep;

#[derive(Debug)]
pub struct HttpResponse {
    pub headers: Bytes,
    pub body: Bytes,
}

struct CompletedExecution {
    id: u64,
    response: HttpResponse,
}

pub type RequestHandler = Arc<dyn Fn(Bytes) -> Pin<Box<dyn Future<Output = HttpResponse> + Send>> + Send + Sync>;

pub struct ConnectionDriver<const N: usize> {
    stream: TcpStream,
    engine: ProtocolEngine<N>,
    parser: IncrementalHttpParser,
    read_buf: BytesMut,
    exec_tx: mpsc::UnboundedSender<CompletedExecution>,
    exec_rx: mpsc::UnboundedReceiver<CompletedExecution>,
    handler: RequestHandler,
    idle_timeout: Duration,
}

impl<const N: usize> ConnectionDriver<N> {
        pub fn new(
            stream: TcpStream,
            handler: RequestHandler,
            idle_timeout: Duration,
        ) -> Result<Self, TransitionError> {

            let mut engine: ProtocolEngine<N> = ProtocolEngine::<N>::new();

            let (
                exec_tx,
                exec_rx
            ) = mpsc::unbounded_channel::<CompletedExecution>();

            let _ = engine.step(ProtocolEvent::TcpSynAck)?;
            let _ = engine.step(ProtocolEvent::NoTls)?;

            Ok(Self {
                stream,
                engine,
                parser: IncrementalHttpParser::new(),
                read_buf: BytesMut::with_capacity(8 * 1024),
                exec_tx,
                exec_rx,
                handler,
                idle_timeout,
            })
    }

    pub async fn run(mut self) -> Result<(), TransitionError> {
        self.drain_parser_steps().await?;

        while self.engine.conn != ConnectionState::Closed {
            let can_read_from_socket = self.engine.conn == ConnectionState::Active
                && !matches!(
                    self.engine.ingress,
                    IngressState::BackpressurePaused | IngressState::StreamCorrupted
                );

            let timeout_fut = sleep(self.idle_timeout);
            tokio::pin!(timeout_fut);

            tokio::select! {
                read_res = self.stream.read_buf(&mut self.read_buf), if can_read_from_socket => {
                    match read_res {
                        Ok(0) => {
                            let actions = self.engine.step(ProtocolEvent::TcpFinRst)?;
                            self.execute_actions(actions).await?;
                        }

                        Ok(_) => {
                            self.drain_parser_steps().await?;
                        }

                        Err(_) => {
                            let actions = self.engine.step(ProtocolEvent::TcpFinRst)?;
                            self.execute_actions(actions).await?;
                        }
                    }
                }

                Some(completed) = self.exec_rx.recv() => {
                    let actions = self.engine.complete_request_execution(
                        completed.id,
                        completed.response.headers,
                        completed.response.body,
                    )?;

                    self.execute_actions(actions).await?;

                    self.drain_parser_steps().await?;
                }

                _ = &mut timeout_fut => {
                    let actions = self.engine.step(ProtocolEvent::Timeout)?;
                    self.execute_actions(actions).await?;
                }
            }
        }

        Ok(())
    }

    async fn drain_parser_steps(&mut self) -> Result<(), TransitionError> {
        loop {

            if self.engine.conn != ConnectionState::Active
                || matches!(
                    self.engine.ingress,
                    IngressState::BackpressurePaused | IngressState::StreamCorrupted 
                )
            {
                break;
            }        

            match self.parser.advance(self.engine.ingress, &mut self.read_buf) {
                ParseStep::NeedMoreData => break,

                ParseStep::Event(event) => {
                    let actions = self.engine.step(event)?;
                    self.execute_actions(actions).await?;
                }

                ParseStep::RequestCompleted {
                    raw_request,
                    keep_alive,
                } => {
                    let actions = self
                        .engine
                        .commit_parsed_request(raw_request, keep_alive)?;

                    self.execute_actions(actions).await?;
                }

            }
        }
        todo!()
    }

    async fn execute_actions(&mut self, mut actions: Vec<EngineAction>) -> Result<(), TransitionError> {
        let mut cursor = 0;

        while cursor < actions.len() {
            match &actions[cursor] {
                EngineAction::SpawnRequestExecution { id, raw_request } => {
                    let req_id = *id;
                    let payload = raw_request.clone();
                    let handler = Arc::clone(&self.handler);
                    let tx = self.exec_tx.clone();

                    tokio::spawn(async move {
                        let response = (handler)(payload).await;
                        let _ = tx.send(CompletedExecution {
                            id: req_id,
                            response,
                        });
                    });
                }

                EngineAction::WriteResponseHeaders { headers, .. } => {
                    if self.stream.write_all(headers).await.is_err() {
                        let close_actions = self.engine.step(ProtocolEvent::TcpFinRst)?;
                        actions.extend(close_actions);
                    }
                }

                EngineAction::WriteResponseBody { body, .. } => {
                    if self.stream.write_all(body).await.is_err()
                        || self.stream.flush().await.is_err()
                    {
                        let close_actions = self.engine.step(ProtocolEvent::TcpFinRst)?;
                        actions.extend(close_actions);
                    } else {
                        let next_actions = self.engine.notify_response_sent()?;
                        actions.extend(next_actions);
                    }
                }

                EngineAction::WriteErrorResponse(payload) => {
                    self.read_buf.clear();
                    let _ = self.stream.write_all(payload).await;
                    let _ = self.stream.flush().await;
                }

                EngineAction::CloseTransport => {
                    let _ = self.stream.shutdown().await;
                }
            }

            cursor += 1;
        }

        Ok(())
    }
}