use bytes::{Bytes, BytesMut};
use std::net::TcpStream;
use std::time::Duration;
use tokio::sync::mpsc;
use std::sync::Arc;
use std::pin::Pin;
use std::future::Future;
use crate::protocol::engine::{ProtocolEngine, TransitionError};
use crate::protocol::parser::IncrementalHttpParser;
use crate::protocol::types::{ProtocolEvent, IngressState, ConnectionState};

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
        todo!()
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
                _ => {
                    
                }
            }
        }
        todo!()
    }
}