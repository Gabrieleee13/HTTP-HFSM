use bytes::{Bytes, BytesMut};
use std::net::TcpStream;
use std::time::Duration;
use tokio::sync::mpsc;
use std::sync::Arc;
use std::pin::Pin;
use std::future::Future;
use crate::protocol::engine::ProtocolEngine;
use crate::protocol::parser::IncrementalHttpParser;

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