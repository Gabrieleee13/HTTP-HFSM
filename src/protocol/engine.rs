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
