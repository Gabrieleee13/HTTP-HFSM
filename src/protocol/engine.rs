use bytes::Bytes;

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