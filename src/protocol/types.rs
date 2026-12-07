use bytes::Bytes;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    Listening,
    Handshaking,
    Active,
    Draining,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngressState {
    IngressIdle,
    ReadingReqLine,
    ReadingHeaders,
    ReadingBody,
    Enqueuing,
    BackpressurePaused,
    StreamCorrupted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestState {
    Executing,
    ReadyToSend,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EgressState {
    EgressIdle,
    WaitingHeadOfLine,
    WritingHeaders,
    WritingBody,
    Dequeuing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolEvent {
    TcpSynAck,

    #[allow(dead_code)]
    TlsOk,

    NoTls,

    #[allow(dead_code)]
    TlsErr,
    NewBytes,
    CrlfOk,
    HasBody,
    NoBody,
    BodyOk,
    ErrSyn,

    #[allow(dead_code)]
    CloseReq,

    Timeout,
    TcpFinRst,
}

#[derive(Debug)]
pub struct HttpExchange {
    pub id: u64,
    pub state: RequestState,
    pub response_headers: Option<Bytes>,
    pub response_body: Option<Bytes>,
}
