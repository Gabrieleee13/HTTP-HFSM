#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    Listening,

    Handshaking,

    Active,

    Draining,

    Closed,
}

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