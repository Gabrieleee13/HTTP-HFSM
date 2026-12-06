#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    Listening,

    Handshaking,

    Active,

    Draining,

    Closed,
}