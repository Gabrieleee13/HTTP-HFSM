use bytes::Bytes;
use crate::protocol::types::ProtocolEvent;

#[derive(Debug, PartialEq, Eq)]
pub enum ParseStep {
    NeedMoreData,

    Event(ProtocolEvent),

    RequestCompleted {
        raw_request: Bytes,
        keep_alive: bool,
    },
}

#[derive(Debug)]
pub struct IncrementalHttpParser {
    cursor: usize,
    content_length: usize,
    has_content_length: bool,
    keep_alive: bool,
    max_header_bytes: usize,
    max_body_bytes: usize,
}

impl IncrementalHttpParser {
    pub fn new() -> Self {
        Self {
            cursor: 0,
            content_length: 0,
            has_content_length: false,
            keep_alive: true,
            max_header_bytes: 8 * 1024,
            max_body_bytes: 1024 * 1024,
        }
    }

    pub fn reset(&mut self) {
        self.cursor = 0;
        self.content_length = 0;
        self.has_content_length = false;
        self.keep_alive = true;
    }
}

impl Default for IncrementalHttpParser {
    fn default() -> Self {
        Self::new()
    }
}