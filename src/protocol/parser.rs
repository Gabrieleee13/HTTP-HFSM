use crate::protocol::types::{IngressState, ProtocolEvent};
use bytes::{Bytes, BytesMut};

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

    fn find_crlf(buf: &[u8], offset: usize) -> Option<usize> {
        buf.get(offset..)?
            .windows(2)
            .position(|w| w == b"\r\n")
            .map(|idx| offset + idx)
    }

    fn validate_request_line(line: &[u8]) -> bool {

        let mut parts = line.split(|&b| b == b' ');

        let Some(method) = parts.next() else {
            return false;
        };

        let Some(uri) = parts.next() else {
            return false;
        };

        let Some(version) = parts.next() else {
            return false;
        };

        if parts.next().is_some() || method.is_empty() || uri.is_empty() {
            return false;
        }

        let valid_method: bool = method.iter().all(|&b| b.is_ascii_uppercase());
        let valid_version: bool= version == b"HTTP/1.1" || version == b"HTTP/1.0";

        valid_method && valid_version
    }

    fn trim_ascii_whitespace(mut slice: &[u8]) -> &[u8] {

        while let Some((&first, rest)) = slice.split_first() {
            if first == b' ' || first == b'\t' {
                slice = rest;
            } else {
                break;
            }
        }

        while let Some((&last, rest)) = slice.split_last() {
            if last == b' ' || last == b'\t' {
                slice = rest;
            } else {
                break;
            }
        }

        slice
    }

    fn parse_request_line(&mut self, buf: &BytesMut) -> ParseStep {
        if let Some(crlf_pos) = IncrementalHttpParser::find_crlf(buf, 0) {
            if crlf_pos > self.max_header_bytes {
                return ParseStep::Event(ProtocolEvent::ErrSyn);
            }

            let line: &[u8] = &buf[..crlf_pos];
            if !IncrementalHttpParser::validate_request_line(line) {
                return ParseStep::Event(ProtocolEvent::ErrSyn);
            }

            self.keep_alive = !line.ends_with(b"HTTP/1.0");
            self.cursor = crlf_pos + 2;

            ParseStep::Event(ProtocolEvent::CrlfOk)

        } else if buf.len() > self.max_header_bytes {
            ParseStep::Event(ProtocolEvent::ErrSyn)
        } else {
            ParseStep::NeedMoreData
        }
    }

    fn parse_headers(&mut self, buf: &BytesMut) -> ParseStep {

        let mut pos: usize = self.cursor;

        loop {
            if pos > self.max_header_bytes {
                return ParseStep::Event(ProtocolEvent::ErrSyn);
            }

            let Some(rel_crlf) = IncrementalHttpParser::find_crlf(buf, pos) else {
                return ParseStep::NeedMoreData;
            };

            let line: &[u8] = &buf[pos..rel_crlf];
            pos = rel_crlf + 2;

            if line.is_empty() {
                self.cursor = pos;
                return if self.content_length > 0 {
                    ParseStep::Event(ProtocolEvent::HasBody)
                } else {
                    ParseStep::Event(ProtocolEvent::NoBody)
                };
            }

            let Some(colon_idx) = line.iter().position(|&b| b == b':') else {
                return ParseStep::Event(ProtocolEvent::ErrSyn);
            };

            let name: &[u8] = IncrementalHttpParser::trim_ascii_whitespace(&line[..colon_idx]);
            let value: &[u8] = IncrementalHttpParser::trim_ascii_whitespace(&line[colon_idx + 1..]);

            if name.is_empty() {
                return ParseStep::Event(ProtocolEvent::ErrSyn);
            }

            if name.eq_ignore_ascii_case(b"content-length") {

                if self.has_content_length {
                    return ParseStep::Event(ProtocolEvent::ErrSyn);
                }

                let Ok(val_str) = std::str::from_utf8(value) else {
                    return ParseStep::Event(ProtocolEvent::ErrSyn);
                };

                if !val_str.bytes().all(|b| b.is_ascii_digit()) {
                    return ParseStep::Event(ProtocolEvent::ErrSyn);
                }

                let Ok(len) = val_str.parse::<usize>() else {
                    return ParseStep::Event(ProtocolEvent::ErrSyn);
                };

                if len > self.max_body_bytes {
                    return ParseStep::Event(ProtocolEvent::ErrSyn);
                }

                self.has_content_length = true;
                self.content_length = len;

            } else if name.eq_ignore_ascii_case(b"transfer-encoding") {
                return ParseStep::Event(ProtocolEvent::ErrSyn);

            } else if name.eq_ignore_ascii_case(b"connection") {

                if value.eq_ignore_ascii_case(b"close") {
                    self.keep_alive = false;
                } else if value.eq_ignore_ascii_case(b"keep-alive") {
                    self.keep_alive = true;
                }
            }
        }
    }

    fn parse_body(&self, buf: &BytesMut) -> ParseStep {

        let required_bytes = self.cursor + self.content_length;

        if buf.len() >= required_bytes {
            ParseStep::Event(ProtocolEvent::BodyOk)
        } else {
            ParseStep::NeedMoreData
        }
    }

    pub fn advance(&mut self, state: IngressState, buf: &mut BytesMut) -> ParseStep {
        match state {

            IngressState::IngressIdle => {
                if !buf.is_empty() {
                    ParseStep::Event(ProtocolEvent::NewBytes)
                } else {
                    ParseStep::NeedMoreData
                }
            }

            IngressState::ReadingReqLine => self.parse_request_line(buf),
            IngressState::ReadingHeaders => self.parse_headers(buf),
            IngressState::ReadingBody => self.parse_body(buf),

            IngressState::Enqueuing => {
                let total_len = self.cursor + self.content_length;
                let raw_request = buf.split_to(total_len).freeze();
                let keep_alive = self.keep_alive;
                self.reset();

                ParseStep::RequestCompleted {
                    raw_request,
                    keep_alive,
                }
            }

            IngressState::BackpressurePaused | IngressState::StreamCorrupted => {
                ParseStep::NeedMoreData
            }
        }
    }
}

impl Default for IncrementalHttpParser {
    fn default() -> Self {
        Self::new()
    }
}
