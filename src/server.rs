use std::{borrow::Cow, str::SplitWhitespace, sync::Arc, time::Duration};
use bytes::Bytes;
use crate::runtime::driver::HttpResponse;
use crate::runtime::driver::RequestHandler;

pub const PIPELINE_CAPACITY: usize = 4;
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

pub fn build_application_handler() -> RequestHandler {

    Arc::new(|raw_request|{
        Box::pin(async move {

            let first_line: &[u8] = raw_request
                .split(|&b| b == b'\r' || b == b'\n')
                .next()
                .unwrap_or(b"");

            let line_str: Cow<str> = String::from_utf8_lossy(first_line);
            let mut parts: SplitWhitespace<'_> = line_str.split_whitespace();
            let method: &str = parts.next().unwrap_or("");
            let uri: &str = parts.next().unwrap_or("/");

            if method != "GET" && method != "HEAD" {
                return build_error_response(405, "Method Not Allowed", "Method not allowed on the server");
            }

            todo!()
        })
    })

}

fn build_error_response(status_code: u16, reason: &str, message: &str) -> HttpResponse {

    let body: Bytes = Bytes::from(message.to_owned());
    let headers: String = format!(
        "HTTP/1.1 {} {}\r\n\
         Content-Type: text/plain; charset=utf-8\r\n\
         Content-Length: {}\r\n\
         Server: http11-fsm-rust\r\n\
         \r\n",
        status_code,
        reason,
        body.len()
    );

    HttpResponse {
        headers: Bytes::from(headers),
        body,
    }
}