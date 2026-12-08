use std::{borrow::Cow, str::SplitWhitespace, sync::Arc, time::Duration};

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

            todo!()
        })
    })

}