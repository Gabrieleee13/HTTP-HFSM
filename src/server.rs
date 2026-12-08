use std::{borrow::Cow, str::SplitWhitespace, sync::Arc, time::Duration};
use std::path::{PathBuf, Component, Path};
use bytes::Bytes;
use tokio::fs;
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

            let raw_path: &str = uri.split('?').next().unwrap_or("/");
            let relative_path: PathBuf = match sanitize_uri_path(raw_path) {
                Some(p) => p,
                None => {
                    return build_error_response(403, "Forbidden", "Access not allowed ");
                }
            };

            let mut fs_path : PathBuf = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
            fs_path.push("public");
            fs_path.push(relative_path);
            if fs_path.is_dir() {
                fs_path.push("index.html");
            }

            match fs::read(&fs_path).await {

                Ok(content) => {
                    let mime: &str = detect_mime_type(&fs_path);
                    let headers: String = format!(
                        "HTTP/1.1 200 OK\r\n\
                         Content-Type: {}\r\n\
                         Content-Length: {}\r\n\
                         Server: http11-fsm-rust\r\n\
                         \r\n",
                        mime,
                        content.len()
                    );

                    let body: Bytes = if method == "HEAD" {
                        Bytes::new()
                    } else {
                        Bytes::from(content)
                    };

                    HttpResponse {
                        headers: Bytes::from(headers),
                        body,
                    };
                }

                Err(err) => {
                    eprintln!("[File System Error] Couldn't read the file {:?}: {}", fs_path, err);
                    build_error_response(404, "Not Found", "Resource not found on the server\n");
                }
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

fn sanitize_uri_path(uri: &str) -> Option<PathBuf> {
    let trimmed = uri.trim_start_matches('/');
    let mut clean = PathBuf::new();

    for component in Path::new(trimmed).components() {
        match component {
            Component::Normal(seg) => clean.push(seg),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }

    if clean.as_os_str().is_empty() {
        clean.push("index.html");
    }

    Some(clean)
}

fn detect_mime_type(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()) {
        Some("html") | Some("htm") => "text/html; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("js") => "application/javascript; charset=utf-8",
        Some("json") => "application/json; charset=utf-8",
        Some("png") => "image/png",
        Some("jpg") | Some("jpeg") => "image/jpeg",
        Some("svg") => "image/svg+xml",
        _ => "application/octet-stream",
    }
}