//! Minimal HTTP/1.1 client for talking to the Orbit coordinator over plain HTTP.

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Parsed `http://host:port` base URL.
#[derive(Debug, Clone)]
pub struct HttpClient {
    host_header: String,
    connect_addr: String,
    token: String,
    timeout: Duration,
}

/// Raw HTTP response returned by [`HttpClient`].
#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

/// Transport or URL parsing error from [`HttpClient`].
#[derive(Debug)]
pub enum HttpError {
    InvalidUrl(String),
    Io(std::io::Error),
    Timeout,
    MalformedResponse(String),
}

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidUrl(msg) => write!(f, "invalid server URL: {msg}"),
            Self::Io(err) => write!(f, "http io error: {err}"),
            Self::Timeout => f.write_str("http request timed out"),
            Self::MalformedResponse(msg) => write!(f, "malformed http response: {msg}"),
        }
    }
}

impl std::error::Error for HttpError {}

impl From<std::io::Error> for HttpError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl HttpClient {
    /// Creates a client for an `http://` base URL using `Authorization: Bearer <token>`.
    pub fn new(server: &str, token: String, timeout: Duration) -> Result<Self, HttpError> {
        let trimmed = server.trim_end_matches('/');
        let rest = trimmed
            .strip_prefix("http://")
            .ok_or_else(|| HttpError::InvalidUrl(format!("expected http:// URL, got {server}")))?;
        if rest.is_empty() || rest.contains('/') {
            return Err(HttpError::InvalidUrl(format!(
                "expected http://host:port without path, got {server}"
            )));
        }

        let connect_addr = if rest.starts_with('[') {
            if rest.contains("]:") {
                rest.to_owned()
            } else {
                format!("{rest}:80")
            }
        } else if rest.contains(':') {
            rest.to_owned()
        } else {
            format!("{rest}:80")
        };

        Ok(Self {
            host_header: rest.to_owned(),
            connect_addr,
            token,
            timeout,
        })
    }

    pub async fn get(&self, path: &str) -> Result<HttpResponse, HttpError> {
        self.request("GET", path, None, None).await
    }

    pub async fn post_empty(&self, path: &str) -> Result<HttpResponse, HttpError> {
        self.request("POST", path, None, None).await
    }

    pub async fn post_json<T: serde::Serialize>(
        &self,
        path: &str,
        body: &T,
    ) -> Result<HttpResponse, HttpError> {
        let bytes = serde_json::to_vec(body)
            .map_err(|err| HttpError::MalformedResponse(format!("serialize request: {err}")))?;
        self.request("POST", path, Some(("application/json", &bytes)), None)
            .await
    }

    pub async fn post_json_with_device<T: serde::Serialize>(
        &self,
        path: &str,
        body: &T,
        device: &str,
    ) -> Result<HttpResponse, HttpError> {
        let bytes = serde_json::to_vec(body)
            .map_err(|err| HttpError::MalformedResponse(format!("serialize request: {err}")))?;
        self.request(
            "POST",
            path,
            Some(("application/json", &bytes)),
            Some(device),
        )
        .await
    }

    pub async fn post_bytes_with_device(
        &self,
        path: &str,
        bytes: &[u8],
        device: &str,
    ) -> Result<HttpResponse, HttpError> {
        self.request(
            "POST",
            path,
            Some(("application/octet-stream", bytes)),
            Some(device),
        )
        .await
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<(&str, &[u8])>,
        device: Option<&str>,
    ) -> Result<HttpResponse, HttpError> {
        tokio::time::timeout(self.timeout, self.request_inner(method, path, body, device))
            .await
            .map_err(|_| HttpError::Timeout)?
    }

    async fn request_inner(
        &self,
        method: &str,
        path: &str,
        body: Option<(&str, &[u8])>,
        device: Option<&str>,
    ) -> Result<HttpResponse, HttpError> {
        let mut stream = TcpStream::connect(&self.connect_addr).await?;
        let payload = body.map_or(&[][..], |(_, bytes)| bytes);
        let mut req = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {}\r\nConnection: close\r\nContent-Length: {}\r\n",
            self.host_header,
            self.token,
            payload.len()
        );
        if let Some((content_type, _)) = body {
            req.push_str(&format!("Content-Type: {content_type}\r\n"));
        }
        if let Some(dev) = device {
            req.push_str(&format!("X-Orbit-Device: {dev}\r\n"));
        }
        req.push_str("\r\n");

        stream.write_all(req.as_bytes()).await?;
        if !payload.is_empty() {
            stream.write_all(payload).await?;
        }
        stream.flush().await?;

        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await?;

        parse_response(&buf)
    }
}

fn parse_response(buf: &[u8]) -> Result<HttpResponse, HttpError> {
    let sep = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| HttpError::MalformedResponse("missing header terminator".to_owned()))?;
    let header_text = std::str::from_utf8(&buf[..sep])
        .map_err(|_| HttpError::MalformedResponse("non-utf8 headers".to_owned()))?;
    let mut lines = header_text.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| HttpError::MalformedResponse("missing status line".to_owned()))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| HttpError::MalformedResponse("missing status code".to_owned()))?
        .parse()
        .map_err(|_| HttpError::MalformedResponse("invalid status code".to_owned()))?;

    let mut is_chunked = false;
    let mut content_length: Option<usize> = None;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim();
            let value = value.trim();
            if name.eq_ignore_ascii_case("transfer-encoding")
                && value.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            } else if name.eq_ignore_ascii_case("content-length") {
                content_length =
                    Some(value.parse::<usize>().map_err(|_| {
                        HttpError::MalformedResponse("bad content-length".to_owned())
                    })?);
            }
        }
    }

    let raw_body = &buf[sep + 4..];
    let body = if is_chunked {
        decode_chunked(raw_body)?
    } else if let Some(len) = content_length {
        if raw_body.len() < len {
            return Err(HttpError::MalformedResponse(format!(
                "truncated body: expected {len}, got {}",
                raw_body.len()
            )));
        }
        raw_body[..len].to_vec()
    } else {
        raw_body.to_vec()
    };

    Ok(HttpResponse { status, body })
}

fn decode_chunked(mut input: &[u8]) -> Result<Vec<u8>, HttpError> {
    let mut out = Vec::new();
    loop {
        let pos = input
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| HttpError::MalformedResponse("missing chunk size CRLF".to_owned()))?;
        let size_line = std::str::from_utf8(&input[..pos])
            .map_err(|_| HttpError::MalformedResponse("non-utf8 chunk size".to_owned()))?;
        let size_str = size_line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_str, 16)
            .map_err(|_| HttpError::MalformedResponse("invalid chunk size".to_owned()))?;
        input = &input[pos + 2..];
        if size == 0 {
            break;
        }
        if input.len() < size + 2 {
            return Err(HttpError::MalformedResponse("truncated chunk".to_owned()));
        }
        out.extend_from_slice(&input[..size]);
        input = &input[size + 2..];
    }
    Ok(out)
}
