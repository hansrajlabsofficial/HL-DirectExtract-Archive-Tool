//! HTTP(S) probing, pooled connection streaming, pipelined buffer prefetch, and cooperative throttling.

use crate::constants::{DEFAULT_USER_AGENT, PIPELINE_QUEUE_DEPTH, STREAM_CHUNK_SIZE};
use crate::io_tuning::{apply_background_io_thread_priority, ChunkBufferPool};
use crate::models::TransferControl;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE, ETAG, RANGE, USER_AGENT};
use reqwest::{Client, Proxy, StatusCode};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use url::Url;

#[derive(Debug, thiserror::Error)]
pub enum StreamError {
    #[error("Extraction paused/stopped by user.")]
    Cancelled,
    #[error("HTTP link expired or IP-locked: {0}")]
    LinkExpired(String),
    #[error("Overlap or byte-range mismatch: {0}")]
    OverlapMismatch(String),
    #[error("Stream interrupted unexpectedly ({0} bytes remaining)")]
    Eof(usize),
    #[error("{0}")]
    Transport(String),
    #[error("{0}")]
    Protocol(String),
}

#[derive(Debug, Clone)]
pub struct ProbeMetadata {
    pub supports_range: bool,
    pub total_size: Option<u64>,
    pub filename: String,
    pub etag: String,
    pub content_disposition: String,
}

/// Validate an HTTP(S) URL or proxy URL without embedded credentials.
pub fn validate_http_url(raw_url: &str, is_proxy: bool) -> Result<String, String> {
    let cleaned = raw_url.trim();
    let parsed = Url::parse(cleaned)
        .map_err(|_| "Use a valid HTTP or HTTPS URL without embedded credentials.".to_string())?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return Err("Use a valid HTTP or HTTPS URL without embedded credentials.".to_string());
    }
    if is_proxy
        && ((!parsed.path().is_empty() && parsed.path() != "/")
            || parsed.query().is_some()
            || parsed.fragment().is_some())
    {
        return Err("Use a valid HTTP or HTTPS URL without embedded credentials.".to_string());
    }
    Ok(cleaned.to_string())
}

/// Parse HTTP `Content-Range` header into `(start, end, total_or_none)`.
pub fn parse_content_range(header_val: Option<&str>) -> Option<(u64, u64, Option<u64>)> {
    let val = header_val?.trim();
    let rest = val
        .strip_prefix("bytes ")
        .or_else(|| val.strip_prefix("BYTES "))
        .or_else(|| {
            if val.len() >= 6 && val[..6].eq_ignore_ascii_case("bytes ") {
                Some(&val[6..])
            } else {
                None
            }
        })?;
    let (range_part, total_part) = rest.trim().split_once('/')?;
    let (start_s, end_s) = range_part.split_once('-')?;
    let start = start_s.trim().parse::<u64>().ok()?;
    let end = end_s.trim().parse::<u64>().ok()?;
    let total = if total_part.trim() == "*" {
        None
    } else {
        Some(total_part.trim().parse::<u64>().ok()?)
    };
    Some((start, end, total))
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex_str, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn basename_clean(path_str: &str) -> String {
    let normalized = path_str.replace('\\', "/");
    Path::new(&normalized)
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// Extract archive filename from `Content-Disposition` header or URL path.
pub fn extract_filename(cd_header: Option<&str>, raw_url: &str) -> String {
    if let Some(cd) = cd_header {
        let lower = cd.to_ascii_lowercase();
        if let Some(idx) = lower.find("filename*") {
            let after = &cd[idx + "filename*".len()..];
            if let Some(eq_pos) = after.find('=') {
                let raw_val = after[eq_pos + 1..].split(';').next().unwrap_or("").trim();
                let unquoted = raw_val.trim_matches(|c| c == '"' || c == '\'');
                let cleaned = unquoted
                    .strip_prefix("UTF-8''")
                    .or_else(|| unquoted.strip_prefix("utf-8''"))
                    .unwrap_or(unquoted);
                let decoded = basename_clean(&percent_decode(cleaned));
                if !decoded.is_empty() {
                    return decoded;
                }
            }
        }
        if let Some(idx) = lower.find("filename") {
            let after = &cd[idx + "filename".len()..];
            if let Some(eq_pos) = after.find('=') {
                let raw_val = after[eq_pos + 1..].trim_start();
                let name_raw = if let Some(rest) = raw_val.strip_prefix('"') {
                    rest.split('"').next().unwrap_or("")
                } else {
                    raw_val
                        .split([';', ' ', '\t'])
                        .next()
                        .unwrap_or("")
                };
                let name = basename_clean(name_raw.trim_matches('"'));
                if !name.is_empty() {
                    return name;
                }
            }
        }
    }

    if let Ok(parsed) = Url::parse(raw_url.trim()) {
        let name = basename_clean(&percent_decode(parsed.path()));
        if !name.is_empty() && name != "/" {
            return name;
        }
    }
    "archive.rar".to_string()
}

/// Generate deterministic 16-char hex ID for resumable state tracking.
pub fn make_archive_id(filename: &str, total_size: Option<u64>, etag: &str, raw_url: &str) -> String {
    let size_val = total_size.unwrap_or(0);
    let key = if !filename.is_empty() && filename != "archive.rar" {
        format!("{filename}|{size_val}")
    } else if !etag.is_empty() {
        format!("{etag}|{size_val}")
    } else {
        let base_url = raw_url.split('?').next().unwrap_or(raw_url);
        format!("{base_url}|{size_val}")
    };
    let digest = Sha256::digest(key.as_bytes());
    let mut hex = String::with_capacity(16);
    for byte in &digest[..8] {
        hex.push_str(&format!("{byte:02x}"));
    }
    hex
}

/// Build an HTTP client optionally bound to a specific local IPv4 network adapter
/// (native Rust equivalent of `SourceAddressAdapter`), with connection pooling & keep-alive.
pub fn build_http_client_for_ip(
    local_ip: Option<&str>,
    proxy_url: Option<&str>,
    connect_timeout_secs: f64,
    read_timeout_secs: f64,
    pool_size: usize,
) -> Result<Client, String> {
    let mut builder = Client::builder()
        .http1_only()
        .tcp_nodelay(true)
        .tcp_keepalive(Some(Duration::from_secs(20)))
        .pool_max_idle_per_host(pool_size.max(16))
        .connect_timeout(Duration::from_secs_f64(connect_timeout_secs.max(1.0)))
        .read_timeout(Duration::from_secs_f64(read_timeout_secs.max(1.0)));

    if let Some(ip_str) = local_ip.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(v4) = ip_str.parse::<Ipv4Addr>() {
            builder = builder.local_address(IpAddr::V4(v4));
        }
    }

    if let Some(p) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        let valid_proxy = validate_http_url(p, true)?;
        let proxy = Proxy::all(&valid_proxy).map_err(|e| format!("Invalid proxy URL: {e}"))?;
        builder = builder.proxy(proxy);
    }

    builder
        .build()
        .map_err(|e| format!("Failed initializing HTTP client: {e}"))
}

pub fn build_http_client(
    proxy_url: Option<&str>,
    connect_timeout_secs: f64,
    read_timeout_secs: f64,
) -> Result<Client, String> {
    build_http_client_for_ip(None, proxy_url, connect_timeout_secs, read_timeout_secs, 10)
}

/// Construct default + host-aware headers (including bzzhr/buzzheavier/fafda referer injection).
pub fn headers_for_url(raw_url: &str, custom: &HashMap<String, String>) -> HeaderMap {
    let mut map = HeaderMap::new();
    map.insert(USER_AGENT, HeaderValue::from_static(DEFAULT_USER_AGENT));
    if let Ok(parsed) = Url::parse(raw_url.trim()) {
        let host = parsed.host_str().unwrap_or("").to_ascii_lowercase();
        if host.contains("bzzhr") || host.contains("buzzheavier") || host.contains("fafda") {
            map.insert(
                HeaderName::from_static("referer"),
                HeaderValue::from_static("https://bzzhr.to/"),
            );
        }
    }
    for (k, v) in custom {
        let trimmed = k.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(trimmed.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            map.insert(name, val);
        }
    }
    map
}

/// Probe the remote URL for size, filename, ETag, and HTTP Range support.
pub async fn probe_remote_archive(
    client: &Client,
    raw_url: &str,
    headers: &HashMap<String, String>,
) -> Result<ProbeMetadata, String> {
    let url = validate_http_url(raw_url, false)?;
    let mut hdrs = headers_for_url(&url, headers);
    hdrs.insert(RANGE, HeaderValue::from_static("bytes=0-0"));

    let resp = client
        .get(&url)
        .headers(hdrs)
        .send()
        .await
        .map_err(|e| format!("Network probe failed: {e}"))?;

    let status = resp.status();
    if status == StatusCode::FORBIDDEN || status == StatusCode::NOT_FOUND {
        return Err(format!(
            "HTTP {}: Link expired or access denied. Please paste a fresh download URL.",
            status.as_u16()
        ));
    }
    if !status.is_success() {
        return Err(format!("HTTP error {} during URL probe.", status));
    }

    let cd = resp
        .headers()
        .get(CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let etag = resp
        .headers()
        .get(ETAG)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim_matches('"')
        .to_string();
    let filename = extract_filename(if cd.is_empty() { None } else { Some(&cd) }, &url);

    let (supports_range, total_size) = if status == StatusCode::PARTIAL_CONTENT {
        let cr = resp
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok());
        (true, parse_content_range(cr).and_then(|t| t.2))
    } else {
        let cl = resp
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());
        (false, cl)
    };

    Ok(ProbeMetadata {
        supports_range,
        total_size,
        filename,
        etag,
        content_disposition: cd,
    })
}

/// Open a bounded or open-ended streaming HTTP response starting at `start_offset`.
pub async fn open_stream_range(
    client: &Client,
    raw_url: &str,
    start_offset: u64,
    end_offset: Option<u64>,
    expected_total: Option<u64>,
    headers: &HashMap<String, String>,
) -> Result<(reqwest::Response, bool), StreamError> {
    let url = validate_http_url(raw_url, false).map_err(StreamError::Protocol)?;
    let mut hdrs = headers_for_url(&url, headers);
    if let Some(end) = end_offset {
        let val = format!("bytes={start_offset}-{end}");
        if let Ok(hv) = HeaderValue::from_str(&val) {
            hdrs.insert(RANGE, hv);
        }
    } else if start_offset > 0 {
        let val = format!("bytes={start_offset}-");
        if let Ok(hv) = HeaderValue::from_str(&val) {
            hdrs.insert(RANGE, hv);
        }
    }

    let resp = client
        .get(&url)
        .headers(hdrs)
        .send()
        .await
        .map_err(|e| StreamError::Transport(format!("Stream connection failed: {e}")))?;

    let status = resp.status();
    if matches!(
        status,
        StatusCode::FORBIDDEN | StatusCode::NOT_FOUND | StatusCode::GONE
    ) {
        return Err(StreamError::LinkExpired(format!(
            "HTTP {}: Link expired or inaccessible on this network.",
            status.as_u16()
        )));
    }

    if start_offset > 0 || end_offset.is_some() {
        if status == StatusCode::PARTIAL_CONTENT {
            let cr_raw = resp
                .headers()
                .get(CONTENT_RANGE)
                .and_then(|v| v.to_str().ok());
            match parse_content_range(cr_raw) {
                Some((start, _, total_opt)) if start == start_offset => {
                    if let (Some(exp), Some(got)) = (expected_total, total_opt) {
                        if exp != got {
                            return Err(StreamError::OverlapMismatch(format!(
                                "Archive size changed on server ({got} != {exp})."
                            )));
                        }
                    }
                    return Ok((resp, true));
                }
                _ => {
                    return Err(StreamError::OverlapMismatch(format!(
                        "Server returned invalid byte range ({}). Resume aborted.",
                        cr_raw.unwrap_or("missing")
                    )));
                }
            }
        }
        if status == StatusCode::OK && end_offset.is_none() {
            return Ok((resp, false));
        }
    }

    if !status.is_success() {
        return Err(StreamError::Transport(format!(
            "HTTP error {} opening stream.",
            status
        )));
    }
    Ok((resp, true))
}

/// Backward-compatible wrapper opening a sequential byte-range stream.
pub async fn open_stream(
    client: &Client,
    raw_url: &str,
    start_offset: u64,
    headers: &HashMap<String, String>,
) -> Result<(reqwest::Response, bool), String> {
    open_stream_range(client, raw_url, start_offset, None, None, headers)
        .await
        .map_err(|e| e.to_string())
}

enum PipelineMsg {
    Chunk(Vec<u8>),
    Error(String),
    Eof,
}

/// Pipelined HTTP stream reader with preallocated chunk buffer recycling,
/// cooperative pause (zero CPU spin), cancel, and token-bucket rate limiting.
pub struct StreamReader {
    rx: mpsc::Receiver<PipelineMsg>,
    recycle_tx: mpsc::Sender<Vec<u8>>,
    cur: Vec<u8>,
    pos: usize,
    eof_reached: bool,
    pub offset: u64,
    cancel_rx: watch::Receiver<bool>,
    pause_rx: watch::Receiver<bool>,
    limit_bps: f64,
    rate_window_start: Instant,
    rate_window_bytes: u64,
    prefetch_handle: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for StreamReader {
    fn drop(&mut self) {
        if let Some(h) = self.prefetch_handle.take() {
            h.abort();
        }
    }
}

impl StreamReader {
    pub fn new(
        mut response: reqwest::Response,
        start_offset: u64,
        control: &TransferControl,
        bandwidth_limit_mbps: f64,
    ) -> Self {
        let (tx, rx) = mpsc::channel(PIPELINE_QUEUE_DEPTH);
        let (mut pool, recycle_tx) = ChunkBufferPool::new(PIPELINE_QUEUE_DEPTH + 2, STREAM_CHUNK_SIZE);
        let cancel_rx = control.subscribe_cancel();
        let pause_rx = control.subscribe_pause();
        let mut bg_cancel = control.subscribe_cancel();

        // Spawn dedicated non-blocking prefetch task overlapping network I/O ahead of disk writes.
        let handle = tokio::spawn(async move {
            apply_background_io_thread_priority();
            let mut active_buf = pool.acquire();

            loop {
                tokio::select! {
                    biased;
                    _ = bg_cancel.changed() => {
                        if *bg_cancel.borrow() {
                            break;
                        }
                    }
                    chunk_res = response.chunk() => {
                        match chunk_res {
                            Ok(Some(bytes)) => {
                                if bytes.is_empty() {
                                    continue;
                                }
                                let mut slice: &[u8] = &bytes;
                                while !slice.is_empty() {
                                    let space = STREAM_CHUNK_SIZE.saturating_sub(active_buf.len());
                                    if space == 0 {
                                        let ready = std::mem::replace(&mut active_buf, pool.acquire());
                                        if tx.send(PipelineMsg::Chunk(ready)).await.is_err() {
                                            return;
                                        }
                                        continue;
                                    }
                                    let take = slice.len().min(space);
                                    active_buf.extend_from_slice(&slice[..take]);
                                    slice = &slice[take..];

                                    // Flush full 256 KiB chunk immediately for smooth pipelining
                                    if active_buf.len() >= STREAM_CHUNK_SIZE {
                                        let ready = std::mem::replace(&mut active_buf, pool.acquire());
                                        if tx.send(PipelineMsg::Chunk(ready)).await.is_err() {
                                            return;
                                        }
                                    }
                                }
                                // Flush partial active_buf when incoming stream chunk < 256 KiB so small files don't wait
                                if !active_buf.is_empty() {
                                    let ready = std::mem::replace(&mut active_buf, pool.acquire());
                                    if tx.send(PipelineMsg::Chunk(ready)).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            Ok(None) => {
                                if !active_buf.is_empty() {
                                    let _ = tx.send(PipelineMsg::Chunk(active_buf)).await;
                                }
                                let _ = tx.send(PipelineMsg::Eof).await;
                                return;
                            }
                            Err(e) => {
                                if !active_buf.is_empty() {
                                    let _ = tx.send(PipelineMsg::Chunk(active_buf)).await;
                                }
                                let _ = tx.send(PipelineMsg::Error(e.to_string())).await;
                                return;
                            }
                        }
                    }
                }
            }
        });

        Self {
            rx,
            recycle_tx,
            cur: Vec::new(),
            pos: 0,
            eof_reached: false,
            offset: start_offset,
            cancel_rx,
            pause_rx,
            limit_bps: bandwidth_limit_mbps.max(0.0) * 1024.0 * 1024.0,
            rate_window_start: Instant::now(),
            rate_window_bytes: 0,
            prefetch_handle: Some(handle),
        }
    }

    async fn check_pause_and_cancel(&mut self) -> Result<(), StreamError> {
        if *self.cancel_rx.borrow() {
            return Err(StreamError::Cancelled);
        }
        while *self.pause_rx.borrow() {
            tokio::select! {
                _ = self.cancel_rx.changed() => {
                    if *self.cancel_rx.borrow() {
                        return Err(StreamError::Cancelled);
                    }
                }
                res = self.pause_rx.changed() => {
                    if res.is_err() {
                        break;
                    }
                }
            }
            self.rate_window_start = Instant::now();
            self.rate_window_bytes = 0;
        }
        if *self.cancel_rx.borrow() {
            return Err(StreamError::Cancelled);
        }
        Ok(())
    }

    async fn throttle(&mut self, nbytes: usize) -> Result<(), StreamError> {
        if self.limit_bps <= 0.0 || nbytes == 0 {
            return Ok(());
        }
        self.rate_window_bytes += nbytes as u64;
        let expected_secs = self.rate_window_bytes as f64 / self.limit_bps;
        let actual_secs = self.rate_window_start.elapsed().as_secs_f64();
        let mut delay = expected_secs - actual_secs;
        while delay > 0.01 {
            self.check_pause_and_cancel().await?;
            let step = Duration::from_secs_f64(delay.min(0.05));
            tokio::select! {
                _ = tokio::time::sleep(step) => {}
                _ = self.cancel_rx.changed() => {
                    if *self.cancel_rx.borrow() {
                        return Err(StreamError::Cancelled);
                    }
                }
            }
            let elapsed = self.rate_window_start.elapsed().as_secs_f64();
            delay = expected_secs - elapsed;
        }
        if self.rate_window_start.elapsed().as_secs_f64() > 2.0 {
            self.rate_window_start = Instant::now();
            self.rate_window_bytes = 0;
        }
        Ok(())
    }

    async fn fill(&mut self) -> Result<bool, StreamError> {
        self.check_pause_and_cancel().await?;
        if self.eof_reached {
            return Ok(false);
        }

        // Return exhausted buffer to the pool without deallocating!
        if self.cur.capacity() > 0 {
            let mut old = std::mem::take(&mut self.cur);
            old.clear();
            let _ = self.recycle_tx.try_send(old);
        }
        self.pos = 0;

        loop {
            let msg = tokio::select! {
                biased;
                _ = self.cancel_rx.changed() => {
                    if *self.cancel_rx.borrow() {
                        return Err(StreamError::Cancelled);
                    }
                    continue;
                }
                opt = self.rx.recv() => opt
            };

            match msg {
                Some(PipelineMsg::Chunk(buf)) => {
                    if buf.is_empty() {
                        let _ = self.recycle_tx.try_send(buf);
                        continue;
                    }
                    let len = buf.len();
                    self.cur = buf;
                    self.pos = 0;
                    self.throttle(len).await?;
                    return Ok(true);
                }
                Some(PipelineMsg::Eof) | None => {
                    self.eof_reached = true;
                    return Ok(false);
                }
                Some(PipelineMsg::Error(err)) => {
                    self.eof_reached = true;
                    return Err(StreamError::Transport(err));
                }
            }
        }
    }

    pub async fn read_exact(&mut self, n: usize) -> Result<Vec<u8>, StreamError> {
        if n == 0 {
            self.check_pause_and_cancel().await?;
            return Ok(Vec::new());
        }
        let mut out = Vec::with_capacity(n);
        let mut remaining = n;
        while remaining > 0 {
            self.check_pause_and_cancel().await?;
            let avail = self.cur.len().saturating_sub(self.pos);
            if avail == 0 {
                if !self.fill().await? {
                    return Err(StreamError::Eof(remaining));
                }
                continue;
            }
            let take = avail.min(remaining);
            out.extend_from_slice(&self.cur[self.pos..self.pos + take]);
            self.pos += take;
            self.offset += take as u64;
            remaining -= take;
        }
        Ok(out)
    }

    pub async fn read_vint_raw(&mut self) -> Result<(u64, Vec<u8>), StreamError> {
        let mut result: u64 = 0;
        let mut shift: u32 = 0;
        let mut raw = Vec::with_capacity(10);
        for _ in 0..10 {
            let b = self.read_exact(1).await?[0];
            raw.push(b);
            result |= ((b & 0x7F) as u64) << shift;
            if (b & 0x80) == 0 {
                return Ok((result, raw));
            }
            shift += 7;
        }
        Err(StreamError::Protocol("Invalid RAR5 varint (too long)".to_string()))
    }

    /// Zero-copy slice delivery over buffered chunks for streaming writes & CRC32.
    pub async fn stream_to<F>(&mut self, n: u64, mut callback: F) -> Result<(), StreamError>
    where
        F: FnMut(&[u8]) -> Result<(), String>,
    {
        let mut remaining = n;
        while remaining > 0 {
            self.check_pause_and_cancel().await?;
            let avail = self.cur.len().saturating_sub(self.pos);
            if avail == 0 {
                if !self.fill().await? {
                    return Err(StreamError::Eof(remaining as usize));
                }
                continue;
            }
            let take = (avail as u64).min(remaining) as usize;
            let slice = &self.cur[self.pos..self.pos + take];
            self.pos += take;
            self.offset += take as u64;
            remaining -= take as u64;
            callback(slice).map_err(StreamError::Protocol)?;
        }
        Ok(())
    }

    pub async fn discard_exact(&mut self, n: u64) -> Result<(), StreamError> {
        let mut remaining = n;
        while remaining > 0 {
            self.check_pause_and_cancel().await?;
            let avail = self.cur.len().saturating_sub(self.pos);
            if avail == 0 {
                if !self.fill().await? {
                    return Err(StreamError::Eof(remaining as usize));
                }
                continue;
            }
            let take = (avail as u64).min(remaining) as usize;
            self.pos += take;
            self.offset += take as u64;
            remaining -= take as u64;
        }
        Ok(())
    }
}
