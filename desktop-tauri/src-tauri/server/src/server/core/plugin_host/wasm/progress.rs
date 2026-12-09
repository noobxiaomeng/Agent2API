use serde_json::{json, Value};

mod sse;

use sse::Payload;

#[derive(Default)]
pub(super) struct Progress {
    upstream_bytes: u64,
    pending_bytes: u64,
    output_bytes: u64,
    read_chunks: u64,
    response_seen: bool,
    http_version: Option<&'static str>,
    last_read: Option<&'static str>,
    last_read_ended: bool,
    last_read_after_ms: u64,
    max_chunk_gap_ms: u64,
    last_data_at: Option<std::time::Instant>,
    failure_diagnostics: Option<Value>,
    http: std::collections::HashMap<String, Payload>,
    catpaw: Option<Payload>,
}

impl Progress {
    pub(super) fn http_open(&mut self, id: &str, sse: bool) {
        self.response_seen = true;
        self.http.insert(id.to_string(), Payload::new(sse));
    }

    pub(super) fn http_version(&mut self, version: &str) {
        self.http_version = Some(match version { "h1" => "h1", "h2" => "h2", _ => "unknown" });
    }

    pub(super) fn http_read(&mut self, id: &str, result: &Value) {
        let Some(payload) = self.http.get_mut(id) else { return; };
        if result["done"] == true {
            let bytes = payload.finish();
            self.http.remove(id);
            self.http_read_error(id, "eof", true);
            self.credit(bytes);
        } else if let Some(bytes) = decode(result.get("data")) {
            self.read_chunks = self.read_chunks.saturating_add(1);
            let now = std::time::Instant::now();
            if let Some(previous) = self.last_data_at {
                self.max_chunk_gap_ms = self.max_chunk_gap_ms.max(previous.elapsed().as_millis().min(u128::from(u64::MAX)) as u64);
            }
            self.last_data_at = Some(now);
            self.last_read = Some("data");
            self.last_read_ended = false;
            let bytes = payload.push(&bytes);
            self.credit(bytes);
        }
    }

    pub(super) fn http_read_error(&mut self, id: &str, kind: &'static str, ended: bool) {
        self.last_read = Some(kind);
        self.last_read_ended = ended;
        self.last_read_after_ms = self.last_data_at.map_or(0, |at| at.elapsed().as_millis().min(u128::from(u64::MAX)) as u64);
        self.http.remove(id);
        if ended && !matches!(kind, "data" | "eof") {
            self.failure_diagnostics = Some(self.snapshot());
        }
    }

    pub(super) fn failure_snapshot(&self) -> Option<Value> { self.failure_diagnostics.clone() }

    pub(super) fn snapshot(&self) -> Value {
        json!({
            "readChunks": self.read_chunks,
            "responseSeen": self.response_seen,
            "lastRead": self.last_read,
            "lastReadEnded": self.last_read_ended,
            "lastReadAfterMs": self.last_read_after_ms,
            "maxChunkGapMs": self.max_chunk_gap_ms,
            "httpVersion": self.http_version,
        })
    }

    pub(super) fn http_close(&mut self, id: &str) { self.http.remove(id); }

    pub(super) fn catpaw_read(&mut self, result: &Value) {
        let payload = self.catpaw.get_or_insert_with(|| Payload::new(true));
        let bytes = if result["eof"] == true { payload.finish() }
            else { decode(result.get("data")).map_or(0, |bytes| payload.push(&bytes)) };
        self.credit(bytes);
    }

    pub(super) fn websocket_read(&mut self, result: &Value) {
        let bytes = match result["type"].as_str() {
            Some("text") => result["data"].as_str().filter(|text| sse::meaningful(text.as_bytes()))
                .map_or(0, |text| text.len() as u64),
            Some("binary") => decode(result.get("data")).map_or(0, |bytes| bytes.len() as u64),
            _ => 0,
        };
        self.credit(bytes);
    }

    pub(super) fn task_read(&mut self, result: &Value) {
        if result["done"] == true { return; }
        let bytes = match result["status"].as_str() {
            Some("text") => result["text"].as_str().map_or(0, |text| text.len() as u64),
            Some("tool") => result["tool"].to_string().len() as u64,
            _ => 0,
        };
        self.credit(bytes);
    }

    fn credit(&mut self, bytes: u64) {
        self.upstream_bytes = self.upstream_bytes.saturating_add(bytes);
        self.pending_bytes = self.pending_bytes.saturating_add(bytes);
    }

    pub(super) fn take(&mut self) -> u64 { std::mem::take(&mut self.pending_bytes) }
    pub(super) fn upstream_bytes(&self) -> u64 { self.upstream_bytes }
    pub(super) fn output(&mut self, bytes: usize) { self.output_bytes = self.output_bytes.saturating_add(bytes as u64); }
    pub(super) fn output_bytes(&self) -> u64 { self.output_bytes }
}

fn decode(value: Option<&Value>) -> Option<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.decode(value?.as_str()?).ok()
}
