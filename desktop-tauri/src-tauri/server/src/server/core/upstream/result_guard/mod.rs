use bytes::Bytes;
use futures::{Stream, StreamExt};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, Semaphore};
use tokio_stream::wrappers::ReceiverStream;
use super::{ForwardOutcome, ForwardRequest, UpstreamService};
use super::usage::RequestTelemetry;
use super::refusal;
use serde_json::json;

mod verdict;

const KEEPALIVE: &str = ": keepalive\n\n";

#[derive(Clone, Copy)]
pub struct Settings {
    pub max_bytes: usize,
    pub max_concurrent: usize,
    pub token_budget: i64,
}

pub fn settings() -> Option<Settings> {
    crate::server::config::with_raw(|raw| {
        crate::server::api::result_guard::enabled(raw).then(|| Settings {
            max_bytes: crate::server::api::result_guard::buffered_bytes(raw),
            max_concurrent: crate::server::api::result_guard::max_concurrent(raw),
            token_budget: crate::server::api::result_guard::token_budget(raw),
        })
    }).flatten()
}

pub fn eligible(telemetry: &Arc<RequestTelemetry>, stream: bool) -> bool {
    stream && telemetry.snapshot().provider.as_deref() == Some("codearts") && settings().is_some()
}

pub struct Guard {
    service: UpstreamService,
    body: serde_json::Value,
    client_headers: axum::http::HeaderMap,
    telemetry: Arc<RequestTelemetry>,
    allowed_providers: Option<crate::server::core::key_scope::KeyScope>,
    settings: Settings,
}

impl Guard {
    pub fn new(service: UpstreamService, body: serde_json::Value, client_headers: axum::http::HeaderMap, telemetry: Arc<RequestTelemetry>, allowed_providers: Option<crate::server::core::key_scope::KeyScope>) -> Self {
        Self { service, body, client_headers, telemetry, allowed_providers, settings: settings().unwrap_or(Settings { max_bytes: 64 * 1024 * 1024, max_concurrent: 1, token_budget: 0 }) }
    }

    pub fn stream(self, first: super::Downstream) -> super::Downstream {
        let (sender, receiver) = mpsc::channel(16);
        let cancel = self.telemetry.cancel_token();
        crate::spawn_task(async move {
            if let Some(token) = cancel {
                tokio::select! {
                    _ = self.run(first, sender.clone()) => {}
                    _ = token.cancelled() => {
                        drop(sender);
                    }
                }
            } else {
                self.run(first, sender).await;
            }
        });
        Box::new(ReceiverStream::new(receiver))
    }

    async fn run(self, first: super::Downstream, sender: mpsc::Sender<Result<Bytes, std::io::Error>>) {
        let settings = self.settings;
        let first = collect(first, settings.max_bytes, &sender).await;
        let first = match first {
            Ok(value) if value.verdict == verdict::Verdict::Complete => {
                send_all(&sender, value.frames).await;
                return;
            }
            Ok(value) => value,
            Err(()) => return,
        };
        if self.telemetry.is_cancelled() || sender.is_closed() { return; }
        if settings.token_budget <= 0 {
            self.telemetry.note_recovery_skip("token_budget");
            send_failure(&sender, "结果保障补救预算为零，未重发上游", "result_guard_token_budget").await;
            return;
        }
        drop(first);
        if !self.telemetry.replay_guard().blocked() {
            self.telemetry.note_recovery_skip("old_call_not_closed");
            send_failure(&sender, "结果保障旧调用尚未关闭，未重发上游", "result_guard_old_call_active").await;
            return;
        }
        let recovery = self.telemetry.recovery_branch();
        let request = ForwardRequest {
            body: self.body, stream: true, dedupe_key: String::new(), client_headers: self.client_headers,
            telemetry: recovery.clone(), allowed_providers: self.allowed_providers,
            pinned_account: None, ignore_model_gate: false, proxy_override: None,
        };
        let Some(permit) = recovery_slots(settings.max_concurrent).try_acquire_owned().ok() else {
            self.telemetry.note_recovery_skip("capacity");
            send_failure(&sender, "结果保障当前补救容量已满，未重发上游", "result_guard_capacity").await;
            return;
        };
        let next = match self.service.forward_recovery(request).await {
            Ok(ForwardOutcome::Stream { stream, .. }) => stream,
            _ => {
                self.telemetry.merge_recovery(&recovery, "open_failed", 1);
                send_failure(&sender, "结果保障补救未能开启新的完整上游结果", "result_guard_open_failed").await;
                return;
            }
        };
        let next = collect(next, settings.max_bytes, &sender).await;
        match next {
            Ok(value) if value.verdict == verdict::Verdict::Complete && recovery.snapshot().total_tokens <= settings.token_budget => {
                self.telemetry.merge_recovery(&recovery, "success", 1);
                send_all(&sender, value.frames).await;
            }
            Ok(_) => {
                self.telemetry.merge_recovery(&recovery, "incomplete_or_budget_exhausted", 1);
                send_failure(&sender, "结果保障补救结果不完整或超过补救预算，未交付半截结果", "result_guard_incomplete").await;
            }
            Err(()) => self.telemetry.merge_recovery(&recovery, "cancelled_or_overflow", 1),
        }
        drop(permit);
    }
}

struct Collected {
    frames: Vec<Bytes>,
    verdict: verdict::Verdict,
}

async fn collect(mut stream: super::Downstream, limit: usize, sender: &mpsc::Sender<Result<Bytes, std::io::Error>>) -> Result<Collected, ()> {
    let mut frames = Vec::new();
    let mut json_frames = Vec::new();
    let mut done = false;
    let mut pending = String::new();
    let mut bytes = 0usize;
    let mut keepalive = Box::pin(tokio::time::interval(std::time::Duration::from_secs(10)));
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    keepalive.tick().await;
    keepalive.reset();
    loop {
        tokio::select! {
            biased;
            _ = keepalive.tick() => {
                if sender.send(Ok(Bytes::from_static(KEEPALIVE.as_bytes()))).await.is_err() { return Err(()); }
            }
            item = stream.next() => {
                match item {
                    None => break,
                    Some(Err(_)) => return Err(()),
                    Some(Ok(frame)) => {
                        bytes = bytes.saturating_add(frame.len());
                        if bytes > limit {
                            drop(stream);
                            send_failure(sender, "结果保障缓冲超过上限，已取消本次上游读取", "result_guard_buffer_overflow").await;
                            return Err(());
                        }
                        let text = String::from_utf8_lossy(&frame);
                        pending.push_str(&text);
                        let mut complete = std::mem::take(&mut pending);
                        if let Some(index) = complete.rfind("\n\n") {
                            pending = complete.split_off(index + 2);
                        } else {
                            pending = std::mem::take(&mut complete);
                            continue;
                        }
                        if complete.lines().any(|line| line.strip_prefix("data:").map(str::trim) == Some("[DONE]")) { done = true; }
                        for payload in refusal::frame_payloads(&complete) {
                            if let Ok(value) = serde_json::from_str(payload) { json_frames.push(value); }
                        }
                        frames.push(frame);
                    }
                }
            }
        }
    }
    Ok(Collected { verdict: verdict::evaluate(&json_frames, done), frames })
}

async fn send_all(sender: &mpsc::Sender<Result<Bytes, std::io::Error>>, frames: Vec<Bytes>) {
    for frame in frames {
        if sender.send(Ok(frame)).await.is_err() { break; }
    }
}

/// 结果保障没能交付时的收尾。这一帧出现在 HTTP 200 的流里，下游不靠它换路：
/// 客户只看到固定话和一个机器码；原因原文进终端，也早已记在遥测的 `resultGuard` 里。
async fn send_failure(sender: &mpsc::Sender<Result<Bytes, std::io::Error>>, reason: &str, code: &str) {
    crate::server::logging::console_line("[ResultGuard]", reason);
    let _ = sender.send(Ok(super::sse::sse_frame(&json!({
        "error": { "message": super::client_errors::STREAM_BREAK, "type": "proxy_error", "code": code }
    })))).await;
    let _ = sender.send(Ok(Bytes::from_static(b"data: [DONE]\n\n"))).await;
}

/// 补救的并发闸（按上限缓存；首内容前换号与结果保障共用，两家合计不超过 `limit`）。
pub(super) fn recovery_slots(limit: usize) -> Arc<Semaphore> {
    static SLOTS: Mutex<Option<(usize, Arc<Semaphore>)>> = Mutex::new(None);
    let mut slots = SLOTS.lock().unwrap_or_else(|error| error.into_inner());
    if slots.as_ref().is_none_or(|(configured, _)| *configured != limit) {
        *slots = Some((limit, Arc::new(Semaphore::new(limit))));
    }
    slots.as_ref().map(|(_, slots)| slots.clone()).unwrap_or_else(|| Arc::new(Semaphore::new(1)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_are_off_by_default() {
        assert!(settings().is_none());
    }

    #[tokio::test]
    async fn incomplete_tool_is_not_delivered_as_success() {
        let input: super::super::Downstream = Box::new(futures::stream::iter([
            Ok(Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"id\":\"c\",\"function\":{\"name\":\"read\",\"arguments\":\"{\"}}]}}]}\n\n")),
            Ok(Bytes::from_static(b"data: [DONE]\n\n")),
        ]));
        let (sender, receiver) = mpsc::channel(16);
        let collected = collect(input, 1024 * 1024, &sender).await.unwrap();
        assert_eq!(collected.verdict, verdict::Verdict::Incomplete);
        drop(sender);
        drop(receiver);
    }

    #[tokio::test]
    async fn normal_complete_stream_preserves_all_frames() {
        let first = Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"x\"},\"finish_reason\":\"stop\"}]}\n\n");
        let input: super::super::Downstream = Box::new(futures::stream::iter([
            Ok(first.clone()), Ok(Bytes::from_static(b"data: [DONE]\n\n")),
        ]));
        let (sender, _) = mpsc::channel(16);
        let collected = collect(input, 1024 * 1024, &sender).await.unwrap();
        assert_eq!(collected.verdict, verdict::Verdict::Complete, "collected={:?}", collected.frames);
        assert_eq!(collected.frames, vec![first, Bytes::from_static(b"data: [DONE]\n\n")]);
    }

    #[tokio::test]
    async fn split_sse_frames_are_not_mistaken_for_invalid_json() {
        let full = b"data: {\"choices\":[{\"delta\":{\"content\":\"x\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
        let input: super::super::Downstream = Box::new(futures::stream::iter([
            Ok(Bytes::copy_from_slice(&full[..20])), Ok(Bytes::copy_from_slice(&full[20..])),
        ]));
        let (sender, _) = mpsc::channel(16);
        let collected = collect(input, 1024 * 1024, &sender).await.unwrap();
        assert_eq!(collected.verdict, verdict::Verdict::Complete);
    }

    #[tokio::test]
    async fn buffer_overflow_cancels_without_delivering_partial_model_output() {
        let input: super::super::Downstream = Box::new(futures::stream::iter([
            Ok(Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")),
        ]));
        let (sender, mut receiver) = mpsc::channel(16);
        let result = collect(input, 16, &sender).await;
        assert!(result.is_err());
        drop(sender);
        let mut output = Vec::new();
        while let Some(frame) = receiver.recv().await { output.push(frame.unwrap()); }
        let bytes = output.concat();
        let text = String::from_utf8_lossy(&bytes);
        assert!(!text.contains("partial"), "缓冲失败不得泄露半截模型正文");
        // 结果保障只对 CodeArts 生效：它的失败帧同样不带内部用词，原因改用机器码留给运维
        assert!(text.contains("上游回答中断，本次回答可能不完整，请重试"), "给客户看的是固定话：{text}");
        assert!(text.contains("result_guard_buffer_overflow"), "原因以机器码出现：{text}");
        assert!(!text.contains("缓冲超过上限"), "内部用词不进失败帧");
    }
}
