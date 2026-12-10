//! 客户侧看到的错误文案。
//!
//! Trae 与 CodeArts 的报错原文里带着提供商名字、上游业务码、账号与重放的内部细节
//! （「InferHub.ModelArts.81011.403：抱歉，我无法…」「没有在本次调用内切换账号、回退直连
//! 或重发请求」）。老大要求客户侧看不到这些：凡是这两家承载的请求，交给客户端的文案
//! 换成按状态码的固定话。
//!
//! 只换「给人看的那一句」。`type` / `code` / `upstream_code` / `retry_after` 这些机器字段
//! 原样保留——下游（sub2api）靠它们判断要不要换路，实测它不认我们的中文原文。
//! 原文也一点不丢：`GatewayError::message` 照旧进控制台、请求记录的错误列和每次尝试的明细。

use std::borrow::Cow;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;

use super::usage::RequestTelemetry;
use super::{Downstream, ForwardOutcome};
use crate::server::errors::GatewayError;

/// Trae 与 CodeArts：换号与脱敏两件事都只对这两家生效。
pub(super) const PROVIDERS: [&str; 2] = ["codearts", "trae"];

/// 流中途断掉时交给客户端的那一句。
pub(super) const STREAM_BREAK: &str = "上游回答中断，本次回答可能不完整，请重试";

/// 请求由这两家承载：把交给客户端的文案换成固定话，原文留在 `message` 里。
pub(super) fn redact(telemetry: &RequestTelemetry, error: &mut GatewayError) {
    if carried_by(telemetry) {
        error.public_message = Some(public_text(error.status_code).to_string());
    }
}

/// 流内错误帧里给客户端看的那一句；不是这两家承载的流，原样返回。
pub(super) fn stream_message(telemetry: &RequestTelemetry, message: &str) -> String {
    if carried_by(telemetry) { STREAM_BREAK.to_string() } else { message.to_string() }
}

/// 宿主自己在流里合成的错误帧。有两处会写它：上游断流（`ForwardStream`）与插件流
/// 异常收尾（`plugin_host::RpcStream`），两处都走这里，不留一个漏原文的口子。
pub(in crate::server::core) fn stream_error_frame(telemetry: &RequestTelemetry, message: &str) -> Bytes {
    super::sse::sse_frame(&serde_json::json!({
        "error": { "message": stream_message(telemetry, message), "type": "proxy_error" }
    }))
}

/// 包一层流：Trae / CodeArts **自己写**的流内错误帧，交给客户之前把 `message` 换成固定话。
///
/// 为什么在宿主做、而不是让插件写固定话：请求记录「错误」列的原文恰恰取自这一帧
/// （插件宿主先嗅探到它，且首次为准，见 `plugin_host::stream::UsageSniffer`）。插件照旧
/// 写原文，记录里就一直是原文；到了这个出口才换——与插件版本无关，热切的先后也不影响。
/// 别的字段（`code` / `upstream_code` / `status` / `type`）一个不动，没有错误帧的流逐字节不变。
pub(super) fn redact_frames(stream: Downstream, telemetry: &Arc<RequestTelemetry>) -> Downstream {
    if carried_by(telemetry) { Box::new(Frames { inner: stream, held: Vec::new(), tail: Tail::Open }) } else { stream }
}

/// 转发结果的出口：只有这两家的流要包一层，非流式结果与别的家原样交回。
pub(super) fn redact_outcome(outcome: ForwardOutcome, telemetry: &Arc<RequestTelemetry>) -> ForwardOutcome {
    match outcome {
        ForwardOutcome::Stream { status, stream } => ForwardOutcome::Stream { status, stream: redact_frames(stream, telemetry) },
        other => other,
    }
}

/// 手里攒着的半截超过这个大小还没等到帧边界：不再等，原样放行。错误帧都很短，
/// 真有这么大的只有工具参数那类正常帧。
const HOLD_LIMIT: usize = 1024 * 1024;

/// 错误帧可能被拆在几片里，所以只交到最近一个帧边界为止的整帧，后面的半截留到下一片。
struct Frames {
    inner: Downstream,
    held: Vec<u8>,
    tail: Tail,
}

enum Tail {
    Open,
    /// 内层已经收尾：先把手里攒的交出去，再交这个终态
    Draining(Option<std::io::Error>),
    Closed,
}

impl futures::Stream for Frames {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        loop {
            match &this.tail {
                Tail::Closed => return Poll::Ready(None),
                Tail::Draining(_) => {
                    if !this.held.is_empty() { return Poll::Ready(Some(Ok(take(&mut this.held)))); }
                    let Tail::Draining(error) = std::mem::replace(&mut this.tail, Tail::Closed) else { unreachable!() };
                    return Poll::Ready(error.map(Err));
                }
                Tail::Open => {}
            }
            match Pin::new(&mut this.inner).poll_next(context) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(chunk))) => {
                    this.held.extend_from_slice(&chunk);
                    let cut = last_boundary(&this.held).unwrap_or(if this.held.len() > HOLD_LIMIT { this.held.len() } else { 0 });
                    if cut > 0 {
                        let rest = this.held.split_off(cut);
                        return Poll::Ready(Some(Ok(take(&mut std::mem::replace(&mut this.held, rest)))));
                    }
                    // 帧没到齐：接着问内层（内层回到等待时会登记唤醒）
                }
                Poll::Ready(Some(Err(error))) => this.tail = Tail::Draining(Some(error)),
                Poll::Ready(None) => this.tail = Tail::Draining(None),
            }
        }
    }
}

/// 最近一个帧边界（空行之后）的位置；LF 与 CRLF 两种换行都认。
fn last_boundary(buffer: &[u8]) -> Option<usize> {
    let mut boundary = None;
    let mut end = 0;
    for line in buffer.split_inclusive(|byte| *byte == b'\n') {
        end += line.len();
        if line.last() == Some(&b'\n') && line.iter().all(|byte| *byte == b'\r' || *byte == b'\n') {
            boundary = Some(end);
        }
    }
    boundary
}

fn take(held: &mut Vec<u8>) -> Bytes {
    Bytes::from(redact_bytes(std::mem::take(held)))
}

/// 一段整帧：只把其中错误帧的那一行换掉，别的字节原样。
fn redact_bytes(bytes: Vec<u8>) -> Vec<u8> {
    if !bytes.windows(5).any(|window| *window == *b"error") { return bytes; }
    let mut out = Vec::with_capacity(bytes.len());
    for line in bytes.split_inclusive(|byte| *byte == b'\n') {
        match redacted_line(line) {
            Cow::Borrowed(line) => out.extend_from_slice(line),
            Cow::Owned(line) => out.extend_from_slice(&line),
        }
    }
    out
}

fn redacted_line(line: &[u8]) -> Cow<'_, [u8]> {
    let body = line.strip_suffix(b"\n").unwrap_or(line);
    let body = body.strip_suffix(b"\r").unwrap_or(body);
    let Some(rest) = body.strip_prefix(b"data:") else { return Cow::Borrowed(line) };
    let payload = rest.strip_prefix(b" ").unwrap_or(rest);
    let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(payload) else { return Cow::Borrowed(line) };
    if !redact_error(&mut value) { return Cow::Borrowed(line) }
    let mut out = format!("data: {value}").into_bytes();
    out.extend_from_slice(&line[body.len()..]);
    Cow::Owned(out)
}

/// 载荷里带着错误才改；`message` 按帧里的状态码换成固定话，别的字段不动。
fn redact_error(value: &mut serde_json::Value) -> bool {
    let Some(error) = value.get_mut("error") else { return false };
    match error {
        serde_json::Value::Object(fields) if fields.contains_key("message") => {
            let status = fields.get("status").and_then(serde_json::Value::as_i64)
                .filter(|status| (400..600).contains(status)).unwrap_or(502);
            fields.insert("message".into(), serde_json::Value::String(public_text(status as i32).into()));
            true
        }
        serde_json::Value::String(text) if !text.trim().is_empty() => {
            *error = serde_json::Value::String(public_text(502).into());
            true
        }
        _ => false,
    }
}

fn carried_by(telemetry: &RequestTelemetry) -> bool {
    telemetry.snapshot().provider.as_deref().is_some_and(|provider| PROVIDERS.contains(&provider))
}

/// 状态码 → 给客户看的固定话。
pub(super) fn public_text(status: i32) -> &'static str {
    match status {
        400 | 404 | 413 | 422 => "请求未被接受，请检查请求参数后重试",
        401 | 403 => "上游拒绝了本次请求",
        402 => "上游额度不足，请稍后重试",
        408 | 499 => "请求已取消",
        409 => "请求状态已变化，请重试",
        429 => "上游繁忙或额度受限，请稍后重试",
        504 => "上游响应超时，请稍后重试",
        500..=599 => "上游服务暂时不可用，请稍后重试",
        _ => "请求处理失败，请稍后重试",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;

    /// 一条由 `provider` 承载的请求。
    fn carried(provider: &str) -> Arc<RequestTelemetry> {
        let telemetry = Arc::new(RequestTelemetry::new());
        telemetry.note_attempt(Some("acct-1"), "acct-1", provider);
        telemetry
    }

    /// 这两家真实出现过的报错原文，以及客户应该看到的那一句。
    const SAMPLES: [(i32, &str, &str, &str); 7] = [
        (
            403,
            "codearts_upstream",
            "上游返回（InferHub.ModelArts.81011.403）：抱歉，我无法提供关于您提问内容的建议。作为 AI 编程助手",
            "上游拒绝了本次请求",
        ),
        (
            502,
            "codearts_transport",
            "CodeArts 请求或响应读取失败；没有在本次调用内切换账号、回退直连或重发请求",
            "上游服务暂时不可用，请稍后重试",
        ),
        (
            502,
            "trae_tool_incomplete",
            "Trae 工具参数在完成前被截断，未提交不完整调用",
            "上游服务暂时不可用，请稍后重试",
        ),
        (504, "", "等待上游响应头超时（30 秒）", "上游响应超时，请稍后重试"),
        (429, "quota_limited", "上游账号额度或请求速率已达上限", "上游繁忙或额度受限，请稍后重试"),
        (
            400,
            "trae_route_capability",
            "Trae 当前账号目录明确此模型不支持图片，请选择支持图片的模型",
            "请求未被接受，请检查请求参数后重试",
        ),
        (403, "codearts_content_blocked", "CodeArts 内容策略终止了本次回答", "上游拒绝了本次请求"),
    ];

    #[test]
    fn errors_carried_by_trae_or_codearts_show_a_fixed_text() {
        for provider in PROVIDERS {
            for (status, code, raw, expected) in SAMPLES {
                let mut error = GatewayError::with_status(status, raw)
                    .with_code(code)
                    .upstream_code(81011)
                    .with_retry_after_seconds(7);
                redact(&carried(provider), &mut error);
                let body = error.payload();
                assert_eq!(body["error"]["message"], json!(expected), "{provider} {status}");
                // 机器字段一个不动：下游靠它们判断要不要换路、等多久
                assert_eq!(body["error"]["code"], json!(code), "机器码原样保留");
                assert_eq!(body["error"]["upstream_code"], json!(81011), "上游业务码原样保留");
                assert_eq!(body["error"]["type"], json!(if status == 429 { "rate_limit_exceeded" } else if status < 500 { "invalid_request_error" } else { "proxy_error" }));
                assert_eq!(error.http_status().as_u16() as i32, status, "状态码不变");
                // 原文一点不丢：日志与请求记录靠它排障
                assert_eq!(error.message, raw);
            }
        }
    }

    #[test]
    fn other_providers_and_unrouted_errors_keep_their_text() {
        for provider in ["qwenwork", "zcode", ""] {
            let mut error = GatewayError::with_status(502, "上游流式传输中断: 原文");
            redact(&carried(provider), &mut error);
            assert_eq!(error.payload()["error"]["message"], json!("上游流式传输中断: 原文"), "{provider} 不在脱敏名单里");
            assert_eq!(stream_message(&carried(provider), "上游流式传输中断: 原文"), "上游流式传输中断: 原文");
        }
    }

    #[test]
    fn a_break_inside_the_stream_shows_a_fixed_text() {
        for provider in PROVIDERS {
            assert_eq!(
                stream_message(&carried(provider), "上游流式传输中断: Trae 工具参数在完成前被截断，未提交不完整调用"),
                STREAM_BREAK,
                "{provider}：流内错误帧也不能带原文"
            );
        }
    }

    #[test]
    fn the_host_made_stream_error_frame_is_redacted() {
        let raw = "上游流式传输中断: Trae 工具参数在完成前被截断，未提交不完整调用";
        for provider in PROVIDERS {
            let frame = stream_error_frame(&carried(provider), raw);
            let text = String::from_utf8_lossy(&frame);
            assert!(text.contains(STREAM_BREAK), "{provider}：{text}");
            assert!(!text.contains("Trae"), "{provider}：错误帧里不许有原文");
            // 帧的形状不变：下游按 OpenAI 的流内错误帧解析它
            let value: serde_json::Value = serde_json::from_str(text.trim().strip_prefix("data: ").unwrap()).unwrap();
            assert_eq!(value["error"]["type"], json!("proxy_error"));
            assert_eq!(value["error"].as_object().unwrap().len(), 2, "只有 message 与 type");
        }
        let frame = stream_error_frame(&carried("qwenwork"), "上游流式传输中断: 原文");
        assert!(String::from_utf8_lossy(&frame).contains("上游流式传输中断: 原文"), "别的家一个字不变");
    }

    /// 400–599 每个状态码都要有一句话，而且哪一句都不许带提供商名和内部用词。
    #[test]
    fn every_status_has_a_text_and_none_of_them_leak_internals() {
        let internal = ["Trae", "trae", "CodeArts", "codearts", "InferHub", "ModelArts", "账号", "重放", "插件", "换号", "直连", "上游返回"];
        for status in 400..600 {
            let text = public_text(status);
            assert!(!text.is_empty(), "{status} 没有文案");
            for word in internal {
                assert!(!text.contains(word), "{status} 的文案「{text}」带了内部用词「{word}」");
            }
        }
    }
}

/// 插件自己写的流内错误帧（[`redact_frames`]）。
#[cfg(test)]
mod frame_tests {
    use super::*;
    use futures::StreamExt;
    use serde_json::json;
    use std::io;

    type Item = Result<Bytes, io::Error>;

    /// 一条由 `provider` 承载的请求。
    fn carried(provider: &str) -> Arc<RequestTelemetry> {
        let telemetry = Arc::new(RequestTelemetry::new());
        telemetry.note_attempt(Some("acct-1"), "acct-1", provider);
        telemetry
    }

    async fn run(telemetry: Arc<RequestTelemetry>, chunks: Vec<Item>) -> Vec<Item> {
        let mut stream = redact_frames(Box::new(futures::stream::iter(chunks)), &telemetry);
        let mut output = Vec::new();
        while let Some(item) = stream.next().await { output.push(item); }
        output
    }

    fn text(items: &[Item]) -> String {
        items.iter().map(|item| String::from_utf8_lossy(item.as_ref().unwrap()).into_owned()).collect()
    }

    fn frame(value: serde_json::Value) -> Bytes {
        super::super::sse::sse_frame(&value)
    }

    /// 这两家真实出现过的报错原文（Trae 工具截断、CodeArts 81011），以插件自己写的帧出现。
    #[tokio::test]
    async fn a_plugin_written_error_frame_reaches_the_client_with_a_fixed_text() {
        let keepalive = Bytes::from_static(b": keepalive\n\n");
        let done = Bytes::from_static(b"data: [DONE]\n\n");
        for (provider, status, raw, expected) in [
            ("trae", 502, "Trae 工具参数在完成前被截断，未提交不完整调用", "上游服务暂时不可用，请稍后重试"),
            ("codearts", 403, "上游返回（InferHub.ModelArts.81011.403）：抱歉，我无法提供建议", "上游拒绝了本次请求"),
        ] {
            let error = frame(json!({ "error": { "message": raw, "code": "plugin_code", "upstream_code": 81011,
                "status": status, "type": "upstream_error" } }));
            let output = run(carried(provider), vec![Ok(keepalive.clone()), Ok(error), Ok(done.clone())]).await;
            let text = text(&output);
            assert!(text.starts_with(": keepalive\n\ndata: {\"error\":{"), "{provider}：注释在前、错误帧在后：{text}");
            assert!(text.ends_with("data: [DONE]\n\n"), "{provider}：终止帧照旧：{text}");
            assert!(!text.contains(raw), "{provider}：原文不许到客户手里：{text}");
            let body = &text[": keepalive\n\n".len()..text.len() - "data: [DONE]\n\n".len()];
            let value: serde_json::Value = serde_json::from_str(body.strip_prefix("data: ").unwrap()).unwrap();
            assert_eq!(value["error"]["message"], json!(expected), "{provider}");
            // 机器字段一个不动
            assert_eq!(value["error"]["code"], json!("plugin_code"));
            assert_eq!(value["error"]["upstream_code"], json!(81011));
            assert_eq!(value["error"]["status"], json!(status));
            assert_eq!(value["error"]["type"], json!("upstream_error"));
        }
    }

    /// 一条没有任何错误帧的正常流。
    fn plain_chunks() -> Vec<Item> {
        vec![
            Ok(Bytes::from_static(b": keepalive\n\n")),
            Ok(frame(json!({"choices":[{"delta":{"reasoning_content":"先想一想"}}],"model":"gpt-5"}))),
            // 正文里出现 error 字样不算错误帧
            Ok(frame(json!({"choices":[{"delta":{"content":"handle(error) 这一段是正文"}}]}))),
            Ok(frame(json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function",
                "function":{"name":"read","arguments":"{\"path\":"}}]}}]}))),
            Ok(frame(json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}],
                "usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}}))),
            Ok(Bytes::from_static(b"data: [DONE]\n\n")),
        ]
    }

    #[tokio::test]
    async fn streams_without_error_frames_pass_through_byte_for_byte() {
        for provider in PROVIDERS {
            let output = run(carried(provider), plain_chunks()).await;
            assert_eq!(text(&output), text(&plain_chunks()), "{provider}：没有错误帧的流一个字节都不能变");
        }
    }

    #[tokio::test]
    async fn an_error_frame_split_across_chunks_is_still_redacted() {
        let error = frame(json!({ "error": { "message": "Trae 原文", "status": 502 } }));
        let head = Bytes::copy_from_slice("data: {\"choices\":[{\"delta\":{\"content\":\"好\"}}]}\n\n".as_bytes());
        let tail = Bytes::from_static(b"data: [DONE]\n\n");
        // 9 与 21 是随便挑的两个切口：一个落在 JSON 中间，一个落在 data: 之后没多远
        let (a, b, c) = (&error[..9], &error[9..30], &error[30..]);
        let output = run(carried("trae"), vec![
            Ok(head.clone()), Ok(Bytes::copy_from_slice(a)), Ok(Bytes::copy_from_slice(b)),
            Ok(Bytes::copy_from_slice(c)), Ok(tail.clone()),
        ]).await;
        let text = text(&output);
        assert!(text.starts_with("data: {\"choices\":[{\"delta\":{\"content\":\"好\"}}]}\n\n"), "错误帧之前的帧照常先到：{text}");
        assert!(text.ends_with("data: [DONE]\n\n"));
        assert!(!text.contains("Trae"), "原文不许到客户手里：{text}");
        assert_eq!(text.matches("\"error\"").count(), 1, "错误帧只交一次：{text}");
        assert!(text.contains(public_text(502)));
    }

    #[tokio::test]
    async fn an_error_frame_without_a_status_is_treated_as_a_bad_gateway() {
        let output = run(carried("codearts"), vec![Ok(frame(json!({ "error": { "message": "CodeArts 原文" } })))]).await;
        let text = text(&output);
        assert!(!text.contains("CodeArts"), "{text}");
        assert!(text.contains(public_text(502)), "{text}");
    }

    /// 纯文本的 error（不合规范，但出现过）同样不留原文。
    #[tokio::test]
    async fn a_plain_text_error_is_replaced_as_well() {
        let output = run(carried("trae"), vec![Ok(Bytes::copy_from_slice(
            "data: {\"error\":\"Trae 原文\"}\n\n".as_bytes(),
        ))]).await;
        let text = text(&output);
        assert!(!text.contains("Trae"), "{text}");
        assert!(text.contains(public_text(502)), "{text}");
    }

    /// 只动 data 那一行：事件名、请求号这些照旧。
    #[tokio::test]
    async fn only_the_data_line_of_the_error_frame_changes() {
        let chunk = "event: error\r\ndata: {\"error\":{\"message\":\"Trae 原文\",\"code\":\"c\"},\"id\":\"chatcmpl-1\"}\r\n\r\n";
        let output = run(carried("trae"), vec![Ok(Bytes::from_static(chunk.as_bytes()))]).await;
        let text = text(&output);
        assert!(!text.contains("Trae"), "{text}");
        assert!(text.contains("\"code\":\"c\"") && text.contains("\"id\":\"chatcmpl-1\""), "别的字段照旧：{text}");
    }

    #[tokio::test]
    async fn other_providers_keep_their_frames_as_they_are() {
        let error = frame(json!({ "error": { "message": "上游流式返回错误: 原文" } }));
        for provider in ["qwenwork", ""] {
            let output = run(carried(provider), vec![Ok(error.clone())]).await;
            assert_eq!(text(&output), text(&[Ok(error.clone())]), "{provider} 不在脱敏名单里");
        }
    }

    /// 上游在帧中间断掉：手里那半截原样交出去，断流的错误也照常交给外层去合成错误帧。
    #[tokio::test]
    async fn a_transport_break_keeps_the_frames_and_the_error() {
        let error = frame(json!({ "error": { "message": "Trae 原文", "status": 502 } }));
        let mut stream = redact_frames(
            Box::new(futures::stream::iter(vec![Ok(error), Err(io::Error::other("Trae 原文"))])),
            &carried("trae"),
        );
        let first = stream.next().await.unwrap().unwrap();
        assert!(!String::from_utf8_lossy(&first).contains("Trae"), "错误帧已换成固定话");
        assert!(String::from_utf8_lossy(&first).contains(public_text(502)));
        let second = stream.next().await.unwrap();
        assert_eq!(second.unwrap_err().to_string(), "Trae 原文", "断流原因原样交给外层去合成错误帧、进记录");
        assert!(stream.next().await.is_none(), "流到此为止");
    }

    /// 出口的总入口：这两家的流被包了，非流式结果与别的家原样。
    #[tokio::test]
    async fn only_streams_of_the_two_providers_are_wrapped() {
        let body = json!({"choices":[{"message":{"content":"好"}}]});
        match redact_outcome(ForwardOutcome::Completion { body: body.clone() }, &carried("trae")) {
            ForwardOutcome::Completion { body: delivered } => assert_eq!(delivered, body, "非流式结果原样交回"),
            _ => panic!("非流式结果不该变成别的形态"),
        }
        let raw = frame(json!({ "error": { "message": "Trae 原文" } }));
        for (provider, wrapped) in [("trae", true), ("codearts", true), ("qwenwork", false)] {
            let stream: Downstream = Box::new(futures::stream::iter(vec![Ok::<_, io::Error>(raw.clone())]));
            let ForwardOutcome::Stream { status, mut stream } =
                redact_outcome(ForwardOutcome::Stream { status: 200, stream }, &carried(provider))
            else { panic!("流式结果仍是流式") };
            assert_eq!(status, 200);
            let delivered = text(&[stream.next().await.unwrap()]);
            assert_eq!(!delivered.contains("Trae"), wrapped, "{provider}：{delivered}");
            assert!(stream.next().await.is_none());
        }
    }
}
