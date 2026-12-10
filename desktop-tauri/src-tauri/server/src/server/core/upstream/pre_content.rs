//! 首内容前失败：在另一个账号上重来一次。
//!
//! 防重放锁的口径是「上游可能已经受理就不再重发」（见 `replay_guard`）：上游一回 200、
//! 回一个不在白名单里的状态码、或者 200 之后读失败，都会永久锁死，哪怕客户端一个字
//! 都没收到。锁死之后统一错误规则不重发也不换号（`plugin_forward` /
//! `error_policy_finish`），所以这类失败的实际尝试次数恒为 1。
//!
//! 这里补的就是那一枪：**只要没有任何内容交给客户端**，就在另一个账号上再来一次。
//! 它不改锁的语义，也不让插件拿到恢复权限——走的是结果保障同一条可信分支
//! （`usage::recovery_branch` + `forward_recovery`），每条请求最多一次。
//!
//! 两种形态，接线点都在 `forward_request` 的同一个出口：
//! - 形态一：`forward()` 直接返回错误（响应头都没发）。见 [`retry_with`]。
//! - 形态二：流已经交出、只发过 keepalive 注释就断了。见 [`splice`]。
//!
//! 已出字的失败不归这里管：内容收不回来，换号重来会让客户端看到两段回答。

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures::Stream;
use tokio::sync::Semaphore;

use super::client_errors::PROVIDERS;
use super::{Downstream, ForwardOutcome, ForwardRequest, usage::RequestTelemetry};
use crate::server::errors::GatewayError;

/// 一个到点就醒的计时器。生产里是 `tokio::time::sleep`；测试换成立刻到点的假计时器，
/// 不靠真睡来验证「等补救期间照发 keepalive」。
pub(super) type Wait = Pin<Box<dyn Future<Output = ()> + Send>>;

/// 等补救开起来期间，两次 keepalive 之间隔多久。与 Trae 插件自己发 keepalive 的间隔一致。
const KEEPALIVE_EVERY: std::time::Duration = std::time::Duration::from_secs(5);
const KEEPALIVE: &str = ": keepalive\n\n";

/// 开关、并发闸与等待期间的计时器。调用方读好配置再传进来：运行路径不在循环里读全局配置，
/// 测试也不用去改全局状态（本仓有过并发用例互相踩配置的教训）。
#[derive(Clone)]
pub(super) struct Lever {
    pub enabled: bool,
    pub slots: Arc<Semaphore>,
    pub keepalive: fn() -> Wait,
}

/// 两种形态共有的「不补」判据。
fn common_skip(telemetry: &RequestTelemetry, providers: &[&str]) -> Option<&'static str> {
    if telemetry.is_recovery() { return Some("recovery_branch"); }
    let snapshot = telemetry.snapshot();
    if !snapshot.provider.as_deref().is_some_and(|provider| providers.contains(&provider)) {
        return Some("provider");
    }
    // 「尝试次数」的口径是换过几个账号（同账号重发不计）：正常链路已经换过一次，
    // 说明统一错误规则自己能重试，这里不再加一枪。
    if snapshot.attempts > 1 { return Some("already_retried"); }
    if telemetry.is_cancelled() { return Some("cancelled"); }
    None
}

/// 形态一不换号的原因；`None` = 可以换。
pub(super) fn skip_reason(telemetry: &RequestTelemetry, pinned: bool, error: &GatewayError) -> Option<&'static str> {
    // 钉死了账号的是模型测试：它问的是「这个账号行不行」，换号就答非所问
    common_skip(telemetry, &PROVIDERS).or_else(|| pinned.then_some("pinned")).or_else(|| request_fault(error))
}

/// 请求本身的问题：换个账号也不会变好。
fn request_fault(error: &GatewayError) -> Option<&'static str> {
    let status = u16::try_from(error.status_code).unwrap_or(502);
    // 403 不在其中——内容审核拒绝按老大的决定换号再试一次（81011），上游访问被拒也值得换一个账号看。
    if matches!(status, 400 | 401 | 404 | 413 | 422 | 499) { return Some("request_fault"); }
    let code = error.code.clone().unwrap_or_default();
    let codes: Vec<String> = error
        .code
        .iter()
        .cloned()
        .chain(error.plugin_metadata.as_ref().and_then(|metadata| metadata.provider_code.clone()))
        .collect();
    // 宿主自己的硬停码（账号均忙、插件忙、重放被拒…）各有各的处置，不归这里补。
    super::error_policy::hard_stop(status, &code, &codes).then_some("hard_stop")
}

/// 再来一次所需要的原请求信息。
///
/// 全部是借用：`forward_request` 走到错误出口时，请求里的 `pinned_account` /
/// `proxy_override` 已经被搬进了选路上下文，整份请求借不出来；而且只有真的要补的时候
/// 才需要复制请求体——别的家、请求本身有误的失败连这一步都不该付。
pub(super) struct Original<'a> {
    pub body: &'a serde_json::Value,
    pub stream: bool,
    pub client_headers: &'a axum::http::HeaderMap,
    pub telemetry: &'a Arc<RequestTelemetry>,
    pub allowed_providers: &'a Option<crate::server::core::key_scope::KeyScope>,
    /// 调用方是否钉死了账号（模型测试）：钉死的请求问的是「这个账号行不行」，不换号。
    pub pinned: bool,
    pub proxy_override: Option<Option<crate::server::core::proxies::ResolvedProxy>>,
}

/// 运行路径上的开关：读一次配置；并发闸与结果保障共用同一把，两家合计不超过 `maxConcurrent`。
pub(super) fn lever() -> Lever {
    use crate::server::api::result_guard::{max_concurrent, pre_content_retry};
    let empty = serde_json::Map::new();
    // 配置还没装好（启动极早期）时按「文件里没这项」的默认值处理，不在两个地方各写一份数字
    let (enabled, limit) = crate::server::config::with_raw(|raw| (pre_content_retry(raw), max_concurrent(raw)))
        .unwrap_or((pre_content_retry(&empty), max_concurrent(&empty)));
    Lever {
        enabled,
        slots: super::result_guard::recovery_slots(limit),
        keepalive: || Box::pin(tokio::time::sleep(KEEPALIVE_EVERY)),
    }
}

/// 形态一的接线（`forward_request` 的错误出口）。
pub(super) async fn retry_error(service: &super::UpstreamService, original: Original<'_>, error: GatewayError) -> Result<ForwardOutcome, GatewayError> {
    // 装箱的理由见 `branch`：补救走的还是同一个 `forward_request`
    retry_with(original, lever, error, branch(service.clone())).await
}

/// 一次已经获准的补救：拿着并发闸的许可，负责拼出补救请求并收尾。两种形态共用。
struct Recovery {
    /// 原请求的遥测（收尾时把次数、用量并回去）
    request: Arc<RequestTelemetry>,
    /// 补救分支自己的遥测：一份全新的锁，与原请求的防重放状态无关
    branch: Arc<RequestTelemetry>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Recovery {
    /// 先判该不该补，再读开关、抢并发闸。只有「开关关着」「闸已满」这两种才留痕——
    /// 它们是本来能补而没补的；别的家、请求本身有误的失败连痕迹都不该有。
    fn admit<L: FnOnce() -> Lever>(telemetry: &Arc<RequestTelemetry>, skip: Option<&'static str>, lever: L) -> Option<Recovery> {
        if skip.is_some() { return None; }
        // 开关只在真的可能补的时候才读
        let lever = lever();
        if !lever.enabled {
            telemetry.note_pre_content_skip("disabled");
            return None;
        }
        // 并发闸满了就直接放弃：补救是锦上添花，不能让一个已经失败的请求再排队等。
        let Ok(permit) = lever.slots.try_acquire_owned() else {
            telemetry.note_pre_content_skip("capacity");
            return None;
        };
        Some(Recovery { request: telemetry.clone(), branch: telemetry.recovery_branch(), permit: Some(permit) })
    }

    /// 补救请求：原样重发，只是空去重键（不排在它自己的在途登记后面）、不钉账号、带一份新的遥测。
    fn request(&self, original: &Original<'_>) -> ForwardRequest {
        ForwardRequest {
            body: original.body.clone(),
            stream: original.stream,
            dedupe_key: String::new(),
            client_headers: original.client_headers.clone(),
            telemetry: self.branch.clone(),
            allowed_providers: original.allowed_providers.clone(),
            pinned_account: None,
            ignore_model_gate: false,
            proxy_override: original.proxy_override.clone(),
        }
    }

    /// 补救已经开启。并发闸管的是「同时多开几条上游调用」，流一交出来就该放行，
    /// 不能占着它等对方出字。
    fn opened(&mut self) {
        self.permit = None;
    }

    fn finish(self, outcome: &str) {
        self.request.merge_pre_content(&self.branch, outcome, 1);
    }
}

/// 形态一：`forward()` 在任何内容交给客户端之前就失败了，在另一个账号上再来一次。
///
/// `recover` 是开启补救分支的函数（生产里是 `UpstreamService::forward_recovery`）。
/// 补救失败时返回**原来那个**错误：第一个失败的原因才是这次请求的解释，
/// 而且调用方拿到的一定是它已经见过的状态码。
pub(super) async fn retry_with<L, F, Fut>(
    original: Original<'_>,
    lever: L,
    error: GatewayError,
    recover: F,
) -> Result<ForwardOutcome, GatewayError>
where
    L: FnOnce() -> Lever,
    F: FnOnce(ForwardRequest) -> Fut,
    Fut: Future<Output = Result<ForwardOutcome, GatewayError>>,
{
    let telemetry = original.telemetry.clone();
    let Some(mut recovery) = Recovery::admit(&telemetry, skip_reason(&telemetry, original.pinned, &error), lever) else {
        return Err(error);
    };
    let outcome = recover(recovery.request(&original)).await;
    recovery.opened();
    // 补救期间客户端走了：按取消收尾，别记成上游失败
    if telemetry.is_cancelled() { return Err(super::cancellation::cancelled_error()); }
    match outcome {
        Ok(outcome) => {
            recovery.finish("success");
            Ok(outcome)
        }
        Err(_) => {
            recovery.finish("failed");
            Err(error)
        }
    }
}

/// 形态二要留下的原请求信息（自有副本）。
///
/// 流会活过 `forward_request` 的栈帧，借不出来，只能自己留一份。其中请求体最占地方，
/// 所以一见到内容帧就整份丢掉——它只在「还没出字」的那几秒里存在。
pub(super) struct Stash {
    pub body: serde_json::Value,
    pub stream: bool,
    pub client_headers: axum::http::HeaderMap,
    pub telemetry: Arc<RequestTelemetry>,
    pub allowed_providers: Option<crate::server::core::key_scope::KeyScope>,
    pub proxy_override: Option<Option<crate::server::core::proxies::ResolvedProxy>>,
}

/// 一条开启中的补救分支。流内部没法用泛型 future，统一装箱。
pub(super) type Opened = Pin<Box<dyn Future<Output = Result<ForwardOutcome, GatewayError>> + Send>>;

/// 开启补救分支的函数。
pub(super) type Branch = Box<dyn FnOnce(ForwardRequest) -> Opened + Send>;

/// 生产里的补救分支：原样再走一次转发（`forward_recovery` 只认带补救标记的遥测）。
///
/// 单独写成一个普通函数，而不是在 `forward_request` 的函数体里就地装箱：那里要把
/// `forward_recovery` 的 future 转成 `dyn Future + Send`，等于在它自己的定义域里判定
/// 它自己的 future 是不是 `Send`——rustc 判不了。放在外面判，和 API 层调用它时同一条路径。
pub(super) fn branch(service: super::UpstreamService) -> Branch {
    // `async move` 让 future 自己持有 service：借用闭包里那份的话，返回值就带着闭包的生命周期了
    Box::new(move |request| -> Opened { Box::pin(async move { service.forward_recovery(request).await }) })
}

/// 形态二只针对「内容之前就先发响应头和注释」的那一家。
///
/// CodeArts 是在第一个带回答的帧里才发响应头（插件 `chat.rs` 里的 `started`），流一交出来
/// 就是内容，不存在「只发过注释就断」——不包它，也就不用给它的每个请求留一份请求体。
const EARLY_HEAD_PROVIDERS: [&str; 1] = ["trae"];

/// 扣住的字节攒到这个量还没见到块边界：别再等了，按内容放行。
/// 我们自己的流都是 `\n\n` 分块的 SSE；真碰到不分块的流，不能把人家整条流扣到结束。
const HOLD_LIMIT: usize = 256 * 1024;

/// 这条流要不要包：只包名单内、第一次尝试、客户端还在的那一家。
pub(super) fn wraps(telemetry: &RequestTelemetry) -> bool {
    common_skip(telemetry, &EARLY_HEAD_PROVIDERS).is_none()
}

impl Stash {
    fn original(&self) -> Original<'_> {
        Original {
            body: &self.body,
            stream: self.stream,
            client_headers: &self.client_headers,
            telemetry: &self.telemetry,
            allowed_providers: &self.allowed_providers,
            pinned: false,
            proxy_override: self.proxy_override.clone(),
        }
    }
}

/// 形态二：包住一条已经交给客户端的流。
///
/// 第一个内容帧之前只放行纯注释（keepalive 照常到客户端，补救期间连接不会闲死）；
/// 带数据的帧先扣住，看清是内容才放。流以错误收尾、而又一个字都没放出去过，就丢掉
/// 扣住的帧、接上补救分支的流。开关关着或本来就不该补的，原流原样返回。
pub(super) fn splice(stream: Downstream, stash: Stash, lever: Lever, branch: Branch) -> Downstream {
    if !lever.enabled || !wraps(&stash.telemetry) {
        return stream;
    }
    Box::new(Splice {
        inner: stream,
        stash: Some(stash),
        lever,
        branch: Some(branch),
        opening: None,
        timer: None,
        recovery: None,
        held: VecDeque::new(),
        window: String::new(),
        scan: Scan::default(),
        failed: false,
        broken: None,
        retried: false,
        passing: false,
        ending: false,
    })
}

struct Splice {
    inner: Downstream,
    /// 只在还没出内容时留着：一开启补救就丢掉，那份请求体不多占一秒
    stash: Option<Stash>,
    lever: Lever,
    branch: Option<Branch>,
    opening: Option<Opened>,
    /// 等补救开起来期间的 keepalive 计时器
    timer: Option<Wait>,
    recovery: Option<Recovery>,
    /// 扣住没放的帧，顺序即到达顺序
    held: VecDeque<Bytes>,
    /// 扣住的帧的文本，用来到块边界为止做判断
    window: String,
    scan: Scan,
    /// 流里出现过错误帧或错误项
    failed: bool,
    broken: Option<std::io::Error>,
    /// 已经补过一次
    retried: bool,
    /// 内容已经放出去过：之后全部直通，不再看
    passing: bool,
    /// 收尾：把扣住的帧按序放完就结束
    ending: bool,
}

/// 一个攒到块边界的 SSE 块对客户端意味着什么。
#[derive(Clone, Copy, PartialEq, Eq)]
enum Block {
    /// 注释、空行、`[DONE]`、只带用量的帧：都不是内容
    Filler,
    Error,
    Content,
}

/// 一个完整 SSE 块（以空行收尾）对客户端算不算「内容」。
///
/// 只有错误帧、以及既没有 `choices` 增量也不带别的东西的帧（Trae 失败后补的那帧账单、
/// `[DONE]`）不算内容。其余一律按内容算——宁可少补一次，也不能把已经发给客户端的字
/// 当成没发过。
fn classify(block: &str) -> Block {
    let mut data: Vec<&str> = Vec::new();
    for line in block.split('\n') {
        let line = line.strip_suffix('\r').unwrap_or(line);
        match line.strip_prefix("data:") {
            Some(rest) => data.push(rest.strip_prefix(' ').unwrap_or(rest)),
            None if line.is_empty() || line.starts_with(':') => {}
            None => return Block::Content,
        }
    }
    let joined = data.join("\n");
    let trimmed = joined.trim();
    if trimmed.is_empty() || trimmed == "[DONE]" { return Block::Filler; }
    let Ok(value) = serde_json::from_str::<serde_json::Value>(trimmed) else { return Block::Content };
    if value.get("error").is_some_and(|error| !error.is_null()) { return Block::Error; }
    if value["choices"].as_array().is_some_and(Vec::is_empty) && value["usage"].is_object() {
        return Block::Filler;
    }
    Block::Content
}

/// 跨分片的行状态：上一个分片是不是停在一行注释中间。
#[derive(Default)]
struct Scan {
    in_comment: bool,
}

/// 这个分片里有没有非注释的字节（行首不是 `:` 的行就算）。
fn has_data(scan: &mut Scan, bytes: &[u8]) -> bool {
    let mut rest = bytes;
    loop {
        let Some(newline) = rest.iter().position(|&byte| byte == b'\n') else {
            if rest.is_empty() || scan.in_comment { return false; }
            // 这一行还没结束：记住它是不是注释，下一个分片接着看
            scan.in_comment = rest[0] == b':';
            return rest[0] != b':';
        };
        let line = &rest[..newline];
        rest = &rest[newline + 1..];
        if scan.in_comment {
            scan.in_comment = false;
        } else if line.first().is_some_and(|&first| first != b':') {
            return true;
        }
    }
}

impl Splice {
    fn finish(&mut self, outcome: &str) {
        if let Some(recovery) = self.recovery.take() {
            recovery.finish(outcome);
        }
    }

    /// 扣住的帧里攒到块边界的部分，是不是已经有内容了。错误帧顺带记下来。
    fn content_arrived(&mut self) -> bool {
        while let Some(at) = self.window.find("\n\n") {
            let block: String = self.window.drain(..at + 2).collect();
            match classify(&block) {
                Block::Error => self.failed = true,
                Block::Content => return true,
                Block::Filler => {}
            }
        }
        self.window.len() > HOLD_LIMIT
    }
}

impl Stream for Splice {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if this.ending {
                return match this.held.pop_front() {
                    Some(frame) => Poll::Ready(Some(Ok(frame))),
                    None => Poll::Ready(this.broken.take().map(Err)),
                };
            }
            if this.passing {
                return Pin::new(&mut *this.inner).poll_next(cx);
            }
            if let Some(opening) = this.opening.as_mut() {
                // 只有「交出了一条流」才算补救开起来了
                let stream = match opening.as_mut().poll(cx) {
                    Poll::Pending => {
                        // 补救还没开起来（上游首字慢）：照常发 keepalive，下游不会先把连接掐了
                        let timer = this.timer.get_or_insert_with(|| (this.lever.keepalive)());
                        return match timer.as_mut().poll(cx) {
                            Poll::Ready(()) => {
                                this.timer = None;
                                Poll::Ready(Some(Ok(Bytes::from_static(KEEPALIVE.as_bytes()))))
                            }
                            Poll::Pending => Poll::Pending,
                        };
                    }
                    Poll::Ready(Ok(ForwardOutcome::Stream { stream, .. })) => Some(stream),
                    Poll::Ready(_) => None,
                };
                this.opening = None;
                this.timer = None;
                let Some(stream) = stream else {
                    this.finish("failed");
                    this.ending = true;
                    continue;
                };
                this.inner = stream;
                if let Some(recovery) = this.recovery.as_mut() {
                    recovery.opened();
                }
                // 第一次那些失败帧一直扣着没放出去，这里直接丢掉
                this.held.clear();
                this.window.clear();
                this.scan = Scan::default();
                this.failed = false;
                this.broken = None;
                continue;
            }
            let mut ended = false;
            match Pin::new(&mut *this.inner).poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(frame))) => {
                    if this.held.is_empty() && !has_data(&mut this.scan, &frame) {
                        // 纯注释：照常放行，扣帧不影响 keepalive
                        return Poll::Ready(Some(Ok(frame)));
                    }
                    this.window.push_str(&String::from_utf8_lossy(&frame));
                    this.held.push_back(frame);
                    if this.content_arrived() {
                        if this.retried { this.finish("success"); }
                        this.passing = true;
                        this.stash = None;
                        return Poll::Ready(this.held.pop_front().map(Ok));
                    }
                }
                Poll::Ready(Some(Err(error))) => {
                    this.failed = true;
                    this.broken = Some(error);
                    ended = true;
                }
                Poll::Ready(None) => ended = true,
            }
            if !ended { continue; }
            if !this.failed {
                // 没看到错误：流是正常结束的（只是没内容），扣住的原样放出去
                if this.retried { this.finish("failed"); }
                this.ending = true;
                continue;
            }
            if this.retried {
                this.finish("failed");
                this.ending = true;
                continue;
            }
            let skip = this.stash.as_ref().and_then(|stash| common_skip(&stash.telemetry, &EARLY_HEAD_PROVIDERS));
            let lever = this.lever.clone();
            let recovery = this.stash.as_ref().and_then(|stash| Recovery::admit(&stash.telemetry, skip, || lever));
            let Some(recovery) = recovery else {
                this.ending = true;
                continue;
            };
            // 原请求的信息到这儿用完了，那份请求体副本随手丢掉
            let stash = this.stash.take().expect("第一次失败时原请求信息一定还在");
            let request = recovery.request(&stash.original());
            drop(stash);
            this.opening = Some((this.branch.take().expect("每条流只补一次"))(request));
            this.recovery = Some(recovery);
            this.retried = true;
            // 扣住的失败帧先留着：补救万一打不开，它们还要原样交给客户端
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderMap;
    use serde_json::json;

    /// 一条已经按 `attempts` 个账号试过的请求；`provider` 是最后承载的那一家。
    fn request(provider: &str, attempts: i64) -> ForwardRequest {
        let telemetry = Arc::new(RequestTelemetry::new());
        for _ in 0..attempts {
            telemetry.note_attempt(Some("acct-1"), "acct-1", provider);
            telemetry.note_attempt_started(provider, "acct-1");
        }
        ForwardRequest {
            body: json!({"model": "m", "stream": true}),
            stream: true,
            dedupe_key: "dedupe-1".into(),
            client_headers: HeaderMap::new(),
            telemetry,
            allowed_providers: None,
            pinned_account: None,
            ignore_model_gate: false,
            proxy_override: None,
        }
    }

    fn lever(enabled: bool, slots: usize) -> Lever {
        // 假计时器：一问就到点。只有「等补救开起来」的路径会用到它。
        Lever { enabled, slots: Arc::new(Semaphore::new(slots)), keepalive: || Box::pin(std::future::ready(())) }
    }

    /// 从一条请求取出「再来一次」需要的信息。
    fn original(request: &ForwardRequest) -> Original<'_> {
        Original {
            body: &request.body,
            stream: request.stream,
            client_headers: &request.client_headers,
            telemetry: &request.telemetry,
            allowed_providers: &request.allowed_providers,
            pinned: request.pinned_account.is_some(),
            proxy_override: request.proxy_override.clone(),
        }
    }

    fn truncated_tools() -> GatewayError {
        GatewayError::with_status(502, "Trae 工具参数在完成前被截断，未提交不完整调用")
    }

    fn completion() -> Result<ForwardOutcome, GatewayError> {
        Ok(ForwardOutcome::Completion { body: json!({"choices": [{"message": {"role": "assistant", "content": "ok"}}]}) })
    }

    fn failure(outcome: Result<ForwardOutcome, GatewayError>) -> GatewayError {
        match outcome {
            Ok(_) => panic!("应当返回错误"),
            Err(error) => error,
        }
    }

    /// 走一遍 `retry_with`，记下补救函数收到的请求长什么样。
    async fn run(
        original: Original<'_>,
        lever: impl FnOnce() -> Lever,
        error: GatewayError,
        recovery: Result<ForwardOutcome, GatewayError>,
    ) -> (Result<ForwardOutcome, GatewayError>, Vec<(String, Option<String>, bool)>) {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let record = seen.clone();
        let outcome = retry_with(original, lever, error, |request| {
            record.lock().unwrap().push((request.dedupe_key.clone(), request.pinned_account.clone(), request.telemetry.is_recovery()));
            request.telemetry.note_attempt(Some("acct-2"), "acct-2", "trae");
            async move { recovery }
        })
        .await;
        let seen = seen.lock().unwrap().clone();
        (outcome, seen)
    }

    #[tokio::test]
    async fn a_first_attempt_failure_is_retried_once_through_a_recovery_branch() {
        let request = request("trae", 1);
        let telemetry = request.telemetry.clone();
        let (outcome, seen) = run(original(&request), || lever(true, 1), truncated_tools(), completion()).await;
        let body = match outcome {
            Ok(ForwardOutcome::Completion { body }) => body,
            Ok(_) => panic!("补救成功后应当返回补救的结果"),
            Err(error) => panic!("补救成功后不该返回错误：{}", error.message),
        };
        assert_eq!(body["choices"][0]["message"]["content"], json!("ok"));
        assert_eq!(
            seen,
            // 空去重键（不排在它自己的在途请求后面）、不钉账号、是一份补救分支的遥测
            vec![(String::new(), None, true)],
            "补救分支必须是一次全新的转发"
        );
        let snapshot = telemetry.snapshot();
        assert_eq!(snapshot.attempts, 2, "两个账号的尝试都要并回原请求");
        assert_eq!(snapshot.account_id, "acct-2", "最终承载的是补救的那个账号");
    }

    #[tokio::test]
    async fn a_failed_recovery_returns_the_original_error() {
        let request = request("codearts", 1);
        let telemetry = request.telemetry.clone();
        let (outcome, seen) = run(
            original(&request),
            || lever(true, 1),
            GatewayError::with_status(403, "上游返回（InferHub.ModelArts.81011.403）：抱歉"),
            Err(GatewayError::with_status(502, "第二次也失败了")),
        )
        .await;
        let error = failure(outcome);
        assert_eq!(error.status_code, 403, "返回的是原来那个错误的状态码");
        assert_eq!(error.message, "上游返回（InferHub.ModelArts.81011.403）：抱歉");
        assert_eq!(seen.len(), 1, "只补一次");
        assert_eq!(telemetry.snapshot().attempts, 2, "补救那次的尝试也要并回去");
    }

    #[tokio::test]
    async fn a_failed_retry_does_not_start_a_second_one() {
        let request = request("trae", 1);
        let (outcome, seen) = run(original(&request), || lever(true, 4), truncated_tools(), Err(truncated_tools())).await;
        assert!(outcome.is_err());
        assert_eq!(seen.len(), 1, "补救分支自己失败后不能再补");
    }

    #[tokio::test]
    async fn request_faults_are_not_retried() {
        for (status, code, message) in [
            (400, "trae_route_capability", "当前模型不支持图片输入"),
            (401, "codearts_credential_rejected", "凭证被拒"),
            (404, "model_not_found", "模型不存在"),
            (413, "plugin_request_too_large", "请求体过大"),
            (422, "invalid_request_error", "请求参数无效"),
            (503, "account_busy", "路由内账号均忙"),
            (503, "plugin_busy", "插件忙"),
        ] {
            let request = request("trae", 1);
            let error = GatewayError::with_status(status, message).with_code(code);
            let (outcome, seen) = run(original(&request), || lever(true, 4), error, completion()).await;
            assert!(outcome.is_err(), "{code} 换个账号也不会变好，不该补救");
            assert!(seen.is_empty(), "{code} 不该开启补救分支");
        }
    }

    #[tokio::test]
    async fn a_request_the_normal_loop_already_retried_is_not_retried_again() {
        let request = request("codearts", 2);
        let (outcome, seen) = run(original(&request), || lever(true, 4), truncated_tools(), completion()).await;
        assert!(outcome.is_err());
        assert!(seen.is_empty(), "正常链路已经换过账号了，不再加一次");
    }

    #[tokio::test]
    async fn other_providers_keep_their_current_behaviour() {
        for provider in ["qwenwork", "zcode", ""] {
            let request = request(provider, 1);
            let (outcome, seen) = run(original(&request), || lever(true, 4), truncated_tools(), completion()).await;
            assert!(outcome.is_err());
            assert!(seen.is_empty(), "{provider} 不在换号名单里");
        }
    }

    #[tokio::test]
    async fn model_tests_pinned_to_one_account_are_not_retried() {
        let mut request = request("trae", 1);
        request.pinned_account = Some("acct-1".into());
        let (outcome, seen) = run(original(&request), || lever(true, 4), truncated_tools(), completion()).await;
        assert!(outcome.is_err());
        assert!(seen.is_empty(), "模型测试问的是「这个账号行不行」，换号就答非所问");
    }

    #[tokio::test]
    async fn a_recovery_branch_never_recovers_again() {
        let mut request = request("trae", 1);
        request.telemetry = request.telemetry.recovery_branch();
        request.telemetry.note_attempt(Some("acct-2"), "acct-2", "trae");
        let (outcome, seen) = run(original(&request), || lever(true, 4), truncated_tools(), completion()).await;
        assert!(outcome.is_err());
        assert!(seen.is_empty(), "补救分支里再失败就是最终失败");
    }

    #[tokio::test]
    async fn the_switch_turns_it_off() {
        let request = request("codearts", 1);
        let (outcome, seen) = run(original(&request), || lever(false, 4), truncated_tools(), completion()).await;
        assert!(outcome.is_err());
        assert!(seen.is_empty(), "开关关着就不补");
    }

    #[tokio::test]
    async fn it_skips_instead_of_queueing_when_every_slot_is_taken() {
        let request = request("trae", 1);
        let (outcome, seen) = run(original(&request), || lever(true, 0), truncated_tools(), completion()).await;
        assert!(outcome.is_err());
        assert!(seen.is_empty(), "补救并发已满就直接返回错误，不排队");
    }

    fn trace(telemetry: &RequestTelemetry) -> Option<serde_json::Value> {
        telemetry.snapshot().route.and_then(|route| route.get("preContentRetry").cloned())
    }

    #[tokio::test]
    async fn a_retry_is_recorded_under_its_own_key() {
        let request = request("trae", 1);
        let telemetry = request.telemetry.clone();
        let (outcome, _) = run(original(&request), || lever(true, 1), truncated_tools(), completion()).await;
        assert!(outcome.is_ok());
        assert_eq!(
            trace(&telemetry),
            Some(json!({"recoveryAttempts": 1, "outcome": "success", "recoveryTokens": 0, "recoveryCredit": null}))
        );
        assert_eq!(
            telemetry.snapshot().route.unwrap().get("resultGuard"),
            None,
            "不要混进结果保障的统计"
        );
    }

    #[tokio::test]
    async fn a_failed_retry_is_recorded_as_failed() {
        let request = request("trae", 1);
        let telemetry = request.telemetry.clone();
        let (outcome, _) = run(original(&request), || lever(true, 1), truncated_tools(), Err(truncated_tools())).await;
        assert!(outcome.is_err());
        assert_eq!(
            trace(&telemetry),
            Some(json!({"recoveryAttempts": 1, "outcome": "failed", "recoveryTokens": 0, "recoveryCredit": null}))
        );
    }

    #[tokio::test]
    async fn tokens_used_by_the_retry_are_added_to_the_request() {
        let request = request("trae", 1);
        let telemetry = request.telemetry.clone();
        telemetry.report_usage(&json!({"prompt_tokens": 11, "completion_tokens": 3, "total_tokens": 14}));
        let outcome = retry_with(original(&request), || lever(true, 1), truncated_tools(), |request| {
            request.telemetry.report_usage(&json!({"prompt_tokens": 20, "completion_tokens": 5, "total_tokens": 25}));
            async { completion() }
        })
        .await;
        assert!(outcome.is_ok());
        let snapshot = telemetry.snapshot();
        assert_eq!(snapshot.total_tokens, 39, "两次尝试的用量都算在这条请求上");
        assert_eq!(snapshot.prompt_tokens, 31);
        assert_eq!(trace(&telemetry).unwrap()["recoveryTokens"], 25, "补救自己用了多少要单独可见");
    }

    /// 出口还有一层用量归一，它把最终交付的那份用量**覆盖式**上报给主请求。并账之后走出它，
    /// 两次尝试的用量都还得在——记录里记的是这条请求真实用掉的量。
    #[tokio::test]
    async fn tokens_of_both_attempts_survive_the_usage_report_at_the_exit() {
        use super::super::usage_normalize::normalize_outcome;
        let first = json!({"prompt_tokens": 11, "completion_tokens": 3, "total_tokens": 14});
        let second = json!({"prompt_tokens": 20, "completion_tokens": 5, "total_tokens": 25});
        let request = request("trae", 1);
        let main = request.telemetry.clone();
        main.report_usage(&first);
        let outcome = retry_with(original(&request), || lever(true, 1), truncated_tools(), |request| {
            request.telemetry.report_usage(&second);
            async { Ok(ForwardOutcome::Completion { body: json!({"choices": [], "usage": second}) }) }
        })
        .await;
        drop(normalize_outcome(outcome.unwrap(), main.clone()));
        let snapshot = main.snapshot();
        assert_eq!((snapshot.prompt_tokens, snapshot.total_tokens), (31, 39), "出口的上报在底数上累加，不把失败那一次抹掉");
    }

    #[tokio::test]
    async fn skips_caused_by_the_switch_or_a_full_gate_are_recorded() {
        let switched_off = request("trae", 1);
        let telemetry = switched_off.telemetry.clone();
        let (outcome, _) = run(original(&switched_off), || lever(false, 4), truncated_tools(), completion()).await;
        assert!(outcome.is_err());
        assert_eq!(
            trace(&telemetry),
            Some(json!({"recoveryAttempts": 0, "outcome": "skipped", "reason": "disabled"}))
        );

        let crowded = request("codearts", 1);
        let telemetry = crowded.telemetry.clone();
        let (outcome, _) = run(original(&crowded), || lever(true, 0), truncated_tools(), completion()).await;
        assert!(outcome.is_err());
        assert_eq!(
            trace(&telemetry),
            Some(json!({"recoveryAttempts": 0, "outcome": "skipped", "reason": "capacity"}))
        );
    }

    #[tokio::test]
    async fn requests_that_were_never_eligible_leave_no_trace() {
        for (provider, error) in [
            ("qwenwork", truncated_tools()),
            ("trae", GatewayError::with_status(400, "当前模型不支持图片输入")),
        ] {
            let request = request(provider, 1);
            let telemetry = request.telemetry.clone();
            let (outcome, _) = run(original(&request), || lever(false, 0), error, completion()).await;
            assert!(outcome.is_err());
            assert_eq!(trace(&telemetry), None, "{provider}：本来就不该补的请求不留痕");
        }
    }

    #[tokio::test]
    async fn a_client_that_leaves_during_the_retry_ends_as_cancelled() {
        let request = request("trae", 1);
        let telemetry = request.telemetry.clone();
        let token = Arc::new(super::super::cancellation::CancelToken::new());
        telemetry.set_cancel_token(token.clone());
        let outcome = retry_with(original(&request), || lever(true, 1), truncated_tools(), |_request| {
            token.cancel();
            async { completion() }
        })
        .await;
        assert_eq!(failure(outcome).message, super::super::cancellation::MANUAL_TERMINATED);
    }

    #[tokio::test]
    async fn a_request_cancelled_before_the_failure_is_not_retried() {
        let request = request("trae", 1);
        let telemetry = request.telemetry.clone();
        telemetry.set_cancel_token(Arc::new(super::super::cancellation::CancelToken::new()));
        telemetry.cancel_token().unwrap().cancel();
        let (outcome, seen) = run(original(&request), || lever(true, 4), truncated_tools(), completion()).await;
        assert!(outcome.is_err());
        assert!(seen.is_empty(), "客户端已经走了，不再补");
    }

    #[tokio::test]
    async fn the_switch_is_not_consulted_for_requests_that_were_never_eligible() {
        let request = request("qwenwork", 1);
        let (outcome, seen) = run(original(&request), || panic!("本来就不该补的请求，不该来读开关"), truncated_tools(), completion()).await;
        assert!(outcome.is_err());
        assert!(seen.is_empty());
    }
}

#[cfg(test)]
mod splice_tests {
    use super::super::Downstream;
    use super::*;
    use bytes::Bytes;
    use futures::StreamExt;
    use serde_json::json;
    use std::sync::Mutex;

    type Item = Result<Bytes, std::io::Error>;

    const KEEPALIVE: &str = ": keepalive\n\n";
    /// Trae 插件自己写的错误帧，后面跟着仅用量的帧和收尾
    const ERROR: &str = "data: {\"error\":{\"message\":\"Trae 工具参数在完成前被截断，未提交不完整调用\",\"code\":null,\"upstream_code\":null}}\n\n";
    const USAGE: &str = "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":0,\"total_tokens\":5}}\n\n";
    const DONE: &str = "data: [DONE]\n\n";
    const HELLO: &str = "data: {\"id\":\"chatcmpl-2\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":null}]}\n\n";
    /// 宿主在插件流出错时自己合成的那一帧（`core/upstream/mod.rs` 的 ForwardStream）
    const BREAK: &str = "data: {\"error\":{\"message\":\"上游流式传输中断: Trae 工具参数在完成前被截断，未提交不完整调用\",\"type\":\"proxy_error\"}}\n\n";
    /// 合并器把一条注释和一个错误帧合进同一个分片
    const COMBINED: &str = ": keepalive\n\ndata: {\"error\":{\"message\":\"x\"}}\n\n";

    fn frames(parts: &'static [&'static str]) -> Downstream {
        Box::new(futures::stream::iter(parts.iter().map(|part| Ok(Bytes::from_static(part.as_bytes())))))
    }

    /// 先给几帧，然后以一个错误项收尾。
    fn broken(parts: &'static [&'static str]) -> Downstream {
        let mut items: Vec<Item> = parts.iter().map(|part| Ok(Bytes::from_static(part.as_bytes()))).collect();
        items.push(Err(std::io::Error::other("插件流在收尾信号之前中断")));
        Box::new(futures::stream::iter(items))
    }

    fn stash(provider: &str, attempts: i64) -> Stash {
        let telemetry = Arc::new(RequestTelemetry::new());
        for _ in 0..attempts {
            telemetry.note_attempt(Some("acct-1"), "acct-1", provider);
            telemetry.note_attempt_started(provider, "acct-1");
        }
        Stash {
            body: json!({"model": "m"}),
            stream: true,
            client_headers: axum::http::HeaderMap::new(),
            telemetry,
            allowed_providers: None,
            proxy_override: None,
        }
    }

    fn trace(telemetry: &RequestTelemetry) -> Option<serde_json::Value> {
        telemetry.snapshot().route.and_then(|route| route.get("preContentRetry").cloned())
    }

    type Seen = Arc<Mutex<Vec<(String, bool)>>>;
    type Opened = Pin<Box<dyn Future<Output = Result<ForwardOutcome, GatewayError>> + Send>>;

    fn lever(enabled: bool, slots: usize) -> Lever {
        // 假计时器：一问就到点。只有「等补救开起来」的路径会用到它。
        Lever { enabled, slots: Arc::new(Semaphore::new(slots)), keepalive: || Box::pin(std::future::ready(())) }
    }

    /// 包一层；补救分支返回 `recovery`，并记下自己收到的请求。
    fn spliced(first: Downstream, stash: Stash, lever: Lever, recovery: Downstream) -> (Downstream, Seen) {
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let record = seen.clone();
        let branch: Branch = Box::new(move |request| -> Opened {
            record.lock().unwrap().push((request.dedupe_key.clone(), request.telemetry.is_recovery()));
            Box::pin(async move { Ok(ForwardOutcome::Stream { status: 200, stream: recovery }) })
        });
        (splice(first, stash, lever, branch), seen)
    }

    /// 补救分支根本打不开（选路就失败了）。
    fn unopenable(first: Downstream, stash: Stash, lever: Lever) -> Downstream {
        let branch: Branch = Box::new(|_| -> Opened { Box::pin(async { Err(GatewayError::with_status(503, "没有可用账号")) }) });
        splice(first, stash, lever, branch)
    }

    async fn drive(stream: Downstream) -> Vec<Item> {
        let mut stream = stream;
        let mut out = Vec::new();
        while let Some(item) = stream.next().await {
            out.push(item);
        }
        out
    }

    fn text(items: &[Item]) -> String {
        items.iter().map(|item| String::from_utf8_lossy(item.as_ref().unwrap()).into_owned()).collect()
    }

    #[tokio::test]
    async fn a_normal_stream_is_passed_through_byte_for_byte() {
        for parts in [&[HELLO, DONE][..], &[KEEPALIVE, HELLO, DONE][..], &[KEEPALIVE, KEEPALIVE, HELLO, DONE][..]] {
            let (stream, seen) = spliced(frames(parts), stash("trae", 1), lever(true, 1), frames(&[DONE]));
            let out = drive(stream).await;
            assert_eq!(text(&out), parts.concat());
            assert!(seen.lock().unwrap().is_empty(), "正常流不该开补救分支");
            assert_eq!(out.len(), parts.len(), "一帧进一帧出，不拆不合");
        }
    }

    #[tokio::test]
    async fn a_prelude_only_failure_is_spliced_into_a_recovery() {
        let stash = stash("trae", 1);
        let telemetry = stash.telemetry.clone();
        let (stream, seen) = spliced(frames(&[KEEPALIVE, ERROR, USAGE, DONE]), stash, lever(true, 1), frames(&[HELLO, DONE]));
        let out = drive(stream).await;
        assert_eq!(text(&out), format!("{KEEPALIVE}{HELLO}{DONE}"), "客户端只看到注释和补救的回答，看不到错误帧");
        assert_eq!(seen.lock().unwrap().len(), 1, "只补一次");
        assert_eq!(trace(&telemetry).unwrap()["outcome"], "success");
    }

    #[tokio::test]
    async fn a_break_synthesised_by_the_host_is_spliced_too() {
        let stash = stash("trae", 1);
        let (stream, seen) = spliced(frames(&[KEEPALIVE, BREAK, DONE]), stash, lever(true, 1), frames(&[HELLO, DONE]));
        let out = drive(stream).await;
        assert_eq!(text(&out), format!("{KEEPALIVE}{HELLO}{DONE}"));
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn an_error_item_before_content_is_spliced() {
        let stash = stash("trae", 1);
        let (stream, seen) = spliced(broken(&[KEEPALIVE]), stash, lever(true, 1), frames(&[HELLO, DONE]));
        let out = drive(stream).await;
        assert!(out.iter().all(Item::is_ok), "补救成功后不该再有错误项");
        assert_eq!(text(&out), format!("{KEEPALIVE}{HELLO}{DONE}"));
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_failure_after_content_is_left_alone() {
        for parts in [&[HELLO, ERROR, DONE][..], &[HELLO, DONE][..], &[KEEPALIVE, HELLO, ERROR, USAGE, DONE][..]] {
            let (stream, seen) = spliced(frames(parts), stash("trae", 1), lever(true, 1), frames(&[DONE]));
            let out = drive(stream).await;
            assert_eq!(text(&out), parts.concat(), "已经出过字，错误帧照原样交给客户端");
            assert!(seen.lock().unwrap().is_empty(), "已出字的失败不补：内容收不回来");
        }
    }

    #[tokio::test]
    async fn a_failed_recovery_delivers_its_own_failure_once() {
        let stash = stash("trae", 1);
        let telemetry = stash.telemetry.clone();
        let (stream, seen) = spliced(frames(&[KEEPALIVE, ERROR, DONE]), stash, lever(true, 4), frames(&[ERROR, DONE]));
        let out = drive(stream).await;
        assert_eq!(text(&out), format!("{KEEPALIVE}{ERROR}{DONE}"), "补救也失败了：只交付补救那一次的失败");
        assert_eq!(seen.lock().unwrap().len(), 1, "补救分支自己失败后不再补");
        assert_eq!(trace(&telemetry).unwrap()["outcome"], "failed");
    }

    #[tokio::test]
    async fn a_recovery_that_cannot_even_open_releases_the_first_failure() {
        let stash = stash("trae", 1);
        let telemetry = stash.telemetry.clone();
        let out = drive(unopenable(frames(&[KEEPALIVE, ERROR, DONE]), stash, lever(true, 4))).await;
        assert_eq!(text(&out), format!("{KEEPALIVE}{ERROR}{DONE}"), "补救没开起来，原来的失败一帧不少地交给客户端");
        assert_eq!(trace(&telemetry).unwrap()["outcome"], "failed");
    }

    #[tokio::test]
    async fn a_frame_split_across_items_is_still_recognised() {
        let parts: &'static [&'static str] = &[KEEPALIVE, "data: {\"error\":{\"mess", "age\":\"x\"}}\n\n", DONE];
        let (stream, seen) = spliced(frames(parts), stash("trae", 1), lever(true, 1), frames(&[HELLO, DONE]));
        let out = drive(stream).await;
        assert_eq!(text(&out), format!("{KEEPALIVE}{HELLO}{DONE}"));
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_comment_and_an_error_in_one_item_are_held_together() {
        let (stream, seen) = spliced(frames(&[COMBINED, DONE]), stash("trae", 1), lever(true, 1), frames(&[HELLO, DONE]));
        let out = drive(stream).await;
        // 注释和错误帧在同一个分片里，只能整片扣住；补救成功后一起丢掉
        assert_eq!(text(&out), format!("{HELLO}{DONE}"));
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_clean_end_without_content_is_not_retried() {
        for parts in [&[DONE][..], &[KEEPALIVE, DONE][..], &[USAGE, DONE][..]] {
            let (stream, seen) = spliced(frames(parts), stash("trae", 1), lever(true, 4), frames(&[DONE]));
            let out = drive(stream).await;
            assert_eq!(text(&out), parts.concat(), "流是正常结束的（只是没内容），照原样交付");
            assert!(seen.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn the_switch_off_leaves_the_stream_untouched() {
        let stash = stash("trae", 1);
        let telemetry = stash.telemetry.clone();
        let (stream, seen) = spliced(frames(&[KEEPALIVE, ERROR, DONE]), stash, lever(false, 4), frames(&[DONE]));
        let out = drive(stream).await;
        assert_eq!(text(&out), format!("{KEEPALIVE}{ERROR}{DONE}"));
        assert!(seen.lock().unwrap().is_empty());
        // 开关关着就不包这层流：不给每个请求留请求体副本，失败自然也不留痕
        assert_eq!(trace(&telemetry), None);
    }

    #[tokio::test]
    async fn only_first_attempts_of_an_early_head_provider_are_spliced() {
        for (provider, attempts) in [("trae", 2), ("codearts", 1), ("qwenwork", 1)] {
            let (stream, seen) = spliced(frames(&[KEEPALIVE, ERROR, DONE]), stash(provider, attempts), lever(true, 4), frames(&[DONE]));
            let out = drive(stream).await;
            assert_eq!(text(&out), format!("{KEEPALIVE}{ERROR}{DONE}"), "{provider}：第 {attempts} 次尝试的流不补");
            assert!(seen.lock().unwrap().is_empty());
        }
    }

    /// 补救分支迟迟开不起来（上游首字慢）：等待期间也要有 keepalive，下游才不会先超时。
    /// 第一次尝试自己每 5 秒发一条，补救开了之后它也会接着发——只有中间这段等待没人管。
    #[tokio::test]
    async fn the_client_keeps_getting_keepalives_while_a_recovery_is_being_opened() {
        let (release, gate) = tokio::sync::oneshot::channel::<()>();
        let branch: Branch = Box::new(move |_request| -> Opened {
            Box::pin(async move {
                let _ = gate.await;
                Ok(ForwardOutcome::Stream { status: 200, stream: frames(&[HELLO, DONE]) })
            })
        });
        let mut stream = splice(frames(&[KEEPALIVE, ERROR, DONE]), stash("trae", 1), lever(true, 1), branch);
        // 补救分支一直没开：第一条是第一次尝试自己的 keepalive，之后每问一次都该再给一条
        let mut waiting = Vec::new();
        let first_three = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            for _ in 0..3 {
                waiting.push(stream.next().await.unwrap().unwrap());
            }
        })
        .await;
        assert!(first_three.is_ok(), "补救没开起来之前也应该一直有 keepalive，而不是让下游干等");
        assert_eq!(waiting.iter().map(|frame| String::from_utf8_lossy(frame).into_owned()).collect::<String>(), KEEPALIVE.repeat(3));
        let _ = release.send(());
        let mut rest = Vec::new();
        while let Some(item) = stream.next().await {
            rest.push(item);
        }
        assert_eq!(text(&rest), format!("{HELLO}{DONE}"), "补救开起来之后接上它的回答");
    }

    /// 形态二同理：第一次失败已经报过用量，接上补救的流再走出入口的用量归一，两次的和还在。
    #[tokio::test]
    async fn tokens_of_both_attempts_survive_the_usage_report_at_the_exit_of_a_spliced_stream() {
        use super::super::usage_normalize::normalize_outcome;
        const SECOND_USAGE: &str = "data: {\"id\":\"chatcmpl-3\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":5,\"total_tokens\":25}}\n\n";
        let stash = stash("trae", 1);
        let main = stash.telemetry.clone();
        main.report_usage(&json!({"prompt_tokens": 11, "completion_tokens": 3, "total_tokens": 14}));
        let (stream, _) = spliced(frames(&[KEEPALIVE, ERROR, USAGE, DONE]), stash, lever(true, 1), frames(&[HELLO, SECOND_USAGE, DONE]));
        let wrapped = normalize_outcome(ForwardOutcome::Stream { status: 200, stream }, main.clone());
        let ForwardOutcome::Stream { stream, .. } = wrapped else { panic!("包一层之后仍然是流") };
        let out = text(&drive(stream).await);
        assert!(out.contains("\"total_tokens\":25"), "交给客户端的仍是补救那条流的用量，不去改它的账单");
        assert_eq!(main.snapshot().total_tokens, 39);
    }

    /// 补救没成：扣住的第一次的帧原样交回，出口据它们上报的还是第一次的用量——不能翻倍。
    #[tokio::test]
    async fn a_failed_recovery_does_not_double_the_first_attempt_at_the_usage_report() {
        use super::super::usage_normalize::normalize_outcome;
        let stash = stash("trae", 1);
        let main = stash.telemetry.clone();
        main.report_usage(&json!({"prompt_tokens": 5, "completion_tokens": 0, "total_tokens": 5}));
        let stream = unopenable(frames(&[KEEPALIVE, ERROR, USAGE, DONE]), stash, lever(true, 1));
        let wrapped = normalize_outcome(ForwardOutcome::Stream { status: 200, stream }, main.clone());
        let ForwardOutcome::Stream { stream, .. } = wrapped else { panic!("包一层之后仍然是流") };
        let out = drive(stream).await;
        assert_eq!(text(&out), format!("{KEEPALIVE}{ERROR}{USAGE}{DONE}"));
        assert_eq!(main.snapshot().total_tokens, 5);
    }
}
