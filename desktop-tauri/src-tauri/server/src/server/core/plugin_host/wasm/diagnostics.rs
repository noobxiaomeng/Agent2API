use std::sync::{Arc, Mutex};

use agent2api_provider_protocol as proto;
use serde_json::{json, Value};

use super::{context::Context, fuel::Budget, limits::Limits};

const MAX_DETAIL_CHARS: usize = 500;

pub(super) struct Invocation {
    provider: String,
    method: String,
    module: String,
    usage_query: bool,
    started: std::time::Instant,
    state: Mutex<State>,
}

struct State {
    phase: &'static str,
    account: String,
    account_name: Option<String>,
    request: Option<String>,
    snapshot: Value,
    reason: Option<&'static str>,
}

struct Summary {
    level: &'static str,
    message: &'static str,
    outcome: &'static str,
    reason: Option<&'static str>,
    detail: Option<String>,
}

fn clean_detail(raw: &str, title: &str) -> Option<String> {
    let redacted = crate::server::core::plugin_host::redact_diagnostic(raw);
    let compact = redacted.split_whitespace().collect::<Vec<_>>().join(" ");
    let trimmed = compact.trim();
    if trimmed.is_empty() || trimmed == title {
        return None;
    }
    Some(trimmed.chars().take(MAX_DETAIL_CHARS).collect())
}

fn is_runtime_fault(reason: Option<&str>) -> bool {
    matches!(
        reason,
        Some(
            "fuel_window"
                | "fuel_total"
                | "stack"
                | "memory"
                | "input"
                | "table"
                | "host_memory"
                | "trap"
                | "protocol"
                | "resource"
                | "capacity"
        )
    )
}

fn summarize(usage_query: bool, captured_reason: Option<&'static str>, result: &Result<Value, proto::WireError>) -> Summary {
    let error = result.as_ref().err();
    let outcome = if error.is_some() {
        "interrupted"
    } else if result.as_ref().is_ok_and(|value| value.get("error").is_some()) {
        "provider_error"
    } else {
        "returned"
    };
    let stop_reason = error.and_then(|error| match error.code.as_deref() {
        Some("timeout") => Some("timeout"),
        Some(proto::WireError::ABORTED) => Some("cancelled"),
        Some("plugin_unavailable") => Some("unavailable"),
        Some("account_proxy_unavailable") => Some("proxy_unavailable"),
        _ => None,
    });
    let reason = stop_reason.or(captured_reason).or_else(|| {
        error.map(|error| match error.code.as_deref() {
            Some("plugin_busy") => "capacity",
            Some("plugin_resource_limit") => "resource",
            Some("plugin_request_too_large") => "input",
            Some("plugin_trap") => "trap",
            Some("plugin_protocol_error") => "protocol",
            Some("forbidden") => "forbidden",
            Some("bad_params") => "bad_params",
            Some("not_found") => "not_found",
            _ => "host_error",
        })
    });
    let message = match reason {
        Some("fuel_window") => "Wasm 插件计算额度耗尽（处理窗口）",
        Some("fuel_total") => "Wasm 插件计算额度耗尽（单次总额）",
        Some("stack") => "Wasm 插件执行栈溢出",
        Some("memory") => "Wasm 插件内存超限",
        Some("input") => "Wasm 插件请求超过输入上限",
        Some("table") => "Wasm 插件表容量超限",
        Some("host_memory") => "Wasm 插件共享内存预算超限",
        Some("capacity") => "Wasm 插件并发繁忙",
        Some("resource") => "Wasm 插件资源超限",
        Some("trap") => "Wasm 插件执行异常中断",
        Some("protocol") => "Wasm 插件协议响应异常",
        Some("proxy_unavailable") => "Wasm 插件账号代理不可用",
        Some("forbidden") => "Wasm 插件调用被拒绝",
        Some("bad_params") => "Wasm 插件调用参数无效",
        Some("not_found") => "Wasm 插件目标资源不存在",
        Some("timeout") => "Wasm 插件调用超时",
        Some("cancelled") => "Wasm 插件调用已取消",
        Some("unavailable") => "Wasm 插件调用已关闭",
        Some(_) => "Wasm 插件执行未完成",
        None => "Wasm 插件沙盒资源统计",
    };
    // 余额查询的结果由编排层统一记录；非沙盒/运行时硬故障（如超时、取消、账号代理不可用、准备阶段业务拦截）
    // 统一归入调试详情，不再与上层「余额查询失败」重复往重要事件刷警告。
    let level = if usage_query && error.is_some() && !is_runtime_fault(reason) {
        "debug"
    } else if matches!(reason, Some("cancelled" | "unavailable")) {
        "info"
    } else if error.is_some() {
        "warn"
    } else {
        "debug"
    };
    let detail = error.and_then(|error| clean_detail(&error.message, message));
    Summary { level, message, outcome, reason, detail }
}

impl Invocation {
    pub(super) fn new(
        provider: &str,
        method: &str,
        module: &str,
        usage_query: bool,
        account: &str,
        account_name: Option<String>,
    ) -> Arc<Self> {
        Arc::new(Self {
            provider: provider.to_string(),
            method: method.to_string(),
            module: module.to_string(),
            usage_query,
            started: std::time::Instant::now(),
            state: Mutex::new(State {
                phase: "queued",
                account: account.to_string(),
                account_name: account_name.filter(|name| !name.trim().is_empty()),
                request: None,
                snapshot: Value::Null,
                reason: None,
            }),
        })
    }

    pub(super) fn phase(&self, phase: &'static str) {
        self.state.lock().unwrap_or_else(|error| error.into_inner()).phase = phase;
    }

    pub(super) fn set_account(&self, account: &str, account_name: Option<String>) {
        if account.is_empty() && account_name.as_deref().is_none_or(|name| name.trim().is_empty()) {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if !account.is_empty() {
            state.account = account.to_string();
        }
        if let Some(name) = account_name.filter(|name| !name.trim().is_empty()) {
            state.account_name = Some(name);
        }
    }

    pub(super) fn capture(&self, budget: &Budget, remaining: Option<u64>, context: &Context,
        limits: &Limits, input_bytes: usize, reason: Option<&'static str>) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if !context.account.is_empty() {
            state.account = context.account.clone();
            if state.account_name.is_none() {
                state.account_name = context.shared.callbacks.account_name(&context.account);
            }
        }
        state.request = context.conversation.as_ref().map(|call| call.request_id().to_string());
        let mut snapshot = budget.snapshot(remaining);
        snapshot["inputBytes"] = json!(input_bytes);
        snapshot["upstreamPayloadBytes"] = json!(context.progress.upstream_bytes());
        snapshot["outputBytes"] = json!(context.progress.output_bytes());
        if let Some(failure) = context.progress.failure_snapshot() {
            snapshot["streamRead"] = failure;
        }
        snapshot["hostCalls"] = json!(context.calls);
        snapshot["memoryBytes"] = json!(limits.linear_bytes);
        let large_payload_call = self.method == proto::methods::gateway::CONVERSATION
            || matches!(self.method.as_str(), "images.generate" | "images.edit");
        snapshot["memoryLimitBytes"] = json!(
            context.shared.options.effective_memory_mib(large_payload_call, input_bytes) * 1024 * 1024
        );
        snapshot["tableBytes"] = json!(limits.table_bytes);
        snapshot["stackLimitBytes"] = json!(super::compilation::MAX_WASM_STACK_BYTES);
        state.snapshot = snapshot;
        if let Some(reason) = reason { state.reason = Some(reason); }
    }

    pub(super) fn finish(&self, result: &Result<Value, proto::WireError>) {
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let error = result.as_ref().err();
        let summary = summarize(self.usage_query, state.reason, result);
        let mut data = serde_json::Map::new();
        data.insert("provider".into(), json!(self.provider));
        data.insert("providerLabel".into(), json!(crate::server::core::providers::label_of(&self.provider)));
        data.insert("action".into(), json!(self.method));
        data.insert("moduleDigest".into(), json!(self.module));
        data.insert("account".into(), json!(state.account));
        if let Some(name) = state.account_name.as_deref() {
            data.insert("accountName".into(), json!(name));
        }
        data.insert("requestId".into(), json!(state.request));
        data.insert("phase".into(), json!(state.phase));
        data.insert("outcome".into(), json!(summary.outcome));
        data.insert("reason".into(), json!(summary.reason));
        data.insert("code".into(), json!(error.and_then(|error| error.code.as_deref())));
        if let Some(detail) = summary.detail {
            data.insert("detail".into(), json!(detail));
        }
        data.insert("durationMs".into(), json!(self.started.elapsed().as_millis() as u64));
        data.insert("compute".into(), state.snapshot.clone());
        if let Some(snapshot) = state.snapshot.get("streamRead").cloned() {
            data.insert("streamRead".into(), snapshot);
        }
        drop(state);
        crate::server::logging::log_event(summary.level, "plugin", summary.message, Some(Value::Object(data)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn test_context_with_callbacks(callbacks: Arc<dyn crate::server::core::plugin_host::GatewayCallbacks>) -> (Context, Budget, Limits) {
        let pack: proto::PackManifest = serde_json::from_value(json!({
            "id": "diagnostic-test", "name": "diagnostic-test", "version": "0.0.0",
            "protocol": proto::PROTOCOL_VERSION,
            "providers": [{"id": "trae", "label": "test"}],
            "entry": {"wasm32-unknown-unknown": "test.wasm"}
        })).unwrap();
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("test.wasm"), []).unwrap();
        let options = super::super::manifest::read_bytes(directory.path(), &pack, br#"{"abi":1,"requires":[],"origins":[]}"#).unwrap();
        let shared = super::super::context::Shared::new(options, callbacks);
        let context = Context::new(shared, &json!({}), None, tokio::time::Instant::now());
        (context, Budget::new(true, false), Limits { store: wasmtime::StoreLimitsBuilder::new().build(), exhausted: false, reason: None,
            memory: Default::default(), baseline: 0, linear_bytes: 0, table_bytes: 0 })
    }

    fn test_context() -> (Context, Budget, Limits) {
        test_context_with_callbacks(Arc::new(crate::server::core::plugin_host::tests::TestCallbacks))
    }

    #[tokio::test]
    async fn wasm_log_context_reaches_existing_diagnostic_whitelist() {
        let (mut context, _, _) = test_context();
        let result = context.invoke("log", json!({
            "level": "info", "message": "Trae 工具流诊断", "context": {
                "diagnostic": "trae_tool_protocol", "toolCalls": 1,
                "toolChunks": 2, "incompleteTools": 1, "terminalSeen": true
            }
        })).await.expect("WASM log 必须进入既有诊断接收器，而不是 NO_METHOD");
        assert_eq!(result, Value::Null);
    }

    #[tokio::test]
    async fn wasm_log_rejects_unbounded_or_non_object_input() {
        let (mut context, _, _) = test_context();
        let result = context.invoke("log", json!({
            "level": "info", "message": "x".repeat(201), "context": {}
        })).await;
        assert!(result.is_err(), "超长诊断消息必须拒绝");
        let result = context.invoke("log", json!({
            "level": "info", "message": "diagnostic", "context": "not an object"
        })).await;
        assert!(result.is_err(), "非对象诊断上下文必须拒绝");
    }

    struct ReceiverCallbacks {
        store: crate::server::core::account_store::AccountStore,
        records: Arc<std::sync::Mutex<Vec<crate::server::logs_store::LogEntry>>>,
    }

    impl ReceiverCallbacks {
        fn new(store: crate::server::core::account_store::AccountStore, records: Arc<std::sync::Mutex<Vec<crate::server::logs_store::LogEntry>>>) -> Self {
            Self { store, records }
        }
    }

    impl crate::server::core::plugin_host::GatewayCallbacks for ReceiverCallbacks {
        fn store_get(&self, _provider: String, _account: String) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, proto::WireError>> + Send + '_>> {
            Box::pin(async { Ok(Value::Null) })
        }
        fn store_list(&self, _provider: String) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, proto::WireError>> + Send + '_>> {
            Box::pin(async { Ok(json!([])) })
        }
        fn store_update(&self, _account: String, _expect: Value, _secret: Value) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, proto::WireError>> + Send + '_>> {
            Box::pin(async { Ok(Value::Null) })
        }
        fn store_mark_limited(&self, _account: String, _model: String, _reset_at: Option<i64>) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), proto::WireError>> + Send + '_>> {
            Box::pin(async { Ok(()) })
        }
        fn ledger_get(&self, _account: String, _kind: String) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, proto::WireError>> + Send + '_>> {
            Box::pin(async { Ok(Value::Null) })
        }
        fn ledger_put(&self, _account: String, _kind: String, _value: Value) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), proto::WireError>> + Send + '_>> {
            Box::pin(async { Ok(()) })
        }
        fn settings_get(&self, _provider: String, _key: String) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, proto::WireError>> + Send + '_>> {
            Box::pin(async { Ok(Value::Null) })
        }
        fn settings_set(&self, _provider: String, _key: String, _value: Value) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), proto::WireError>> + Send + '_>> {
            Box::pin(async { Ok(()) })
        }
        fn log(&self, _level: String, _message: String) {}
        fn log_context(&self, level: String, message: String, context: Value) {
            if let Some(record) = crate::server::core::plugin_host::logs::capture_for_test(&self.store, &level, &message, context) {
                self.records.lock().unwrap().push(record);
            }
        }
        fn notify(&self, _kind: String, _payload: Value) {}
    }

    #[tokio::test]
    async fn wasm_tool_diagnostic_is_filtered_by_real_receiver() {
        let (db, _guard) = crate::server::db::test_temp::TempDb::open("wasm-tool-diagnostic");
        let store = crate::server::core::account_store::AccountStore::with_db(Some(db));
        let records = Arc::new(std::sync::Mutex::new(Vec::new()));
        let callbacks = ReceiverCallbacks::new(store, records.clone());
        let (mut context, _, _) = test_context_with_callbacks(Arc::new(callbacks));
        context.invoke("log", json!({
            "level": "info", "message": "Trae 工具流诊断", "context": {
                "diagnostic": "trae_tool_protocol", "toolCalls": 1, "toolChunks": 3,
                "toolIdSeen": true, "toolIndexSeen": true, "argumentBytes": 7,
                "incompleteTools": 1, "terminalSeen": true,
                "arguments": "must not persist", "authorization": "must not persist"
            }
        })).await.unwrap();
        let records = records.lock().unwrap();
        let value = records[0].data.clone().unwrap();
        assert_eq!(value["diagnostic"], json!("trae_tool_protocol"));
        assert_eq!(value["toolChunks"], json!(3));
        assert_eq!(value["incompleteTools"], json!(1));
        assert!(value.get("arguments").is_none());
        assert!(value.get("authorization").is_none());
    }

    #[tokio::test]
    async fn wasm_codearts_terminal_keeps_only_bounded_protocol_metadata() {
        let (db, _guard) = crate::server::db::test_temp::TempDb::open("wasm-codearts-terminal");
        let store = crate::server::core::account_store::AccountStore::with_db(Some(db));
        let records = Arc::new(std::sync::Mutex::new(Vec::new()));
        let callbacks = ReceiverCallbacks::new(store, records.clone());
        let (mut context, _, _) = test_context_with_callbacks(Arc::new(callbacks));
        context.invoke("log", json!({
            "level": "info", "message": "CodeArts 流式终止诊断", "context": {
                "diagnostic": "codearts_stream_terminal", "httpStatus": 200,
                "responseSeen": true, "answerSeen": true, "doneSeen": false, "finishSeen": true,
                "readChunks": 5, "lastChunkAfterMs": 17, "maxChunkGapMs": 32,
                "readError": "unexpected_eof", "httpVersion": "h1",
                "server": "test", "via": "synthetic", "serverTiming": "origin;dur=5",
                "authorization": "must not persist", "arguments": "must not persist"
            }
        })).await.unwrap();
        let value = records.lock().unwrap()[0].data.clone().unwrap();
        assert_eq!(value["diagnostic"], json!("codearts_stream_terminal"));
        assert_eq!(value["readError"], json!("unexpected_eof"));
        assert_eq!(value["httpVersion"], json!("h1"));
        assert_eq!(value["readChunks"], json!(5));
        assert_eq!(value["serverTiming"], json!("origin;dur=5"));
        assert!(value.get("authorization").is_none());
        assert!(value.get("arguments").is_none());
    }

    /// 插件不能自己往诊断行里塞请求号：那会把一条诊断挂到别人的请求上。
    /// 这里没有对话调用，所以就算白名单收这个键，也不该有值。
    #[tokio::test]
    async fn a_forged_request_id_never_reaches_the_log_store() {
        let (db, _guard) = crate::server::db::test_temp::TempDb::open("wasm-forged-request-id");
        let store = crate::server::core::account_store::AccountStore::with_db(Some(db));
        let records = Arc::new(std::sync::Mutex::new(Vec::new()));
        let callbacks = ReceiverCallbacks::new(store, records.clone());
        let (mut context, _, _) = test_context_with_callbacks(Arc::new(callbacks));
        context.invoke("log", json!({
            "level": "info", "message": "Trae 工具流诊断", "context": {
                "diagnostic": "trae_tool_protocol", "requestId": "someone-elses-request", "toolCalls": 1
            }
        })).await.unwrap();
        let data = records.lock().unwrap()[0].data.clone().unwrap();
        assert_eq!(data["toolCalls"], json!(1));
        assert!(data.get("requestId").is_none(), "没有对话调用就没有请求号，插件带来的不算：{data}");
    }

    #[test]
    fn finish_publishes_stream_read_only_for_failed_invocation() {
        let (mut context, budget, limits) = test_context();
        context.progress.http_open("connection", true);
        context.progress.http_read_error("connection", "connection_reset", true);
        let invocation = Invocation::new("trae", proto::methods::gateway::CONVERSATION, "test", false, "", None);
        invocation.capture(&budget, None, &context, &limits, 0, None);
        let result = Err(proto::WireError::with_code("upstream interrupted", "plugin_protocol_error"));
        invocation.finish(&result);
        assert_eq!(invocation.state.lock().unwrap().snapshot["streamRead"]["lastRead"], json!("connection_reset"));
    }

    #[test]
    fn finish_does_not_publish_stream_read_for_success() {
        let (mut context, budget, limits) = test_context();
        context.progress.http_open("connection", true);
        context.progress.http_read("connection", &json!({"data": "aA==", "done": false}));
        context.progress.http_read("connection", &json!({"done": true}));
        let invocation = Invocation::new("trae", proto::methods::gateway::CONVERSATION, "test", false, "", None);
        invocation.capture(&budget, None, &context, &limits, 0, None);
        invocation.finish(&Ok(Value::Null));
        assert!(invocation.state.lock().unwrap().snapshot.get("streamRead").is_none());
    }

    #[test]
    fn stream_read_failure_keeps_monotonic_chunk_gap_and_eof_order() {
        let mut progress = super::super::progress::Progress::default();
        progress.http_open("connection", true);
        progress.http_read("connection", &json!({"data": "aA==", "done": false}));
        progress.http_read("connection", &json!({"done": true}));
        assert!(progress.failure_snapshot().is_none(), "正常 EOF 不得生成失败诊断");
        progress.http_open("another", true);
        progress.http_read("another", &json!({"data": "aA==", "done": false}));
        progress.http_read_error("another", "unexpected_eof", true);
        let snapshot = progress.failure_snapshot().unwrap();
        assert_eq!(snapshot["readChunks"], json!(2));
        assert_eq!(snapshot["lastRead"], json!("unexpected_eof"));
        assert!(snapshot["lastReadAfterMs"].as_u64().is_some());
        assert!(snapshot["maxChunkGapMs"].as_u64().is_some());
    }

    #[test]
    fn ordinary_eof_is_not_a_stream_failure() {
        let mut progress = super::super::progress::Progress::default();
        progress.http_open("connection", true);
        progress.http_read("connection", &json!({"done": true}));
        assert!(progress.failure_snapshot().is_none());
    }

    #[test]
    fn failed_stream_read_has_persistent_failure_diagnostics() {
        let mut progress = super::super::progress::Progress::default();
        progress.http_open("connection", true);
        progress.http_read_error("connection", "connection_reset", true);
        let snapshot = progress.failure_snapshot().expect("failed read is retained");
        assert_eq!(snapshot["lastRead"], json!("connection_reset"));
        assert_eq!(snapshot["responseSeen"], json!(true));
    }

    #[test]
    fn failure_diagnostics_include_only_bounded_protocol_counters() {
        let mut progress = super::super::progress::Progress::default();
        progress.http_open("connection", true);
        progress.http_read("connection", &json!({"data": "aA==", "done": false}));
        progress.http_read_error("connection", "connection_reset", true);
        let snapshot = progress.failure_snapshot().expect("failure counters are retained");
        assert_eq!(snapshot["readChunks"], json!(1));
        assert_eq!(snapshot["responseSeen"], json!(true));
        assert_eq!(snapshot["lastRead"], json!("connection_reset"));
        assert_eq!(snapshot["lastReadEnded"], json!(true));
        assert_eq!(snapshot["lastReadAfterMs"].as_u64().is_some(), true);
        assert!(!snapshot.to_string().contains("tool_calls"));
        assert!(!snapshot.to_string().contains("arguments"));
        assert!(!snapshot.to_string().contains("Authorization"));
        assert!(!snapshot.to_string().contains("secret"));
    }

    #[test]
    fn usage_query_proxy_failure_is_debug_with_specific_reason_and_detail() {
        let err = Err(proto::WireError::with_code(
            "账号代理不可用：EasyClash 未启用混合端口",
            "account_proxy_unavailable",
        ));
        let summary = summarize(true, None, &err);
        assert_eq!(summary.level, "debug");
        assert_eq!(summary.reason, Some("proxy_unavailable"));
        assert_eq!(summary.message, "Wasm 插件账号代理不可用");
        assert_eq!(
            summary.detail.as_deref(),
            Some("账号代理不可用：EasyClash 未启用混合端口")
        );
    }

    #[test]
    fn non_usage_proxy_failure_stays_warn_with_detail() {
        let err = Err(proto::WireError::with_code(
            "账号代理不可用：该代理已禁用",
            "account_proxy_unavailable",
        ));
        let summary = summarize(false, None, &err);
        assert_eq!(summary.level, "warn");
        assert_eq!(summary.reason, Some("proxy_unavailable"));
        assert_eq!(summary.message, "Wasm 插件账号代理不可用");
        assert_eq!(summary.detail.as_deref(), Some("账号代理不可用：该代理已禁用"));
    }

    #[test]
    fn usage_query_sandbox_fault_remains_warn() {
        let err = Err(proto::WireError::with_code("Wasm 插件内存超限", "plugin_resource_limit"));
        let summary = summarize(true, Some("memory"), &err);
        assert_eq!(summary.level, "warn");
        assert_eq!(summary.reason, Some("memory"));
        assert_eq!(summary.message, "Wasm 插件内存超限");
        assert_eq!(summary.detail, None);
    }
}
