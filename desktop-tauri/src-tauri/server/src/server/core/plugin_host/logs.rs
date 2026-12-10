use serde_json::{json, Map, Value};

use crate::server::core::account_store::AccountStore;
use crate::server::{logging, logs_store};

#[cfg(test)]
pub(super) fn capture_for_test(
    store: &AccountStore,
    level: &str,
    message: &str,
    context: Value,
) -> Option<logs_store::LogEntry> {
    capture(store, level, message, context, |level, category, message, data| {
        Some(logs_store::LogEntry {
            id: 0, ts: 0, level: level.to_string(), category: category.to_string(), message, data,
        })
    })
}

pub(super) fn receive(store: &AccountStore, level: &str, message: &str, context: Value) {
    capture(store, level, message, context, |level, category, message, data| {
        logging::log_event(level, category, &message, data)
    });
}

fn capture(
    store: &AccountStore,
    level: &str,
    message: &str,
    context: Value,
    sink: impl FnOnce(&str, &str, String, Option<Value>) -> Option<logs_store::LogEntry>,
) -> Option<logs_store::LogEntry> {
    if message.trim().is_empty() {
        return None;
    }
    // 余额查询只由编排层在整轮重试结束后统一记录结果。
    if context.get("action").and_then(Value::as_str)
        == Some(agent2api_provider_protocol::methods::gateway::USAGE_QUERY)
    {
        return None;
    }
    logging::console_line("[Plugin]", message);
    let mut data = Map::new();
    data.insert("source".to_string(), json!("plugin"));
    for key in [
        "provider",
        "providerLabel",
        "account",
        "model",
        "action",
        "callId",
        // 这条诊断属于哪个请求（宿主写的，见 `wasm::services::diagnostic_context`）
        "requestId",
        "summary",
        "outcome",
        "status",
        "code",
        "durationMs",
    ] {
        if let Some(value) = context
            .get(key)
            .filter(|value| (value.is_string() && value.as_str().is_some_and(|text| text.chars().count() <= 512)) || value.is_number())
        {
            data.insert(key.to_string(), value.clone());
        }
    }
    if context.get("diagnostic").and_then(Value::as_str) == Some("codearts_request_reduction") {
        data.insert("diagnostic".into(), json!("codearts_request_reduction"));
        for key in ["beforeBytes", "afterBytes", "reasoningBlocks", "withinLimit"] {
            if let Some(value) = context.get(key).filter(|value| value.is_boolean() || value.is_number()) {
                data.insert(key.into(), value.clone());
            }
        }
    }
    if context.get("diagnostic").and_then(Value::as_str) == Some("codearts_stream_terminal") {
        data.insert("diagnostic".into(), json!("codearts_stream_terminal"));
        for key in [
            "httpStatus", "responseSeen", "answerSeen", "doneSeen", "finishSeen", "readChunks",
            "lastChunkAfterMs", "maxChunkGapMs",
        ] {
            if let Some(value) = context.get(key).filter(|value| value.is_boolean() || value.is_number()) {
                data.insert(key.into(), value.clone());
            }
        }
        if let Some(value) = context.get("outcome").and_then(Value::as_str)
            .filter(|value| matches!(*value, "success" | "error" | "cleanup_error"))
        {
            data.insert("outcome".into(), json!(value));
        }
        for key in ["readError", "httpVersion"] {            if let Some(value) = context.get(key).and_then(Value::as_str)
                .filter(|value| matches!(*value, "unexpected_eof" | "connection_reset" | "broken_pipe" | "timeout" | "connect" | "body_read" | "read_error" | "eof" | "cancelled" | "h1" | "h2" | "unknown"))
            {
                data.insert(key.into(), json!(value));
            }
        }
        for key in ["server", "via", "serverTiming"] {
            if let Some(value) = context.get(key).and_then(Value::as_str)
                .filter(|value| value.chars().count() <= 256)
            {
                data.insert(key.into(), json!(value));
            }
        }
    }
    if context.get("diagnostic").and_then(Value::as_str) == Some("trae_tool_protocol") {
        data.insert("diagnostic".into(), json!("trae_tool_protocol"));
        for key in ["toolCalls", "toolChunks", "toolIdSeen", "toolIndexSeen", "argumentBytes", "incompleteTools", "terminalSeen"] {
            if let Some(value) = context.get(key).filter(|value| value.is_boolean() || value.is_number()) {
                data.insert(key.into(), value.clone());
            }
        }
    }
    let category = context
        .get("category")
        .and_then(Value::as_str)
        .map(logs_store::normalize_category)
        .unwrap_or_else(|| "plugin".to_string());
    let record = logs_store::prepare_entry(logs_store::LogEntry {
        id: 0,
        ts: 0,
        level: logs_store::normalize_level(level),
        category,
        message: format!("[Plugin] {}", message.trim()),
        data: Some(Value::Object(data)),
    });
    if record.level == "debug" && !logging::is_verbose() {
        return None;
    }
    let mut data = record
        .data
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    if let Some(provider) = data.get("provider").and_then(Value::as_str) {
        data.insert(
            "providerLabel".to_string(),
            json!(crate::server::core::providers::label_of(provider)),
        );
    }
    if let Some(account) = data.get("account").and_then(Value::as_str) {
        if let Some(item) = store.route_account(account).filter(|item| {
            item.get("provider").and_then(Value::as_str) == data.get("provider").and_then(Value::as_str)
                && item.get("enabled").and_then(Value::as_bool) != Some(false)
                && item.get("hasCredentials").and_then(Value::as_bool) == Some(true)
        }) {
            if let Some(name) = item.get("name").and_then(Value::as_str) {
                data.insert("accountName".to_string(), json!(name));
            }
        }
    }
    sink(
        &record.level,
        &record.category,
        record.message,
        Some(Value::Object(data)),
    )
}

#[cfg(test)]
mod request_id_tests {
    use super::*;

    /// 诊断行带得上请求号，查日志时才能直接对上请求记录里的那一条。
    #[test]
    fn the_log_store_keeps_the_request_id() {
        let (db, _guard) = crate::server::db::test_temp::TempDb::open("logs-request-id");
        let store = AccountStore::with_db(Some(db));
        let record = capture_for_test(&store, "info", "诊断", json!({
            "requestId": "req-1", "diagnostic": "trae_tool_protocol", "authorization": "must not persist",
        })).expect("info 级别的诊断会落库");
        let data = record.data.unwrap();
        assert_eq!(data["requestId"], json!("req-1"));
        assert_eq!(data["diagnostic"], json!("trae_tool_protocol"));
        assert!(data.get("authorization").is_none(), "别的键还是不落库");
    }
}
