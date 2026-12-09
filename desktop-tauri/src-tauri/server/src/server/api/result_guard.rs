use crate::server::errors;
use crate::server::config::{ResultGuardPatch, KEY_RESULT_GUARD};
use crate::server::{http::{ok_json, parse_body}, ServerState};
use axum::{body::Bytes, extract::State, response::Response};
use serde_json::{json, Map, Value};

pub async fn get_result_guard(State(_state): State<ServerState>) -> Response {
    ok_json(crate::server::config::with_raw(|raw| json!({KEY_RESULT_GUARD: raw.get(KEY_RESULT_GUARD).cloned().unwrap_or_else(|| json!({"enabled":false}))})).unwrap_or_else(|| json!({KEY_RESULT_GUARD: {"enabled": false}})))
}

pub async fn put_result_guard(State(_state): State<ServerState>, body: Bytes) -> Response {
    let payload = match parse_body(&body) { Ok(value) => value, Err(error) => return errors::management_error(400, error.message) };
    let Some(object) = payload.as_object() else { return errors::management_error(400, "请求体必须是 JSON 对象"); };
    let patch = match patch_from(object) { Ok(patch) => patch, Err(message) => return errors::management_error(400, message) };
    if patch == ResultGuardPatch::default() { return get_result_guard(State(_state)).await; }
    if !crate::server::config::set_result_guard_patch(patch) {
        return errors::management_error(500, "结果保障设置写入配置失败");
    }
    get_result_guard(State(_state)).await
}

pub fn patch_from(object: &Map<String, Value>) -> Result<ResultGuardPatch, String> {
    let mut patch = ResultGuardPatch::default();
    let Some(value) = object.get(KEY_RESULT_GUARD) else { return Ok(patch); };
    let Some(fields) = value.as_object() else { return Err("resultGuard 必须是对象".into()); };
    for (key, value) in fields {
        match key.as_str() {
            "enabled" => patch.enabled = Some(value.as_bool().ok_or("enabled 必须是布尔值")?),
            "maxBufferedBytes" => patch.max_buffered_bytes = Some(integer(value, "maxBufferedBytes", 1024 * 1024, 256 * 1024 * 1024)?),
            "maxConcurrent" => patch.max_concurrent = Some(integer(value, "maxConcurrent", 1, 4)?),
            "recoveryTokenBudget" => patch.recovery_token_budget = Some(integer(value, "recoveryTokenBudget", 0, 100_000_000)?),
            _ => return Err(format!("resultGuard 不支持字段 {key}")),
        }
    }
    Ok(patch)
}

fn integer(value: &Value, key: &str, min: i64, max: i64) -> Result<i64, String> {
    let number = value.as_i64().filter(|number| (min..=max).contains(number))
        .ok_or_else(|| format!("{key} 必须是 {min}~{max} 的整数"))?;
    Ok(number)
}

pub fn enabled(raw: &Map<String, Value>) -> bool {
    raw.get(KEY_RESULT_GUARD).and_then(Value::as_object)
        .and_then(|fields| fields.get("enabled")).and_then(Value::as_bool).unwrap_or(false)
}

pub fn buffered_bytes(raw: &Map<String, Value>) -> usize {
    raw.get(KEY_RESULT_GUARD).and_then(Value::as_object)
        .and_then(|fields| fields.get("maxBufferedBytes")).and_then(Value::as_i64)
        .filter(|value| (1024 * 1024..=256 * 1024 * 1024).contains(value))
        .unwrap_or(64 * 1024 * 1024) as usize
}

pub fn max_concurrent(raw: &Map<String, Value>) -> usize {
    raw.get(KEY_RESULT_GUARD).and_then(Value::as_object)
        .and_then(|fields| fields.get("maxConcurrent")).and_then(Value::as_i64)
        .filter(|value| (1..=4).contains(value)).unwrap_or(1) as usize
}

pub fn token_budget(raw: &Map<String, Value>) -> i64 {
    raw.get(KEY_RESULT_GUARD).and_then(Value::as_object)
        .and_then(|fields| fields.get("recoveryTokenBudget")).and_then(Value::as_i64)
        .filter(|value| (0..=100_000_000).contains(value)).unwrap_or(1_000_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guard_is_default_off_and_bounded() {
        assert!(!enabled(&Map::new()));
        assert_eq!(buffered_bytes(&Map::new()), 64 * 1024 * 1024);
        assert_eq!(max_concurrent(&Map::new()), 1);
        assert_eq!(token_budget(&Map::new()), 1_000_000);
        assert!(patch_from(&serde_json::from_value(json!({"resultGuard":{"enabled":null}})).unwrap()).is_err());
        assert!(patch_from(&serde_json::from_value(json!({"resultGuard":{"maxAttempts":2}})).unwrap()).is_err());
        assert!(patch_from(&serde_json::from_value(json!({"resultGuard":{"maxBufferedBytes":0}})).unwrap()).is_err());
        let raw = serde_json::from_value(json!({"resultGuard":{"enabled":true,"maxBufferedBytes":2097152,"maxConcurrent":2,"recoveryTokenBudget":5000}})).unwrap();
        assert!(enabled(&raw));
        assert_eq!(buffered_bytes(&raw), 2 * 1024 * 1024);
        assert_eq!(max_concurrent(&raw), 2);
        assert_eq!(token_budget(&raw), 5000);
    }
}
