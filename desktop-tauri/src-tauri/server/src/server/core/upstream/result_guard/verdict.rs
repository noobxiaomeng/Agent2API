use serde_json::{json, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Pending,
    Complete,
    Incomplete,
    Failed,
}

pub fn evaluate(frames: &[Value], done: bool) -> Verdict {
    let mut finish = false;
    let mut calls = std::collections::BTreeMap::<String, (bool, String)>::new();
    let mut ids = std::collections::BTreeMap::<String, String>::new();
    for frame in frames {
        if frame.get("error").is_some() {
            return Verdict::Failed;
        }
        for choice in frame["choices"].as_array().into_iter().flatten() {
            if let Some(reason) = choice["finish_reason"].as_str().filter(|reason| !reason.is_empty()) {
                finish |= matches!(reason, "stop" | "tool_calls" | "function_call" | "length");
            }
            for call in choice["delta"]["tool_calls"].as_array().into_iter().flatten() {
                let key = call["index"].as_u64().map(|index| format!("index:{index}"))
                    .or_else(|| call["id"].as_str().map(|id| format!("id:{id}")));
                let Some(key) = key else { return Verdict::Incomplete; };
                if let Some(id) = call["id"].as_str() {
                    if let Some(previous) = ids.insert(key.clone(), id.to_string()).filter(|previous| previous != id) {
                        let _ = previous;
                        return Verdict::Incomplete;
                    }
                }
                let function = &call["function"];
                let entry = calls.entry(key).or_default();
                entry.0 |= function["name"].as_str().is_some_and(|name| !name.trim().is_empty());
                if let Some(arguments) = function["arguments"].as_str() {
                    if entry.1.len().saturating_add(arguments.len()) > 4 * 1024 * 1024 { return Verdict::Failed; }
                    entry.1.push_str(arguments);
                }
            }
        }
    }
    if calls.values().any(|(named, arguments)| {
        !*named || serde_json::from_str::<Value>(arguments).ok().is_none_or(|value| !value.is_object())
    }) {
        return Verdict::Incomplete;
    }
    if done && finish { Verdict::Complete } else { Verdict::Pending }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn content(text: &str) -> Value {
        json!({"choices":[{"delta":{"content":text}}]})
    }

    fn finish(reason: &str) -> Value {
        json!({"choices":[{"delta":{},"finish_reason":reason}]})
    }

    #[test]
    fn complete_stream_requires_done_and_known_finish() {
        assert_eq!(evaluate(&[content("x")], false), Verdict::Pending);
        assert_eq!(evaluate(&[content("x"), finish("stop")], false), Verdict::Pending);
        assert_eq!(evaluate(&[content("x"), finish("stop")], true), Verdict::Complete);
        assert_eq!(evaluate(&[content("x"), finish("unknown")], true), Verdict::Pending);
    }

    #[test]
    fn error_frame_is_never_a_complete_answer() {
        assert_eq!(evaluate(&[content("x"), json!({"error":{"message":"EOF"}}), finish("stop")], true), Verdict::Failed);
    }

    #[test]
    fn first_tool_identity_followed_by_index_only_belongs_to_one_call() {
        let first_call = json!({"id": "c1", "index": 0, "function": {"name": "read", "arguments": Value::String("{\"path\":".into())}});
        let next_call = json!({"index": 0, "function": {"arguments": Value::String("\"a\"}".into())}});
        let first = json!({"choices": [{"delta": {"tool_calls": [first_call]}}]});
        let next = json!({"choices": [{"delta": {"tool_calls": [next_call]}}]});
        assert_eq!(evaluate(&[first, next, finish("tool_calls")], true), Verdict::Complete);
    }

    #[test]
    fn tool_arguments_must_be_complete_objects_with_identity() {
        let incomplete = json!({"choices":[{"delta":{"tool_calls":[{"id":"c1","function":{"name":"read","arguments":"{\"path\":"}}]}}]});
        assert_eq!(evaluate(&[incomplete, finish("tool_calls")], true), Verdict::Incomplete);
        let complete = json!({"choices":[{"delta":{"tool_calls":[{"id":"c1","function":{"name":"read","arguments":"{\"path\":\"a\"}"}}]}}]});
        assert_eq!(evaluate(&[complete, finish("tool_calls")], true), Verdict::Complete);
        let missing_identity = json!({"choices":[{"delta":{"tool_calls":[{"function":{"name":"read","arguments":"{}"}}]}}]});
        assert_eq!(evaluate(&[missing_identity, finish("tool_calls")], true), Verdict::Incomplete);
    }
}
