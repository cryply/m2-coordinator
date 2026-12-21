//! JSON-RPC 2.0 envelope and MCP tool results.

use serde::Deserialize;
use serde_json::{json, Value};

pub const PARSE_ERROR: i32 = -32700;
pub const METHOD_NOT_FOUND: i32 = -32601;
pub const INVALID_PARAMS: i32 = -32602;

#[derive(Deserialize)]
pub struct Call {
    /// Absent on notifications.
    #[serde(default)]
    pub id: Value,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

#[derive(Deserialize)]
pub struct ToolCall {
    pub name: String,
    #[serde(default)]
    pub arguments: Value,
}

pub fn result(id: &Value, value: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": value})
}

pub fn error(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

/// A tool outcome as MCP content: the JSON goes into `content[0].text`.
pub fn tool(id: &Value, outcome: Result<Value, &str>) -> Value {
    let (body, failed) = match outcome {
        Ok(value) => (value, false),
        Err(code) => (json!({"error": code}), true),
    };
    result(
        id,
        json!({"content": [{"type": "text", "text": body.to_string()}], "isError": failed}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_error_is_flagged() {
        let out = tool(&json!(7), Err("nickname_taken"));
        assert_eq!(out["id"], 7);
        assert_eq!(out["result"]["isError"], true);
        assert_eq!(
            out["result"]["content"][0]["text"],
            r#"{"error":"nickname_taken"}"#
        );
    }

    #[test]
    fn call_without_params_parses() {
        let call: Call = serde_json::from_str(r#"{"jsonrpc":"2.0","id":1,"method":"x"}"#).unwrap();
        assert_eq!(call.method, "x");
        assert!(call.params.is_null());
    }
}
