use serde_json::{Value, json};

pub const PARSE_ERROR: i64 = -32700;
pub const INVALID_REQUEST: i64 = -32600;
pub const METHOD_NOT_FOUND: i64 = -32601;
pub const INTERNAL_ERROR: i64 = -32603;
pub const INVALID_PARAMS: i64 = -32602;
pub const UNKNOWN_OFFER: i64 = -32001;
pub const NO_CAPACITY: i64 = -32002;
pub const UNSUPPORTED_HARNESS: i64 = -32003;
pub const UNKNOWN_WORKBENCH: i64 = -32004;
pub const UNKNOWN_AGENT: i64 = -32005;
pub const MESSAGES_GONE: i64 = -32006;
pub const COMMAND_TIMED_OUT: i64 = -32007;
pub const TRANSFER_FAILED: i64 = -32008;

#[derive(Debug, Clone, PartialEq)]
pub struct RpcError {
    pub code: i64,
    pub message: &'static str,
    pub data: Option<String>,
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.message, self.code)?;
        match &self.data {
            Some(data) => write!(f, ": {data}"),
            None => Ok(()),
        }
    }
}

impl RpcError {
    pub fn with_data(mut self, data: impl Into<String>) -> Self {
        self.data = Some(data.into());
        self
    }

    pub fn internal(data: impl Into<String>) -> Self {
        RpcError {
            data: Some(data.into()),
            ..RpcError::new(INTERNAL_ERROR)
        }
    }

    pub fn new(code: i64) -> Self {
        let message = match code {
            PARSE_ERROR => "Parse error",
            INVALID_REQUEST => "Invalid Request",
            METHOD_NOT_FOUND => "Method not found",
            INVALID_PARAMS => "Invalid params",
            UNKNOWN_OFFER => "Unknown offer",
            NO_CAPACITY => "No capacity",
            UNSUPPORTED_HARNESS => "Unsupported Harness",
            UNKNOWN_WORKBENCH => "Unknown Workbench",
            UNKNOWN_AGENT => "Unknown agent",
            MESSAGES_GONE => "Messages gone",
            COMMAND_TIMED_OUT => "Command timed out",
            TRANSFER_FAILED => "Transfer failed",
            _ => "Internal error",
        };
        RpcError {
            code,
            message,
            data: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Request {
    pub id: Value,
    pub method: String,
    pub params: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Incoming {
    Request(Request),
    Notification {
        method: String,
        params: Value,
    },
    Reply {
        id: Value,
        result: Result<Value, Value>,
    },
    Invalid {
        id: Value,
        error: RpcError,
    },
    Ignored,
}

fn valid_id(id: &Value) -> bool {
    id.is_string() || id.is_i64() || id.is_u64()
}

pub fn parse(text: &str) -> Incoming {
    let Ok(value) = serde_json::from_str::<Value>(text) else {
        return invalid(PARSE_ERROR, Value::Null);
    };
    let Value::Object(mut object) = value else {
        return invalid(INVALID_REQUEST, Value::Null);
    };
    let id = object.remove("id");
    let is_reply = !object.contains_key("method")
        && (object.contains_key("result") || object.contains_key("error"));
    if is_reply {
        return reply(object, id);
    }
    let readable_id = id.clone().filter(valid_id).unwrap_or(Value::Null);
    if object.get("jsonrpc") != Some(&json!("2.0")) {
        return invalid(INVALID_REQUEST, readable_id);
    }
    match object.remove("method") {
        Some(Value::String(method)) => {
            let params = object.remove("params").unwrap_or(Value::Null);
            if !matches!(params, Value::Null | Value::Object(_) | Value::Array(_)) {
                return invalid(INVALID_REQUEST, readable_id);
            }
            match id {
                None => Incoming::Notification { method, params },
                Some(id) if valid_id(&id) => Incoming::Request(Request { id, method, params }),
                Some(_) => invalid(INVALID_REQUEST, Value::Null),
            }
        }
        Some(_) => invalid(INVALID_REQUEST, readable_id),
        None => invalid(INVALID_REQUEST, readable_id),
    }
}

fn reply(mut object: serde_json::Map<String, Value>, id: Option<Value>) -> Incoming {
    let well_formed = object.get("jsonrpc") == Some(&json!("2.0"));
    match (
        well_formed,
        object.remove("result"),
        object.remove("error"),
        id,
    ) {
        (true, Some(result), None, Some(id)) if valid_id(&id) => Incoming::Reply {
            id,
            result: Ok(result),
        },
        (true, None, Some(error), Some(id))
            if valid_id(&id) && error.get("code").is_some_and(Value::is_i64) =>
        {
            Incoming::Reply {
                id,
                result: Err(error),
            }
        }
        _ => Incoming::Ignored,
    }
}

fn invalid(code: i64, id: Value) -> Incoming {
    Incoming::Invalid {
        id,
        error: RpcError::new(code),
    }
}

pub fn request(id: i64, method: &str, params: Value) -> String {
    json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}).to_string()
}

pub fn notification(method: &str, params: Value) -> String {
    json!({"jsonrpc": "2.0", "method": method, "params": params}).to_string()
}

pub fn result(id: &Value, result: Value) -> String {
    json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string()
}

pub fn error(id: &Value, error: &RpcError) -> String {
    let mut body = json!({"code": error.code, "message": error.message});
    if let Some(data) = &error.data {
        body["data"] = json!(data);
    }
    json!({"jsonrpc": "2.0", "id": id, "error": body}).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_has_an_id_and_a_notification_does_not() {
        let r = parse(r#"{"jsonrpc":"2.0","id":3,"method":"offers/list"}"#);
        assert_eq!(
            r,
            Incoming::Request(Request {
                id: json!(3),
                method: "offers/list".into(),
                params: Value::Null
            })
        );
        let n = parse(r#"{"jsonrpc":"2.0","method":"offers/changed","params":{}}"#);
        assert!(matches!(n, Incoming::Notification { .. }));
    }

    #[test]
    fn bad_input_gets_the_error_of_its_kind() {
        let code = |text| match parse(text) {
            Incoming::Invalid { error, .. } => error.code,
            other => panic!("{other:?}"),
        };
        assert_eq!(code("nope"), PARSE_ERROR);
        assert_eq!(code("[]"), INVALID_REQUEST);
        assert_eq!(code(r#"{"id":1,"method":"x"}"#), INVALID_REQUEST);
        assert_eq!(
            code(r#"{"jsonrpc":"2.0","id":1.5,"method":"x"}"#),
            INVALID_REQUEST
        );
        assert_eq!(
            code(r#"{"jsonrpc":"2.0","id":1,"method":"x","params":3}"#),
            INVALID_REQUEST
        );
    }

    #[test]
    fn a_broken_reply_is_ignored() {
        for text in [
            r#"{"jsonrpc":"2.0","id":1,"result":{},"error":{"code":1,"message":"x"}}"#,
            r#"{"jsonrpc":"1.0","id":1,"result":{}}"#,
            r#"{"jsonrpc":"2.0","id":1.5,"result":{}}"#,
            r#"{"jsonrpc":"2.0","result":{}}"#,
            r#"{"jsonrpc":"2.0","id":1,"error":{"message":"x"}}"#,
        ] {
            assert_eq!(parse(text), Incoming::Ignored, "{text}");
        }
    }

    #[test]
    fn a_reply_is_a_result_or_an_error() {
        assert!(matches!(
            parse(r#"{"jsonrpc":"2.0","id":1,"result":{}}"#),
            Incoming::Reply { result: Ok(_), .. }
        ));
        assert!(matches!(
            parse(r#"{"jsonrpc":"2.0","id":1,"error":{"code":1,"message":"x"}}"#),
            Incoming::Reply { result: Err(_), .. }
        ));
    }
}
