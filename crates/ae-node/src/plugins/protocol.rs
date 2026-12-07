//! Version 1 uses one JSON object per length-prefixed frame (u32 big endian).
//! stdout carries only frames. Logs use the explicit host operation.
use super::Error;
use serde_json::{Value, json};

pub const VERSION: u64 = 1;
pub type RequestId = u64;
#[derive(Debug, Clone, PartialEq)]
pub enum HostFrame {
    Start {
        name: String,
        version: String,
        configuration: Option<Value>,
        data_directory: String,
        log_directory: String,
    },
    Call {
        id: RequestId,
        method: String,
        arguments: Value,
    },
    HostReply {
        id: RequestId,
        result: Result<Value, String>,
    },
    Stop,
}
#[derive(Debug, Clone, PartialEq)]
pub enum PluginFrame {
    Ready,
    StartFailed,
    Reply {
        id: RequestId,
        result: Result<Value, String>,
    },
    HostRequest {
        id: RequestId,
        operation: String,
        arguments: Value,
    },
    Stopped,
}
impl HostFrame {
    pub fn value(&self) -> Value {
        match self {
            Self::Start {
                name,
                version,
                configuration,
                data_directory,
                log_directory,
            } => {
                json!({"type":"start","protocol":VERSION,"name":name,"version":version,"configuration":configuration,"data_directory":data_directory,"log_directory":log_directory})
            }
            Self::Call {
                id,
                method,
                arguments,
            } => json!({"type":"call","id":id,"method":method,"arguments":arguments}),
            Self::HostReply { id, result } => outcome("host_reply", *id, result),
            Self::Stop => json!({"type":"stop"}),
        }
    }
    pub fn parse(value: Value) -> Result<Self, Error> {
        Ok(match text(&value, "type")? {
            "start" if value.get("protocol").and_then(Value::as_u64) == Some(VERSION) => {
                Self::Start {
                    name: text(&value, "name")?.into(),
                    version: text(&value, "version")?.into(),
                    configuration: value.get("configuration").filter(|v| !v.is_null()).cloned(),
                    data_directory: text(&value, "data_directory")?.into(),
                    log_directory: text(&value, "log_directory")?.into(),
                }
            }
            "call" => Self::Call {
                id: id(&value)?,
                method: text(&value, "method")?.into(),
                arguments: value.get("arguments").cloned().ok_or(Error::Protocol)?,
            },
            "host_reply" => Self::HostReply {
                id: id(&value)?,
                result: result(&value)?,
            },
            "stop" => Self::Stop,
            _ => return Err(Error::Protocol),
        })
    }
}
impl PluginFrame {
    pub fn value(&self) -> Value {
        match self {
            Self::Ready => json!({"type":"ready","protocol":VERSION}),
            Self::StartFailed => json!({"type":"start_failed"}),
            Self::Reply { id, result } => outcome("reply", *id, result),
            Self::HostRequest {
                id,
                operation,
                arguments,
            } => json!({"type":"host_request","id":id,"operation":operation,"arguments":arguments}),
            Self::Stopped => json!({"type":"stopped"}),
        }
    }
    pub fn parse(value: Value) -> Result<Self, Error> {
        Ok(match text(&value, "type")? {
            "ready" if value.get("protocol").and_then(Value::as_u64) == Some(VERSION) => {
                Self::Ready
            }
            "start_failed" => Self::StartFailed,
            "reply" => Self::Reply {
                id: id(&value)?,
                result: result(&value)?,
            },
            "host_request" => Self::HostRequest {
                id: id(&value)?,
                operation: text(&value, "operation")?.into(),
                arguments: value.get("arguments").cloned().ok_or(Error::Protocol)?,
            },
            "stopped" => Self::Stopped,
            _ => return Err(Error::Protocol),
        })
    }
}
fn id(value: &Value) -> Result<u64, Error> {
    value
        .get("id")
        .and_then(Value::as_u64)
        .filter(|n| *n != 0)
        .ok_or(Error::Protocol)
}
fn text<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or(Error::Protocol)
}
fn result(value: &Value) -> Result<Result<Value, String>, Error> {
    match (value.get("ok"), value.get("error")) {
        (Some(value), None) => Ok(Ok(value.clone())),
        (None, Some(error)) => Ok(Err(error.as_str().ok_or(Error::Protocol)?.into())),
        _ => Err(Error::Protocol),
    }
}
fn outcome(kind: &str, id: u64, result: &Result<Value, String>) -> Value {
    match result {
        Ok(value) => json!({"type":kind,"id":id,"ok":value}),
        Err(error) => json!({"type":kind,"id":id,"error":error}),
    }
}
pub fn encode(value: &Value, limit: usize) -> Result<Vec<u8>, Error> {
    super::configuration::bounded(value, limit)?;
    let data = serde_json::to_vec(value).map_err(|_| Error::Protocol)?;
    let size = u32::try_from(data.len()).map_err(|_| Error::Limit("frame"))?;
    let mut bytes = Vec::with_capacity(data.len() + 4);
    bytes.extend_from_slice(&size.to_be_bytes());
    bytes.extend_from_slice(&data);
    Ok(bytes)
}
/// Synchronous fixture/SDK entry; the node owner uses its nonblocking transport.
pub fn read(reader: &mut impl std::io::Read, limit: usize) -> Result<Value, Error> {
    let mut length = [0; 4];
    reader.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length) as usize;
    if length == 0 || length > limit {
        return Err(Error::Limit("frame"));
    }
    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes)?;
    serde_json::from_slice(&bytes).map_err(|_| Error::Protocol)
}
pub fn write(writer: &mut impl std::io::Write, value: &Value, limit: usize) -> Result<(), Error> {
    writer.write_all(&encode(value, limit)?)?;
    writer.flush()?;
    Ok(())
}
