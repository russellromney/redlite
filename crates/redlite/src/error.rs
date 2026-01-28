use thiserror::Error;

#[derive(Error, Debug)]
pub enum KvError {
    #[error("key not found")]
    NotFound,

    #[error("wrong type for key")]
    WrongType,

    #[error("value is not an integer")]
    NotInteger,

    #[error("value is not a float")]
    NotFloat,

    #[error("syntax error")]
    SyntaxError,

    #[error("index out of range")]
    OutOfRange,

    #[error("no such key")]
    NoSuchKey,

    #[error("invalid expire time")]
    InvalidExpireTime,

    #[error("invalid cursor")]
    InvalidCursor,

    #[error("invalid data")]
    InvalidData,

    #[error("{0}")]
    InvalidArgument(String),

    #[error("BUSYGROUP Consumer Group name already exists")]
    BusyGroup,

    #[error("NOGROUP No such consumer group")]
    NoGroup,

    #[error("NOSCRIPT No matching script. Use EVAL.")]
    NoScript(String),

    #[error("ERR {0}")]
    Lua(String),

    #[error("ERR {0}")]
    Timeout(String),

    #[error("ERR {0}")]
    Protocol(String),

    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    Other(String),
}

// Manual From implementation for mlua::Error to avoid Send/Sync issues
#[cfg(feature = "lua")]
impl From<mlua::Error> for KvError {
    fn from(err: mlua::Error) -> Self {
        KvError::Lua(err.to_string())
    }
}

pub type Result<T> = std::result::Result<T, KvError>;
