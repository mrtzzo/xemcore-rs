//! Binance client errors (Go: internal/bn/errors.go).
use std::fmt;

#[derive(Debug, Clone)]
pub struct APIError {
    pub http: i32,
    pub code: i32,
    pub msg: String,
}
impl fmt::Display for APIError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "binance error http={} code={} msg={}",
            self.http, self.code, self.msg
        )
    }
}

#[derive(Debug, Clone)]
pub enum Error {
    /// request never left the process: safe to retry
    NotSent(String),
    /// connection/timeout/read failure (outcome unknown for state-changing requests)
    Transport {
        op: String,
        err: String,
    },
    /// exchange answered 2xx but the body could not be understood
    Decode(String),
    Api(APIError),
    Other(String),
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NotSent(m) => write!(f, "{}", m),
            Error::Transport { op, err } => write!(f, "{}: {}", op, err),
            Error::Decode(e) => write!(f, "undecodable exchange response: {}", e),
            Error::Api(a) => write!(f, "{}", a),
            Error::Other(m) => write!(f, "{}", m),
        }
    }
}
impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

impl From<reqwest::Error> for Error {
    fn from(e: reqwest::Error) -> Error {
        // drop URL (it may contain the signature)
        let msg = if e.is_timeout() {
            "timeout".to_string()
        } else if e.is_connect() {
            "connect error".to_string()
        } else {
            let s = e.to_string();
            s.split(" for url")
                .next()
                .unwrap_or("request error")
                .to_string()
        };
        Error::Transport {
            op: String::new(),
            err: msg,
        }
    }
}

/// Outcome of a state-changing request is unknown (may have been executed).
pub fn is_ambiguous(err: &Error) -> bool {
    match err {
        Error::NotSent(_) => false,
        Error::Api(ae) => {
            if ae.http >= 500 {
                return true;
            }
            matches!(ae.code, -1000 | -1001 | -1006 | -1007)
        }
        _ => true, // transport / decode errors
    }
}

/// Exchange does not know this order (query -2013, cancel -2011).
pub fn is_unknown_order(err: &Error) -> bool {
    matches!(err, Error::Api(ae) if ae.code == -2013 || ae.code == -2011)
}

/// Client order id already used (first submission did reach the exchange).
pub fn is_duplicate(err: &Error) -> bool {
    matches!(err, Error::Api(ae) if ae.code == -4116 || ae.code == -4015)
}
