//! Margin mode conversion layer.
//!
//! Internal representation stays `CROSS`/`ISOLATED` (backward compatible with existing account /
//! position JSON and existing persisted state). The exchange REST API expects `CROSSED`/`ISOLATED`;
//! configuration may use either `CROSS` or `CROSSED`. Invalid values are rejected with a typed
//! error and never silently substituted.
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MarginMode {
    /// internal name: `CROSS`; exchange enum: `CROSSED`
    Cross,
    /// internal name: `ISOLATED`; exchange enum: `ISOLATED`
    Isolated,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarginModeError(pub String);

impl fmt::Display for MarginModeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid margin mode: {}", self.0)
    }
}
impl std::error::Error for MarginModeError {}

impl MarginMode {
    /// Canonical internal representation (`CROSS` | `ISOLATED`).
    pub fn internal_name(self) -> &'static str {
        match self {
            MarginMode::Cross => "CROSS",
            MarginMode::Isolated => "ISOLATED",
        }
    }
    /// Canonical exchange REST enum (`CROSSED` | `ISOLATED`).
    pub fn exchange_name(self) -> &'static str {
        match self {
            MarginMode::Cross => "CROSSED",
            MarginMode::Isolated => "ISOLATED",
        }
    }
    pub fn is_cross(self) -> bool {
        matches!(self, MarginMode::Cross)
    }
}

/// Parses a configuration/internal/exchange margin mode into the internal enum.
/// Accepts `CROSS`, `CROSSED`, `ISOLATED` (case-insensitive, trimmed). Empty input is rejected.
pub fn parse_margin_mode(s: &str) -> Result<MarginMode, MarginModeError> {
    match s.trim().to_ascii_uppercase().as_str() {
        "CROSS" | "CROSSED" => Ok(MarginMode::Cross),
        "ISOLATED" => Ok(MarginMode::Isolated),
        other => Err(MarginModeError(format!(
            "{:?} (expected CROSS, CROSSED or ISOLATED)",
            other
        ))),
    }
}

/// Normalizes an internal margin mode to the exchange REST enum. Only `CROSS` maps to `CROSSED`;
/// `ISOLATED` is preserved. Invalid stored values are errors, never silently rewritten.
pub fn to_exchange_margin_mode(internal: &str) -> Result<&'static str, MarginModeError> {
    Ok(parse_margin_mode(internal)?.exchange_name())
}

/// Normalizes an exchange enum back to the canonical internal representation.
pub fn from_exchange_margin_mode(exchange: &str) -> Result<&'static str, MarginModeError> {
    Ok(parse_margin_mode(exchange)?.internal_name())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cross_normalization() {
        assert_eq!(parse_margin_mode("CROSS").unwrap(), MarginMode::Cross);
        assert_eq!(parse_margin_mode("cross").unwrap(), MarginMode::Cross);
        assert_eq!(parse_margin_mode("  CROSS ").unwrap(), MarginMode::Cross);
        assert_eq!(MarginMode::Cross.internal_name(), "CROSS");
        assert_eq!(MarginMode::Cross.exchange_name(), "CROSSED");
        assert_eq!(to_exchange_margin_mode("CROSS").unwrap(), "CROSSED");
        assert_eq!(from_exchange_margin_mode("CROSSED").unwrap(), "CROSS");
    }

    #[test]
    fn crossed_alias_is_accepted_and_equivalent() {
        assert_eq!(parse_margin_mode("CROSSED").unwrap(), MarginMode::Cross);
        assert_eq!(parse_margin_mode("crossed").unwrap(), MarginMode::Cross);
        assert_eq!(
            parse_margin_mode("CROSSED").unwrap(),
            parse_margin_mode("CROSS").unwrap()
        );
        assert_eq!(to_exchange_margin_mode("CROSSED").unwrap(), "CROSSED");
    }

    #[test]
    fn isolated_preserved() {
        assert_eq!(parse_margin_mode("ISOLATED").unwrap(), MarginMode::Isolated);
        assert_eq!(parse_margin_mode("isolated").unwrap(), MarginMode::Isolated);
        assert_eq!(MarginMode::Isolated.internal_name(), "ISOLATED");
        assert_eq!(to_exchange_margin_mode("ISOLATED").unwrap(), "ISOLATED");
        assert_eq!(from_exchange_margin_mode("ISOLATED").unwrap(), "ISOLATED");
    }

    #[test]
    fn invalid_margin_mode_rejected_not_substituted() {
        for bad in [
            "",
            "CROS",
            "CROSS_MARGIN",
            "ISOLATE",
            "HEDGE",
            "MIXED",
            " CROSSEDX",
        ] {
            assert!(parse_margin_mode(bad).is_err(), "must reject {:?}", bad);
            assert!(to_exchange_margin_mode(bad).is_err());
        }
    }
}
