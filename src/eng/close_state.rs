//! Explicit position close state machine.
//!
//!   OPEN -> CLOSE_INTENT_PERSISTED -> CLOSE_PENDING -> CLOSE_PARTIALLY_FILLED
//!        -> CLOSE_CONFIRMED -> CLOSED
//!   with explicit branches for CLOSE_FAILED, CLOSE_UNKNOWN and RECONCILIATION_REQUIRED.
//!
//! Persisted on `xt::Position::close_state` (additive, legacy empty => OPEN). Invalid transitions
//! return an error and never discard state.
use std::fmt;

pub const OPEN: &str = "";
pub const CLOSE_INTENT_PERSISTED: &str = "CLOSE_INTENT_PERSISTED";
pub const CLOSE_PENDING: &str = "CLOSE_PENDING";
/// Some quantity of the close order executed, but the position is not fully closed and the
/// remainder still needs closing (possibly by another order).
pub const CLOSE_PARTIALLY_FILLED: &str = "CLOSE_PARTIALLY_FILLED";
pub const CLOSE_CONFIRMED: &str = "CLOSE_CONFIRMED";
/// Terminal: position removed from the book (set transiently before deletion).
pub const CLOSED: &str = "CLOSED";
pub const CLOSE_FAILED: &str = "CLOSE_FAILED";
pub const CLOSE_UNKNOWN: &str = "CLOSE_UNKNOWN";
pub const RECONCILIATION_REQUIRED: &str = "RECONCILIATION_REQUIRED";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransitionError {
    pub from: String,
    pub to: String,
}

impl fmt::Display for TransitionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid close state transition {:?} -> {:?}",
            self.from, self.to
        )
    }
}
impl std::error::Error for TransitionError {}

fn ok_from(state: &str, to: &str) -> bool {
    match state {
        OPEN => matches!(to, CLOSE_INTENT_PERSISTED),
        // persistence of the intent succeeded but the exchange request has not been confirmed
        CLOSE_INTENT_PERSISTED => matches!(
            to,
            CLOSE_PENDING
                | CLOSE_FAILED
                | CLOSE_UNKNOWN
                | CLOSE_PARTIALLY_FILLED
                | RECONCILIATION_REQUIRED
        ),
        CLOSE_PENDING => matches!(
            to,
            CLOSE_CONFIRMED
                | CLOSE_PARTIALLY_FILLED
                | CLOSE_FAILED
                | CLOSE_UNKNOWN
                | RECONCILIATION_REQUIRED
                | CLOSED
        ),
        // a partial fill leaves the remainder open: the close intent ends (position open) and a
        // new close may be issued, or reconciliation resolves the rest
        CLOSE_PARTIALLY_FILLED => matches!(
            to,
            OPEN | CLOSE_INTENT_PERSISTED
                | CLOSE_FAILED
                | CLOSE_UNKNOWN
                | CLOSE_CONFIRMED
                | RECONCILIATION_REQUIRED
        ),
        // confirmed fill booked -> position closed; partial fills lead back to OPEN/CLOSE_PENDING
        CLOSE_CONFIRMED => matches!(
            to,
            CLOSED
                | CLOSE_PENDING
                | CLOSE_PARTIALLY_FILLED
                | RECONCILIATION_REQUIRED
                | CLOSE_FAILED
        ),
        // a failed close can be retried (new intent) or escalated
        CLOSE_FAILED => matches!(to, OPEN | CLOSE_INTENT_PERSISTED | RECONCILIATION_REQUIRED),
        // unknown outcome stays explicitly unresolved until reconciliation resolves it
        CLOSE_UNKNOWN => matches!(
            to,
            CLOSE_PENDING
                | CLOSE_PARTIALLY_FILLED
                | CLOSE_CONFIRMED
                | CLOSE_FAILED
                | RECONCILIATION_REQUIRED
        ),
        RECONCILIATION_REQUIRED => matches!(
            to,
            CLOSE_PENDING
                | CLOSE_PARTIALLY_FILLED
                | CLOSE_CONFIRMED
                | CLOSE_FAILED
                | CLOSE_UNKNOWN
                | CLOSE_INTENT_PERSISTED
        ),
        // legacy/terminal
        CLOSED => false,
        _ => matches!(to, CLOSE_INTENT_PERSISTED | RECONCILIATION_REQUIRED),
    }
}

/// Validates and returns the new state (pure; caller persists it).
pub fn transition(from: &str, to: &str) -> Result<String, TransitionError> {
    if ok_from(from, to) {
        Ok(to.to_string())
    } else {
        Err(TransitionError {
            from: from.to_string(),
            to: to.to_string(),
        })
    }
}

pub fn is_open_close_state(s: &str) -> bool {
    s == OPEN
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_happy_path() {
        let s = transition(OPEN, CLOSE_INTENT_PERSISTED).unwrap();
        let s = transition(&s, CLOSE_PENDING).unwrap();
        let s = transition(&s, CLOSE_CONFIRMED).unwrap();
        let s = transition(&s, CLOSED).unwrap();
        assert_eq!(s, CLOSED);
    }

    #[test]
    fn partial_fill_path() {
        let s = transition(CLOSE_PENDING, CLOSE_PARTIALLY_FILLED).unwrap();
        let s = transition(&s, OPEN).unwrap();
        let s = transition(&s, CLOSE_INTENT_PERSISTED).unwrap();
        assert_eq!(s, CLOSE_INTENT_PERSISTED);
        // partial -> close_confirmed reachable when the remainder fills on the same order
        assert!(transition(CLOSE_PARTIALLY_FILLED, CLOSE_CONFIRMED).is_ok());
    }

    #[test]
    fn invalid_transitions_error() {
        assert!(transition(OPEN, CLOSE_PENDING).is_err());
        assert!(transition(OPEN, CLOSE_CONFIRMED).is_err());
        assert!(transition(OPEN, CLOSE_PARTIALLY_FILLED).is_err());
        assert!(transition(OPEN, CLOSED).is_err());
        assert!(transition(CLOSE_INTENT_PERSISTED, CLOSED).is_err());
        assert!(transition(CLOSE_INTENT_PERSISTED, CLOSE_CONFIRMED).is_err());
        assert!(transition(CLOSED, OPEN).is_err());
        assert!(transition(CLOSED, CLOSE_PARTIALLY_FILLED).is_err());
        assert!(transition(CLOSE_FAILED, CLOSE_CONFIRMED).is_err());
        assert!(transition(CLOSE_UNKNOWN, OPEN).is_err());
    }

    #[test]
    fn branch_states_reachable() {
        assert!(transition(CLOSE_INTENT_PERSISTED, CLOSE_FAILED).is_ok());
        assert!(transition(CLOSE_PENDING, CLOSE_UNKNOWN).is_ok());
        assert!(transition(CLOSE_UNKNOWN, CLOSE_CONFIRMED).is_ok());
        assert!(transition(CLOSE_PENDING, RECONCILIATION_REQUIRED).is_ok());
        assert!(transition(CLOSE_FAILED, CLOSE_INTENT_PERSISTED).is_ok());
    }
}
