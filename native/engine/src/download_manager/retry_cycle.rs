//! The store charges a plan once. A wakeup validates that same charge, not the next one.
use super::INTERCEPT_RETRY_LIMIT;
use crate::db::retry_cycle::{Budget, Charge};

const ROUTES: u8 = 0b111; // Direct, manual proxy, system proxy.

#[derive(Clone, Copy)]
enum Check {
    Plan,
    Wake,
}

impl Check {
    fn within(self, used: u32, limit: u32) -> bool {
        match self {
            Self::Plan => used < limit,
            Self::Wake => used != 0 && used <= limit,
        }
    }

    fn permits(self, budget: &Budget, charge: Charge, max: i32) -> bool {
        let automatic = || match max {
            -1 => matches!(self, Self::Plan) || budget.auto != 0,
            1.. => self.within(budget.auto, max as u32),
            _ => false,
        };
        let intercept = || self.within(budget.intercept, INTERCEPT_RETRY_LIMIT);
        match charge {
            Charge::Manual => matches!(self, Self::Plan),
            _ if budget.blocked => false,
            Charge::Auto => automatic(),
            Charge::Intercept => !budget.recording && intercept(),
            Charge::RecordingIntercept => budget.recording && intercept() && automatic(),
            Charge::ResolverRoutes(mask) => {
                matches!(self, Self::Plan)
                    && mask != 0
                    && mask & !ROUTES == 0
                    && budget.routes & mask == 0
            }
            Charge::Route(mask) => {
                // The planner passes only newly visited bits, including the origin on first use.
                mask != 0
                    && mask & !ROUTES == 0
                    && match self {
                        Self::Plan => budget.routes & mask == 0,
                        Self::Wake => budget.routes & mask == mask,
                    }
            }
            // Reopening a recording may repeat the start marker without buying another attempt.
            Charge::Block | Charge::RecordingStart => matches!(self, Self::Plan),
            Charge::RecordingDebit => matches!(self, Self::Plan) && budget.recording && automatic(),
        }
    }
}

pub(super) fn allows(budget: &Budget, charge: Charge, max: i32) -> bool {
    Check::Plan.permits(budget, charge, max)
}

pub(super) fn allows_wakeup(budget: &Budget, charge: Charge, max: i32) -> bool {
    Check::Wake.permits(budget, charge, max)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_already_charged_ticket_can_use_the_last_attempt() {
        let mut budget = Budget::default();
        for max in [-2, 0] {
            assert!(!allows(&budget, Charge::Auto, max));
        }
        assert!(!allows_wakeup(&budget, Charge::Auto, -1));
        assert!(allows(&budget, Charge::Auto, 1));
        budget.auto = 1;
        assert!(!allows(&budget, Charge::Auto, 1));
        assert!(allows_wakeup(&budget, Charge::Auto, 1));
        assert!(!allows_wakeup(&budget, Charge::Auto, 0));
        budget.auto = u32::MAX;
        assert!(allows(&budget, Charge::Auto, -1));
        assert!(allows_wakeup(&budget, Charge::Auto, -1));
        assert!(!allows_wakeup(&budget, Charge::Auto, i32::MAX));
    }

    #[test]
    fn recording_interceptors_need_both_balances_and_cannot_use_the_ordinary_path() {
        let mut budget = Budget {
            auto: 1,
            intercept: INTERCEPT_RETRY_LIMIT - 1,
            ..Budget::default()
        };
        assert!(allows(&budget, Charge::Intercept, 0));
        assert!(!allows(&budget, Charge::RecordingIntercept, 2));
        assert!(!allows(&budget, Charge::RecordingDebit, 2));
        assert!(allows(&budget, Charge::RecordingStart, 0));
        budget.recording = true;
        assert!(!allows(&budget, Charge::Intercept, -1));
        assert!(!allows(&budget, Charge::RecordingIntercept, 1));
        assert!(allows(&budget, Charge::RecordingIntercept, 2));
        assert!(allows(&budget, Charge::RecordingDebit, 2));
        assert!(!allows_wakeup(&budget, Charge::RecordingDebit, 2));
        budget.auto = 2;
        budget.intercept = INTERCEPT_RETRY_LIMIT;
        assert!(allows(&budget, Charge::RecordingStart, 2));
        assert!(!allows_wakeup(&budget, Charge::RecordingStart, 2));
        assert!(!allows(&budget, Charge::RecordingDebit, 2));
        assert!(!allows(&budget, Charge::RecordingIntercept, -1));
        assert!(!allows_wakeup(&budget, Charge::RecordingIntercept, 1));
        assert!(allows_wakeup(&budget, Charge::RecordingIntercept, 2));
    }

    #[test]
    fn route_changes_require_new_paths_not_automatic_credit() {
        let mut budget = Budget::default();
        assert!(allows(&budget, Charge::Route(0b011), 0));
        budget.routes = 0b011;
        assert!(allows_wakeup(&budget, Charge::Route(0b011), 0));
        assert!(!allows_wakeup(&budget, Charge::Route(0b110), 0));
        for mask in [0, 1, 2, 3, 5, 8] {
            assert!(!allows(&budget, Charge::Route(mask), -1));
        }
        assert!(allows(&budget, Charge::Route(4), 0));
    }

    #[test]
    fn only_manual_takeover_can_reopen_a_blocked_cycle() {
        let budget = Budget {
            blocked: true,
            auto: 1,
            intercept: 1,
            ..Budget::default()
        };
        for charge in [
            Charge::Auto,
            Charge::Intercept,
            Charge::RecordingIntercept,
            Charge::Route(1),
            Charge::RecordingStart,
            Charge::RecordingDebit,
        ] {
            assert!(!allows(&budget, charge, -1));
            assert!(!allows_wakeup(&budget, charge, -1));
        }
        assert!(allows(&budget, Charge::Manual, 0));
        assert!(!allows_wakeup(&budget, Charge::Manual, -1));
    }
}
