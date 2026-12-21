//! Per-caller call limit. Kept in memory on purpose: counting in SQLite would spend
//! the daily row-write allowance, and losing the counters on restart is harmless.

use crate::usecase::Caller;
use std::collections::HashMap;

pub const PER_MINUTE: u32 = 60;

#[derive(Default)]
pub struct Limiter(HashMap<Caller, (i64, u32)>);

impl Limiter {
    /// Counts one call in the caller's current minute; false once the limit is passed.
    pub fn allow(&mut self, caller: Caller, now: i64) -> bool {
        let minute = now / 60;
        let slot = self.0.entry(caller).or_insert((minute, 0));
        if slot.0 != minute {
            *slot = (minute, 0);
        }
        slot.1 += 1;
        slot.1 <= PER_MINUTE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sixty_per_minute_per_caller() {
        let mut limiter = Limiter::default();
        let a = Caller::Participant(1);
        assert!((0..60).all(|_| limiter.allow(a, 120)));
        assert!(!limiter.allow(a, 179));
        assert!(limiter.allow(Caller::Participant(2), 179));
        assert!(limiter.allow(a, 180));
    }
}
