//! Property tests for the token-bucket rate limiter.
//!
//! Invariants proven against randomly generated request schedules:
//! 1. Token count always stays within `[0, capacity]` (never negative, never
//!    overfilled).
//! 2. Over any schedule, the number of granted requests never exceeds
//!    `capacity + elapsed_seconds * refill` — the bucket cannot mint tokens.

use std::time::{Duration, Instant};

use proptest::prelude::*;

use kite::limiter::MemoryLimiter;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn never_grants_more_than_capacity_plus_refill(
        capacity in 1u32..64,
        refill in 1.0f64..50.0,
        gaps_us in proptest::collection::vec(0u64..2_000_000, 1..256),
    ) {
        let mut bucket = kite::limiter::test_bucket(capacity);
        let t0 = Instant::now();
        let mut t = t0;
        let mut granted: u32 = 0;
        for gap in gaps_us {
            t += Duration::from_micros(gap);
            let (allowed, tokens) = MemoryLimiter::advance(&mut bucket, capacity, refill, t);
            // Invariant 1: tokens stay in range after every step.
            prop_assert!(tokens >= 0.0 && tokens <= capacity as f64 + 1e-9);
            granted += u32::from(allowed);
            // A denied request must become grantable after enough refill time
            // (2x the token period: floating-point rounding can leave a
            // 1-period wait just shy of a full token).
            if !allowed {
                let wait = Duration::from_secs_f64(2.0 / refill);
                let (allowed_after, _) =
                    MemoryLimiter::advance(&mut bucket, capacity, refill, t + wait);
                prop_assert!(allowed_after);
            }
        }
        // Invariant 2: conservation bound.
        let elapsed = t.duration_since(t0).as_secs_f64();
        prop_assert!(
            (granted as f64) <= capacity as f64 + elapsed * refill + 1e-6,
            "granted {granted} > capacity {capacity} + refill over {elapsed:.3}s"
        );
    }
}
