//! Per-request backoff admission. Only the training timer compresses wall time.
use std::time::Duration;

const LONG_BUDGET: Duration = Duration::from_secs(1_800);
const LONG_CAP: Duration = Duration::from_millis(3_850);

pub(crate) enum Budget {
    Attempts(usize),
    Long { scheduled: Duration, center: Duration },
}

impl Budget {
    pub(crate) fn new(limit: Option<usize>) -> Self {
        match limit {
            Some(n) => Self::Attempts(n),
            None => Self::Long {
                scheduled: Duration::ZERO,
                center: Duration::from_millis(350),
            },
        }
    }

    pub(crate) fn progress(&self, send: usize) -> String {
        match self {
            Self::Attempts(n) => format!("{send}/{n}"),
            Self::Long { scheduled, .. } => format!(
                "{send} ({:.3}/{}s backoff scheduled)",
                scheduled.as_secs_f64(),
                LONG_BUDGET.as_secs()
            ),
        }
    }

    pub(crate) fn schedule_if(&mut self, eligible: bool, attempt: usize) -> Option<Duration> {
        if !eligible {
            return None;
        }
        self.schedule(attempt, 1)
    }

    /// The ordinary index is zero-based. Long mode instead advances once per
    /// scheduled wait, even across different failure causes or readiness resets.
    pub(crate) fn schedule(&mut self, attempt: usize, multiplier: u32) -> Option<Duration> {
        match self {
            Self::Attempts(n) => (attempt < n.saturating_sub(1))
                .then(|| crate::retry_delay(attempt) * multiplier),
            Self::Long { scheduled, center } => {
                Self::reserve(scheduled, center, multiplier, fastrand::f64())
            }
        }
    }

    fn reserve(
        scheduled: &mut Duration,
        center: &mut Duration,
        multiplier: u32,
        sample: f64,
    ) -> Option<Duration> {
        // Cap the center before asymmetric jitter. Charge the actual requested
        // sleep, including a transport overload multiplier, not the nominal delay.
        let delay = center.mul_f64(0.50 + 0.65 * sample) * multiplier;
        let total = scheduled.checked_add(delay)?;
        if total > LONG_BUDGET {
            return None;
        }
        *scheduled = total;
        *center = (*center * 2).min(LONG_CAP);
        Some(delay)
    }
}

// Distinct non-inlined leaves return the same concrete timer type so removing
// the training cfg does not change shared async future layouts/control flow.
#[cfg(not(souffle_profile_generate))]
pub(crate) use ordinary::sleep;
#[cfg(souffle_profile_generate)]
pub(crate) use training::sleep;

#[cfg(souffle_profile_generate)]
mod training {
    #[inline(never)]
    pub(crate) fn sleep(delay: std::time::Duration) -> tokio::time::Sleep {
        tokio::time::sleep(delay.min(std::time::Duration::from_millis(1)))
    }
}

#[cfg(not(souffle_profile_generate))]
mod ordinary {
    #[inline(never)]
    pub(crate) fn sleep(delay: std::time::Duration) -> tokio::time::Sleep {
        tokio::time::sleep(delay)
    }
}

#[cfg(test)]
mod tests {
    use super::{sleep, Budget};
    use std::time::Duration;

    #[test]
    fn souffle_stubborn_jitter_and_complete_sleep_budgets() {
        // Lower edge, midpoint, upper edge of the uniform jitter interval.
        // These are microseconds; no wall clock, timer rounding or lucky RNG.
        for (sample, ramp, sleeps, total) in [
            (0.0, [175_000, 350_000, 700_000, 1_400_000, 1_925_000], 937, 1_798_650_000),
            (0.5, [288_750, 577_500, 1_155_000, 2_310_000, 3_176_250], 569, 1_798_912_500),
            (1.0, [402_500, 805_000, 1_610_000, 3_220_000, 4_427_500], 409, 1_799_175_000),
        ] {
            let Budget::Long { mut scheduled, mut center } = Budget::new(None) else {
                panic!("expected long backoff");
            };
            for i in 0usize..sleeps {
                let delay = Budget::reserve(&mut scheduled, &mut center, 1, sample);
                assert_eq!(delay, Some(Duration::from_micros(ramp[i.min(4)])));
            }
            assert_eq!(scheduled, Duration::from_micros(total));
            assert_eq!(Budget::reserve(&mut scheduled, &mut center, 1, sample), None);
            assert_eq!(scheduled, Duration::from_micros(total));
        }
    }

    #[test]
    fn souffle_stubborn_charges_the_exact_sleep_or_stops_without_clipping() {
        let mut center = Duration::from_millis(3_850);
        let end = Duration::from_secs(1_800);
        let doubled = Duration::from_millis(3_850); // 50% jitter floor, then overload x2.
        let mut spent = end - doubled + Duration::from_nanos(1);
        assert_eq!(Budget::reserve(&mut spent, &mut center, 2, 0.0), None);
        assert_eq!(spent, end - doubled + Duration::from_nanos(1));
        spent = end - doubled;
        assert_eq!(Budget::reserve(&mut spent, &mut center, 2, 0.0), Some(doubled));
        assert_eq!(spent, end);
        assert_eq!(Budget::reserve(&mut spent, &mut center, 1, 0.0), None);
    }

    #[test]
    fn souffle_stubborn_is_request_local_and_only_charges_admitted_delays() {
        let mut first = Budget::new(None);
        let mut second = Budget::new(None);
        assert_eq!(first.schedule_if(false, 0), None);
        let mut sum = Duration::ZERO;
        for i in 0..50 {
            // A change of failure cause may reset the legacy attempt index.
            let delay = first.schedule(0, if i % 2 == 0 { 1 } else { 2 }).unwrap();
            sum += delay;
            assert!(matches!(first, Budget::Long { scheduled, .. } if scheduled == sum));
        }
        assert!(sum > Duration::from_secs(40));
        let fresh = second.schedule(0, 1).unwrap();
        assert!((Duration::from_millis(175)..=Duration::from_micros(402_500)).contains(&fresh));
        let mut ordinary = Budget::new(Some(15));
        for i in 0..14 {
            let delay = ordinary.schedule(i, 1).unwrap();
            let scale = 1_u64 << i.min(4);
            assert!((Duration::from_millis(750 * scale)..=Duration::from_millis(1_250 * scale)).contains(&delay));
        }
        assert_eq!(ordinary.schedule(14, 1), None);
    }

    #[tokio::test]
    async fn retry_timer_uses_only_the_compiled_policy() {
        let before = tokio::time::Instant::now();
        let timer = sleep(Duration::from_secs(20));
        let remaining = timer.deadline().duration_since(before);
        if cfg!(souffle_profile_generate) {
            assert!(remaining >= Duration::from_millis(1));
            assert!(remaining < Duration::from_secs(1));
        } else {
            assert!(remaining >= Duration::from_secs(20));
            assert!(remaining < Duration::from_secs(21));
        }
    }
}
