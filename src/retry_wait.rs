//! Training-only retry wall-clock compression. Retry decisions stay untouched.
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
    use super::sleep;
    use std::time::Duration;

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
