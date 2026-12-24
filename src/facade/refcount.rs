use core::sync::atomic::{AtomicU64, Ordering};

const PRODUCER_SHIFT: u32 = 32;
const CONSUMER_ONE: u64 = 1;
const PRODUCER_ONE: u64 = 1 << PRODUCER_SHIFT;
const COUNT_MASK: u64 = u32::MAX as u64;

/// A result indicating how many handles to a queue remain after dropping a producer or consumer.
///
/// The `LastOfKind` result indicates that, e.g., the dropped producer handle was the final producer
/// but there are still one or more remaining consumer handles.
/// The `LastOfAny` result indicates that the dropped handle was the final one and that the queue
/// has been de-allocated.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum DropResult {
    LastOfKind,
    LastOfAny,
}

/// Atomic reference counters for consumers (low 32 bits) and producers (high 32 bits).
///
/// Both counts are packed into a single atomic word so concurrent final drops of the last
/// consumer and last producer are strictly ordered and exactly one observes `LastOfAny`.
pub(crate) struct RefCounts {
    counts: AtomicU64,
}

impl Default for RefCounts {
    fn default() -> Self {
        Self { counts: AtomicU64::new(PRODUCER_ONE | CONSUMER_ONE) }
    }
}

impl RefCounts {
    /// Returns the current number of consumer threads.
    pub(crate) fn consumer_count(&self) -> usize {
        (self.counts.load(Ordering::Acquire) & COUNT_MASK) as usize
    }

    /// Increases the consumer thread counter.
    ///
    /// # Panics
    ///
    /// Panics, if the new count would exceed `max_consumers`.
    pub(crate) fn increase_consumer_count(&self, max_consumers: usize) {
        let prev = (self.counts.fetch_add(CONSUMER_ONE, Ordering::Relaxed) & COUNT_MASK) as usize;
        if prev >= max_consumers {
            self.counts.fetch_sub(CONSUMER_ONE, Ordering::Relaxed);
            panic!(
                "attempted to increase consumer count beyond safe limit of {} threads",
                max_consumers
            );
        }
    }

    /// Decreases the consumer thread counter and returns a result indicating how many producers
    /// and consumers still exist.
    ///
    /// If `None` is returned, there are still live producers **and** consumers.
    pub(crate) fn decrease_consumer_count(&self) -> Option<DropResult> {
        let prev = self.counts.fetch_sub(CONSUMER_ONE, Ordering::AcqRel);
        let prev_consumers = (prev & COUNT_MASK) as u32;
        let prev_producers = (prev >> PRODUCER_SHIFT) as u32;
        (prev_consumers == 1).then(|| match prev_producers == 0 {
            true => DropResult::LastOfAny,
            false => DropResult::LastOfKind,
        })
    }

    /// Returns the current number of producer threads.
    pub(crate) fn producer_count(&self) -> usize {
        (self.counts.load(Ordering::Acquire) >> PRODUCER_SHIFT) as usize
    }

    /// Increases the producer thread counter.
    ///
    /// # Panics
    ///
    /// Panics, if the new count would exceed `max_producers`.
    pub(crate) fn increase_producer_count(&self, max_producers: usize) {
        let prev = (self.counts.fetch_add(PRODUCER_ONE, Ordering::Relaxed) >> PRODUCER_SHIFT) as usize;
        if prev >= max_producers {
            self.counts.fetch_sub(PRODUCER_ONE, Ordering::Relaxed);
            panic!(
                "attempted to increase producer count beyond safe limit of {} threads",
                max_producers
            );
        }
    }

    /// Decreases the producer thread counter and returns a result indicating how many producers
    /// and consumers still exist.
    ///
    /// If `None` is returned, there are still live producers **and** consumers.
    pub(crate) fn decrease_producer_count(&self) -> Option<DropResult> {
        let prev = self.counts.fetch_sub(PRODUCER_ONE, Ordering::AcqRel);
        let prev_consumers = (prev & COUNT_MASK) as u32;
        let prev_producers = (prev >> PRODUCER_SHIFT) as u32;
        (prev_producers == 1).then(|| match prev_consumers == 0 {
            true => DropResult::LastOfAny,
            false => DropResult::LastOfKind,
        })
    }
}

#[cfg(test)]
mod tests {
    use alloc::sync::Arc;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    use super::{DropResult, RefCounts};

    #[test]
    fn concurrent_final_drops_return_last_of_any_once() {
        const ITERS: usize = 50_000;
        let counts = Arc::new(RefCounts::default());
        let phase = Arc::new(AtomicUsize::new(0));
        let worker_result = Arc::new(AtomicUsize::new(0));

        let counts_t = Arc::clone(&counts);
        let phase_t = Arc::clone(&phase);
        let res_t = Arc::clone(&worker_result);

        let handle = thread::spawn(move || {
            for i in 1..=ITERS {
                while phase_t.load(Ordering::Acquire) != i * 2 - 1 {
                    core::hint::spin_loop();
                }
                let encoded = match counts_t.decrease_producer_count() {
                    Some(DropResult::LastOfAny) => 2,
                    Some(DropResult::LastOfKind) => 1,
                    None => 0,
                };
                res_t.store(encoded, Ordering::Release);
                phase_t.store(i * 2, Ordering::Release);
            }
        });

        for i in 1..=ITERS {
            counts.counts.store(super::PRODUCER_ONE | super::CONSUMER_ONE, Ordering::Relaxed);
            phase.store(i * 2 - 1, Ordering::Release);
            let c_res = counts.decrease_consumer_count();
            while phase.load(Ordering::Acquire) != i * 2 {
                core::hint::spin_loop();
            }
            let p_res = match worker_result.load(Ordering::Acquire) {
                2 => Some(DropResult::LastOfAny),
                1 => Some(DropResult::LastOfKind),
                _ => None,
            };
            assert!(
                matches!(
                    (c_res, p_res),
                    (Some(DropResult::LastOfAny), Some(DropResult::LastOfKind))
                        | (Some(DropResult::LastOfKind), Some(DropResult::LastOfAny))
                ),
                "expected exactly one LastOfAny and one LastOfKind, got ({:?}, {:?})",
                c_res,
                p_res
            );
        }

        handle.join().unwrap();
    }
}
