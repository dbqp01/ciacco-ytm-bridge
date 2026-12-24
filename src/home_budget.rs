//! One deadline for optional enrichment while assembling a Home response.

use std::future::Future;
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
pub(crate) struct HomeEnrichmentBudget(Instant);

impl HomeEnrichmentBudget {
    pub(crate) fn new(duration: Duration) -> Self {
        Self(Instant::now() + duration)
    }

    pub(crate) async fn enrich_or<T, F>(
        self,
        enrich: impl FnOnce() -> F,
        fallback: impl FnOnce() -> T,
    ) -> T
    where
        F: Future<Output = T>,
    {
        let remaining = self.0.saturating_duration_since(Instant::now());
        if !remaining.is_zero() {
            if let Ok(rows) = tokio::time::timeout(remaining, enrich()).await {
                return rows;
            }
        }
        // No task is spawned: an expired request cannot fetch details later.
        fallback()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::future::{pending, ready};

    #[tokio::test]
    async fn a_slow_shelf_cannot_restart_the_deadline_for_later_rows() {
        let budget = HomeEnrichmentBudget::new(Duration::from_millis(20));
        let first = [("a", "Original A"), ("b", "Original B")];
        let second = [("c", "Original C"), ("d", "Original D")];
        let third = [("e", "Original E")];
        assert_eq!(budget.enrich_or(pending, || first).await, first);
        let started = Cell::new(0);
        let second_result = budget
            .enrich_or(
                || {
                    started.set(started.get() + 1);
                    ready([("unexpected", ""), ("unexpected", "")])
                },
                || second,
            )
            .await;
        assert_eq!(second_result, second);
        let third_result = budget
            .enrich_or(
                || {
                    started.set(started.get() + 1);
                    ready([("unexpected", "")])
                },
                || third,
            )
            .await;
        assert_eq!(third_result, third);
        assert_eq!(started.get(), 0, "expired shelves must not start a lookup");
    }

    #[tokio::test]
    async fn a_fast_shelf_keeps_enrichment_and_does_not_evaluate_fallback() {
        let budget = HomeEnrichmentBudget::new(Duration::from_secs(3));
        let enriched = [("a", "Original A", "Portada real"), ("b", "Original B", "")];
        assert_eq!(
            budget
                .enrich_or(|| ready(enriched), || panic!("unneeded fallback"))
                .await,
            enriched
        );
    }

    #[tokio::test]
    async fn dropping_in_flight_enrichment_drops_its_future_without_fallback() {
        struct Dropped<'a>(&'a Cell<bool>);
        impl Drop for Dropped<'_> {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }

        let started = Cell::new(false);
        let cancelled = Cell::new(false);
        let budget = HomeEnrichmentBudget::new(Duration::from_secs(3));
        let mut future = Box::pin(budget.enrich_or(
            || async {
                let _guard = Dropped(&cancelled);
                started.set(true);
                pending::<()>().await
            },
            || panic!("dropping the request is not a timeout"),
        ));
        std::future::poll_fn(|cx| {
            assert!(future.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        assert!(started.get());
        assert!(!cancelled.get());
        drop(future);
        assert!(cancelled.get());
    }
}
