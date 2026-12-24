//! Bounded in-process responses for guest catalog queries only.

use std::collections::{hash_map::DefaultHasher, HashMap};
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tokio::sync::Mutex as AsyncMutex;

const FLIGHTS: usize = 32;

/// Fixed-size, cancellation-safe single-flight locks. Untrusted distinct IDs
/// cannot grow the registry; collisions only serialize a bounded stripe.
pub(crate) struct Flights([AsyncMutex<()>; FLIGHTS]);

impl Flights {
    pub(crate) fn new() -> Self {
        Self(std::array::from_fn(|_| AsyncMutex::new(())))
    }

    pub(crate) async fn lock(&self, key: &str) -> tokio::sync::MutexGuard<'_, ()> {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        self.0[hasher.finish() as usize % FLIGHTS].lock().await
    }
}

pub(crate) struct PublicResponses<T> {
    entries: Mutex<HashMap<String, (Instant, Instant, T)>>,
    flights: Flights,
    ttl: Duration,
    capacity: usize,
}

impl<T: Clone> PublicResponses<T> {
    pub(crate) fn new(ttl: Duration, capacity: usize) -> Self {
        assert!(capacity > 0);
        Self {
            entries: Mutex::new(HashMap::new()),
            flights: Flights::new(),
            ttl,
            capacity,
        }
    }

    pub(crate) async fn get_or_load<E, F>(
        &self,
        key: String,
        flight_key: &str,
        usable: impl Fn(&T) -> bool,
        load: impl FnOnce() -> F,
    ) -> Result<T, E>
    where
        F: Future<Output = Result<T, E>>,
    {
        // Bounded lock stripes: waiters share successful results, without a
        // task or permanent lock entry per remote ID. Artists share one stripe
        // across pages so two requests cannot replace that artist's cursor chain.
        let _flight = self.flights.lock(flight_key).await;
        if let Some(value) = self.lookup(&key, &usable) {
            return Ok(value);
        }
        let value = load().await?;
        if usable(&value) {
            self.store(key, value.clone());
        }
        Ok(value)
    }

    fn lookup(&self, key: &str, usable: &impl Fn(&T) -> bool) -> Option<T> {
        let mut entries = self.entries.lock().unwrap();
        let hit = entries
            .get_mut(key)
            .filter(|(at, _, value)| at.elapsed() < self.ttl && usable(value))
            .map(|(_, last_used, value)| {
                *last_used = Instant::now();
                value.clone()
            });
        if hit.is_none() {
            entries.remove(key);
        }
        hit
    }

    fn store(&self, key: String, value: T) {
        let mut entries = self.entries.lock().unwrap();
        let now = Instant::now();
        entries.retain(|_, (at, _, _)| now.duration_since(*at) < self.ttl);
        if entries.len() >= self.capacity && !entries.contains_key(&key) {
            let oldest = entries
                .iter()
                .min_by_key(|(_, (_, last_used, _))| *last_used)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                entries.remove(&oldest);
            }
        }
        entries.insert(key, (now, now, value));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::poll_fn;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Poll;

    #[tokio::test]
    async fn simultaneous_reads_coalesce_and_reuse_one_success() {
        let cache = PublicResponses::new(Duration::from_secs(60), 2);
        let calls = AtomicUsize::new(0);
        let load = || async {
            let call = calls.fetch_add(1, Ordering::Relaxed);
            let mut waiting = true;
            poll_fn(|cx| {
                if std::mem::take(&mut waiting) {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
            Ok::<_, ()>(call)
        };
        let (a, b) = tokio::join!(
            cache.get_or_load("track".into(), "track", |_| true, load),
            cache.get_or_load("track".into(), "track", |_| true, load),
        );
        assert_eq!(a, Ok(0));
        assert_eq!(b, Ok(0));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn errors_and_unusable_responses_are_not_reused() {
        let cache = PublicResponses::new(Duration::from_secs(60), 2);
        let failed = cache
            .get_or_load(
                "track".into(),
                "track",
                |_| true,
                || async { Err("temporary") },
            )
            .await;
        assert_eq!(failed, Err("temporary"));
        assert!(cache.entries.lock().unwrap().is_empty());
        let large = cache
            .get_or_load(
                "track".into(),
                "track",
                |n| *n < 10,
                || async { Ok::<_, ()>(20) },
            )
            .await;
        assert_eq!(large, Ok(20));
        assert!(cache.entries.lock().unwrap().is_empty());
        let retry = cache
            .get_or_load(
                "track".into(),
                "track",
                |_| true,
                || async { Ok::<_, ()>(3) },
            )
            .await;
        assert_eq!(retry, Ok(3));
        assert_eq!(cache.lookup("track", &|_| true), Some(3));
    }

    #[test]
    fn expired_and_over_capacity_replies_are_evicted() {
        let cache = PublicResponses::new(Duration::from_secs(60), 2);
        cache.store("stale".into(), 0);
        cache.entries.lock().unwrap().get_mut("stale").unwrap().0 = Instant::now() - cache.ttl;
        assert_eq!(cache.lookup("stale", &|_| true), None);
        cache.store("oldest".into(), 1);
        cache.entries.lock().unwrap().get_mut("oldest").unwrap().1 -= Duration::from_secs(1);
        cache.store("second".into(), 2);
        cache.store("third".into(), 3);
        assert_eq!(cache.entries.lock().unwrap().len(), 2);
        assert_eq!(cache.lookup("oldest", &|_| true), None);
        assert_eq!(cache.lookup("second", &|_| true), Some(2));
        assert_eq!(cache.lookup("third", &|_| true), Some(3));
    }

    #[test]
    fn access_updates_eviction_order_but_not_expiry() {
        let cache = PublicResponses::new(Duration::from_secs(60), 2);
        cache.store("hot".into(), 1);
        cache.store("cold".into(), 2);
        let created = Instant::now() - Duration::from_secs(10);
        cache.entries.lock().unwrap().get_mut("hot").unwrap().0 = created;
        cache.entries.lock().unwrap().get_mut("cold").unwrap().1 -= Duration::from_secs(1);
        assert_eq!(cache.lookup("hot", &|_| true), Some(1));
        cache.store("new".into(), 3);
        assert_eq!(cache.lookup("cold", &|_| true), None);
        assert_eq!(cache.entries.lock().unwrap()["hot"].0, created);
    }
}
