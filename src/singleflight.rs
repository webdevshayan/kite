use std::future::Future;
use std::hash::Hash;
use std::sync::Arc;

use dashmap::DashMap;
use tokio::sync::OnceCell;

/// Collapse concurrent identical lookups into one execution.
///
/// Cache stampede protection: when a hot code's cache entry expires, hundreds
/// of concurrent redirects would each hit Postgres with the same SELECT. The
/// first caller starts the load; the others await the same in-flight cell.
///
/// Entries are removed as soon as their load settles, so the map only ever
/// holds genuinely in-flight lookups (bounded by concurrency) and failed loads
/// are naturally retriable by the next caller. Callers that awaited the same
/// cell keep working: the cell is `Arc`ed, so removal does not cancel them.
pub struct SingleFlight<K: Eq + Hash + Clone, T: Clone + Send + Sync + 'static> {
    inflight: DashMap<K, Arc<OnceCell<Arc<T>>>>,
}

impl<K: Eq + Hash + Clone, T: Clone + Send + Sync + 'static> Default for SingleFlight<K, T> {
    fn default() -> Self {
        Self {
            inflight: DashMap::new(),
        }
    }
}

impl<K: Eq + Hash + Clone, T: Clone + Send + Sync + 'static> SingleFlight<K, T> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of lookups currently in flight.
    #[allow(dead_code)]
    pub fn in_flight(&self) -> usize {
        self.inflight.len()
    }

    pub async fn run<F, Fut>(&self, key: K, load: F) -> anyhow::Result<Arc<T>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<T>> + Send,
    {
        let cell = self
            .inflight
            .entry(key.clone())
            .or_insert_with(|| Arc::new(OnceCell::const_new()))
            .clone();
        let result = cell
            .get_or_try_init(|| async move { load().await.map(Arc::new) })
            .await
            .cloned();
        // Settled: drop the entry so the map only holds in-flight lookups and
        // failures can be retried by the next caller.
        self.inflight.remove(&key);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn concurrent_callers_run_load_once() {
        let sf = Arc::new(SingleFlight::<String, u64>::new());
        let loads = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..64 {
            let sf = sf.clone();
            let loads = loads.clone();
            handles.push(tokio::spawn(async move {
                sf.run("k".to_string(), || async {
                    loads.fetch_add(1, Ordering::SeqCst);
                    // Make the load slow enough that everyone piles on.
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    Ok(42u64)
                })
                .await
                .unwrap()
            }));
        }
        for h in handles {
            let v = h.await.unwrap();
            assert_eq!(*v, 42);
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1);
        assert_eq!(sf.in_flight(), 0);
    }

    #[tokio::test]
    async fn failed_load_is_retriable() {
        let sf = SingleFlight::<String, u64>::new();
        let first = sf
            .run("k".to_string(), || async { Err(anyhow::anyhow!("boom")) })
            .await;
        assert!(first.is_err());
        let second = sf.run("k".to_string(), || async { Ok(7u64) }).await;
        assert_eq!(*second.unwrap(), 7);
    }
}
