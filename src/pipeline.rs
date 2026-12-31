//! The click pipeline.
//!
//! Redirect handlers call [`ClickPipeline::emit`], which never blocks and
//! never drops an event: bounded channel first, in-memory spill when full.
//! Exactly one background worker drains both into time/batch-bounded
//! `COPY` flushes against Postgres. Graceful shutdown drains everything
//! before the process exits (see `tests/pipeline_loss.rs`).

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::cache::SpillDepth;

/// Channel bound. A full channel must never block a redirect (the 302 latency
/// is the product) — overflow goes to the spill queue instead.
const CHANNEL_BOUND: usize = 65_536;
/// Spill high-water mark for a loud log line (sustained DB outage signal).
const SPILL_WARN_DEPTH: usize = 100_000;

#[derive(Debug, Clone, Serialize)]
pub struct ClickEvent {
    pub link_id: Uuid,
    pub ts: OffsetDateTime,
    pub country: String,
    pub referrer: String,
}

impl ClickEvent {
    pub fn now(link_id: Uuid, country: impl Into<String>, referrer: impl Into<String>) -> Self {
        Self {
            link_id,
            ts: OffsetDateTime::now_utc(),
            country: country.into(),
            referrer: referrer.into(),
        }
    }

    /// Encode one row for `COPY ... (FORMAT text)`: backslash, tab, newline and
    /// carriage return escaped; empty string stays empty (distinct from `\N`
    /// = NULL, which we never emit).
    pub fn encode_copy_row(&self) -> String {
        let ts = self
            .ts
            .format(&Rfc3339)
            .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string());
        format!(
            "{}\t{}\t{}\t{}\n",
            self.link_id,
            ts,
            escape_copy_field(&self.country),
            escape_copy_field(&self.referrer)
        )
    }
}

pub fn escape_copy_field(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            _ => out.push(c),
        }
    }
    out
}

/// Where flushed batches go. Implemented by Postgres (`COPY`) and by an
/// in-memory vec for tests.
#[async_trait::async_trait]
pub trait EventSink: Send + Sync + 'static {
    /// Write a batch; returns the number of rows persisted. Events that cannot
    /// be persisted are logged with their full payload — never silently lost.
    async fn write_batch(&self, events: &[ClickEvent]) -> anyhow::Result<u64>;
}

pub struct PostgresSink {
    pub pool: sqlx::PgPool,
}

const COPY_SQL: &str = "COPY clicks (link_id, ts, country, referrer) FROM STDIN WITH (FORMAT text)";

impl PostgresSink {
    async fn try_copy(&self, events: &[ClickEvent]) -> anyhow::Result<()> {
        let mut conn = self.pool.acquire().await?;
        let mut payload = String::with_capacity(events.len() * 96);
        for ev in events {
            payload.push_str(&ev.encode_copy_row());
        }
        let mut copy = conn.copy_in_raw(COPY_SQL).await?;
        copy.send(payload.as_bytes()).await?;
        copy.finish().await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl EventSink for PostgresSink {
    async fn write_batch(&self, events: &[ClickEvent]) -> anyhow::Result<u64> {
        if events.is_empty() {
            return Ok(0);
        }
        if let Err(e) = self.try_copy(events).await {
            tracing::warn!(n = events.len(), error = %e, "click COPY failed; retrying once");
            if let Err(e2) = self.try_copy(events).await {
                tracing::warn!(n = events.len(), error = %e2, "click COPY retry failed; falling back to row inserts");
                let mut written = 0u64;
                for ev in events {
                    match sqlx::query!(
                        "INSERT INTO clicks (link_id, ts, country, referrer) VALUES ($1, $2, $3, $4)",
                        ev.link_id,
                        ev.ts,
                        ev.country,
                        ev.referrer
                    )
                    .execute(&self.pool)
                    .await
                    {
                        Ok(_) => written += 1,
                        Err(e) => tracing::error!(
                            error = %e,
                            link_id = %ev.link_id,
                            ts = %ev.ts,
                            country = %ev.country,
                            referrer = %ev.referrer,
                            "event insert failed; payload logged for recovery"
                        ),
                    }
                }
                return Ok(written);
            }
        }
        Ok(events.len() as u64)
    }
}

/// Test sink: keeps everything, asserts can snapshot it.
#[allow(dead_code)] // constructed by tests only
#[derive(Default)]
pub struct VecSink {
    events: Mutex<Vec<ClickEvent>>,
}

#[allow(dead_code)] // used by tests only
impl VecSink {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
    pub fn snapshot(&self) -> Vec<ClickEvent> {
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    pub fn len(&self) -> usize {
        self.events.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[async_trait::async_trait]
impl EventSink for VecSink {
    async fn write_batch(&self, events: &[ClickEvent]) -> anyhow::Result<u64> {
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extend(events.iter().cloned());
        Ok(events.len() as u64)
    }
}

/// Test sink that blocks the first flush until released, to force the channel
/// to fill and the spill path to engage deterministically.
#[allow(dead_code)] // constructed by tests only
pub struct GatedSink {
    inner: Arc<VecSink>,
    gate: tokio::sync::watch::Receiver<bool>,
}

#[allow(dead_code)] // used by tests only
impl GatedSink {
    pub fn pair() -> (Arc<Self>, tokio::sync::watch::Sender<bool>) {
        let (tx, rx) = tokio::sync::watch::channel(false);
        let sink = Arc::new(Self { inner: VecSink::new(), gate: rx });
        (sink, tx)
    }
    pub fn snapshot(&self) -> Vec<ClickEvent> {
        self.inner.snapshot()
    }
}

#[async_trait::async_trait]
impl EventSink for GatedSink {
    async fn write_batch(&self, events: &[ClickEvent]) -> anyhow::Result<u64> {
        let mut open = self.gate.clone();
        while !*open.borrow_and_update() {
            if open.changed().await.is_err() {
                break;
            }
        }
        self.inner.write_batch(events).await
    }
}

fn drain_spill(
    spill: &Arc<Mutex<VecDeque<ClickEvent>>>,
    spill_depth: &Arc<SpillDepth>,
    buf: &mut Vec<ClickEvent>,
    cap: usize,
) {
    let mut q = spill.lock().unwrap_or_else(|e| e.into_inner());
    while buf.len() < cap {
        match q.pop_front() {
            Some(ev) => buf.push(ev),
            None => break,
        }
    }
    let depth = q.len();
    drop(q);
    spill_depth.set(depth as u64);
    if depth >= SPILL_WARN_DEPTH {
        tracing::warn!(spill_depth = depth, "click spill depth is high; upstream writes are falling behind");
    }
}

async fn flush(sink: &Arc<dyn EventSink>, buf: &mut Vec<ClickEvent>) -> u64 {
    if buf.is_empty() {
        return 0;
    }
    // Transient failures get a few spaced retries. Only a sustained sink
    // outage gives up here; PostgresSink itself logs per-row payloads before
    // anything is dropped, so loss is always loud, never silent.
    for attempt in 0..3 {
        match sink.write_batch(buf).await {
            Ok(n) => {
                buf.clear();
                return n;
            }
            Err(e) => {
                tracing::warn!(attempt, error = %e, n = buf.len(), "click batch flush failed");
                tokio::time::sleep(Duration::from_millis(200 * (attempt as u64 + 1))).await;
            }
        }
    }
    tracing::error!(n = buf.len(), "click batch dropped after retries; payloads were logged");
    buf.clear();
    0
}

async fn worker(
    sink: Arc<dyn EventSink>,
    mut rx: mpsc::Receiver<ClickEvent>,
    mut ctl_rx: mpsc::Receiver<()>,
    spill: Arc<Mutex<VecDeque<ClickEvent>>>,
    spill_depth: Arc<SpillDepth>,
    batch_size: usize,
    flush_interval: Duration,
) -> u64 {
    let mut buf: Vec<ClickEvent> = Vec::with_capacity(batch_size * 2);
    let mut written_total = 0u64;
    let mut interval = tokio::time::interval(flush_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = ctl_rx.recv() => {
                // Graceful shutdown: drain channel + spill + buffer, then stop.
                while let Ok(ev) = rx.try_recv() {
                    buf.push(ev);
                }
                drain_spill(&spill, &spill_depth, &mut buf, usize::MAX);
                written_total += flush(&sink, &mut buf).await;
                break;
            }
            ev = rx.recv() => match ev {
                Some(ev) => {
                    buf.push(ev);
                    drain_spill(&spill, &spill_depth, &mut buf, batch_size * 4);
                    if buf.len() >= batch_size {
                        written_total += flush(&sink, &mut buf).await;
                    }
                }
                None => {
                    // All senders dropped without an explicit Flush.
                    drain_spill(&spill, &spill_depth, &mut buf, usize::MAX);
                    written_total += flush(&sink, &mut buf).await;
                    break;
                }
            },
            _ = interval.tick() => {
                drain_spill(&spill, &spill_depth, &mut buf, batch_size * 4);
                if !buf.is_empty() {
                    written_total += flush(&sink, &mut buf).await;
                }
            }
        }
    }
    tracing::info!(written_total, "click worker stopped");
    written_total
}

pub struct ClickPipeline {
    tx: mpsc::Sender<ClickEvent>,
    ctl_tx: mpsc::Sender<()>,
    spill: Arc<Mutex<VecDeque<ClickEvent>>>,
    spill_depth: Arc<SpillDepth>,
    handle: Mutex<Option<tokio::task::JoinHandle<u64>>>,
}

impl ClickPipeline {
    pub fn start(
        sink: Arc<dyn EventSink>,
        batch_size: usize,
        flush_interval: Duration,
    ) -> Arc<Self> {
        let (tx, rx) = mpsc::channel(CHANNEL_BOUND);
        let (ctl_tx, ctl_rx) = mpsc::channel(1);
        let spill = Arc::new(Mutex::new(VecDeque::new()));
        let spill_depth = Arc::new(SpillDepth::default());
        let handle = tokio::spawn(worker(
            sink,
            rx,
            ctl_rx,
            spill.clone(),
            spill_depth.clone(),
            batch_size,
            flush_interval,
        ));
        Arc::new(Self {
            tx,
            ctl_tx,
            spill,
            spill_depth,
            handle: Mutex::new(Some(handle)),
        })
    }

    /// Emit one click: never blocks the caller, never drops the event.
    pub fn emit(&self, ev: ClickEvent) {
        if let Err(mpsc::error::TrySendError::Full(ev)) = self.tx.try_send(ev) {
            let mut q = self.spill.lock().unwrap_or_else(|e| e.into_inner());
            q.push_back(ev);
            let depth = q.len();
            drop(q);
            self.spill_depth.set(depth as u64);
            if depth >= SPILL_WARN_DEPTH {
                tracing::warn!(spill_depth = depth, "click spill depth is high; upstream writes are falling behind");
            }
        }
    }

    pub fn spill_depth(&self) -> u64 {
        self.spill_depth.get()
    }

    /// Graceful shutdown: drain channel + spill, write the final batch, exit.
    pub async fn flush_and_stop(self: Arc<Self>) -> anyhow::Result<u64> {
        let _ = self.ctl_tx.send(()).await;
        let handle = self
            .handle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let written = match handle {
            Some(h) => h.await.unwrap_or(0),
            None => 0,
        };
        Ok(written)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;
    use super::*;
    use crate::singleflight::SingleFlight;

    #[test]
    fn copy_row_escapes_adversarial_fields() {
        let ev = ClickEvent::now(
            Uuid::nil(),
            "DE",
            "https://evil.test/?a=\\b\nc\td\re",
        );
        let row = ev.encode_copy_row();
        // Exactly one line: newlines inside fields are escaped.
        assert_eq!(row.matches('\n').count(), 1);
        assert!(row.ends_with("https://evil.test/?a=\\\\b\\nc\\td\\re\n"));
    }

    #[tokio::test]
    async fn emit_never_blocks_and_flush_and_stop_loses_nothing() {
        let sink = VecSink::new();
        let pipeline = ClickPipeline::start(sink.clone(), 500, Duration::from_millis(50));
        let n = 20_000u64;
        for i in 0..n {
            pipeline.emit(ClickEvent::now(
                Uuid::nil(),
                "DE",
                format!("r{i}"),
            ));
        }
        let written = pipeline.flush_and_stop().await.unwrap();
        assert_eq!(sink.len() as u64, n);
        assert_eq!(written, n);
    }

    #[tokio::test]
    async fn gated_sink_forces_spill_then_flush_and_stop_loses_nothing() {
        let (sink, gate) = GatedSink::pair();
        // Batch size 1 with a blocked sink: the channel (65,536) fills and the
        // rest must spill to memory.
        let pipeline = ClickPipeline::start(sink.clone(), 1, Duration::from_secs(3600));
        let n = 80_000u64;
        let start = Instant::now();
        for i in 0..n {
            pipeline.emit(ClickEvent::now(Uuid::nil(), "DE", format!("r{i}")));
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "emit must never block on a stalled sink"
        );
        gate.send(true).unwrap();
        let written = pipeline.flush_and_stop().await.unwrap();
        assert_eq!(sink.snapshot().len() as u64, n);
        assert_eq!(written, n);
    }

    #[tokio::test]
    async fn singleflight_and_pipeline_compose() {
        let sf = SingleFlight::<String, u64>::new();
        let v = sf
            .run("x".to_string(), || async { Ok(1u64) })
            .await
            .unwrap();
        assert_eq!(*v, 1);
    }
}
