//! Absolute progress snapshots shared with the other Queen SDKs.
use crate::{Error, Queen, Result};
use queen_protocol::Expiry;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ProgressStatus {
    Queued,
    Running,
    Retrying,
    Completed,
    Failed,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JobProgress {
    pub queue: String,
    pub class: String,
    pub status: ProgressStatus,
    pub attempt: u64,
    pub generation: u64,
    pub processed: Option<u64>,
    pub total: Option<u64>,
    pub phase: Option<String>,
    #[serde(default)]
    pub updated_at: String,
}

impl JobProgress {
    pub fn new(queue: &str, status: ProgressStatus, attempt: u64) -> Self {
        Self {
            class: queue.into(),
            queue: queue.into(),
            status,
            attempt,
            generation: 0,
            processed: None,
            total: None,
            phase: None,
            updated_at: String::new(),
        }
    }
}

fn key(id: &str) -> Result<String> {
    if !crate::uuid::is_valid_uuid(id) {
        return Err(Error::Invalid("job progress requires a UUID".into()));
    }
    Ok(format!("progress/v1/{}", id.to_ascii_lowercase()))
}

impl Queen {
    /// Read the latest snapshot with a read-only credential. None means absent or expired.
    pub async fn get_progress(
        &self,
        id: &str,
        namespace: Option<&str>,
    ) -> Result<Option<JobProgress>> {
        let row = self
            .kv()
            .get(namespace.unwrap_or("queen-metrics"), &key(id)?)
            .await?;
        if !row.found() {
            return Ok(None);
        }
        let snapshot = serde_json::from_value(row.value.unwrap_or_default())
            .map_err(|e| Error::Decode(e.to_string()))?;
        Ok(Some(snapshot))
    }

    /// False means a newer delivery or a closed attempt already owns the record.
    pub async fn report_progress(
        &self,
        id: &str,
        mut update: JobProgress,
        namespace: Option<&str>,
    ) -> Result<bool> {
        let key = key(id)?;
        let ns = namespace.unwrap_or("queen-metrics");
        const MAX: u64 = (1 << 53) - 1;
        if update.queue.is_empty()
            || update.generation > MAX
            || update.attempt > MAX
            || (update.status == ProgressStatus::Queued) != (update.attempt == 0)
            || update.total.unwrap_or(0) > MAX
            || update.processed.unwrap_or(0) > update.total.unwrap_or(MAX)
        {
            return Err(Error::Invalid("invalid job progress".into()));
        }
        update.updated_at = crate::js::iso(crate::js::now_ms());
        let mut snapshot =
            serde_json::to_value(&update).map_err(|e| Error::Invalid(e.to_string()))?;
        let mut expect = 0;
        let closing = !matches!(
            update.status,
            ProgressStatus::Running | ProgressStatus::Queued
        );
        let tries = if closing { 16 } else { 4 };
        for _ in 0..tries {
            let row = self
                .kv()
                .put(ns, &key, snapshot.clone(), Expiry::seconds(86400))
                .expect(expect)
                .send()
                .await?;
            if row.applied() {
                return Ok(true);
            }
            let old: JobProgress = serde_json::from_value(row.value.unwrap_or_default())
                .map_err(|e| Error::Decode(e.to_string()))?;
            let current = (old.generation, old.attempt);
            let next = (update.generation, update.attempt);
            if next < current || (next == current && old.status != ProgressStatus::Running) {
                return Ok(false);
            }
            if next == current {
                let processed = update.processed.or(old.processed);
                let total = update.total.or(old.total);
                let backwards =
                    matches!((update.processed, old.processed), (Some(n), Some(p)) if n < p);
                if backwards || matches!((processed, total), (Some(n), Some(t)) if n > t) {
                    if !closing {
                        return Ok(false);
                    }
                    snapshot["processed"] = old.processed.into();
                    snapshot["total"] = old.total.into();
                    snapshot["phase"] = old.phase.into();
                } else {
                    snapshot["processed"] = processed.into();
                    snapshot["total"] = total.into();
                    snapshot["phase"] = update
                        .phase
                        .as_ref()
                        .filter(|label| !label.is_empty())
                        .or(old.phase.as_ref())
                        .cloned()
                        .into();
                }
            }
            expect = row
                .version
                .filter(|n| *n > 0)
                .ok_or_else(|| Error::Decode("missing progress version".into()))?;
        }
        Err(Error::Invalid("concurrent job progress updates".into()))
    }
}
