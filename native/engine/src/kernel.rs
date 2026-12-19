pub(crate) mod delivery;

#[cfg(all(test, feature = "bt"))]
mod bt;
#[cfg(test)]
mod dash;
#[cfg(all(test, feature = "ed2k"))]
mod ed2k;
#[cfg(test)]
mod execution;
#[cfg(test)]
mod ftp;
#[cfg(test)]
mod hls;

// Only the delivery port is mounted by production hosts at this stage.
#[cfg(test)]
mod files;
#[cfg(test)]
mod http;
#[cfg(test)]
mod server;
#[cfg(test)]
mod state;
#[cfg(test)]
mod store;
#[cfg(test)]
mod tests;

#[cfg(test)]
use {
    anyhow::{Result, ensure},
    files::Files,
    state::{Phase, Record},
    std::{path::Path, time::Duration},
    store::Store,
    tokio_util::sync::CancellationToken,
    uuid::Uuid,
};

// One host owns the mount. Protocol adapters receive neither a path nor a database.
#[cfg(test)]
struct Kernel {
    store: Store,
    files: Files,
    client: reqwest::Client,
}

#[cfg(test)]
impl Kernel {
    async fn mount(root: &Path, client: reqwest::Client) -> Result<Self> {
        let store = Store::open(root).await?;
        let output = root.join("products");
        match std::fs::create_dir(&output) {
            Ok(()) => (),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
            Err(e) => return Err(e.into()),
        }
        Ok(Self {
            store,
            files: Files::open(output)?,
            client,
        })
    }

    async fn create(&mut self, op: Uuid, url: &str, name: &str) -> Result<Record> {
        let id = op.to_string();
        if let Some(record) = self.store.load(&id).await? {
            ensure!(
                record.url == url && record.name == name,
                "operation reused with different intent"
            );
            return Ok(record);
        }
        let mut record = Record {
            id,
            url: url.into(),
            name: name.into(),
            revision: 0,
            generation: 0,
            root: self.files.root()?,
            phase: Phase::Queued,
            offset: 0,
            representation: None,
            version: None,
        };
        self.files.paths(&record)?;
        self.store.save(&mut record).await?;
        Ok(record)
    }

    async fn recover(&mut self, id: &str) -> Result<Record> {
        let mut record = self
            .store
            .load(id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("unknown task"))?;
        match record.phase {
            Phase::Running => record.phase = Phase::Paused,
            Phase::Publishing => {
                record.version = Some(self.files.publish(&record)?);
                record.phase = Phase::Complete;
            }
            Phase::Deleting => {
                self.files.remove(&record)?;
                record.phase = Phase::Deleted;
            }
            _ => return Ok(record),
        }
        self.store.save(&mut record).await?;
        Ok(record)
    }

    async fn delete(&mut self, id: &str) -> Result<Record> {
        let mut record = self.recover(id).await?;
        if record.phase == Phase::Deleted {
            return Ok(record);
        }
        ensure!(record.phase == Phase::Complete, "no confirmed delivery");
        record.phase = Phase::Deleting;
        self.store.save(&mut record).await?;
        self.recover(id).await
    }

    async fn run(
        &mut self,
        id: &str,
        pause: &CancellationToken,
        mut progress: impl FnMut(u64),
    ) -> Result<Record> {
        let mut record = self.recover(id).await?;
        if matches!(record.phase, Phase::Complete | Phase::Deleted) {
            return Ok(record);
        }
        let generation = record.begin()?;
        self.store.save(&mut record).await?;
        let mut attempts = 0;
        while record
            .representation
            .as_ref()
            .is_none_or(|(_, total)| *total != record.offset)
        {
            match self
                .receive(&mut record, generation, pause, &mut progress)
                .await?
            {
                Outcome::Received => break,
                Outcome::Pause => return self.recover(id).await,
                Outcome::Interrupted if attempts < 3 => {
                    let delay = Duration::from_secs(2 << attempts);
                    attempts += 1;
                    tokio::select! {
                        () = pause.cancelled() => return self.recover(id).await,
                        () = tokio::time::sleep(delay) => (),
                    }
                }
                Outcome::Interrupted => {
                    self.recover(id).await?;
                    anyhow::bail!("HTTP retry budget exhausted");
                }
            }
        }
        record.phase = Phase::Publishing;
        self.store.save(&mut record).await?;
        self.recover(id).await
    }

    async fn receive(
        &self,
        record: &mut Record,
        generation: u64,
        pause: &CancellationToken,
        progress: &mut impl FnMut(u64),
    ) -> Result<Outcome> {
        let expected = record
            .representation
            .as_ref()
            .map(|(tag, total)| (tag.as_str(), *total));
        let mut body = tokio::select! {
            biased;
            () = pause.cancelled() => return Ok(Outcome::Pause),
            result = http::open(&self.client, &record.url, record.offset, expected) => match result {
                Ok(body) => body,
                Err(error) if error.kind() == std::io::ErrorKind::InvalidData => return Err(error.into()),
                Err(_) => return Ok(Outcome::Interrupted),
            }
        };
        record.representation = Some((body.etag, body.total));
        let mut writer = self.files.writer(record).await?;
        let mut buffer = Vec::with_capacity(65536);
        loop {
            let chunk = tokio::select! {
                biased;
                () = pause.cancelled() => None,
                next = body.response.chunk() => Some(next),
            };
            let end = match chunk {
                Some(Ok(Some(bytes))) => {
                    buffer.extend_from_slice(&bytes);
                    ensure!(
                        u64::try_from(buffer.len())? <= body.total - record.offset,
                        "excess HTTP data"
                    );
                    if buffer.len() < 65536 {
                        continue;
                    }
                    None
                }
                Some(Ok(None)) => Some(Outcome::Received),
                Some(Err(_)) => Some(Outcome::Interrupted),
                None => Some(Outcome::Pause),
            };
            if !buffer.is_empty() || record.version.is_none() {
                let version;
                (writer, version, buffer) = writer.append(buffer).await?;
                record.checkpoint(generation, version)?;
                self.store.save(record).await?;
                progress(record.offset);
            }
            if record.offset == body.total {
                return Ok(Outcome::Received);
            }
            if let Some(outcome) = end {
                return Ok(if matches!(outcome, Outcome::Received) {
                    Outcome::Interrupted
                } else {
                    outcome
                });
            }
        }
    }
}

#[cfg(test)]
enum Outcome {
    Received,
    Pause,
    Interrupted,
}
