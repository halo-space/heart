//! File-backed implementation of the Runtime Checkpoint contract.
//!
//! One positive session/chat pair maps to one JSON file. The Runtime owns the
//! snapshot shape and save timing. This backend only persists the JSON value
//! and replaces it atomically so a process interruption cannot expose a
//! partially-written snapshot.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;
use tokio::io::AsyncWriteExt;

use crate::Cancellation;
use crate::cancellation::{cancellable, check};
use crate::components::checkpoint::{Checkpoint, Error};

static TEMP: AtomicU64 = AtomicU64::new(0);

/// Local file backend for one current checkpoint per session/chat pair.
#[derive(Clone, Debug)]
pub struct File {
    root: PathBuf,
}

impl File {
    /// Create a file backend rooted at `root`.
    ///
    /// The directory is created lazily by the first save. This keeps builder
    /// construction free of filesystem writes while still allowing a new
    /// local checkpoint directory.
    pub fn new(root: impl AsRef<Path>) -> Result<Self, Error> {
        let root = root.as_ref().to_path_buf();
        if root.as_os_str().is_empty() {
            return Err(Error::new(
                "INVALID_ARGUMENTS",
                "checkpoint file root must not be empty",
            ));
        }
        Ok(Self { root })
    }

    fn path(&self, session_id: i64, chat_id: i64) -> Result<PathBuf, Error> {
        if session_id <= 0 || chat_id <= 0 {
            return Err(Error::new(
                "INVALID_ARGUMENTS",
                "checkpoint session_id and chat_id must be positive",
            ));
        }
        Ok(self
            .root
            .join(session_id.to_string())
            .join(format!("{chat_id}.json")))
    }

    async fn ensure_root(&self, session_id: i64, cancellation: &Cancellation) -> Result<(), Error> {
        check(cancellation)?;
        cancellable(
            async {
                tokio::fs::create_dir_all(&self.root)
                    .await
                    .map_err(io_error)?;
                tokio::fs::create_dir_all(self.root.join(session_id.to_string()))
                    .await
                    .map_err(io_error)
            },
            cancellation,
        )
        .await
    }
}

impl Checkpoint for File {
    async fn save(
        &self,
        session_id: i64,
        chat_id: i64,
        state: Value,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.validate_state(&state)?;
        let target = self.path(session_id, chat_id)?;
        self.ensure_root(session_id, cancellation).await?;
        check(cancellation)?;

        let temporary = target
            .parent()
            .expect("checkpoint target has parent")
            .join(format!(
                ".halo-checkpoint-{}-{}.tmp",
                std::process::id(),
                TEMP.fetch_add(1, Ordering::Relaxed)
            ));
        let data = serde_json::to_vec(&state)
            .map_err(|_| Error::new("INVALID_ARGUMENTS", "failed to encode checkpoint state"))?;
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .await
            .map_err(io_error)?;
        let written = cancellable(
            async {
                file.write_all(&data).await.map_err(io_error)?;
                file.flush().await.map_err(io_error)?;
                file.sync_all().await.map_err(io_error)
            },
            cancellation,
        )
        .await;
        drop(file);
        if let Err(error) = written {
            let _ = tokio::fs::remove_file(&temporary).await;
            return Err(error);
        }
        if let Err(error) = check(cancellation) {
            let _ = tokio::fs::remove_file(&temporary).await;
            return Err(error);
        }

        // Rename is the commit point. Once it succeeds, report the write as
        // successful even if cancellation arrives immediately afterwards.
        if let Err(error) = tokio::fs::rename(&temporary, &target)
            .await
            .map_err(io_error)
        {
            let _ = tokio::fs::remove_file(&temporary).await;
            return Err(error);
        }
        Ok(())
    }

    async fn load(
        &self,
        session_id: i64,
        chat_id: i64,
        cancellation: &Cancellation,
    ) -> Result<Value, Error> {
        let path = self.path(session_id, chat_id)?;
        check(cancellation)?;
        let bytes = cancellable(
            async { tokio::fs::read(path).await.map_err(io_error) },
            cancellation,
        )
        .await?;
        let state = serde_json::from_slice(&bytes)
            .map_err(|_| Error::new("INVALID_STATE", "invalid checkpoint JSON"))?;
        self.validate_state(&state)?;
        Ok(state)
    }

    async fn delete(
        &self,
        session_id: i64,
        chat_id: i64,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let path = self.path(session_id, chat_id)?;
        check(cancellation)?;
        cancellable(
            async { tokio::fs::remove_file(path).await.map_err(io_error) },
            cancellation,
        )
        .await
    }
}

fn io_error(error: std::io::Error) -> Error {
    let code = if error.kind() == std::io::ErrorKind::NotFound {
        "NOT_FOUND"
    } else {
        "IO_ERROR"
    };
    Error::new(code, error.to_string())
}
