//! File-backed Goal persistence.
//!
//! The constructor receives the shared Heart root and creates its own
//! `workspace/goal` namespace. It does not depend on the Workspace object.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::io::AsyncWriteExt;

use crate::cancellation::{cancellable, check};
use crate::components::goal::{Goal, State, Store};
use crate::{Cancellation, Error};

const LOCK_TIMEOUT_SECONDS: u64 = 300;
const LOCK_RETRY_MILLISECONDS: u64 = 10;
static LOCK_OWNER: AtomicU64 = AtomicU64::new(1);
static TEMP: AtomicU64 = AtomicU64::new(1);

/// File-backed Goal store rooted below `root/workspace/goal`.
#[derive(Clone, Debug)]
pub struct File {
    root: PathBuf,
}

struct Lock {
    path: PathBuf,
    owner: String,
}

impl Drop for Lock {
    fn drop(&mut self) {
        let owner_path = self.path.join("owner");
        let owned = std::fs::read_to_string(&owner_path)
            .map(|owner| owner == self.owner)
            .unwrap_or(false);
        if owned {
            let _ = std::fs::remove_file(owner_path);
            let _ = std::fs::remove_dir(&self.path);
        }
    }
}

impl File {
    /// Create a file-backed Goal store below `root/workspace/goal`.
    ///
    /// The directory is created lazily by the first write.
    pub fn new(root: impl AsRef<Path>) -> Result<Self, Error> {
        let root = root.as_ref();
        if root.as_os_str().is_empty() {
            return Err(Error::new(
                "INVALID_ARGUMENTS",
                "Goal root must not be empty",
            ));
        }
        Ok(Self {
            root: root.join("workspace").join("goal"),
        })
    }

    pub async fn load(&self, cancellation: &Cancellation) -> Result<Option<State>, Error> {
        self.load_unlocked(cancellation).await
    }

    async fn load_unlocked(&self, cancellation: &Cancellation) -> Result<Option<State>, Error> {
        let bytes = match cancellable(
            async {
                tokio::fs::read(self.root.join("state.json"))
                    .await
                    .map_err(io_error)
            },
            cancellation,
        )
        .await
        {
            Ok(bytes) => bytes,
            Err(error) if error.code == crate::ErrorCode::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let state: State = serde_json::from_slice(&bytes)
            .map_err(|_| Error::new("INVALID_ARGUMENTS", "invalid Goal state JSON"))?;
        state.validate()?;
        Ok(Some(state))
    }

    pub async fn save(&self, state: &State, cancellation: &Cancellation) -> Result<(), Error> {
        let _lock = self.lock(cancellation).await?;
        self.save_unlocked(state, cancellation).await
    }

    async fn save_unlocked(&self, state: &State, cancellation: &Cancellation) -> Result<(), Error> {
        state.validate()?;
        let current = self.load_unlocked(cancellation).await?;
        self.clean_orphan_history(current.as_ref(), cancellation)
            .await;
        if let Some(current) = current {
            if state.version < current.version {
                return Err(Error::new(
                    "CONFLICT",
                    "Goal state version is older than the current version",
                ));
            }
            if state.version == current.version {
                if serde_json::to_value(state).ok() == serde_json::to_value(current).ok() {
                    return Ok(());
                }
                return Err(Error::new(
                    "CONFLICT",
                    "Goal state version was already written with different content",
                ));
            }
        }

        let encoded = serde_json::to_vec_pretty(state)
            .map_err(|_| Error::new("INVALID_ARGUMENTS", "failed to encode Goal state"))?;
        let history_path = self
            .root
            .join("history")
            .join(format!("{}.json", state.version));
        self.write_atomic(&history_path, &encoded, cancellation)
            .await?;
        if let Err(error) = self
            .write_atomic(&self.root.join("state.json"), &encoded, cancellation)
            .await
        {
            let _ = tokio::fs::remove_file(history_path).await;
            return Err(error);
        }
        Ok(())
    }

    pub async fn update(
        &self,
        chat_id: i64,
        goal: Goal,
        cancellation: &Cancellation,
    ) -> Result<State, Error> {
        let _lock = self.lock(cancellation).await?;
        let mut state = self.load_unlocked(cancellation).await?.unwrap_or_default();
        state.update(chat_id, goal)?;
        self.save_unlocked(&state, cancellation).await?;
        Ok(state)
    }

    async fn write_atomic(
        &self,
        target: &Path,
        data: &[u8],
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        if let Some(parent) = target.parent() {
            cancellable(
                async { tokio::fs::create_dir_all(parent).await.map_err(io_error) },
                cancellation,
            )
            .await?;
        }
        check(cancellation)?;
        let temporary = target.with_file_name(format!(
            ".heart-goal-{}-{}.tmp",
            std::process::id(),
            TEMP.fetch_add(1, Ordering::Relaxed)
        ));
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .await
            .map_err(io_error)?;
        let written = cancellable(
            async {
                file.write_all(data).await.map_err(io_error)?;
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
        tokio::fs::rename(&temporary, target)
            .await
            .map_err(io_error)
    }

    async fn clean_orphan_history(&self, current: Option<&State>, cancellation: &Cancellation) {
        let committed = current.map_or(0, |state| state.version);
        let mut entries = match tokio::fs::read_dir(self.root.join("history")).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
            Err(_) => return,
        };
        loop {
            if cancellation.is_cancelled() {
                return;
            }
            let entry = match entries.next_entry().await {
                Ok(Some(entry)) => entry,
                Ok(None) => return,
                Err(_) => return,
            };
            let name = entry.file_name();
            let Some(version) = name
                .to_str()
                .and_then(|value| value.strip_suffix(".json"))
                .and_then(|value| value.parse::<u64>().ok())
            else {
                continue;
            };
            if version > committed {
                let _ = tokio::fs::remove_file(entry.path()).await;
            }
        }
    }

    async fn lock(&self, cancellation: &Cancellation) -> Result<Lock, Error> {
        cancellable(
            async {
                tokio::fs::create_dir_all(&self.root)
                    .await
                    .map_err(io_error)
            },
            cancellation,
        )
        .await?;
        let lock_path = self.root.join("state.lock");
        loop {
            check(cancellation)?;
            match tokio::fs::create_dir(&lock_path).await {
                Ok(()) => {
                    let owner = format!(
                        "{}-{}",
                        std::process::id(),
                        LOCK_OWNER.fetch_add(1, Ordering::Relaxed)
                    );
                    if let Err(error) = tokio::fs::write(lock_path.join("owner"), &owner).await {
                        let _ = tokio::fs::remove_dir(&lock_path).await;
                        return Err(io_error(error));
                    }
                    return Ok(Lock {
                        path: lock_path,
                        owner,
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    let stale = tokio::fs::metadata(&lock_path)
                        .await
                        .ok()
                        .and_then(|metadata| metadata.modified().ok())
                        .and_then(|modified| modified.elapsed().ok())
                        .is_some_and(|age| age.as_secs() >= LOCK_TIMEOUT_SECONDS);
                    if stale {
                        let _ = tokio::fs::remove_file(lock_path.join("owner")).await;
                        let _ = tokio::fs::remove_dir(&lock_path).await;
                        continue;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(LOCK_RETRY_MILLISECONDS))
                        .await;
                }
                Err(error) => return Err(io_error(error)),
            }
        }
    }
}

impl Store for File {
    fn load<'a>(
        &'a self,
        cancellation: &'a Cancellation,
    ) -> crate::components::goal::LoadFuture<'a> {
        Box::pin(File::load(self, cancellation))
    }

    fn save<'a>(
        &'a self,
        state: &'a State,
        cancellation: &'a Cancellation,
    ) -> crate::components::goal::SaveFuture<'a> {
        Box::pin(File::save(self, state, cancellation))
    }

    fn update<'a>(
        &'a self,
        chat_id: i64,
        goal: Goal,
        cancellation: &'a Cancellation,
    ) -> crate::components::goal::UpdateFuture<'a> {
        Box::pin(File::update(self, chat_id, goal, cancellation))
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
