//! Local persistence for the durable Harness state.
//!
//! The state model and validation remain in `harness::state`; this module
//! owns only Workspace I/O, version locking and revision persistence.

use crate::components::workspace::Workspace;
use crate::harness::state::{Goal, State};
use crate::{Cancellation, Error};

const LOCK_TIMEOUT_SECONDS: u64 = 300;
const LOCK_RETRY_MILLISECONDS: u64 = 10;
static LOCK_OWNER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Local Workspace persistence for Harness state.
///
/// This is intentionally a small adapter around the existing local Workspace
/// file contract. It does not expose Runtime state, create a second checkpoint
/// store, or make the Harness depend on a particular database.
pub struct Local {
    workspace: crate::core::workspace::Local,
}

struct Lock {
    path: std::path::PathBuf,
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

impl Local {
    pub fn new(workspace: crate::core::workspace::Local) -> Self {
        Self { workspace }
    }

    /// Load the current Workspace Harness state. A missing state file means
    /// that this Workspace has not persisted Harness state yet.
    pub async fn load(&self, cancellation: &Cancellation) -> Result<Option<State>, Error> {
        self.load_unlocked(cancellation).await
    }

    async fn load_unlocked(&self, cancellation: &Cancellation) -> Result<Option<State>, Error> {
        let bytes = match self
            .workspace
            .read(".heart/harness/state.json", cancellation)
            .await
        {
            Ok(bytes) => bytes,
            Err(error) if error.code == "NOT_FOUND" => return Ok(None),
            Err(error) => return Err(error),
        };
        let state: State = serde_json::from_slice(&bytes)
            .map_err(|_| Error::new("INVALID_ARGUMENTS", "invalid Harness state JSON"))?;
        state.validate()?;
        Ok(Some(state))
    }

    /// Persist the current state and one immutable version snapshot.
    ///
    /// The state file is committed through the Local Workspace's atomic write
    /// operation. The history snapshot is written first so a failed state
    /// commit never claims that an unrecorded version was accepted.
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
                    "Harness state version is older than the current version",
                ));
            }
            if state.version == current.version {
                if serde_json::to_value(state).ok() == serde_json::to_value(current).ok() {
                    return Ok(());
                }
                return Err(Error::new(
                    "CONFLICT",
                    "Harness state version was already written with different content",
                ));
            }
        }
        let encoded = serde_json::to_vec_pretty(state)
            .map_err(|_| Error::new("INVALID_ARGUMENTS", "failed to encode Harness state"))?;
        let history_path = format!(".heart/harness/history/{}.json", state.version);
        self.workspace
            .write(&history_path, encoded.clone(), cancellation)
            .await?;
        if let Err(error) = self
            .workspace
            .write(".heart/harness/state.json", encoded, cancellation)
            .await
        {
            // The history file was created for this version only. Remove it
            // when the current-state commit fails, otherwise a later
            // A later save must not retain a snapshot that was never committed.
            let _ = self
                .workspace
                .delete(&history_path, &Cancellation::new())
                .await;
            return Err(error);
        }
        Ok(())
    }

    /// Replace the current Goal for one chat and save the next state version.
    pub async fn update_goal(
        &self,
        chat_id: i64,
        goal: Goal,
        cancellation: &Cancellation,
    ) -> Result<State, Error> {
        let _lock = self.lock(cancellation).await?;
        let mut state = self.load_unlocked(cancellation).await?.unwrap_or_default();
        state.update_goal(chat_id, goal)?;
        self.save_unlocked(&state, cancellation).await?;
        Ok(state)
    }

    /// Remove history files newer than the current state commit. A history
    /// file is only valid when its version is at most the version recorded by
    /// `state.json`; a process can leave a newer file after crashing between
    /// the two atomic file writes. Cleanup is best effort and never changes
    /// the current state or turns a successful save into a cleanup failure.
    async fn clean_orphan_history(&self, current: Option<&State>, cancellation: &Cancellation) {
        let committed = current.map_or(0, |state| state.version);
        let paths = match self
            .workspace
            .list(".heart/harness/history", false, cancellation)
            .await
        {
            Ok(paths) => paths,
            Err(error) if error.code == "NOT_FOUND" => return,
            Err(_) => return,
        };
        for path in paths {
            let Some(version) = path
                .strip_prefix(".heart/harness/history/")
                .and_then(|name| name.strip_suffix(".json"))
                .and_then(|value| value.parse::<u64>().ok())
            else {
                continue;
            };
            if version > committed {
                let _ = self.workspace.delete(&path, &Cancellation::new()).await;
            }
        }
    }

    async fn lock(&self, cancellation: &Cancellation) -> Result<Lock, Error> {
        let root = self.workspace.definition().path.as_ref().ok_or_else(|| {
            Error::new("INVALID_ARGUMENTS", "local Harness Workspace has no path")
        })?;
        let lock_path = std::path::PathBuf::from(root).join(".heart/harness/state.lock");
        let parent = lock_path
            .parent()
            .ok_or_else(|| Error::new("INVALID_ARGUMENTS", "invalid Harness lock path"))?;
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|_| Error::new("IO_ERROR", "failed to prepare Harness lock"))?;
        loop {
            crate::cancellation::check(cancellation)?;
            match tokio::fs::create_dir(&lock_path).await {
                Ok(()) => {
                    let owner = format!(
                        "{}-{}",
                        std::process::id(),
                        LOCK_OWNER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    );
                    if let Err(error) = tokio::fs::write(lock_path.join("owner"), &owner).await {
                        let _ = tokio::fs::remove_dir(&lock_path).await;
                        return Err(Error::new(
                            "IO_ERROR",
                            format!("failed to write Harness lock owner: {error}"),
                        ));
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
                        let owner_path = lock_path.join("owner");
                        let _ = tokio::fs::remove_file(owner_path).await;
                        let _ = tokio::fs::remove_dir(&lock_path).await;
                        continue;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(LOCK_RETRY_MILLISECONDS))
                        .await;
                }
                Err(_) => {
                    return Err(Error::new("IO_ERROR", "failed to acquire Harness lock"));
                }
            }
        }
    }
}

impl super::Store for Local {
    fn load<'a>(&'a self, cancellation: &'a Cancellation) -> super::LoadFuture<'a> {
        Box::pin(Local::load(self, cancellation))
    }

    fn save<'a>(
        &'a self,
        state: &'a State,
        cancellation: &'a Cancellation,
    ) -> super::SaveFuture<'a> {
        Box::pin(Local::save(self, state, cancellation))
    }

    fn update_goal<'a>(
        &'a self,
        chat_id: i64,
        goal: Goal,
        cancellation: &'a Cancellation,
    ) -> super::UpdateGoalFuture<'a> {
        Box::pin(Local::update_goal(self, chat_id, goal, cancellation))
    }
}
