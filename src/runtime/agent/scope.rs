//! Private execution scope for Agent runs owned by another runtime or Agent.

use std::future::Future;
use std::sync::{Arc, Mutex};

use serde_json::Value;

#[derive(Clone)]
pub(crate) struct Scope {
    load: Arc<Mutex<Option<Value>>>,
    latest: Arc<Mutex<Option<Arc<Value>>>>,
    id_fn: Option<crate::runtime::agent::identity::IdFn>,
    interaction: Option<crate::runtime::reply::Handle>,
    feedback: bool,
    state: Option<Arc<Mutex<Option<Value>>>>,
}

impl Scope {
    pub(crate) fn new(snapshot: Option<Value>) -> Self {
        Self {
            load: Arc::new(Mutex::new(snapshot)),
            latest: Arc::new(Mutex::new(None)),
            id_fn: id_fn(),
            interaction: None,
            feedback: false,
            state: None,
        }
    }

    pub(crate) fn with_id_fn(
        mut self,
        id_fn: Option<crate::runtime::agent::identity::IdFn>,
    ) -> Self {
        self.id_fn = self.id_fn.or(id_fn);
        self
    }
    pub(crate) fn with_feedback(mut self, enabled: bool) -> Self {
        self.feedback = enabled;
        self
    }
    pub(crate) fn with_interaction(
        mut self,
        interaction: Option<crate::runtime::reply::Handle>,
    ) -> Self {
        self.interaction = interaction;
        self
    }

    pub(crate) fn with_state(mut self, state: Arc<Mutex<Option<Value>>>) -> Self {
        self.state = Some(state);
        self
    }

    pub(crate) fn take_load(&self) -> Option<Value> {
        self.load.lock().ok()?.take()
    }

    pub(crate) fn capture(&self, state: Value) {
        if let Ok(mut latest) = self.latest.lock() {
            let state = Arc::new(state);
            if let Some(output) = &self.state
                && let Ok(mut output) = output.lock()
            {
                *output = Some((*state).clone());
            }
            *latest = Some(state);
        }
    }

    pub(crate) fn latest(&self) -> Option<Value> {
        self.latest_shared().map(|state| (*state).clone())
    }

    pub(crate) fn latest_shared(&self) -> Option<Arc<Value>> {
        self.latest.lock().ok()?.clone()
    }
}

tokio::task_local! {
    static CURRENT: Scope;
}

pub(crate) async fn run<F, T>(scope: Scope, future: F) -> T
where
    F: Future<Output = T>,
{
    CURRENT.scope(scope, future).await
}

#[doc(hidden)]
pub fn load() -> Option<Value> {
    CURRENT.try_with(Scope::take_load).ok().flatten()
}

/// Run configuration inherited by children, never a serialized generator.
pub(crate) fn id_fn() -> Option<crate::runtime::agent::identity::IdFn> {
    CURRENT.try_with(|scope| scope.id_fn.clone()).ok().flatten()
}

pub(crate) fn interaction() -> Option<crate::runtime::reply::Handle> {
    CURRENT
        .try_with(|scope| scope.interaction.clone())
        .ok()
        .flatten()
}

pub(crate) fn feedback() -> bool {
    CURRENT.try_with(|scope| scope.feedback).unwrap_or(false)
}

/// An embedded run has an enclosing owner, even on its first call when there
/// is no Agent scene to restore yet. It must not open another top-level
/// Memory or Checkpoint lifecycle.
pub(crate) fn active() -> bool {
    CURRENT.try_with(|_| ()).is_ok()
}

#[doc(hidden)]
pub fn capture(state: Value) -> bool {
    CURRENT.try_with(|scope| scope.capture(state)).is_ok()
}
