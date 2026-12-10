//! Transient handoff for a live run. Only the actual Steps/waits are saved.
use crate::{
    Cancellation, Error, Message,
    components::agent::Input,
    event::Event,
    message::Role,
    model::parts::Part,
    runtime::agent::node::{Step, Wait},
    runtime::wait,
    tool::Call,
};
use futures_util::task::AtomicWaker;
use serde_json::{Map, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};
use tokio::sync::oneshot;

mod apply;
pub(crate) mod feedback;
mod load;
mod slot;

pub(crate) use apply::{Change, apply};
pub(crate) use load::{consume, duplicate, load, waiting};
pub(crate) use slot::Slot;

/// Validate and attach the authoritative run identity to one user reply.
///
/// The public API accepts one `Input` for each reply, and the runtime projects
/// it into one complete user `Message`. Keeping that message intact preserves
/// values and business metadata through waiting and checkpoint recovery. The
/// runtime only projects it into the internal representation required by the
/// waiting machinery.
pub(crate) fn message(input: Input, session_id: i64, chat_id: i64) -> Result<Message, Error> {
    let mut message = crate::components::payload::message(input)?;
    if message.role != Role::User {
        return Err(Error::new(
            crate::ErrorCode::InvalidArguments,
            "reply requires a user message",
        ));
    }
    message
        .metadata
        .insert("session_id".into(), Value::from(session_id));
    message
        .metadata
        .insert("chat_id".into(), Value::from(chat_id));
    // `usage` is provider accounting, not user-supplied reply data. Do not
    // allow a reply to inject model statistics into a waiting checkpoint.
    message.usage = None;
    Ok(message)
}

type Runs = BTreeMap<(i64, i64), Weak<RunState>>;

#[derive(Clone, Default)]
pub(crate) struct Hub(Arc<Mutex<Runs>>);

#[derive(Clone)]
#[doc(hidden)]
pub struct Handle(Arc<RunState>);

/// Owned only by the original stream state, never by a notification.
pub(crate) struct Owner(Handle);
impl Drop for Owner {
    fn drop(&mut self) {
        self.0.close();
    }
}

struct RunState {
    metadata: Map<String, Value>,
    questions: Arc<Mutex<BTreeMap<i64, Question>>>,
    /// Active question order is the business-assembled FIFO, shared by the
    /// root and all nested handles. IDs identify questions; they do not sort it.
    order: Arc<Mutex<VecDeque<Key>>>,
    signals: Arc<Mutex<BTreeMap<(i64, String), Signal>>>,
    /// The root owns submission identity; each task polls its own handoff.
    parent: Option<Handle>,
    slot: Option<Slot>,
    /// Enclosing planned tasks retain ownership of these permits. A child
    /// reacquires them before continuing, but must never release them itself.
    enclosing: Vec<Slot>,
    children: Mutex<Vec<Weak<RunState>>>,
    suspended: AtomicBool,
    changes: Mutex<VecDeque<Change>>,
    waker: AtomicWaker,
    closed: AtomicBool,
    calls: Mutex<BTreeMap<String, load::Question>>,
    tasks: Mutex<BTreeMap<wait::Node, load::TaskState>>,
    loading: AtomicBool,
    feedback: Mutex<BTreeMap<String, feedback::Saved>>,
    accepts_feedback: AtomicBool,
}

/// Identifies the actual waiting owner in the shared run queue.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum Key {
    Agent(i64),
    Node(i64, String),
}

struct Signal {
    sender: Option<oneshot::Sender<Message>>,
    receiver: Option<oneshot::Receiver<Message>>,
    submitted: Option<Value>,
}

impl Signal {
    fn new() -> Self {
        let (sender, receiver) = oneshot::channel();
        Self {
            sender: Some(sender),
            receiver: Some(receiver),
            submitted: None,
        }
    }
}

/// Reply waiting state reconstructed from a saved Agent scene.
pub(crate) struct State {
    waits: Vec<wait::Wait>,
    reply_order: Vec<i64>,
    questions: BTreeMap<String, load::Question>,
    history: BTreeMap<i64, Option<Value>>,
    tasks: BTreeMap<wait::Node, load::TaskState>,
    feedback: BTreeMap<String, feedback::Saved>,
    feedback_history: BTreeMap<i64, feedback::Delivery>,
}

struct Question {
    active: bool,
    owner: Weak<RunState>,
    sender: Option<oneshot::Sender<Message>>,
    submitted: Option<Value>,
    feedback: Option<feedback::Delivery>,
}

/// Transient task admission, not another runtime scene or persisted queue.
fn approved(message: &Message) -> Result<bool, Error> {
    let structured = message.values.get("approved").and_then(Value::as_bool);
    let mut decisions = message
        .parts
        .iter()
        .filter(|part| part.r#type == "json")
        .filter_map(|part| {
            part.data
                .get("value")
                .and_then(|value| value.get("approved"))
        });
    let legacy = decisions.next().and_then(Value::as_bool);
    if decisions.next().is_some() || structured.is_some() && legacy.is_some() {
        return Err(Error::new(
            "INVALID_ARGUMENTS",
            "approval must contain one unambiguous decision",
        ));
    }
    let decision = structured.or(legacy).ok_or_else(|| {
        Error::new(
            "INVALID_ARGUMENTS",
            "approval requires a boolean data.value.approved",
        )
    })?;
    Ok(decision)
}

fn feedback_signature(message: &Message) -> Value {
    // Older checkpoints stored JSON feedback as a `json` Part, while the
    // public Input boundary now projects JSON payloads into `Message.values`.
    // Canonicalize both shapes before comparing retransmissions so recovery
    // remains idempotent across the representation change.
    let mut values = message.values.clone();
    let mut parts = Vec::new();
    for part in &message.parts {
        if part.r#type == "json"
            && let Some(Value::Object(object)) = part.data.get("value")
        {
            for (key, value) in object {
                values.entry(key.clone()).or_insert_with(|| value.clone());
            }
            continue;
        }
        parts.push(part);
    }
    serde_json::to_value((&message.role, parts, values)).expect("feedback serialization")
}

impl Handle {
    /// Seed only from a validated outer State's existing ordered locators.
    /// Handle ownership/authorization still comes from the actual Steps.
    pub(crate) fn load_order(&self, keys: Vec<Key>) {
        let mut order = self.0.order.lock().expect("question order lock poisoned");
        let mut signals = self.0.signals.lock().expect("signal lock poisoned");
        for key in &keys {
            if let Key::Node(exec_id, wait_id) = key {
                signals.insert((*exec_id, wait_id.clone()), Signal::new());
            }
        }
        *order = keys.into_iter().collect();
    }

    pub(crate) fn order(&self) -> Vec<Key> {
        self.0
            .order
            .lock()
            .expect("question order lock poisoned")
            .iter()
            .cloned()
            .collect()
    }

    pub(crate) fn signal(
        &self,
        exec_id: i64,
        wait_id: &str,
    ) -> Result<oneshot::Receiver<Message>, Error> {
        let mut order = self.0.order.lock().expect("question order lock poisoned");
        let mut signals = self.0.signals.lock().expect("signal lock poisoned");
        let key = Key::Node(exec_id, wait_id.into());
        if !order.contains(&key) {
            order.push_back(key);
        }
        signals
            .entry((exec_id, wait_id.into()))
            .or_insert_with(Signal::new)
            .receiver
            .take()
            .ok_or_else(|| Error::new("INVALID_STATE", "Workflow wait already has a receiver"))
    }

    pub(crate) fn close_signal(&self, exec_id: i64, wait_id: &str) {
        let mut order = self.0.order.lock().expect("question order lock poisoned");
        let mut signals = self.0.signals.lock().expect("signal lock poisoned");
        order
            .retain(|key| !matches!(key, Key::Node(id, wait) if *id == exec_id && wait == wait_id));
        signals.remove(&(exec_id, wait_id.into()));
    }
    /// Same run/question directory, separate actual execution handle. Not
    /// another public run, lifecycle, snapshot or output channel.
    pub(crate) fn branch(&self, slot: Slot) -> Self {
        self.handle(Some(slot))
    }
    pub(crate) fn child(&self) -> Self {
        self.handle(None)
    }
    fn handle(&self, slot: Option<Slot>) -> Self {
        let mut enclosing = self.0.enclosing.clone();
        if let Some(slot) = &self.0.slot {
            enclosing.push(slot.clone());
        }
        let run = Self(Arc::new(RunState {
            metadata: self.0.metadata.clone(),
            questions: self.0.questions.clone(),
            order: self.0.order.clone(),
            signals: self.0.signals.clone(),
            parent: Some(self.clone()),
            accepts_feedback: AtomicBool::new(self.accepts_feedback()),
            slot,
            enclosing,
            children: Default::default(),
            suspended: AtomicBool::new(false),
            changes: Default::default(),
            waker: AtomicWaker::new(),
            closed: AtomicBool::new(false),
            calls: Default::default(),
            tasks: Default::default(),
            loading: AtomicBool::new(false),
            feedback: Default::default(),
        }));
        self.0
            .children
            .lock()
            .expect("child tree lock poisoned")
            .push(Arc::downgrade(&run.0));
        run
    }
    pub(crate) fn accepts_feedback(&self) -> bool {
        self.0.accepts_feedback.load(Ordering::Relaxed)
    }

    /// An embedded caller without progress delivery cannot present a question.
    pub(crate) fn disable_feedback(&self) {
        self.0.accepts_feedback.store(false, Ordering::Relaxed);
    }

    fn closed(&self) -> bool {
        self.0.closed.load(Ordering::Acquire) || self.0.parent.as_ref().is_some_and(Handle::closed)
    }
    pub(crate) fn suspend(&self) {
        self.0.suspended.store(true, Ordering::Release);
        if self.children_blocked()
            && let Some(slot) = &self.0.slot
        {
            slot.release();
        }
    }
    pub(crate) fn children_blocked(&self) -> bool {
        let children = self
            .0
            .children
            .lock()
            .expect("child tree lock poisoned")
            .clone();
        children.into_iter().all(|child| {
            child.upgrade().is_none_or(|child| {
                child.closed.load(Ordering::Acquire)
                    || (child.suspended.load(Ordering::Acquire) && Handle(child).children_blocked())
            })
        })
    }
    pub(crate) async fn continue_execution(
        &self,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        // Publish runnable intent before awaiting capacity, so an enclosing
        // A parent handle cannot release a permit acquired by a resumed descendant.
        self.0.suspended.store(false, Ordering::Release);
        for slot in &self.0.enclosing {
            slot.acquire(cancellation).await?;
        }
        if let Some(slot) = &self.0.slot {
            slot.acquire(cancellation).await?;
        }
        Ok(())
    }
    pub(crate) fn owner(&self) -> Owner {
        Owner(self.clone())
    }
    pub(crate) fn close(&self) {
        if let Some(slot) = &self.0.slot {
            slot.release();
        }
        let (questions, senders, closed_ids) = {
            let mut questions = self
                .0
                .questions
                .lock()
                .expect("live question lock poisoned");
            self.0.closed.store(true, Ordering::Release);
            if self.0.parent.is_none() {
                (std::mem::take(&mut *questions), Vec::new(), Vec::new())
            } else {
                // Accepted IDs retain duplicate semantics; cancelled pending
                // IDs remain reserved so a late answer cannot authorize a
                // later question if an application supplies a repeated ID.
                let mut senders = Vec::new();
                let mut closed_ids = Vec::new();
                for (id, question) in questions.iter_mut() {
                    if question.owner.ptr_eq(&Arc::downgrade(&self.0))
                        && question.submitted.is_none()
                        && question
                            .feedback
                            .as_ref()
                            .is_none_or(|delivery| delivery.submitted.len() < delivery.count)
                    {
                        closed_ids.push(*id);
                        question.active = false;
                        senders.push((question.sender.take(), question.feedback.take()));
                    }
                }
                (BTreeMap::new(), senders, closed_ids)
            }
        };
        let changes =
            std::mem::take(&mut *self.0.changes.lock().expect("live change lock poisoned"));
        // Dropping channel senders can wake waiting handles; never do it under a lock.
        drop(questions);
        if self.0.parent.is_none() {
            self.0
                .order
                .lock()
                .expect("question order lock poisoned")
                .clear();
            let signals =
                std::mem::take(&mut *self.0.signals.lock().expect("signal lock poisoned"));
            drop(signals);
        } else if !closed_ids.is_empty() {
            let mut order = self.0.order.lock().expect("question order lock poisoned");
            order.retain(|key| !matches!(key, Key::Agent(id) if closed_ids.contains(id)));
        }
        drop(senders);
        drop(changes);
        let children = self
            .0
            .children
            .lock()
            .expect("child tree lock poisoned")
            .iter()
            .filter_map(Weak::upgrade)
            .collect::<Vec<_>>();
        for child in children {
            Handle(child).close();
        }
    }
    fn push(&self, change: Change) {
        self.0
            .changes
            .lock()
            .expect("live change lock poisoned")
            .push_back(change);
        self.0.waker.wake();
    }
    pub(crate) async fn tool_stage(
        &self,
        call: Call,
        message: Option<Message>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        if self.closed() {
            return Err(Error::new("CANCELLED", "Tool stage owner ended"));
        }
        let (ack, applied) = oneshot::channel();
        self.push(Change::ToolStage {
            call,
            message: message.map(Box::new),
            ack,
        });
        crate::cancellation::cancellable(
            async {
                applied
                    .await
                    .map_err(|_| Error::new("CANCELLED", "Tool stage owner ended"))?
            },
            cancellation,
        )
        .await
    }
    pub(crate) async fn permission_stage(
        &self,
        call: Call,
        state: crate::runtime::agent::permission::State,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        if self.closed() {
            return Err(Error::new("CANCELLED", "permission owner ended"));
        }
        let (ack, applied) = oneshot::channel();
        self.push(Change::PermissionStage {
            call,
            state: Box::new(state),
            ack,
        });
        crate::cancellation::cancellable(
            async {
                applied
                    .await
                    .map_err(|_| Error::new("CANCELLED", "permission owner ended"))?
            },
            cancellation,
        )
        .await
    }
    pub(crate) fn poll_change(&self, cx: &mut Context<'_>) -> Poll<Change> {
        self.0.waker.register(cx.waker());
        match self
            .0
            .changes
            .lock()
            .expect("live change lock poisoned")
            .pop_front()
        {
            Some(change) => Poll::Ready(change),
            None => Poll::Pending,
        }
    }
    pub(crate) async fn ask<F>(
        &self,
        call: &Call,
        reason: &str,
        id_fn: F,
        cancellation: &Cancellation,
    ) -> Result<(), Error>
    where
        F: Fn() -> i64,
    {
        let chat_id = self
            .0
            .metadata
            .get("chat_id")
            .and_then(Value::as_i64)
            .ok_or_else(|| Error::new("INVALID_ARGUMENTS", "live approval requires chat_id"))?;
        let id = id_fn();
        let (sender, receiver) = oneshot::channel();
        {
            let mut questions = self
                .0
                .questions
                .lock()
                .expect("live question lock poisoned");
            if self.closed() {
                return Err(Error::new("CANCELLED", "question owner has ended"));
            }
            if questions.contains_key(&id) {
                return Err(Error::new(
                    "CONFLICT",
                    "id function reused an existing question id",
                ));
            }
            questions.insert(
                id,
                Question {
                    active: false,
                    owner: Arc::downgrade(&self.0),
                    sender: Some(sender),
                    submitted: None,
                    feedback: None,
                },
            );
        }
        let mut question = Message::new(Role::Assistant);
        question.parts.push(Part { r#type: "text".into(), data: serde_json::json!({
            "value": format!("{reason}\nTool: {}\nArguments: {}", call.name, serde_json::to_string(&call.arguments).expect("Call serialization"))
        }).as_object().expect("object").clone(), mime_type: None });
        question.metadata.insert("chat_id".into(), chat_id.into());
        let (ack, presented) = oneshot::channel();
        self.push(Change::Present {
            call: call.clone(),
            id,
            question: Box::new(question),
            ack,
        });
        crate::cancellation::cancellable(
            async {
                presented
                    .await
                    .map_err(|_| Error::new("CANCELLED", "question owner ended"))?
            },
            cancellation,
        )
        .await?;
        feedback::release_slot();
        let message = crate::cancellation::cancellable(
            async {
                receiver
                    .await
                    .map_err(|_| Error::new("CANCELLED", "waiting handler ended"))
            },
            cancellation,
        )
        .await?;
        let decision = approved(&message)?;
        let (ack, consumed) = oneshot::channel();
        self.push(Change::Answered {
            call: call.clone(),
            id,
            input: message,
            ack,
        });
        crate::cancellation::cancellable(
            async {
                consumed
                    .await
                    .map_err(|_| Error::new("CANCELLED", "feedback owner ended"))?
            },
            cancellation,
        )
        .await?;
        self.continue_execution(cancellation).await?;
        feedback::acquire_slot(cancellation).await?;
        if decision {
            Ok(())
        } else {
            Err(Error::new("PERMISSION_DENIED", "operation denied by user"))
        }
    }
}
