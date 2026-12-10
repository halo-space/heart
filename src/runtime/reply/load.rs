//! Load transient reply state from actual saved Steps.
//! This is not another recovery store or a serialized authorization cache.
use super::*;

#[derive(Default)]
/// Reply state for one native Agent/Task coordinate during checkpoint loading.
pub(super) struct TaskState {
    waits: Vec<wait::Wait>,
    questions: BTreeMap<String, Question>,
    children: BTreeMap<wait::Node, TaskState>,
    feedback: BTreeMap<String, super::feedback::Saved>,
}

// Follow native current containers only, never arbitrary business JSON or
// older executions. Child scenes are not copied into another recovery store.
pub(super) fn steps(scene: &Value) -> Result<Vec<Step>, Error> {
    wait::validate(scene)?;
    let mut steps = Vec::new();
    collect_steps(scene, &mut steps)?;
    Ok(steps)
}

// The root scene owns the global waiting locators. Nested Agent scenes are
// reached through those locators and therefore must only contribute their
// current Steps, without being validated as independent roots.
fn collect_steps(scene: &Value, result: &mut Vec<Step>) -> Result<(), Error> {
    result.extend(parse_steps(scene.get("steps"), "saved Tool Steps")?);
    node_steps(scene.get("nodes"), result)?;
    if let Some(attempt) = scene["execution"]["attempts"]
        .as_array()
        .and_then(|attempts| attempts.last())
    {
        node_steps(attempt.get("nodes"), result)?;
    }
    Ok(())
}

fn parse_steps(value: Option<&Value>, label: &str) -> Result<Vec<Step>, Error> {
    serde_json::from_value(value.cloned().unwrap_or_else(|| serde_json::json!([])))
        .map_err(|_| Error::new("INVALID_STATE", format!("invalid {label}")))
}

fn node_steps(nodes: Option<&Value>, result: &mut Vec<Step>) -> Result<(), Error> {
    for node in nodes
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(|nodes| nodes.values())
    {
        if let Some(attempt) = node["execution"]["attempts"]
            .as_array()
            .and_then(|attempts| attempts.last())
        {
            if let Some(scene) = attempt.get("agent").filter(|scene| !scene.is_null()) {
                collect_steps(scene, result)?;
            } else {
                result.extend(parse_steps(attempt.get("steps"), "saved task Tool Steps")?);
            }
            node_steps(attempt.get("nodes"), result)?;
        }
    }
    Ok(())
}

pub(super) struct Question {
    call: Call,
    id: i64,
    message: Message,
    input: Option<Message>,
}

pub(crate) fn duplicate() -> Result<bool, Error> {
    // Replies are routed exclusively to the current FIFO head. Without a
    // public locator, a repeated payload cannot safely select an older wait.
    // The active run handles duplicate submissions before recovery.
    Ok(false)
}

pub(crate) fn load(scene: &Value, message: &Message) -> Result<Option<super::State>, Error> {
    state(scene, Some(message))
}

/// A sibling loaded by its Workflow owner has no submitted reply yet.
/// Recreate its own native task state without fabricating external input.
pub(crate) fn waiting(scene: &Value) -> Result<Option<super::State>, Error> {
    state(scene, None)
}

fn state(scene: &Value, input: Option<&Message>) -> Result<Option<super::State>, Error> {
    if !wait::validate(scene)? {
        return Ok(None);
    }
    let waits: Vec<wait::Wait> = serde_json::from_value(scene["waits"].clone())
        .map_err(|_| Error::new("INVALID_STATE", "invalid saved waits"))?;
    let all_steps = steps(scene)?;
    let mut history = BTreeMap::new();
    let mut feedback_history = BTreeMap::new();
    for step in &all_steps {
        for (id, record) in &step.waits {
            record.validate()?;
            if record.kind == "input" {
                feedback_history.insert(
                    *id,
                    super::feedback::Delivery {
                        count: record.count,
                        submitted: record
                            .feedback
                            .as_slice()
                            .iter()
                            .map(feedback_signature)
                            .collect(),
                        sender: None,
                    },
                );
            }
            let submission = (record.kind == "approval"
                && record.status == crate::runtime::agent::node::status::wait::Status::Resolved
                && record.feedback.as_slice().len() == 1)
                .then(|| feedback_signature(&record.feedback.as_slice()[0]));
            if history.insert(*id, submission).is_some() {
                return Err(Error::new(
                    "INVALID_STATE",
                    "saved question identity is ambiguous",
                ));
            }
        }
    }
    let mut questions = BTreeMap::new();
    let mut tasks = BTreeMap::<wait::Node, TaskState>::new();
    let mut targeted = false;
    let mut reply_order = Vec::new();
    let mut feedback = BTreeMap::new();
    let mut approval_input = false;
    for position in &waits {
        let step: Step = serde_json::from_value(
            wait::scene_step(scene, &position.nodes, &position.step)?.clone(),
        )
        .map_err(|_| Error::new("INVALID_STATE", "invalid saved waiting Step"))?;
        let unresolved = step
            .waits
            .iter()
            .filter(|(_, record)| {
                record.status == crate::runtime::agent::node::status::wait::Status::Waiting
            })
            .collect::<Vec<_>>();
        if step.kind != "tool"
            || !matches!(step.stage.as_deref(), Some("before" | "call" | "after"))
            || unresolved.len() != 1
            || !matches!(unresolved[0].1.kind.as_str(), "approval" | "input")
        {
            return Err(Error::new(
                "WAITING",
                "saved wait requires its dedicated handler",
            ));
        }
        let call = step
            .call
            .clone()
            .filter(|call| step.call_id.as_ref() == Some(&call.call_id))
            .ok_or_else(|| Error::new("INVALID_STATE", "saved approval has no actual Call"))?;
        let (&id, record) = unresolved[0];
        if (record.kind == "approval" && step.stage.as_deref() == Some("after"))
            || (record.kind == "input" && step.stage.as_deref() == Some("before"))
        {
            return Err(Error::new(
                "INVALID_STATE",
                "saved feedback does not match Tool stage",
            ));
        }
        let selected = reply_order.is_empty() && input.is_some();
        reply_order.push(id);
        targeted |= selected;
        if record.kind == "input" {
            let mut destination = &mut feedback;
            let mut children = &mut tasks;
            // scene_step above has validated each current containment edge.
            // Rebuild task state at those exact coordinates, never by Call ID
            // across sibling tasks or children.
            for (index, node) in position.nodes.iter().enumerate() {
                let task_state = children.entry(node.clone()).or_default();
                task_state.waits.push(wait::Wait {
                    nodes: position.nodes[index + 1..].to_vec(),
                    step: position.step.clone(),
                });
                destination = &mut task_state.feedback;
                children = &mut task_state.children;
            }
            if destination
                .insert(
                    call.call_id.clone(),
                    super::feedback::Saved {
                        call,
                        id,
                        record: record.clone(),
                        input: input.filter(|_| selected).cloned(),
                    },
                )
                .is_some()
            {
                return Err(Error::new(
                    "INVALID_STATE",
                    "saved feedback operation is ambiguous",
                ));
            }
            continue;
        }
        approval_input |= selected;
        let mut owned_questions = &mut questions;
        let mut children = &mut tasks;
        for (index, node) in position.nodes.iter().enumerate() {
            let task_state = children.entry(node.clone()).or_default();
            task_state.waits.push(wait::Wait {
                nodes: position.nodes[index + 1..].to_vec(),
                step: position.step.clone(),
            });
            owned_questions = &mut task_state.questions;
            children = &mut task_state.children;
        }
        if owned_questions
            .insert(
                call.call_id.clone(),
                Question {
                    call,
                    id,
                    message: record.question.clone(),
                    input: input.filter(|_| selected).cloned(),
                },
            )
            .is_some()
        {
            return Err(Error::new(
                "INVALID_STATE",
                "saved approval Call ownership is ambiguous",
            ));
        }
    }
    if input.is_some() && !targeted {
        return Err(Error::new(
            "NOT_FOUND",
            "reply does not identify a saved waiting question",
        ));
    }
    if approval_input {
        approved(input.expect("selected approval has submitted input"))?;
    }
    Ok(Some(super::State {
        waits,
        reply_order,
        questions,
        history,
        tasks,
        feedback,
        feedback_history,
    }))
}

impl Handle {
    pub(crate) fn load(&self, state: super::State) -> Vec<wait::Wait> {
        self.0.loading.store(true, Ordering::Release);
        let mut directory = self.0.questions.lock().expect("question lock poisoned");
        // Resolved IDs are tombstones, not reusable grants. Retain their
        // reservation so a reset application generator cannot give an old
        // reply ID to a different operation after recovery.
        for (id, submitted) in state.history {
            directory.insert(
                id,
                super::Question {
                    active: submitted.is_some(),
                    owner: Arc::downgrade(&self.0),
                    sender: None,
                    submitted,
                    feedback: None,
                },
            );
        }
        for (id, feedback) in state.feedback_history {
            directory.insert(
                id,
                super::Question {
                    // A partially collected question remains routable after
                    // recovery. The saved task installs its sender
                    // when the run is first polled.
                    active: feedback.submitted.len() < feedback.count,
                    owner: Arc::downgrade(&self.0),
                    sender: None,
                    submitted: None,
                    feedback: Some(feedback),
                },
            );
        }
        *self
            .0
            .feedback
            .lock()
            .expect("saved feedback lock poisoned") = state.feedback;
        let mut order = self.0.order.lock().expect("question order lock poisoned");
        if self.0.parent.is_none() {
            *order = state
                .reply_order
                .into_iter()
                .map(super::Key::Agent)
                .collect();
        } else {
            // An enclosing Workflow can already have loaded the global
            // order. A local Agent must never replace it with its own subset.
            for id in state.reply_order {
                if !order.contains(&super::Key::Agent(id)) {
                    order.push_back(super::Key::Agent(id));
                }
            }
        }
        drop(order);
        *self.0.calls.lock().expect("saved question lock poisoned") = state.questions;
        *self.0.tasks.lock().expect("saved task lock poisoned") = state.tasks;
        state.waits
    }

    pub(crate) fn is_loading(&self) -> bool {
        self.0.loading.load(Ordering::Acquire)
    }

    /// Attach only this saved execution's task state to its actual Handle.
    /// No new question, execution or persistence lifecycle is created here.
    pub(crate) fn attach(&self, node: &wait::Node, task: &Handle) -> Vec<wait::Wait> {
        let Some(state) = self
            .0
            .tasks
            .lock()
            .expect("saved task lock poisoned")
            .remove(node)
        else {
            return Vec::new();
        };
        *task.0.calls.lock().expect("saved question lock poisoned") = state.questions;
        *task.0.tasks.lock().expect("saved task lock poisoned") = state.children;
        *task
            .0
            .feedback
            .lock()
            .expect("saved feedback lock poisoned") = state.feedback;
        task.0.loading.store(true, Ordering::Release);
        state.waits
    }

    async fn resume_approval(
        &self,
        step: &Step,
        cancellation: &Cancellation,
    ) -> Result<Call, Error> {
        let saved = step
            .call
            .as_ref()
            .ok_or_else(|| Error::new("INVALID_STATE", "saved Call missing"))?;
        let question = self
            .0
            .calls
            .lock()
            .expect("saved question lock poisoned")
            .remove(&saved.call_id)
            .filter(|question| &question.call == saved)
            .ok_or_else(|| Error::new("WAITING", "saved approval has no saved task"))?;
        let (sender, receiver) = oneshot::channel();
        {
            let mut directory = self.0.questions.lock().expect("question lock poisoned");
            let entry = directory
                .get_mut(&question.id)
                .expect("reserved saved question");
            entry.owner = Arc::downgrade(&self.0);
            entry.active = question.input.is_some();
            entry.sender = question.input.is_none().then_some(sender);
            entry.submitted = question.input.as_ref().map(feedback_signature);
        }
        let message = if let Some(message) = question.input {
            message
        } else {
            let (ack, presented) = oneshot::channel();
            self.push(Change::Present {
                call: saved.clone(),
                id: question.id,
                question: Box::new(question.message),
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
            super::feedback::release_slot();
            crate::cancellation::cancellable(
                async {
                    receiver
                        .await
                        .map_err(|_| Error::new("CANCELLED", "waiting handler ended"))
                },
                cancellation,
            )
            .await?
        };
        let decision = approved(&message)?;
        let (ack, consumed) = oneshot::channel();
        self.push(Change::Answered {
            call: saved.clone(),
            id: question.id,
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
        super::feedback::acquire_slot(cancellation).await?;
        if decision {
            Ok(saved.clone())
        } else {
            Err(Error::new("PERMISSION_DENIED", "operation denied by user"))
        }
    }
}

pub(crate) async fn consume(
    run: Option<&Handle>,
    step: &Step,
    cancellation: &Cancellation,
) -> Result<Option<Call>, Error> {
    // A Tool can already have consumed its approval before asking for ordinary
    // input. Recover that exact operation's approval, not a fresh question
    // behind the still-pending input. The caller rechecks the current policy
    // and compares the actual Call, so Deny or changed arguments never inherit it.
    if step.stage.as_deref() == Some("call")
        && step.waits.values().any(|wait| {
            wait.kind == "input"
                && wait.status == crate::runtime::agent::node::status::wait::Status::Waiting
        })
    {
        let mut authorized = false;
        for record in step.waits.values().filter(|wait| wait.kind == "approval") {
            record.validate()?;
            if record.status != crate::runtime::agent::node::status::wait::Status::Resolved {
                return Err(Error::new(
                    "INVALID_STATE",
                    "Tool input precedes its approval",
                ));
            }
            let feedback = &record.feedback.as_slice()[0];
            if !approved(feedback)? {
                return Err(Error::new(
                    "PERMISSION_DENIED",
                    "saved operation was denied",
                ));
            }
            authorized = true;
        }
        if authorized {
            return step.call.clone().map(Some).ok_or_else(|| {
                Error::new("INVALID_STATE", "saved approved Tool has no actual Call")
            });
        }
    }
    if !matches!(step.stage.as_deref(), Some("before" | "call"))
        || !step.waits.values().any(|wait| {
            wait.status == crate::runtime::agent::node::status::wait::Status::Waiting
                && wait.kind == "approval"
        })
    {
        return Ok(None);
    }
    run.ok_or_else(|| Error::new("WAITING", "saved approval has no execution owner"))?
        .resume_approval(step, cancellation)
        .await
        .map(Some)
}
