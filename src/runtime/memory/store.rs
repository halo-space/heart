//! Runtime memory lifecycle for one Agent or Workflow Chat.
//!
//! This module only owns the type-erased wiring and terminal Chat writeback.
//! Storage contracts remain in `components::memory`.

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use serde_json::{Map, Value};

use crate::cancellation::cancellable;
use crate::components::agent::Input;
use crate::components::memory::short::chat::Store as _;
use crate::components::memory::{
    Memory as LongMemory,
    short::{self, chat},
};
use crate::components::message::Role;
use crate::runtime::middlewares::Middlewares;
use crate::runtime::usage::Ledger;
use crate::{Cancellation, Error, Message};

type LoadFuture = Pin<Box<dyn Future<Output = Result<Vec<Message>, Error>> + Send + 'static>>;
type CreateFuture = Pin<Box<dyn Future<Output = Result<chat::Chat, Error>> + Send + 'static>>;
type SaveFuture = Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'static>>;

trait Backend: Send + Sync {
    fn validate(&self) -> Result<(), Error>;
    fn load(
        &self,
        metadata: Map<String, Value>,
        hooks: Middlewares,
        cancellation: Cancellation,
    ) -> LoadFuture;
    fn create(&self, input: Input, owner: short::Type, cancellation: Cancellation) -> CreateFuture;
    fn resume(&self, input: Input, owner: short::Type, cancellation: Cancellation) -> CreateFuture;
    fn save(&self, value: chat::Chat, state: Option<Value>) -> SaveFuture;
}

struct Store<S, L>(Arc<crate::runtime::memory::Config<S, L>>);

impl<S, L> Backend for Store<S, L>
where
    S: short::Store + 'static,
    L: LongMemory + 'static,
{
    fn validate(&self) -> Result<(), Error> {
        self.0.validate()
    }

    fn load(
        &self,
        metadata: Map<String, Value>,
        hooks: Middlewares,
        cancellation: Cancellation,
    ) -> LoadFuture {
        let config = self.0.clone();
        Box::pin(async move { super::context::load(config, metadata, hooks, &cancellation).await })
    }

    fn create(&self, input: Input, owner: short::Type, cancellation: Cancellation) -> CreateFuture {
        let config = self.0.clone();
        Box::pin(async move {
            let id = Identity::parse(&input.metadata)?;
            let now = now_ms();
            let metadata = input.metadata.clone();
            let request = chat::Chat {
                id: id.chat_id,
                user_id: id.user_id,
                agent_id: id.agent_id,
                session_id: id.session_id,
                r#type: owner.clone(),
                status: chat::Status::Running,
                input: Some(chat::Request {
                    metadata: input.metadata,
                    payload: input
                        .payload
                        .into_iter()
                        .map(|p| chat::Payload {
                            r#type: p.r#type,
                            data: p.data,
                            mime_type: p.mime_type,
                        })
                        .collect(),
                }),
                message: None,
                usage: None,
                graph: None,
                state: None,
                metadata,
                started_time: Some(now),
                completed_time: None,
                created_time: now,
                updated_time: now,
            };
            let record = config.chat().create(request.clone(), &cancellation).await?;
            if record.id != request.id
                || !id.matches(&record, &owner)
                || record.input != request.input
                || record.status != chat::Status::Running
            {
                return Err(Error::new(
                    "INVALID_RESPONSE",
                    "Chat create returned a different request or identity",
                ));
            }
            Ok(record)
        })
    }

    fn resume(&self, input: Input, owner: short::Type, cancellation: Cancellation) -> CreateFuture {
        let config = self.0.clone();
        Box::pin(async move {
            let id = Identity::parse(&input.metadata)?;
            let record = config.chat().read(id.chat_id, &cancellation).await?;
            if !id.matches(&record, &owner) {
                return Err(Error::new(
                    "CONFLICT",
                    "restored Chat identity does not match",
                ));
            }
            Ok(record)
        })
    }

    fn save(&self, value: chat::Chat, state: Option<Value>) -> SaveFuture {
        let config = self.0.clone();
        Box::pin(async move {
            // Cancellation of execution must not cancel its final closeout write.
            // Backend I/O deadlines remain the backend's responsibility.
            let mut value = value;
            value.state = state;
            config.chat().update(value, &Cancellation::new()).await?;
            Ok(())
        })
    }
}

#[derive(Clone, Default)]
pub(crate) struct Memory(Option<Arc<dyn Backend>>);

impl Memory {
    pub(crate) async fn resume(
        &self,
        input: Input,
        cancellation: &Cancellation,
    ) -> Result<Execute, Error> {
        self.resume_for(input, short::Type::Agent, cancellation)
            .await
    }

    pub(crate) async fn resume_for(
        &self,
        input: Input,
        owner: short::Type,
        cancellation: &Cancellation,
    ) -> Result<Execute, Error> {
        let record = match &self.0 {
            Some(entry) => Some(entry.resume(input, owner, cancellation.clone()).await?),
            None => None,
        };
        Ok(Execute {
            memory: self.clone(),
            record,
            usage: Ledger::default(),
        })
    }
    pub(crate) fn check_identity(&self, original: &Input, modified: &Input) -> Result<(), Error> {
        if self.0.is_some() {
            for field in ["user_id", "agent_id", "session_id", "chat_id"] {
                if modified.metadata.get(field) != original.metadata.get(field) {
                    return Err(Error::new(
                        "INVALID_ARGUMENTS",
                        "middleware cannot change run identity",
                    ));
                }
            }
        }
        Ok(())
    }
    pub(crate) fn set<S, L>(&mut self, config: crate::runtime::memory::Config<S, L>)
    where
        S: short::Store + 'static,
        L: LongMemory + 'static,
    {
        self.0 = Some(Arc::new(Store(Arc::new(config))));
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        match &self.0 {
            Some(entry) => entry.validate(),
            None => Ok(()),
        }
    }

    pub(crate) async fn load(
        &self,
        metadata: Map<String, Value>,
        hooks: Middlewares,
        cancellation: &Cancellation,
    ) -> Result<Vec<Message>, Error> {
        match &self.0 {
            Some(entry) => {
                cancellable(
                    entry.load(metadata, hooks, cancellation.clone()),
                    cancellation,
                )
                .await
            }
            None => Ok(Vec::new()),
        }
    }

    pub(crate) async fn begin(
        &self,
        input: Input,
        cancellation: &Cancellation,
    ) -> Result<Execute, Error> {
        self.begin_for(input, short::Type::Agent, cancellation)
            .await
    }

    pub(crate) async fn begin_for(
        &self,
        input: Input,
        owner: short::Type,
        cancellation: &Cancellation,
    ) -> Result<Execute, Error> {
        let record = match &self.0 {
            Some(entry) => Some(entry.create(input, owner, cancellation.clone()).await?),
            None => None,
        };
        Ok(Execute {
            memory: self.clone(),
            record,
            usage: Ledger::default(),
        })
    }
}

/// Persistence closure for one Agent or Workflow Chat. Model accounting is maintained
/// by runtime::agent; this type owns only the configured writeback operation.
#[derive(Clone, Default)]
pub(crate) struct Execute {
    memory: Memory,
    record: Option<chat::Chat>,
    usage: Ledger,
}

impl Execute {
    pub(crate) fn settle(&self, usage: Option<crate::model::token::Usage>) {
        self.usage.settle(usage);
    }

    pub(crate) fn settle_child(&self, usage: Option<crate::model::token::Usage>) {
        self.usage.settle_child(usage);
    }

    pub(crate) fn refine_last(&self, usage: Option<crate::model::token::Usage>) {
        self.usage.refine_last(usage);
    }

    pub(crate) fn refine_saved(
        &self,
        previous: Option<&crate::model::token::Usage>,
        updated: &crate::model::token::Usage,
    ) {
        self.usage.refine_saved(previous, updated);
    }

    pub(crate) fn usage(&self) -> Option<crate::model::token::Usage> {
        self.usage.total()
    }

    pub(crate) async fn close_with_state(
        &self,
        result: Result<crate::event::Event, Error>,
        graph: Option<Value>,
        state: Option<Value>,
    ) -> Result<crate::event::Event, Error> {
        let result = match &result {
            Ok(crate::event::Event::Complete { message, .. })
                if self.record.is_some() && message.role != Role::Assistant =>
            {
                Err(Error::new(
                    "INVALID_RESPONSE",
                    "final Agent message must have assistant role",
                ))
            }
            _ => result,
        };
        let (status, message) = match &result {
            Ok(crate::event::Event::Complete {
                message,
                finish_reason,
                ..
            }) => (
                if finish_reason.as_deref() == Some("cancelled") {
                    chat::Status::Cancelled
                } else {
                    chat::Status::Completed
                },
                Some(crate::runtime::observation::original_message(message)),
            ),
            Err(error) if error.code == "WAITING" => (chat::Status::Running, None),
            Err(error) => (
                if error.code == "CANCELLED" {
                    chat::Status::Cancelled
                } else {
                    chat::Status::Failed
                },
                None,
            ),
            _ => {
                return Err(Error::new(
                    "INVALID_STATE",
                    "run closure requires a terminal result",
                ));
            }
        };
        if let (Some(entry), Some(mut record)) = (&self.memory.0, self.record.clone()) {
            let terminal_status = matches!(
                &status,
                chat::Status::Completed | chat::Status::Failed | chat::Status::Cancelled
            );
            record.graph = graph;
            record.status = status;
            record.message = message.filter(|m| m.role == Role::Assistant);
            record.usage = self.usage.total();
            if terminal_status {
                record.completed_time = Some(now_ms());
            }
            // Waiting only suspends this invocation. Checkpoint owns the
            // resumable scene; the complete runtime state is written into
            // the same Chat record once that Chat actually terminates.
            entry
                .save(record, if terminal_status { state } else { None })
                .await?;
        }
        result
    }

    /// Workflow closeout uses the same Chat persistence path but does
    /// not require its terminal output to be an Assistant message. A
    /// Workflow may intentionally finish with a Function or Tool message;
    /// Chat.message remains optional while Chat.state retains the complete
    /// runtime scene.
    pub(crate) async fn close_workflow(
        &self,
        status: chat::Status,
        message: Option<Message>,
        graph: Option<Value>,
        state: Option<Value>,
    ) -> Result<(), Error> {
        if let (Some(entry), Some(mut record)) = (&self.memory.0, self.record.clone()) {
            record.status = status;
            record.message = message.filter(|m| m.role == Role::Assistant);
            record.graph = graph;
            record.usage = self.usage.total();
            record.completed_time = Some(now_ms());
            entry.save(record, state).await?;
        }
        Ok(())
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|v| i64::try_from(v.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

pub(super) struct Identity {
    pub(super) user_id: i64,
    pub(super) agent_id: i64,
    pub(super) session_id: i64,
    pub(super) chat_id: i64,
}

impl Identity {
    pub(super) fn parse(metadata: &Map<String, Value>) -> Result<Self, Error> {
        let id = |field: &str| {
            metadata
                .get(field)
                .and_then(Value::as_i64)
                .filter(|value| *value > 0)
                .ok_or_else(|| {
                    Error::new("INVALID_ARGUMENTS", "memory requires an i64 identity")
                        .with_details(field)
                })
        };
        Ok(Self {
            user_id: id("user_id")?,
            agent_id: id("agent_id")?,
            session_id: id("session_id")?,
            chat_id: id("chat_id")?,
        })
    }

    pub(super) fn matches(&self, value: &chat::Chat, owner: &short::Type) -> bool {
        value.user_id == self.user_id
            && value.agent_id == self.agent_id
            && value.session_id == self.session_id
            && &value.r#type == owner
    }
}
