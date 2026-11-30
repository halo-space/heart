//! Runtime memory context assembly and request-triggered background work.
//!
//! The context combines short Chat/Session records with explicitly selected
//! long-memory records. The same configured long-memory component is used for
//! reads and for later extraction writeback.

use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::cancellation::cancellable;
use crate::components::agent::{Input, Payload};
use crate::components::memory::short::{chat::Store as _, session::Store as _};
use crate::components::memory::{
    self, Memory as LongMemory,
    short::{self, chat, session},
};
use crate::components::message::Role;
use crate::components::model::content::part::Part;
use crate::runtime::middlewares::Middlewares;
use crate::{Cancellation, Error, Message, Messages};

use super::store::Identity;
use super::{Config, compression, extraction};

pub(super) async fn load<S, L>(
    config: Arc<Config<S, L>>,
    metadata: Map<String, Value>,
    hooks: Middlewares,
    cancellation: &Cancellation,
) -> Result<Vec<Message>, Error>
where
    S: short::Store + 'static,
    L: LongMemory + 'static,
{
    let identity = Identity::parse(&metadata)?;
    let session = cancellable(
        config.session().read(identity.session_id, cancellation),
        cancellation,
    )
    .await?;
    if session.id != identity.session_id
        || session.user_id != identity.user_id
        || session.r#type != short::Type::Agent
    {
        return Err(Error::new(
            "INVALID_ARGUMENTS",
            "memory Session ownership does not match input",
        ));
    }
    let options = json!({"filter": {
        "user_id":identity.user_id,"agent_id":identity.agent_id,
        "session_id":identity.session_id,"type":"agent"
    },"sort":{"field":"created_time","order":"asc"}})
    .as_object()
    .unwrap()
    .clone();
    let mut chats = cancellable(config.chat().list(options, cancellation), cancellation).await?;
    let mut ids = std::collections::BTreeSet::new();
    for value in &chats {
        if value.id <= 0 || !identity.matches(value, &short::Type::Agent) || !ids.insert(value.id) {
            return Err(Error::new(
                "INVALID_ARGUMENTS",
                "invalid memory Chat history ownership or duplicate id",
            ));
        }
    }
    // Snapshot-only initialization; subsequent writes are not merged into run.
    chats.retain(|value| value.id != identity.chat_id);
    chats.sort_by_key(|value| (value.created_time, value.id));
    let mut messages = Vec::new();
    let after = coverage(&session, &chats)?;
    if let Some(summary) = &session.summary {
        messages.push(context("Session summary", summary, Map::new()));
    }
    let mut compression_input = messages.clone();
    let mut extraction_input = Vec::new();
    // The trigger counts only completed Chat Usage after the summary's
    // coverage endpoint. The summary's own Usage is a display field for the
    // latest compression call; including it here would count the same history
    // again on every rolling compression.
    let mut total: u64 = 0;
    let mut endpoints = None;
    let mut blocked = false;
    let mut pairs = Vec::new();
    for value in chats.into_iter().skip(after) {
        // A running/incomplete earlier Chat may complete later. A closed range
        // must not swallow it just because a later Chat completed first.
        blocked |= value.status == chat::Status::Running;
        if value.status != chat::Status::Completed {
            continue;
        }
        let (Some(input), Some(message)) = (value.input, value.message) else {
            blocked = true;
            continue;
        };
        if message.role != Role::Assistant {
            return Err(Error::new(
                "INVALID_ARGUMENTS",
                "Chat final message must have assistant role",
            ));
        }
        let user = crate::components::agent_input::user_message(Input {
            metadata: input.metadata,
            payload: input
                .payload
                .into_iter()
                .map(|payload| Payload {
                    r#type: payload.r#type,
                    data: payload.data,
                    mime_type: payload.mime_type,
                })
                .collect(),
        });
        if !blocked {
            pairs.push((
                value.id,
                user.clone(),
                message.clone(),
                compression::tokens(value.usage.as_ref()),
            ));
        }
        messages.push(user);
        messages.push(message);
    }
    let selected = compression_window(&config, pairs);
    for (id, user, message, usage) in selected {
        extraction_input.push(user.clone());
        extraction_input.push(message.clone());
        compression_input.push(user);
        compression_input.push(message);
        total = total.saturating_add(usage);
        endpoints = Some((endpoints.map_or(id, |(from, _)| from), id));
    }
    for scope in &config.scopes {
        let agent_id = (scope == "agent").then_some(identity.agent_id);
        for kind in [
            memory::Type::Summary,
            memory::Type::Fact,
            memory::Type::Preference,
        ] {
            let item = cancellable(
                config
                    .long
                    .get(identity.user_id, agent_id, None, kind.clone(), cancellation),
                cancellation,
            )
            .await?;
            if let Some(item) = item {
                if item.user_id != identity.user_id
                    || item.agent_id != agent_id
                    || item.session_id.is_some()
                    || item.r#type != kind
                    || item.content.trim().is_empty()
                {
                    return Err(Error::new(
                        "INVALID_ARGUMENTS",
                        "long memory returned a different scope or invalid content",
                    ));
                }
                messages.push(context(
                    "Long-term memory",
                    &item.content,
                    item.metadata.unwrap_or_default(),
                ));
            }
        }
    }
    if !cancellation.is_cancelled() {
        compression::start(
            config,
            session,
            compression_input,
            endpoints,
            total,
            hooks,
            extraction::Work {
                agent_id: identity.agent_id,
                input: Messages::new(extraction_input),
            },
        );
    }
    Ok(messages)
}

pub(crate) fn compression_window<S, L>(
    config: &Config<S, L>,
    mut pairs: Vec<(i64, Message, Message, u64)>,
) -> Vec<(i64, Message, Message, u64)>
where
    S: short::Store,
    L: LongMemory,
{
    let retain = config.compression_retain().filter(|value| *value > 0);
    let limit = config.compression_limit().filter(|value| *value > 0);
    if retain.is_none() && limit.is_none() {
        return pairs;
    }

    let mut end = pairs.len();
    if let Some(retain) = retain {
        let mut kept = 0_u64;
        while end > 0 {
            let (_, user, assistant, _) = &pairs[end - 1];
            let pair_tokens =
                config.compression_count(&Messages::new([user.clone(), assistant.clone()]));
            if kept.saturating_add(pair_tokens) > retain {
                break;
            }
            kept = kept.saturating_add(pair_tokens);
            end -= 1;
        }
    }

    if let Some(limit) = limit {
        let mut used = 0_u64;
        let mut limited_end = 0;
        while limited_end < end {
            let (_, user, assistant, _) = &pairs[limited_end];
            let pair_tokens =
                config.compression_count(&Messages::new([user.clone(), assistant.clone()]));
            if limited_end > 0 && used.saturating_add(pair_tokens) > limit {
                break;
            }
            used = used.saturating_add(pair_tokens);
            limited_end += 1;
        }
        end = limited_end;
    }
    pairs.truncate(end);
    pairs
}

fn coverage(session: &session::Session, chats: &[chat::Chat]) -> Result<usize, Error> {
    let from = session
        .metadata
        .get("from")
        .filter(|value| !value.is_null());
    let to = session.metadata.get("to").filter(|value| !value.is_null());
    let invalid = || Error::new("INVALID_ARGUMENTS", "invalid Session summary coverage");
    match (&session.summary, from, to) {
        (None, None, None) => Ok(0),
        (Some(summary), Some(from), Some(to)) if !summary.trim().is_empty() => {
            // Business endpoint IDs, resolved against original retained history.
            // They are not timestamps, idx values or an id-arithmetic interval.
            let from = from.as_i64().ok_or_else(invalid)?;
            let to = to.as_i64().ok_or_else(invalid)?;
            let start = chats
                .iter()
                .position(|value| value.id == from)
                .ok_or_else(invalid)?;
            let end = chats
                .iter()
                .position(|value| value.id == to)
                .ok_or_else(invalid)?;
            if start > end {
                return Err(invalid());
            }
            Ok(end + 1)
        }
        _ => Err(invalid()),
    }
}

fn context(label: &str, content: &str, metadata: Map<String, Value>) -> Message {
    // Recalled user-derived data is context, not higher-priority instructions.
    let mut message = Message::new(Role::User);
    message.content.push(Part {
        r#type: "text".into(),
        data: crate::components::model::content::part::object(
            json!({"value":format!("[{label}]\n{content}")}),
        ),
        mime_type: None,
    });
    message.metadata = metadata;
    crate::runtime::observation::clear_source(&mut message);
    message
}
