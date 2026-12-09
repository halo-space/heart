//! Workflow memory lifecycle: begin, resume, and close the short-memory record.

use super::*;
use crate::components::message::Role;

impl Engine {
    pub(super) async fn begin_memory(
        &mut self,
        initial_messages: &Messages,
        cancellation: &crate::Cancellation,
    ) -> Result<(), Error> {
        let Some(memory) = self.memory.clone() else {
            return Ok(());
        };
        if self.memory_execute.is_some() {
            return Ok(());
        }
        let input = current_message(initial_messages).map(|message| {
            message
                .map(crate::components::payload::from_message)
                .unwrap_or_default()
        })?;
        let run = if self.state.initial.is_some() {
            memory
                .resume_for(input, crate::memory::short::Type::Workflow, cancellation)
                .await?
        } else {
            memory
                .begin_for(input, crate::memory::short::Type::Workflow, cancellation)
                .await?
        };
        self.memory_execute = Some(run);
        Ok(())
    }

    pub(super) async fn close_memory(
        &mut self,
        result: &Result<Messages, Error>,
    ) -> Result<(), Error> {
        if self.memory_closed {
            return Ok(());
        }
        let Some(run) = self.memory_execute.clone() else {
            return Ok(());
        };
        let status = match result {
            Err(error) if error.code == crate::ErrorCode::Waiting => return Ok(()),
            Ok(_) => crate::memory::short::chat::Status::Completed,
            Err(error) if error.code == crate::ErrorCode::Cancelled => {
                crate::memory::short::chat::Status::Cancelled
            }
            Err(_) => crate::memory::short::chat::Status::Failed,
        };
        run.settle(self.state.usage.clone());
        let graph = serde_json::to_value(self.definition())
            .map_err(|error| Error::new("SERIALIZATION", error.to_string()))?;
        let state = self.snapshot()?;
        let message = result.as_ref().ok().and_then(|messages| {
            messages
                .as_slice()
                .iter()
                .rev()
                .find(|message| message.role == Role::Assistant)
                .cloned()
        });
        run.close_workflow(status, message, Some(graph), Some(state))
            .await?;
        self.memory_closed = true;
        Ok(())
    }
}
