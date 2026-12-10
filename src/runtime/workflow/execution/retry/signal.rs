//! Continue an ordinary Node in its current Attempt after user feedback.

use super::*;
use crate::runtime::workflow::wait;

pub(super) async fn call(
    executor: &dyn graph::ErasedNode,
    input: &mut Value,
    saved: Option<wait::Signal>,
    idx: u32,
    cancellation: &crate::Cancellation,
) -> Result<Signal<Value>, Error> {
    let Some(interaction) = events::interaction() else {
        return executor.call(input.clone(), cancellation.clone()).await;
    };
    let exec_id = events::exec_id()
        .ok_or_else(|| Error::new("INVALID_STATE", "Workflow signal has no execution owner"))?;
    if let Some(saved) = saved {
        let message = match saved.response {
            Some(message) => {
                events::entered(idx).await?;
                *message
            }
            None => receive(&interaction, exec_id, &saved.id, idx, false, cancellation).await?,
        };
        *input = serialize(message)?;
    }
    loop {
        let signal = executor.call(input.clone(), cancellation.clone()).await?;
        let Signal::Wait(wait) = signal else {
            return Ok(signal);
        };
        let message = receive(
            &interaction,
            exec_id,
            &wait.wait_id,
            idx,
            true,
            cancellation,
        )
        .await?;
        *input = serialize(message)?;
    }
}

fn serialize(message: crate::Message) -> Result<Value, Error> {
    serde_json::to_value(message).map_err(|error| Error::new("SERIALIZATION", error.to_string()))
}

async fn receive(
    interaction: &crate::runtime::reply::Handle,
    exec_id: i64,
    id: &str,
    idx: u32,
    fresh: bool,
    cancellation: &crate::Cancellation,
) -> Result<crate::Message, Error> {
    let receive = interaction.signal(exec_id, id)?;
    let result = async {
        let attempt = || node::Attempt {
            idx,
            ..Default::default()
        };
        if fresh {
            events::commit(attempt(), events::Change::Pause(id.into())).await?;
        }
        interaction.suspend();
        let message = crate::cancellation::cancellable(
            async {
                receive
                    .await
                    .map_err(|_| Error::new("CANCELLED", "Workflow wait ended"))
            },
            cancellation,
        )
        .await?;
        events::commit(
            attempt(),
            events::Change::Answer(id.into(), Box::new(message.clone())),
        )
        .await?;
        Ok(message)
    }
    .await;
    interaction.close_signal(exec_id, id);
    let message = result?;
    interaction.continue_execution(cancellation).await?;
    Ok(message)
}
