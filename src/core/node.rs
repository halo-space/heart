//! Small concrete Nodes that exercise the shared Node contract.

use crate::{
    Cancellation, Error, Message,
    components::node::{Node, Signal},
};

/// Pass input through unchanged. Useful as a lightweight Workflow node.
pub struct Echo;

impl Node<Error> for Echo {
    async fn call(
        &self,
        input: Message,
        _cancellation: Cancellation,
    ) -> Result<Signal<Message>, Error> {
        Ok(Signal::Complete(input))
    }
}
