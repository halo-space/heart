use std::future::Future;

use crate::Cancellation;
use crate::components::message::Message;

pub(crate) mod binding;
pub(crate) mod schema;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Wait {
    pub wait_id: String,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Signal<O> {
    Complete(O),
    Wait(Wait),
}

pub trait Node<E>: Send + Sync + 'static {
    /// Execute this node as part of one run's cancellation scope.
    fn call(
        &self,
        message: Message,
        cancellation: Cancellation,
    ) -> impl Future<Output = Result<Signal<Message>, E>> + Send;
}

/// A normal async function or closure is a Node without an adapter object.
/// Its successful value is promoted to `Signal::Complete` by the blanket
/// implementation; functions that need `Wait` can implement `Node` directly.
///
/// Node callbacks receive an owned `Cancellation` handle. The handle is cheap
/// to clone because it shares one cancellation state, and owning it lets the
/// returned Future move into Runtime tasks without borrowing a caller frame.
impl<E, F, Fut> Node<E> for F
where
    F: Fn(Message, Cancellation) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Message, E>> + Send + 'static,
{
    async fn call(
        &self,
        message: Message,
        cancellation: Cancellation,
    ) -> Result<Signal<Message>, E> {
        (self)(message, cancellation).await.map(Signal::Complete)
    }
}
