use std::future::Future;

use crate::Cancellation;

pub type Error = crate::Error;

/// A directly orchestrated business computation. Function does not know about
/// Graph, Runtime, Messages, node IDs, or execution IDs.
///
/// Function callbacks receive an owned `Cancellation` handle. The handle is
/// cheap to clone because it shares one cancellation state, and owning it
/// keeps the returned Future independent of the caller's stack frame.
pub trait Function<I, O>: Send + Sync {
    fn call(
        &self,
        input: I,
        cancellation: Cancellation,
    ) -> impl std::future::Future<Output = Result<O, Error>> + Send;
}

impl<I, O, F, Fut> Function<I, O> for F
where
    I: Send + 'static,
    O: Send + 'static,
    F: Fn(I, Cancellation) -> Fut + Send + Sync,
    Fut: Future<Output = Result<O, Error>> + Send + 'static,
{
    async fn call(&self, input: I, cancellation: Cancellation) -> Result<O, Error> {
        (self)(input, cancellation).await
    }
}

#[cfg(test)]
#[path = "../../tests/unit/embedded/src_components_function_tests.rs"]
mod tests;
