#![allow(unused_imports)]

use futures_executor::block_on;
use futures_util::stream;
use halo::agent::checkpoint::Checkpoint;
use halo::agent::memory;
use halo::agent::message::Role;
use halo::agent::model;
use halo::agent::node::{Node, Signal, View, Wait as NodeWait};
use halo::agent::tool::{Call, Tool, ToolDefinition};
use halo::agent::workflow::graph::{END, START};
use halo::agent::workflow::*;
use halo::agent::{Agent, Cancellation, Error, Input as AgentInput, Message, Messages};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

pub(crate) fn test_runtime(chat_id: i64, workflow: Compile) -> Runtime {
    let mut runtime = Runtime::with_compile(workflow);
    let mut engine = super::Engine::new(chat_id, chat_id, runtime.workflow.clone())
        .expect("construct test Workflow engine");
    runtime.configure(&mut engine);
    *Arc::get_mut(&mut runtime.engine)
        .expect("Workflow execution is unexpectedly shared")
        .get_mut()
        .expect("Workflow execution lock poisoned") = Some(super::Slot {
        session_id: chat_id,
        chat_id,
        engine: Some(engine),
        active: false,
    });
    runtime
}

mod unit {
    use super::*;
    include!("../workflow_runtime.rs");
}
