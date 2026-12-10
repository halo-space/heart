use std::sync::{
    Arc,
    atomic::{AtomicI64, AtomicUsize, Ordering},
};

use futures_util::StreamExt;
use halo::agent::node::Echo;
use halo::agent::workflow::{
    Builder,
    graph::{END, START},
};
use halo::agent::{Cancellation, Error, Input, Payload};

#[test]
fn builder_rejects_a_cycle_outside_an_explicit_loop() {
    let mut builder = Builder::new("direct-cycle");
    builder.add_node("a", Echo).unwrap();
    builder.add_node("b", Echo).unwrap();
    builder.add_edge(START, "a").unwrap();
    builder.add_edge("a", "b").unwrap();
    builder.add_edge("b", "a").unwrap();
    builder.add_edge("b", END).unwrap();

    let error = builder.compile().unwrap_err();
    assert_eq!(error.code.as_str(), "GRAPH_CYCLE");
}

#[test]
fn builder_allows_one_condition_and_one_explicit_loop_per_source() {
    let mut builder = Builder::new("relation-duplicates");
    for id in ["source", "left", "right"] {
        builder.add_node(id, Echo).unwrap();
    }
    builder
        .add_conditional_edges(
            "source",
            |_messages| async { Ok::<_, Error>(vec!["left".into()]) },
            ["left"],
        )
        .unwrap();
    let error = match builder.add_conditional_edges(
        "source",
        |_messages| async { Ok::<_, Error>(vec!["right".into()]) },
        ["right"],
    ) {
        Ok(_) => panic!("duplicate condition was accepted"),
        Err(error) => error,
    };
    assert_eq!(error.code.as_str(), "DUPLICATE_CONDITION");

    let mut loops = Builder::new("loop-duplicates");
    for id in ["source", "target"] {
        loops.add_node(id, Echo).unwrap();
    }
    loops
        .add_loop_edge("source", "target", |_| async { true })
        .unwrap();
    let error = match loops.add_loop_edge("source", "target", |_| async { true }) {
        Ok(_) => panic!("duplicate loop was accepted"),
        Err(error) => error,
    };
    assert_eq!(error.code.as_str(), "DUPLICATE_LOOP");
}

fn ids(start: i64) -> impl Fn() -> i64 + Send + Sync {
    let next = AtomicI64::new(start);
    move || next.fetch_add(1, Ordering::SeqCst)
}

#[test]
fn async_condition_is_evaluated_during_execution() {
    futures_executor::block_on(async {
        let mut builder = Builder::new("async-route");
        for id in ["source", "left", "right"] {
            builder.add_node(id, Echo).unwrap();
        }
        builder.add_edge(START, "source").unwrap();
        builder
            .add_conditional_edges(
                "source",
                |_messages| async move { Ok::<_, Error>(vec!["left".into()]) },
                ["left", "right"],
            )
            .unwrap();
        builder.add_edge("left", END).unwrap();
        builder.add_edge("right", END).unwrap();
        let compiled = builder.compile().unwrap();
        let checkpoint = std::sync::Arc::new(halo::agent::core::checkpoint::Memory::new());
        let workflow = halo::agent::workflow::with_compile(compiled)
            .with_checkpoint(checkpoint.clone())
            .with_id_fn(ids(1));
        let mut events = workflow
            .run(
                Cancellation::new(),
                1,
                1,
                Input {
                    metadata: Default::default(),
                    payload: vec![Payload::text("start")],
                },
                true,
            )
            .await
            .unwrap();
        while let Some(event) = events.next().await {
            event.unwrap();
        }
        let state: halo::agent::workflow::State = serde_json::from_value(
            halo::agent::checkpoint::Checkpoint::load(
                checkpoint.as_ref(),
                1,
                1,
                &Cancellation::new(),
            )
            .await
            .unwrap(),
        )
        .unwrap();
        assert_eq!(state.nodes["left"].executions.len(), 1);
        assert!(state.nodes["right"].executions.is_empty());
    });
}

#[test]
fn async_loop_is_evaluated_for_each_iteration() {
    futures_executor::block_on(async {
        let checks = Arc::new(AtomicUsize::new(0));
        let mut builder = Builder::new("async-loop");
        for id in ["generate", "validate"] {
            builder.add_node(id, Echo).unwrap();
        }
        builder.add_edge(START, "generate").unwrap();
        builder.add_edge("generate", "validate").unwrap();
        builder.add_edge("validate", END).unwrap();
        {
            let checks = Arc::clone(&checks);
            builder
                .add_loop_edge("validate", "generate", move |_messages| {
                    let checks = Arc::clone(&checks);
                    async move {
                        tokio::task::yield_now().await;
                        checks.fetch_add(1, Ordering::SeqCst) == 0
                    }
                })
                .unwrap();
        }

        let compiled = builder.compile().unwrap();
        let checkpoint = std::sync::Arc::new(halo::agent::core::checkpoint::Memory::new());
        let workflow = halo::agent::workflow::with_compile(compiled)
            .with_checkpoint(checkpoint.clone())
            .with_id_fn(ids(10));
        let mut events = workflow
            .run(
                Cancellation::new(),
                1,
                1,
                Input {
                    metadata: Default::default(),
                    payload: vec![Payload::text("start")],
                },
                true,
            )
            .await
            .unwrap();
        while let Some(event) = events.next().await {
            event.unwrap();
        }
        let state: halo::agent::workflow::State = serde_json::from_value(
            halo::agent::checkpoint::Checkpoint::load(
                checkpoint.as_ref(),
                1,
                1,
                &Cancellation::new(),
            )
            .await
            .unwrap(),
        )
        .unwrap();
        assert_eq!(checks.load(Ordering::SeqCst), 2);
        assert_eq!(state.nodes["generate"].executions.len(), 2);
        assert_eq!(state.nodes["validate"].executions.len(), 2);
    });
}
