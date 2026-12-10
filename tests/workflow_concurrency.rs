//! The outer Workflow budget counts actual leaves, never Graph containers.
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
};

use futures_util::{StreamExt, poll};
use halo::agent::workflow::{
    Builder, Compile,
    graph::{END, START},
};
use halo::agent::{Cancellation, Error, Input, Message};
use serde_json::json;

#[path = "support/workflow.rs"]
mod support;

#[derive(Default)]
struct Probe {
    active: AtomicUsize,
    peak: AtomicUsize,
    calls: AtomicUsize,
}
struct Active(Arc<Probe>);
impl Active {
    fn new(probe: Arc<Probe>) -> Self {
        let active = probe.active.fetch_add(1, Ordering::SeqCst) + 1;
        probe.peak.fetch_max(active, Ordering::SeqCst);
        probe.calls.fetch_add(1, Ordering::SeqCst);
        Self(probe)
    }
}
impl Drop for Active {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

fn compiled(probe: Arc<Probe>, branches: usize, depth: usize) -> Compile {
    gated(probe, branches, depth, None)
}
fn gated(
    probe: Arc<Probe>,
    branches: usize,
    depth: usize,
    gate: Option<Arc<AtomicBool>>,
) -> Compile {
    let mut builder = Builder::new("concurrency-leaves");
    for index in 0..branches {
        let probe = probe.clone();
        let gate = gate.clone();
        let name = format!("leaf_{index}");
        builder
            .add_node(&name, move |_: Message, cancellation: Cancellation| {
                let probe = probe.clone();
                let gate = gate.clone();
                async move {
                    let _active = Active::new(probe);
                    if let Some(gate) = gate {
                        while !gate.load(Ordering::SeqCst) {
                            if cancellation.is_cancelled() {
                                return Err(Error::new("CANCELLED", "leaf cancelled"));
                            }
                            tokio::task::yield_now().await;
                        }
                    }
                    // Every admitted leaf yields, so simultaneous admission is
                    // observable without a timer or assuming executor threads.
                    tokio::task::yield_now().await;
                    tokio::task::yield_now().await;
                    Ok::<_, Error>(Message::function(json!({"done":true})))
                }
            })
            .unwrap();
        builder.add_edge(START, name.as_str()).unwrap();
    }
    builder
        .add_node("merge", |_: Message, _: Cancellation| async {
            Ok::<_, Error>(Message::function(json!({})))
        })
        .unwrap();
    builder
        .add_join_edge((0..branches).map(|index| format!("leaf_{index}")), "merge")
        .unwrap();
    builder.add_edge("merge", END).unwrap();
    let mut graph = builder.compile().unwrap();
    for index in 0..depth {
        let mut parent = Builder::new(format!("concurrency-wrapper-{index}"));
        parent.add_graph_node("child", &graph).unwrap();
        parent.add_edge(START, "child").unwrap();
        parent.add_edge("child", END).unwrap();
        graph = parent.compile().unwrap();
    }
    graph
}
fn ids() -> impl Fn() -> i64 + Send + Sync {
    let next = AtomicI64::new(70_000_000);
    move || next.fetch_add(1, Ordering::SeqCst)
}

#[tokio::test]
async fn nested_graphs_use_the_outer_leaf_budget() {
    for depth in [0, 1, 3] {
        for capacity in [1, 2, 4] {
            let probe = Arc::new(Probe::default());
            let runtime = halo::agent::workflow::with_compile(compiled(probe.clone(), 8, depth))
                .with_max_concurrency(capacity)
                .unwrap()
                .with_id_fn(ids());
            let events = runtime
                .run(Cancellation::new(), 1001, 1001, Input::default(), true)
                .await
                .unwrap();
            let output = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                events.collect::<Vec<_>>(),
            )
            .await
            .expect("containers must not hold the only leaf permit");
            assert!(output.iter().all(Result::is_ok), "{output:?}");
            assert_eq!(probe.calls.load(Ordering::SeqCst), 8);
            assert_eq!(probe.active.load(Ordering::SeqCst), 0);
            assert_eq!(probe.peak.load(Ordering::SeqCst), capacity, "depth={depth}");
        }
    }
}

#[tokio::test]
async fn sibling_graphs_and_direct_leaves_share_one_budget() {
    for capacity in [1, 2, 4] {
        let probe = Arc::new(Probe::default());
        let child = compiled(probe.clone(), 8, 2);
        let mut builder = Builder::new("shared-sibling-budget");
        for name in ["left", "right"] {
            builder.add_graph_node(name, &child).unwrap();
            builder.add_edge(START, name).unwrap();
        }
        let direct_probe = probe.clone();
        builder
            .add_node("direct", move |_: Message, _: Cancellation| {
                let probe = direct_probe.clone();
                async move {
                    let _active = Active::new(probe);
                    tokio::task::yield_now().await;
                    Ok::<_, Error>(Message::function(json!({})))
                }
            })
            .unwrap();
        builder.add_edge(START, "direct").unwrap();
        builder
            .add_node("merge", |_: Message, _: Cancellation| async {
                Ok::<_, Error>(Message::function(json!({})))
            })
            .unwrap();
        builder
            .add_join_edge(["left", "right", "direct"], "merge")
            .unwrap();
        builder.add_edge("merge", END).unwrap();
        let runtime = halo::agent::workflow::with_compile(builder.compile().unwrap())
            .with_max_concurrency(capacity)
            .unwrap()
            .with_id_fn(ids());
        let events = runtime
            .run(Cancellation::new(), 1001, 1001, Input::default(), true)
            .await
            .unwrap();
        let output = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            events.collect::<Vec<_>>(),
        )
        .await
        .unwrap();
        assert!(output.iter().all(Result::is_ok), "{output:?}");
        assert_eq!(probe.calls.load(Ordering::SeqCst), 17);
        assert_eq!(probe.peak.load(Ordering::SeqCst), capacity);
        assert_eq!(probe.active.load(Ordering::SeqCst), 0);
    }
}

#[allow(dead_code)]
fn executions(
    state: &serde_json::Value,
    ids: &mut std::collections::BTreeSet<i64>,
    counts: &mut [usize; 3],
) {
    for node in state["nodes"].as_object().unwrap().values() {
        for execution in node["executions"].as_object().unwrap().values() {
            ids.insert(execution["exec_id"].as_i64().unwrap());
            let attempt = execution["attempts"].as_array().unwrap().last().unwrap();
            assert_eq!(execution["attempts"].as_array().unwrap().len(), 1);
            assert_eq!(attempt["idx"], 0);
            if let Some(child) = attempt.get("graph").filter(|child| child.is_object()) {
                executions(child, ids, counts);
            } else if execution["status"] == "pending" {
                counts[0] += 1;
            } else if execution["status"] == "running" {
                counts[1] += 1;
            } else if execution["status"] == "succeeded" {
                counts[2] += 1;
            }
        }
    }
}

#[tokio::test]
async fn cancellation_and_drop_release_nested_admission_without_running_the_queue() {
    for cancel in [false, true] {
        let probe = Arc::new(Probe::default());
        let gate = Arc::new(AtomicBool::new(false));
        let runtime = halo::agent::workflow::with_compile(gated(probe.clone(), 8, 2, Some(gate)))
            .with_max_concurrency(1)
            .unwrap()
            .with_id_fn(ids());
        let cancellation = Cancellation::new();
        let mut events = Box::pin(
            runtime
                .run(cancellation.clone(), 1001, 1001, Input::default(), true)
                .await
                .unwrap(),
        );
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while probe.active.load(Ordering::SeqCst) == 0 {
                assert!(poll!(events.next()).is_pending());
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        if cancel {
            cancellation.cancel();
            let output = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                events.by_ref().collect::<Vec<_>>(),
            )
            .await
            .unwrap();
            assert_eq!(
                output
                    .iter()
                    .filter_map(|event| event.as_ref().err())
                    .map(|error| error.code.as_str())
                    .collect::<Vec<_>>(),
                ["CANCELLED"]
            );
        }
        drop(events);
        assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
        assert_eq!(probe.active.load(Ordering::SeqCst), 0);
        let fresh = halo::agent::workflow::with_compile(compiled(probe.clone(), 8, 1))
            .with_max_concurrency(2)
            .unwrap()
            .with_id_fn(ids());
        let events = fresh
            .run(Cancellation::new(), 2002, 2002, Input::default(), true)
            .await
            .unwrap();
        assert!(events.collect::<Vec<_>>().await.iter().all(Result::is_ok));
        assert_eq!(probe.active.load(Ordering::SeqCst), 0);
        assert_eq!(probe.calls.load(Ordering::SeqCst), 9);
    }
}

#[tokio::test]
async fn independent_root_runs_keep_separate_limits_on_the_same_task() {
    let probe = Arc::new(Probe::default());
    let first = halo::agent::workflow::with_compile(compiled(probe.clone(), 8, 1))
        .with_max_concurrency(1)
        .unwrap()
        .with_id_fn(ids());
    let second = halo::agent::workflow::with_compile(compiled(probe.clone(), 8, 1))
        .with_max_concurrency(2)
        .unwrap()
        .with_id_fn(ids());
    let a = first
        .run(Cancellation::new(), 1001, 1001, Input::default(), true)
        .await
        .unwrap();
    let b = second
        .run(Cancellation::new(), 2002, 2002, Input::default(), true)
        .await
        .unwrap();
    let (a, b) = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        tokio::join!(a.collect::<Vec<_>>(), b.collect::<Vec<_>>())
    })
    .await
    .unwrap();
    assert!(a.iter().chain(&b).all(Result::is_ok));
    assert_eq!(probe.peak.load(Ordering::SeqCst), 3);
    assert_eq!(probe.calls.load(Ordering::SeqCst), 16);
    assert_eq!(probe.active.load(Ordering::SeqCst), 0);
}

#[test]
fn invalid_concurrency_limits_return_errors_instead_of_panicking() {
    let graph = compiled(Default::default(), 2, 0);
    for limit in [0, usize::MAX] {
        let result = halo::agent::workflow::with_compile(graph.clone()).with_max_concurrency(limit);
        assert_eq!(
            result.err().expect("invalid limit").code.as_str(),
            "INVALID_ARGUMENTS"
        );
    }
}

#[tokio::test]
async fn local_runtime_keeps_chat_states_separate() {
    let workflow = halo::agent::workflow::with_compile(compiled(Arc::new(Probe::default()), 2, 0))
        .with_id_fn(ids());
    let mut first = workflow
        .run(Cancellation::new(), 1001, 1001, Input::default(), true)
        .await
        .unwrap();
    assert_eq!(first.state().unwrap().chat_id, 1001);
    let output = first.by_ref().collect::<Vec<_>>().await;
    assert!(output.iter().all(Result::is_ok), "{output:?}");
    let mut second = workflow
        .run(Cancellation::new(), 2002, 2002, Input::default(), true)
        .await
        .unwrap();
    assert_eq!(second.state().unwrap().chat_id, 2002);
    let output = second.by_ref().collect::<Vec<_>>().await;
    assert!(output.iter().all(Result::is_ok), "{output:?}");
    assert_eq!(
        first.state().unwrap_err().code,
        halo::agent::ErrorCode::NotFound
    );
    assert_eq!(
        second.state().unwrap_err().code,
        halo::agent::ErrorCode::NotFound
    );
}

#[tokio::test]
async fn one_compile_runtime_keeps_concurrent_chat_states_separate() {
    let workflow = halo::agent::workflow::with_compile(compiled(Arc::new(Probe::default()), 2, 0))
        .with_id_fn(ids());
    let first = workflow.run(Cancellation::new(), 3001, 3001, Input::default(), true);
    let second = workflow.run(Cancellation::new(), 3001, 3002, Input::default(), true);
    let (first, second) = tokio::join!(first, second);
    let mut first = first.unwrap();
    let mut second = second.unwrap();
    assert_eq!(first.state().unwrap().chat_id, 3001);
    assert_eq!(second.state().unwrap().chat_id, 3002);
    let first_events = first.by_ref().collect::<Vec<_>>().await;
    let second_events = second.by_ref().collect::<Vec<_>>().await;
    assert!(first_events.iter().all(Result::is_ok), "{first_events:?}");
    assert!(second_events.iter().all(Result::is_ok), "{second_events:?}");
    assert_eq!(
        first.state().unwrap_err().code,
        halo::agent::ErrorCode::NotFound
    );
    assert_eq!(
        second.state().unwrap_err().code,
        halo::agent::ErrorCode::NotFound
    );
}

#[test]
fn separate_threads_only_conflict_on_the_same_active_chat() {
    let workflow =
        halo::agent::workflow::with_compile(compiled(Default::default(), 2, 0)).with_id_fn(ids());
    let gate = std::sync::Barrier::new(8);
    let cancellation = Cancellation::new();
    let active = futures_executor::block_on(workflow.run(
        cancellation.clone(),
        1,
        1,
        Input::default(),
        true,
    ))
    .unwrap();
    let failures = std::thread::scope(|threads| {
        let workers = (0..8)
            .map(|worker| {
                let (workflow, gate, cancellation) = (&workflow, &gate, &cancellation);
                threads.spawn(move || {
                    gate.wait();
                    let duplicate = futures_executor::block_on(workflow.run(
                        cancellation.clone(),
                        1,
                        1,
                        Input::default(),
                        true,
                    ));
                    let duplicate = duplicate.err().map(|error| error.code);
                    let mut failures = Vec::new();
                    // Record failures after each barrier so a regression cannot
                    // leave the other threads waiting at the next barrier.
                    for index in 0..64 {
                        gate.wait();
                        let chat_id = 2 + worker * 64 + index;
                        match futures_executor::block_on(workflow.run(
                            Cancellation::new(),
                            1,
                            chat_id,
                            Input::default(),
                            true,
                        )) {
                            Ok(run) if run.state().is_ok_and(|state| state.chat_id == chat_id) => {}
                            Ok(_) => failures.push(format!("incorrect State for Chat {chat_id}")),
                            Err(error) => failures.push(format!("Chat {chat_id}: {error}")),
                        }
                    }
                    (duplicate, failures)
                })
            })
            .collect::<Vec<_>>();
        workers
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>()
    });
    for (duplicate, failures) in failures {
        assert_eq!(duplicate, Some(halo::agent::ErrorCode::Conflict));
        assert!(failures.is_empty(), "{failures:?}");
    }
    drop(active);
}
