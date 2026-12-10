use halo::agent::workflow::{Builder, graph};
use halo::agent::{Cancellation, Input};

#[test]
fn workflow_run_future_stays_bounded() {
    let mut builder = Builder::new("future-boundary");
    builder.add_node("echo", halo::agent::node::Echo).unwrap();
    builder.add_edge(graph::START, "echo").unwrap();
    builder.add_edge("echo", graph::END).unwrap();
    let runtime = halo::agent::workflow::with_compile(builder.compile().unwrap()).with_id_fn(|| 1);
    let future = runtime.run(Cancellation::new(), 1001, 1001, Input::default(), true);
    assert!(
        std::mem::size_of_val(&future) < 16 * 1024,
        "Workflow public run Future: {} bytes",
        std::mem::size_of_val(&future)
    );
}
