use halo::agent::workflow::{Builder, Runtime, graph};
use halo::agent::{Cancellation, Messages};

#[test]
fn workflow_run_future_stays_bounded() {
    let mut builder = Builder::new("future-boundary");
    builder.add_node("echo", halo::agent::node::Echo).unwrap();
    builder.add_edge(graph::START, "echo").unwrap();
    builder.add_edge("echo", graph::END).unwrap();
    let runtime = Runtime::new(1001, builder.compile().unwrap())
        .unwrap()
        .with_id_fn(|| 1);
    let future = runtime.run(Messages::default(), Cancellation::new());
    assert!(
        std::mem::size_of_val(&future) < 16 * 1024,
        "Workflow public run Future: {} bytes",
        std::mem::size_of_val(&future)
    );
}
