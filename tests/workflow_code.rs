use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use futures_util::StreamExt;
use halo::{
    agent::core::sandbox::{Config, Local},
    agent::core::workflow::code::{Code, Object},
    agent::message::Role,
    agent::model::content::part::{self, Part},
    agent::node::{Node, Signal},
    agent::tool::{Call, Tool, ToolDefinition},
    agent::workflow::dsl::parse,
    agent::workflow::{
        Builder, Runtime,
        graph::{END, FieldSource, InputBinding, NodeAttrs, START, Schema},
        tool::ToolNode,
    },
    agent::{Cancellation, Message, Messages},
};
use serde_json::{Value, json};

struct WeatherTool;

impl Tool for WeatherTool {
    fn definition(&self) -> &ToolDefinition {
        static DEFINITION: std::sync::LazyLock<ToolDefinition> =
            std::sync::LazyLock::new(|| ToolDefinition {
                name: "weather".into(),
                description: "Return the current weather for one city.".into(),
                parameters: serde_json::from_value(json!({
                    "type": "object",
                    "required": ["city"],
                    "properties": {"city": {"type": "string"}}
                }))
                .expect("valid weather schema"),
            });
        &DEFINITION
    }

    async fn call(&self, call: &Call, _: &Cancellation) -> Result<Message, halo::agent::Error> {
        Ok(Message::function(json!({
            "city": call.arguments.get("city").cloned().unwrap_or(Value::Null),
            "weather": "sunny",
        })))
    }
}

fn tool_call_input() -> Messages {
    let mut message = Message::new(Role::Assistant);
    message.content.push(Part {
        r#type: "tool_call".into(),
        data: part::object(json!({
            "call_id": "call_weather_001",
            "name": "weather",
            "arguments": {"city": "Tianshui"}
        })),
        mime_type: None,
    });
    Messages::new([message])
}

struct FlakyValue {
    calls: Arc<AtomicUsize>,
}

impl Node<Object, Object, halo::agent::Error> for FlakyValue {
    async fn call(
        &self,
        input: Object,
        _: &Cancellation,
    ) -> Result<Signal<Object>, halo::agent::Error> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(halo::agent::Error::new(
                "TIMEOUT",
                "temporary execution failure",
            ))
        } else {
            Ok(Signal::Complete(input))
        }
    }
}

struct SlowValue;

impl Node<Object, Object, halo::agent::Error> for SlowValue {
    async fn call(
        &self,
        input: Object,
        cancellation: &Cancellation,
    ) -> Result<Signal<Object>, halo::agent::Error> {
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            if cancellation.is_cancelled() {
                return Err(halo::agent::Error::new("CANCELLED", "node cancelled"));
            }
        }
        Ok(Signal::Complete(input))
    }
}

struct WaitMessages;

impl Node<Messages, Messages, halo::agent::Error> for WaitMessages {
    async fn call(
        &self,
        _: Messages,
        _: &Cancellation,
    ) -> Result<Signal<Messages>, halo::agent::Error> {
        Ok(Signal::Wait(halo::agent::node::Wait {
            wait_id: "review".into(),
        }))
    }
}

fn document() -> serde_json::Value {
    json!({
        "version": 2,
        "definition_id": "code-test",
        "nodes": {
            "add": {
                "type": "function",
                "name": "add",
                "config": {
                    "language": "python",
                    "entry": "add",
                    "source": "def add(value):\n    print('diagnostic output')\n    return {'sum': value['left'] + value['right']}"
                },
                "schema": {
                    "input": {
                        "type": "object",
                        "required": ["left", "right"],
                        "properties": {"left": {"type": "integer"}, "right": {"type": "integer"}}
                    },
                    "output": {
                        "type": "object",
                        "required": ["sum"],
                        "properties": {"sum": {"type": "integer"}}
                    }
                }
            }
        },
        "edges": [
            {"from": "START", "to": "add"},
            {"from": "add", "to": "END"}
        ]
    })
}

#[tokio::test]
async fn executes_page_function_with_real_python_and_local_sandbox() {
    let document = parse(document()).expect("DSL should parse");
    let node = &document.nodes["add"];
    let executor = Code::from_dsl(Local::new(Config::default()).expect("local config"), node)
        .expect("code node should compile");
    let input = Object(BTreeMap::from([
        ("left".into(), Value::from(2)),
        ("right".into(), Value::from(3)),
    ]));

    let result = executor
        .call(input, &Cancellation::new())
        .await
        .expect("python function should execute");
    let Signal::Complete(output) = result else {
        panic!("code node should complete");
    };
    assert_eq!(output.0.get("sum"), Some(&Value::from(5)));
}

#[tokio::test]
async fn input_schema_rejects_before_starting_page_code() {
    let document = parse(document()).expect("DSL should parse");
    let node = &document.nodes["add"];
    let executor = Code::from_dsl(Local::new(Config::default()).expect("local config"), node)
        .expect("code node should compile");
    let input = Object(BTreeMap::from([("left".into(), Value::from(2))]));

    let error = executor
        .call(input, &Cancellation::new())
        .await
        .expect_err("missing required input must fail");
    assert_eq!(error.code, "INVALID_ARGUMENTS");
}

#[tokio::test]
async fn output_schema_rejects_real_page_code_results() {
    let mut value = document();
    value["nodes"]["add"]["config"]["source"] = json!("def add(value): return {'wrong': 0}");
    let document = parse(value).expect("DSL should parse");
    let node = &document.nodes["add"];
    let executor = Code::from_dsl(Local::new(Config::default()).expect("local config"), node)
        .expect("code node should compile");
    let input = Object(BTreeMap::from([
        ("left".into(), Value::from(2)),
        ("right".into(), Value::from(3)),
    ]));

    let error = executor
        .call(input, &Cancellation::new())
        .await
        .expect_err("schema mismatch must fail");
    assert_eq!(error.code, "INVALID_RESPONSE");
}

#[test]
fn code_executor_can_be_bound_as_a_normal_workflow_node() {
    let document = parse(document()).expect("DSL should parse");
    let node = &document.nodes["add"];
    let code = Code::from_dsl(Local::new(Config::default()).expect("local config"), node)
        .expect("code node should compile");
    let schema = Schema {
        input: node.schema.input.clone(),
        output: node.schema.output.clone(),
    };
    let mut builder = Builder::new("code-test");
    builder
        .add_node_with_schema("add", code, schema)
        .expect("code executor should satisfy Node");
    builder
        .add_edge("START", "add")
        .expect("start edge should be valid");
    builder
        .add_edge("add", "END")
        .expect("end edge should be valid");
    let definition = builder.compile().expect("workflow should compile");
    assert_eq!(definition.definition().nodes["add"].node_id, "add");
    assert_eq!(
        definition.definition().nodes["add"].schema.input["required"],
        json!(["left", "right"])
    );
}

#[tokio::test]
async fn page_code_node_reads_a_start_field_through_workflow_runtime() {
    let document = parse(document()).expect("DSL should parse");
    let node = &document.nodes["add"];
    let code = Code::from_dsl(Local::new(Config::default()).expect("local config"), node)
        .expect("code executor should compile");
    let schema = Schema {
        input: node.schema.input.clone(),
        output: node.schema.output.clone(),
    };
    let mut builder = Builder::new("code-start-binding");
    builder
        .add_node_with_schema("add", code, schema)
        .expect("code node should bind");
    builder
        .set_attrs(
            "add",
            NodeAttrs {
                input: BTreeMap::from([
                    (
                        "left".into(),
                        InputBinding {
                            from: FieldSource {
                                node_id: START.into(),
                                field: "left".into(),
                            },
                        },
                    ),
                    (
                        "right".into(),
                        InputBinding {
                            from: FieldSource {
                                node_id: START.into(),
                                field: "right".into(),
                            },
                        },
                    ),
                ]),
            },
        )
        .expect("START bindings should be accepted");
    builder.add_edge(START, "add").expect("connect START");
    builder.add_edge("add", END).expect("connect END");
    let workflow = builder.compile().expect("compile workflow");
    let mut runtime = Runtime::new(41, workflow)
        .expect("create runtime")
        .with_id_fn(|| 42);
    let input = Messages::new([Message::function(json!({"left": 2, "right": 3}))]);
    let mut events = runtime
        .run(input, Cancellation::new())
        .await
        .expect("start workflow");
    while let Some(event) = events.next().await {
        event.expect("workflow event");
    }
    drop(events);

    let execution = runtime.state().nodes["add"]
        .executions
        .values()
        .next()
        .expect("code node execution");
    assert_eq!(execution.messages.as_slice()[0].values["sum"], json!(5));
}

#[tokio::test]
async fn native_dsl_binds_page_code_and_runs_without_manual_graph_rebuild() {
    let document = parse(document()).expect("DSL should parse");
    let mut builder = Builder::from_dsl(document).expect("create DSL builder");
    builder
        .bind_code("add", Local::new(Config::default()).expect("local sandbox"))
        .expect("bind page code");
    let workflow = builder.compile().expect("compile bound DSL");
    let mut runtime = Runtime::new(43, workflow)
        .expect("create runtime")
        .with_id_fn(|| 44);
    let input = Messages::new([Message::function(json!({"left": 4, "right": 6}))]);
    let mut events = runtime
        .run(input, Cancellation::new())
        .await
        .expect("start DSL workflow");
    while let Some(event) = events.next().await {
        event.expect("workflow event");
    }
    drop(events);

    let execution = runtime.state().nodes["add"]
        .executions
        .values()
        .next()
        .expect("bound code execution");
    assert_eq!(execution.messages.as_slice()[0].values["sum"], json!(10));
}

#[tokio::test]
async fn native_dsl_binds_a_page_route_and_runs_the_selected_branch() {
    let value = json!({
        "version": 2,
        "definition_id": "code-conditional",
        "nodes": {
            "route": {
                "type": "function",
                "name": "route",
                "config": {
                    "language": "python",
                    "entry": "route",
                    "source": "def route(value):\n    return {'route': value['route']}"
                },
                "schema": {
                    "input": {
                        "type": "object",
                        "required": ["route"],
                        "properties": {"route": {"type": "string"}}
                    },
                    "output": {
                        "type": "object",
                        "required": ["route"],
                        "properties": {"route": {"type": "string"}}
                    }
                }
            },
            "left": {
                "type": "function",
                "name": "left",
                "config": {
                    "language": "python",
                    "entry": "left",
                    "source": "def left(value):\n    return {'branch': 'left'}"
                },
                "schema": {
                    "input": {"type": "object"},
                    "output": {
                        "type": "object",
                        "required": ["branch"],
                        "properties": {"branch": {"type": "string"}}
                    }
                }
            },
            "right": {
                "type": "function",
                "name": "right",
                "config": {
                    "language": "python",
                    "entry": "right",
                    "source": "def right(value):\n    return {'branch': 'right'}"
                },
                "schema": {
                    "input": {"type": "object"},
                    "output": {
                        "type": "object",
                        "required": ["branch"],
                        "properties": {"branch": {"type": "string"}}
                    }
                }
            }
        },
        "edges": [
            {"from": "START", "to": "route"},
            {"from": "left", "to": "END"},
            {"from": "right", "to": "END"}
        ],
        "conditions": [{"from": "route", "to": ["left", "right"]}]
    });

    let document = parse(value).expect("conditional DSL should parse");
    let mut builder = Builder::from_dsl(document).expect("create DSL builder");
    builder
        .bind_code(
            "route",
            Local::new(Config::default()).expect("route sandbox"),
        )
        .expect("bind route code");
    builder
        .bind_code("left", Local::new(Config::default()).expect("left sandbox"))
        .expect("bind left code");
    builder
        .bind_code(
            "right",
            Local::new(Config::default()).expect("right sandbox"),
        )
        .expect("bind right code");
    builder
        .bind_condition("route", |messages| {
            let route = messages
                .as_slice()
                .last()
                .and_then(|message| message.values.get("route"))
                .and_then(Value::as_str)
                .ok_or_else(|| halo::agent::Error::new("INVALID_ROUTE", "route is missing"))?;
            Ok(vec![route.to_owned()])
        })
        .expect("bind route function");
    let workflow = builder.compile().expect("compile conditional DSL");
    let next_id = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(46));
    let ids = {
        let next_id = std::sync::Arc::clone(&next_id);
        std::sync::Arc::new(move || next_id.fetch_add(1, std::sync::atomic::Ordering::AcqRel))
    };
    let mut runtime = Runtime::new(45, workflow)
        .expect("create runtime")
        .with_id_fn(move || ids());
    let input = Messages::new([Message::function(json!({"route": "right"}))]);
    let mut events = runtime
        .run(input, Cancellation::new())
        .await
        .expect("start conditional DSL workflow");
    while let Some(event) = events.next().await {
        event.expect("conditional workflow event");
    }
    drop(events);

    assert!(runtime.state().nodes["left"].executions.is_empty());
    let right = runtime.state().nodes["right"]
        .executions
        .values()
        .next()
        .expect("selected branch execution");
    assert_eq!(
        right.messages.as_slice()[0].values["branch"],
        json!("right")
    );
    assert_eq!(
        runtime.state().status,
        halo::agent::workflow::Status::Succeeded
    );
}

#[tokio::test]
async fn native_dsl_runs_fan_out_and_join_with_page_code() {
    let value = json!({
        "version": 2,
        "definition_id": "code-fan-out-join",
        "nodes": {
            "split": {
                "type": "function",
                "name": "split",
                "config": {
                    "language": "python",
                    "entry": "split",
                    "source": "def split(value):\n    return {'seed': value['seed']}"
                },
                "schema": {
                    "input": {
                        "type": "object",
                        "required": ["seed"],
                        "properties": {"seed": {"type": "integer"}}
                    },
                    "output": {
                        "type": "object",
                        "required": ["seed"],
                        "properties": {"seed": {"type": "integer"}}
                    }
                }
            },
            "left": {
                "type": "function",
                "name": "left",
                "config": {
                    "language": "python",
                    "entry": "left",
                    "source": "def left(value):\n    return {'left': value['seed'] + 1}"
                },
                "schema": {
                    "input": {
                        "type": "object",
                        "required": ["seed"],
                        "properties": {"seed": {"type": "integer"}}
                    },
                    "output": {
                        "type": "object",
                        "required": ["left"],
                        "properties": {"left": {"type": "integer"}}
                    }
                },
                "attrs": {
                    "input": {
                        "seed": {"from": {"node_id": "split", "field": "seed"}}
                    }
                }
            },
            "right": {
                "type": "function",
                "name": "right",
                "config": {
                    "language": "python",
                    "entry": "right",
                    "source": "def right(value):\n    return {'right': value['seed'] + 2}"
                },
                "schema": {
                    "input": {
                        "type": "object",
                        "required": ["seed"],
                        "properties": {"seed": {"type": "integer"}}
                    },
                    "output": {
                        "type": "object",
                        "required": ["right"],
                        "properties": {"right": {"type": "integer"}}
                    }
                },
                "attrs": {
                    "input": {
                        "seed": {"from": {"node_id": "split", "field": "seed"}}
                    }
                }
            },
            "merge": {
                "type": "function",
                "name": "merge",
                "config": {
                    "language": "python",
                    "entry": "merge",
                    "source": "def merge(value):\n    return {'total': value['left'] + value['right']}"
                },
                "schema": {
                    "input": {
                        "type": "object",
                        "required": ["left", "right"],
                        "properties": {
                            "left": {"type": "integer"},
                            "right": {"type": "integer"}
                        }
                    },
                    "output": {
                        "type": "object",
                        "required": ["total"],
                        "properties": {"total": {"type": "integer"}}
                    }
                }
            }
        },
        "edges": [
            {"from": "START", "to": "split"},
            {"from": "merge", "to": "END"}
        ],
        "join_edges": [{"from": ["left", "right"], "to": "merge"}],
        "fan_outs": [
            {"from": "split", "to": "left", "mode": "multi"},
            {"from": "split", "to": "right", "mode": "multi"}
        ]
    });

    let document = parse(value).expect("fan-out and Join DSL should parse");
    let mut builder = Builder::from_dsl(document).expect("create DSL builder");
    for (node_id, label) in [
        ("split", "split"),
        ("left", "left"),
        ("right", "right"),
        ("merge", "merge"),
    ] {
        builder
            .bind_code(
                node_id,
                Local::new(Config::default()).expect("node sandbox"),
            )
            .unwrap_or_else(|error| panic!("bind {label} code: {error}"));
    }
    let workflow = builder.compile().expect("compile fan-out and Join DSL");
    let next_id = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(48));
    let ids = {
        let next_id = std::sync::Arc::clone(&next_id);
        std::sync::Arc::new(move || next_id.fetch_add(1, std::sync::atomic::Ordering::AcqRel))
    };
    let mut runtime = Runtime::new(47, workflow)
        .expect("create runtime")
        .with_id_fn(move || ids());
    let input = Messages::new([Message::function(json!({"seed": 4}))]);
    let mut events = runtime
        .run(input, Cancellation::new())
        .await
        .expect("start fan-out and Join DSL workflow");
    while let Some(event) = events.next().await {
        event.expect("fan-out and Join workflow event");
    }
    drop(events);

    let merge = runtime.state().nodes["merge"]
        .executions
        .values()
        .next()
        .expect("Join target execution");
    assert_eq!(merge.messages.as_slice()[0].values["total"], json!(11));
    assert_eq!(
        runtime.state().status,
        halo::agent::workflow::Status::Succeeded
    );
}

#[tokio::test]
async fn native_dsl_routes_page_code_failure_to_a_handler() {
    let value = json!({
        "version": 2,
        "definition_id": "code-failure",
        "nodes": {
            "failed": {
                "type": "function",
                "name": "failed",
                "config": {
                    "language": "python",
                    "entry": "failed",
                    "source": "def failed(value):\n    raise RuntimeError('expected failure')"
                },
                "schema": {
                    "input": {"type": "object"},
                    "output": {"type": "object"}
                }
            },
            "handler": {
                "type": "function",
                "name": "handler",
                "config": {
                    "language": "python",
                    "entry": "handler",
                    "source": "def handler(value):\n    return {'handled': True}"
                },
                "schema": {
                    "input": {"type": "object"},
                    "output": {
                        "type": "object",
                        "required": ["handled"],
                        "properties": {"handled": {"type": "boolean"}}
                    }
                }
            }
        },
        "edges": [
            {"from": "START", "to": "failed"},
            {"from": "handler", "to": "END"}
        ],
        "failures": [{"from": ["failed"], "to": ["handler"], "on": "node_failed"}]
    });

    let document = parse(value).expect("failure DSL should parse");
    let mut builder = Builder::from_dsl(document).expect("create DSL builder");
    builder
        .bind_code(
            "failed",
            Local::new(Config::default()).expect("failed sandbox"),
        )
        .expect("bind failed code");
    builder
        .bind_code(
            "handler",
            Local::new(Config::default()).expect("handler sandbox"),
        )
        .expect("bind handler code");
    let workflow = builder.compile().expect("compile failure DSL");
    let next_id = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(52));
    let ids = {
        let next_id = std::sync::Arc::clone(&next_id);
        std::sync::Arc::new(move || next_id.fetch_add(1, std::sync::atomic::Ordering::AcqRel))
    };
    let mut runtime = Runtime::new(51, workflow)
        .expect("create runtime")
        .with_id_fn(move || ids());
    let input = Messages::new([Message::function(json!({"request": "check"}))]);
    let mut events = runtime
        .run(input, Cancellation::new())
        .await
        .expect("start failure DSL workflow");
    while let Some(event) = events.next().await {
        event.expect("failure workflow event");
    }
    drop(events);

    let failed = runtime.state().nodes["failed"]
        .executions
        .values()
        .next()
        .expect("failed node execution");
    assert_eq!(
        failed.status,
        halo::agent::workflow::node::status::execution::Status::Failed
    );
    let handler = runtime.state().nodes["handler"]
        .executions
        .values()
        .next()
        .expect("failure handler execution");
    assert_eq!(
        handler.messages.as_slice()[0].values["handled"],
        json!(true)
    );
    assert_eq!(
        runtime.state().status,
        halo::agent::workflow::Status::Succeeded
    );
}

#[tokio::test]
async fn native_dsl_passes_structured_values_across_a_page_code_loop() {
    let value = json!({
        "version": 2,
        "definition_id": "code-loop",
        "nodes": {
            "first": {
                "type": "function",
                "name": "first",
                "config": {
                    "language": "python",
                    "entry": "first",
                    "source": "def first(value):\n    return {'count': value['count'] + 1}"
                },
                "schema": {
                    "input": {
                        "type": "object",
                        "required": ["count"],
                        "properties": {"count": {"type": "integer"}}
                    },
                    "output": {
                        "type": "object",
                        "required": ["count"],
                        "properties": {"count": {"type": "integer"}}
                    }
                }
            },
            "second": {
                "type": "function",
                "name": "second",
                "config": {
                    "language": "python",
                    "entry": "second",
                    "source": "def second(value):\n    return {'count': value['count']}"
                },
                "schema": {
                    "input": {
                        "type": "object",
                        "required": ["count"],
                        "properties": {"count": {"type": "integer"}}
                    },
                    "output": {
                        "type": "object",
                        "required": ["count"],
                        "properties": {"count": {"type": "integer"}}
                    }
                }
            }
        },
        "edges": [
            {"from": "START", "to": "first"},
            {"from": "first", "to": "second"},
            {"from": "second", "to": "END"}
        ],
        "loops": [{"from": "second", "to": "first"}]
    });

    let document = parse(value).expect("loop DSL should parse");
    let mut builder = Builder::from_dsl(document).expect("create DSL builder");
    builder
        .bind_code(
            "first",
            Local::new(Config::default()).expect("first sandbox"),
        )
        .expect("bind first code");
    builder
        .bind_code(
            "second",
            Local::new(Config::default()).expect("second sandbox"),
        )
        .expect("bind second code");
    let repeat = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let loop_state = std::sync::Arc::clone(&repeat);
    builder
        .bind_loop("second", move |_| {
            loop_state.swap(false, std::sync::atomic::Ordering::AcqRel)
        })
        .expect("bind loop predicate");
    let workflow = builder.compile().expect("compile loop DSL");
    let next_id = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(54));
    let ids = {
        let next_id = std::sync::Arc::clone(&next_id);
        std::sync::Arc::new(move || next_id.fetch_add(1, std::sync::atomic::Ordering::AcqRel))
    };
    let mut runtime = Runtime::new(53, workflow)
        .expect("create runtime")
        .with_id_fn(move || ids());
    let input = Messages::new([Message::function(json!({"count": 0}))]);
    let mut events = runtime
        .run(input, Cancellation::new())
        .await
        .expect("start loop DSL workflow");
    while let Some(event) = events.next().await {
        event.expect("loop workflow event");
    }
    drop(events);

    assert_eq!(runtime.state().nodes["first"].executions.len(), 2);
    assert_eq!(runtime.state().nodes["second"].executions.len(), 2);
    let final_second = runtime.state().nodes["second"]
        .executions
        .values()
        .max_by_key(|execution| execution.exec_id)
        .expect("final loop execution");
    assert_eq!(
        final_second.messages.as_slice()[0].values["count"],
        json!(2)
    );
    assert_eq!(
        runtime.state().status,
        halo::agent::workflow::Status::Succeeded
    );
}

#[test]
fn native_dsl_compile_rejects_unbound_nodes() {
    let document = parse(document()).expect("DSL should parse");
    let builder = Builder::from_dsl(document).expect("create DSL builder");
    assert_eq!(builder.compile().unwrap_err().code, "UNBOUND_NODE");
}

#[tokio::test]
async fn native_dsl_binds_and_executes_a_tool_node() {
    let value = json!({
        "version": 2,
        "definition_id": "tool-node",
        "nodes": {
            "weather": {
                "type": "tool",
                "name": "weather",
                "schema": {
                    "input": {"type": "array", "items": {"type": "object"}},
                    "output": {"type": "array", "items": {"type": "object"}}
                }
            }
        },
        "edges": [
            {"from": "START", "to": "weather"},
            {"from": "weather", "to": "END"}
        ]
    });

    let document = parse(value).expect("tool DSL should parse");
    let mut builder = Builder::from_dsl(document).expect("create tool DSL builder");
    builder
        .bind_tool("weather", ToolNode::new(WeatherTool))
        .expect("bind the ToolNode");
    let workflow = builder.compile().expect("compile tool DSL");
    let mut runtime = Runtime::new(61, workflow)
        .expect("create tool runtime")
        .with_id_fn(|| 62);
    let mut events = runtime
        .run(tool_call_input(), Cancellation::new())
        .await
        .expect("start tool DSL workflow");
    while let Some(event) = events.next().await {
        event.expect("tool workflow event");
    }
    drop(events);

    let execution = runtime.state().nodes["weather"]
        .executions
        .values()
        .next()
        .expect("ToolNode execution");
    assert_eq!(execution.messages.as_slice().len(), 1);
    assert_eq!(execution.messages.as_slice()[0].values["weather"], "sunny");
    assert_eq!(
        execution.messages.as_slice()[0].metadata["call_id"],
        "call_weather_001"
    );
    assert_eq!(
        runtime.state().status,
        halo::agent::workflow::Status::Succeeded
    );
}

#[tokio::test]
async fn native_dsl_binds_and_executes_a_compiled_child_graph() {
    let mut child_builder = Builder::new("child-flow");
    child_builder
        .add_node("echo", halo::agent::node::Echo)
        .expect("add child node");
    child_builder.add_edge(START, "echo").expect("child start");
    child_builder.add_edge("echo", END).expect("child end");
    let child = child_builder.compile().expect("compile child graph");

    let value = json!({
        "version": 2,
        "definition_id": "parent-flow",
        "nodes": {
            "child": {
                "type": "graph",
                "name": "child-flow",
                "schema": {
                    "input": {"type": "array", "items": {"type": "object"}},
                    "output": {"type": "array", "items": {"type": "object"}}
                }
            }
        },
        "edges": [
            {"from": "START", "to": "child"},
            {"from": "child", "to": "END"}
        ]
    });

    let document = parse(value).expect("child graph DSL should parse");
    let mut builder = Builder::from_dsl(document).expect("create parent DSL builder");
    builder
        .bind_graph("child", &child)
        .expect("bind compiled child graph");
    let workflow = builder.compile().expect("compile parent graph");
    assert_eq!(
        workflow
            .graph_node("child")
            .unwrap()
            .definition()
            .definition_id,
        "child-flow"
    );

    let mut runtime = Runtime::new(63, workflow)
        .expect("create parent runtime")
        .with_id_fn(|| 64);
    let input = Messages::new([Message::function(json!({"value": "from-parent"}))]);
    let mut events = runtime
        .run(input, Cancellation::new())
        .await
        .expect("start child graph workflow");
    while let Some(event) = events.next().await {
        event.expect("child graph event");
    }
    drop(events);

    let execution = runtime.state().nodes["child"]
        .executions
        .values()
        .next()
        .expect("child graph execution");
    assert_eq!(
        execution.messages.as_slice()[0].values["value"],
        "from-parent"
    );
    let child_state = execution.attempts[0]
        .graph
        .as_ref()
        .expect("child graph state should be persisted");
    assert_eq!(child_state.status, halo::agent::workflow::Status::Succeeded);
    assert_eq!(
        runtime.state().status,
        halo::agent::workflow::Status::Succeeded
    );
}

#[tokio::test]
async fn native_dsl_retries_a_failed_node_and_keeps_both_attempts() {
    let value = json!({
        "version": 2,
        "definition_id": "retry-node",
        "nodes": {
            "retry": {
                "type": "function",
                "name": "retry",
                "schema": {
                    "input": {"type": "object"},
                    "output": {"type": "object"}
                },
                "retry": {"max_retries": 1, "min_delay_ms": 0, "max_delay_ms": 0}
            }
        },
        "edges": [
            {"from": "START", "to": "retry"},
            {"from": "retry", "to": "END"}
        ]
    });

    let document = parse(value).expect("retry DSL should parse");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut builder = Builder::from_dsl(document).expect("create retry DSL builder");
    builder
        .bind_node(
            "retry",
            FlakyValue {
                calls: Arc::clone(&calls),
            },
        )
        .expect("bind flaky node");
    let workflow = builder.compile().expect("compile retry DSL");
    let mut runtime = Runtime::new(65, workflow)
        .expect("create retry runtime")
        .with_id_fn(|| 66);
    let input = Messages::new([Message::function(json!({"value": "retry-me"}))]);
    let mut events = runtime
        .run(input, Cancellation::new())
        .await
        .expect("start retry workflow");
    while let Some(event) = events.next().await {
        event.expect("retry workflow event");
    }
    drop(events);

    let execution = runtime.state().nodes["retry"]
        .executions
        .values()
        .next()
        .expect("retry execution");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(execution.attempts.len(), 2);
    assert_eq!(
        execution.attempts[0].status,
        halo::agent::workflow::node::status::attempt::Status::Failed
    );
    assert_eq!(
        execution.attempts[1].status,
        halo::agent::workflow::node::status::attempt::Status::Succeeded
    );
    assert_eq!(execution.messages.as_slice()[0].values["value"], "retry-me");
    assert_eq!(
        runtime.state().status,
        halo::agent::workflow::Status::Succeeded
    );
}

#[tokio::test]
async fn native_dsl_persists_and_restores_the_completed_state() {
    let document = parse(document()).expect("DSL should parse");
    let mut builder = Builder::from_dsl(document).expect("create DSL builder");
    builder
        .bind_code("add", Local::new(Config::default()).expect("local sandbox"))
        .expect("bind page code");
    let workflow = builder.compile().expect("compile DSL");
    let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
    let runtime = Runtime::new(67, workflow.clone())
        .expect("create runtime")
        .with_checkpoint(checkpoint.clone())
        .with_id_fn(|| 68);
    let input = Messages::new([Message::function(json!({"left": 7, "right": 8}))]);
    let mut events = runtime
        .run(input, Cancellation::new())
        .await
        .expect("start checkpointed DSL workflow");
    while let Some(event) = events.next().await {
        event.expect("checkpointed workflow event");
    }
    drop(events);

    let saved =
        halo::agent::checkpoint::Checkpoint::load(checkpoint.as_ref(), 67, &Cancellation::new())
            .await
            .expect("load saved DSL state");
    assert_eq!(saved["status"], "succeeded");
    assert_eq!(
        saved["nodes"]["add"]["executions"]["68"]["messages"][0]["values"]["sum"],
        15
    );

    let restored = Runtime::from_snapshot(67, workflow, saved).expect("restore DSL state");
    assert_eq!(
        restored.snapshot().expect("snapshot restored state")["status"],
        "succeeded"
    );
}

#[tokio::test]
async fn native_dsl_records_a_waiting_node_without_activating_downstream() {
    let value = json!({
        "version": 2,
        "definition_id": "wait-node",
        "nodes": {
            "review": {
                "type": "function",
                "name": "review",
                "schema": {
                    "input": {"type": "array", "items": {"type": "object"}},
                    "output": {"type": "array", "items": {"type": "object"}}
                }
            },
            "after": {
                "type": "function",
                "name": "after",
                "schema": {
                    "input": {"type": "array", "items": {"type": "object"}},
                    "output": {"type": "array", "items": {"type": "object"}}
                }
            }
        },
        "edges": [
            {"from": "START", "to": "review"},
            {"from": "review", "to": "after"},
            {"from": "after", "to": "END"}
        ]
    });
    let document = parse(value).expect("wait DSL should parse");
    let mut builder = Builder::from_dsl(document).expect("create wait DSL builder");
    builder
        .bind_node("review", WaitMessages)
        .expect("bind wait node");
    builder
        .bind_node("after", halo::agent::node::Echo)
        .expect("bind downstream node");
    let workflow = builder.compile().expect("compile wait DSL");
    let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
    let mut runtime = Runtime::new(73, workflow)
        .expect("create wait runtime")
        .with_checkpoint(checkpoint.clone())
        .with_id_fn(|| 74);
    let mut events = runtime
        .run(
            Messages::new([Message::function(json!({"value": "review-me"}))]),
            Cancellation::new(),
        )
        .await
        .expect("start wait DSL workflow");
    let error = events
        .next()
        .await
        .expect("waiting event")
        .expect_err("wait must be direct");
    assert_eq!(error.code, "WAITING");
    assert!(events.next().await.is_none());
    drop(events);

    let saved =
        halo::agent::checkpoint::Checkpoint::load(checkpoint.as_ref(), 73, &Cancellation::new())
            .await
            .expect("load waiting state");
    assert_eq!(saved["status"], "paused");
    assert_eq!(
        saved["nodes"]["review"]["executions"]["74"]["waits"]["review"]["status"],
        "waiting"
    );
    assert!(runtime.state().nodes["after"].executions.is_empty());
}

#[tokio::test]
async fn native_dsl_cancellation_marks_the_active_node_cancelled() {
    let value = json!({
        "version": 2,
        "definition_id": "cancel-node",
        "nodes": {
            "slow": {
                "type": "function",
                "name": "slow",
                "schema": {
                    "input": {"type": "object"},
                    "output": {"type": "object"}
                }
            }
        },
        "edges": [
            {"from": "START", "to": "slow"},
            {"from": "slow", "to": "END"}
        ]
    });
    let document = parse(value).expect("cancel DSL should parse");
    let mut builder = Builder::from_dsl(document).expect("create cancel DSL builder");
    builder
        .bind_node("slow", SlowValue)
        .expect("bind slow node");
    let workflow = builder.compile().expect("compile cancel DSL");
    let mut runtime = Runtime::new(69, workflow)
        .expect("create cancel runtime")
        .with_id_fn(|| 70);
    let cancellation = Cancellation::new();
    let signal = cancellation.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(25)).await;
        signal.cancel();
    });
    let mut events = runtime
        .run(
            Messages::new([Message::function(json!({"value": "cancel-me"}))]),
            cancellation,
        )
        .await
        .expect("start cancellable DSL workflow");
    let mut cancelled = false;
    while let Some(event) = events.next().await {
        if let Err(error) = event {
            cancelled = error.code == "CANCELLED";
        }
    }
    drop(events);

    assert!(cancelled, "the event stream must expose CANCELLED directly");
    let execution = runtime.state().nodes["slow"]
        .executions
        .values()
        .next()
        .expect("cancelled node execution");
    assert_eq!(
        execution.status,
        halo::agent::workflow::node::status::execution::Status::Cancelled
    );
    assert_eq!(
        runtime.state().status,
        halo::agent::workflow::Status::Cancelled
    );
}
