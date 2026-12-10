use halo::agent::workflow::{
    dsl::{CURRENT_VERSION, parse},
    from_dsl,
};
use serde_json::json;

fn base() -> serde_json::Value {
    json!({
        "version": CURRENT_VERSION,
        "definition_id": "example",
        "nodes": {
            "reload_001": {
                "type": "function",
                "name": "reload",
                "config": {},
                "schema": {
                    "input": {"type": "object"},
                    "output": {"type": "object"}
                },
                "attrs": {"input": {}}
            }
        },
        "edges": [
            {"from": "START", "to": "reload_001"},
            {"from": "reload_001", "to": "END"}
        ]
    })
}

#[test]
fn public_from_dsl_builds_from_loaded_value() {
    let builder = from_dsl(base()).expect("loaded Native DSL should create a builder");
    let _ = builder;
}

#[tokio::test]
async fn duplicate_dsl_bindings_keep_the_original_condition_and_loop() {
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

    use futures_util::StreamExt;
    use halo::agent::{Cancellation, Error, Input, node::Echo, workflow::with_compile};

    let node = base()["nodes"]["reload_001"].clone();
    let mut builder = from_dsl(json!({
        "version": CURRENT_VERSION,
        "definition_id": "duplicate-bindings",
        "nodes": {"select": node, "left": node, "right": node},
        "edges": [
            {"from": "START", "to": "select"},
            {"from": "left", "to": "END"},
            {"from": "right", "to": "END"}
        ],
        "conditions": [{"from": "select", "to": ["left", "right"]}],
        "loops": [{"from": "left", "to": "select"}]
    }))
    .unwrap();
    for name in ["select", "left", "right"] {
        builder.bind_node(name, Echo).unwrap();
    }
    builder
        .bind_condition("select", |_| async { Ok::<_, Error>(vec!["left".into()]) })
        .unwrap();
    let condition = builder
        .bind_condition("select", |_| async { Ok::<_, Error>(vec!["right".into()]) })
        .err()
        .expect("second condition binding must fail");
    assert_eq!(condition.code.as_str(), "DUPLICATE_CONDITION");

    let checks = AtomicUsize::new(0);
    builder
        .bind_loop("left", move |_| {
            let check = checks.fetch_add(1, Ordering::SeqCst);
            async move { check == 0 }
        })
        .unwrap();
    let predicate = builder
        .bind_loop("left", |_| async { false })
        .err()
        .expect("second loop binding must fail");
    assert_eq!(predicate.code.as_str(), "DUPLICATE_LOOP");

    let ids = AtomicI64::new(100);
    let checkpoint = std::sync::Arc::new(halo::agent::core::checkpoint::Memory::new());
    let workflow = with_compile(builder.compile().unwrap())
        .with_checkpoint(checkpoint.clone())
        .with_id_fn(move || ids.fetch_add(1, Ordering::SeqCst));
    let mut run = workflow
        .run(Cancellation::new(), 1, 1, Input::default(), true)
        .await
        .unwrap();
    while let Some(event) = run.next().await {
        event.unwrap();
    }
    let state: halo::agent::workflow::State = serde_json::from_value(
        halo::agent::checkpoint::Checkpoint::load(checkpoint.as_ref(), 1, 1, &Cancellation::new())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(state.nodes["select"].executions.len(), 2);
    assert_eq!(state.nodes["left"].executions.len(), 2);
    assert!(state.nodes["right"].executions.is_empty());
}

#[test]
fn public_parser_accepts_page_code_function_source() {
    let mut value = base();
    value["nodes"]["reload_001"]["config"] = json!({
        "language": "python",
        "entry": "reload",
        "source": "def reload(input):\n    return {\"x\": 1}"
    });

    assert!(parse(&value).is_ok());
}

#[test]
fn public_parser_rejects_path_and_secret_fields() {
    let mut value = base();
    value["nodes"]["reload_001"]["config"] = json!({
        "language": "python",
        "entry": "reload",
        "source": "def reload(input): return {}",
        "path": "/tmp/reload.py",
        "api_key": "secret"
    });

    assert_eq!(
        parse(&value).unwrap_err().code.as_str(),
        "INVALID_ARGUMENTS"
    );
}

#[test]
fn public_parser_rejects_a_cycle_in_ordinary_edges() {
    let mut value = base();
    value["nodes"]["other"] = json!({
        "type": "function",
        "name": "other",
        "schema": {
            "input": {"type": "object"},
            "output": {"type": "object"}
        }
    });
    value["edges"] = json!([
        {"from": "START", "to": "reload_001"},
        {"from": "reload_001", "to": "other"},
        {"from": "other", "to": "reload_001"},
        {"from": "other", "to": "END"}
    ]);

    // The parser currently reports the graph as structurally invalid even
    // before Runtime compilation; it must never produce a partial document.
    assert_eq!(
        parse(&value).unwrap_err().code.as_str(),
        "INVALID_ARGUMENTS"
    );
}

#[test]
fn public_parser_requires_a_schema_for_user_code_nodes() {
    let mut value = base();
    value["nodes"]["reload_001"]
        .as_object_mut()
        .unwrap()
        .remove("schema");
    assert_eq!(
        parse(&value).unwrap_err().code.as_str(),
        "INVALID_ARGUMENTS"
    );
}

#[test]
fn public_parser_rejects_a_reachable_branch_without_end() {
    let mut value = base();
    value["nodes"]["orphan"] = json!({
        "type": "function",
        "name": "orphan",
        "schema": {
            "input": {"type": "object"},
            "output": {"type": "object"}
        }
    });
    value["edges"] = json!([
        {"from": "START", "to": "reload_001"},
        {"from": "START", "to": "orphan"},
        {"from": "reload_001", "to": "END"}
    ]);

    let error = parse(&value).unwrap_err();
    assert!(error.message.contains("reach END"));
}

#[test]
fn public_parser_rejects_an_invalid_json_schema() {
    let mut value = base();
    value["nodes"]["reload_001"]["schema"]["input"] = json!({"type": "unknown"});

    assert_eq!(
        parse(&value).unwrap_err().code.as_str(),
        "INVALID_ARGUMENTS"
    );
}

#[tokio::test]
#[ignore = "requires python3 for a real local Workflow code node"]
async fn code_node_keeps_workflow_clock_with_strict_schemas() {
    use futures_util::StreamExt;
    use halo::agent::{Cancellation, Input, Payload, event::Event};

    let mut value = base();
    let schema = json!({
        "type": "object",
        "properties": {"name": {"type": "string"}},
        "required": ["name"],
        "additionalProperties": false
    });
    value["nodes"]["reload_001"]["schema"] = json!({"input": schema, "output": schema});
    value["nodes"]["reload_001"]["config"] = json!({
        "language": "python",
        "entry": "reload",
        "source": "def reload(values): return {'name': values['name'].upper(), 'system_time': values['system_time']}"
    });
    let mut builder = from_dsl(value).unwrap();
    builder
        .bind_code("reload_001", halo::agent::core::sandbox::Local::default())
        .unwrap();
    let time = "2026-12-10T12:00:00+08:00";
    let workflow = halo::agent::workflow::with_compile(builder.compile().unwrap())
        .with_id_fn(|| 30_001)
        .system_time(move || time.into());
    let input = Input {
        payload: vec![Payload {
            r#type: "json".into(),
            data: json!({"value": {"name": "review", "system_time": "caller time"}}),
            mime_type: None,
        }],
        ..Default::default()
    };
    let events = workflow
        .run(Cancellation::new(), 1, 1, input, true)
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    assert!(events.iter().all(Result::is_ok), "{events:?}");
    assert!(events.iter().any(|event| matches!(
        event,
        Ok(Event::Complete { message, .. })
            if message.values["name"] == "REVIEW" && message.values["system_time"] == time
    )));
}
