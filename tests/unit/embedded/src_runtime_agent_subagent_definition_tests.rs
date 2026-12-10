use super::*;
use futures_util::stream::{self, Empty};
use halo::agent::Messages;

struct EmptyAgent;

impl Agent for EmptyAgent {
    type Reply = halo::agent::reply::Handle;
    type Stream = Empty<Result<Event, Error>>;

    async fn run(
        &self,
        cancellation: Cancellation,
        session_id: i64,
        chat_id: i64,
        input: Input,
        stream: bool,
    ) -> Result<halo::agent::Run<Self::Stream>, Error> {
        Ok(halo::agent::Run::new(
            cancellation,
            session_id,
            chat_id,
            input,
            stream,
            |_, _, _| stream::empty(),
        ))
    }

    async fn reply(
        &self,
        _cancellation: Cancellation,
        _session_id: i64,
        _chat_id: i64,
        _input: Input,
    ) -> Result<(), Error> {
        Ok(())
    }
}

#[test]
fn delegation_definition_limits_model_targets_to_registered_members() {
    let subagents = vec![
        SubAgent::new("researcher", EmptyAgent)
            .unwrap()
            .description("researches facts"),
        SubAgent::new("reviewer", EmptyAgent)
            .unwrap()
            .description("reviews results"),
        SubAgent::new("coder", EmptyAgent)
            .unwrap()
            .description("writes code"),
    ];
    let definition = SubAgent::definition_named(&subagents, "agent_spawn", "Delegate");
    let names = &definition.parameters["properties"]["name"]["enum"];
    assert_eq!(
        names,
        &serde_json::json!(["researcher", "reviewer", "coder"])
    );
    definition.validate().unwrap();
}
