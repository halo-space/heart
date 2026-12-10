include!("shared.rs");

#[heart::node]
async fn ordinary(input: Message, _: Cancellation) -> Result<Message, Error> {
    Ok(input)
}
struct Component;
#[heart::node(call = compute)]
impl Component {
    async fn compute(&self, input: Message, _: Cancellation) -> Result<Message, Error> {
        Ok(input)
    }
}
// Names used inside macro assertions must not shadow the original function.
#[heart::node]
async fn verify(input: Message, _: Cancellation) -> Result<Message, Error> {
    Ok(input)
}
#[heart::node]
async fn callable(input: Message, _: Cancellation) -> Result<Message, Error> {
    Ok(input)
}
struct SameNameCall;
#[heart::node(call = call)]
impl SameNameCall {
    async fn call(&self, input: Message, _: Cancellation) -> Result<Message, Error> {
        Ok(input)
    }
}
struct Review;
#[heart::node(signal = execute)]
impl Review {
    async fn execute(
        &self,
        _: Message,
        _: Cancellation,
    ) -> Result<heart::agent::node::Signal<Message>, Error> {
        Ok(heart::agent::node::Signal::Wait(heart::agent::node::Wait {
            wait_id: "review".into(),
        }))
    }
}
fn main() {
    let mut builder = heart::agent::workflow::builder::new("renamed");
    builder.add_node("ordinary", ordinary).unwrap();
    builder.add_node("component", Component).unwrap();
    builder.add_node("review", Review).unwrap();
    builder.add_node("verify", verify).unwrap();
    builder.add_node("callable", callable).unwrap();
    builder.add_node("same_name_call", SameNameCall).unwrap();
}
