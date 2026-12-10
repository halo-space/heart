include!("shared.rs");
struct Component;
#[heart::node(call = compute)]
impl Component {
    async fn compute(
        &self,
        _: Message,
        _: Cancellation,
    ) -> Result<heart::agent::node::Signal<Message>, Error> {
        unimplemented!()
    }
}
fn main() {}
