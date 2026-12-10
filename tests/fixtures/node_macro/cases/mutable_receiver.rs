include!("shared.rs");
struct Component;
#[heart::node(call = compute)]
impl Component {
    async fn compute(&mut self, _: Message, _: Cancellation) -> Result<Message, Error> {
        unimplemented!()
    }
}
fn main() {}
