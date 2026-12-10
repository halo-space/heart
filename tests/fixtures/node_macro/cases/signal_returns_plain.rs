include!("shared.rs");
struct Component;
#[heart::node(signal = compute)]
impl Component {
    async fn compute(&self, _: Message, _: Cancellation) -> Result<Message, Error> {
        unimplemented!()
    }
}
fn main() {}
