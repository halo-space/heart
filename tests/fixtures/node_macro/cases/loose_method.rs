include!("shared.rs");
struct Component;
impl Component {
    #[heart::node]
    async fn compute(&self, _: Message, _: Cancellation) -> Result<Message, Error> {
        unimplemented!()
    }
}
fn main() {}
