include!("shared.rs");
struct Component;
#[heart::node(call = compute)]
impl Component {
    async fn compute(&self, input: Message, _: Cancellation) -> Result<Message, Error> {
        let value = std::rc::Rc::new(1_i64);
        std::future::ready(()).await;
        let _ = *value;
        Ok(input)
    }
}
fn main() {}
