include!("shared.rs");
#[heart::node]
async fn wrong(_: Message, _: Message, _: Cancellation) -> Result<Message, Error> {
    unimplemented!()
}
fn main() {}
