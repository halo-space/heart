include!("shared.rs");
struct OtherError;
#[heart::node]
async fn wrong(input: Message, _: Cancellation) -> Result<Message, OtherError> {
    Ok(Message { value: input.value })
}
fn main() {}
