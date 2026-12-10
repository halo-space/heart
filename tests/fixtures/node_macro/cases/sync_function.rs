include!("shared.rs");
#[heart::node]
fn wrong(input: Message, _: Cancellation) -> Result<Message, Error> {
    Ok(Message { value: input.value })
}
fn main() {}
