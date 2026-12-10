use r#type::agent::{Cancellation, Error, Message};

#[r#type::node]
async fn calculate(input: Message, _: Cancellation) -> Result<Message, Error> {
    Ok(input)
}

fn main() {
    let mut builder = r#type::agent::workflow::builder::new("keyword");
    builder.add_node("calculate", calculate).unwrap();
}
