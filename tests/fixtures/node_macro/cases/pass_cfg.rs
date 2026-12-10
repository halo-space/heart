include!("shared.rs");
#[heart::node]
#[cfg(any())]
async fn excluded(_: MissingMessage, _: MissingCancellation) -> MissingResult {
    unimplemented!()
}
#[heart::node(call = excluded)]
#[cfg(any())]
impl MissingComponent {
    async fn excluded(&self, _: MissingMessage) -> MissingResult {
        unimplemented!()
    }
}
fn main() {}
