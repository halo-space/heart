use crate::cancellation::check;
use crate::{Cancellation, document::Error};

use super::parse_error;

// The csv reader deliberately accepts some malformed quotes. Reject truncated
// or inconsistent quoted fields before treating its permissive output as facts.
pub(super) fn validate_csv_quotes(
    data: &[u8],
    delimiter: u8,
    cancellation: &Cancellation,
) -> Result<(), Error> {
    #[derive(Clone, Copy)]
    enum State {
        Start,
        Plain,
        Quoted,
        Closed,
    }
    let mut state = State::Start;
    for (index, byte) in data.iter().copied().enumerate() {
        if index % 4096 == 0 {
            check(cancellation)?;
        }
        state = match (state, byte) {
            (State::Quoted, b'"') => State::Closed,
            (State::Quoted, _) => State::Quoted,
            (State::Closed, b'"') => State::Quoted,
            (_, byte) if byte == delimiter || matches!(byte, b'\r' | b'\n') => State::Start,
            (State::Closed, _) | (State::Plain, b'"') => {
                return Err(parse_error("data", "malformed CSV quoting"));
            }
            (State::Start, b'"') => State::Quoted,
            _ => State::Plain,
        };
    }
    if matches!(state, State::Quoted) {
        return Err(parse_error("data", "unterminated CSV quoted field"));
    }
    Ok(())
}
