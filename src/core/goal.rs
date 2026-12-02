//! Default Goal persistence backends.

pub mod file;
pub mod memory;

pub use file::File;
pub use memory::Memory;
