use crate::components::memory::Error;

// The Elasticsearch adapter is kept private at the implementation root. It is
// re-exported through the semantic `long` and `short` memory paths so callers
// always choose the memory kind before the backend.
mod es;
pub mod extraction;
mod helpers;
pub mod long;
pub mod short;

/// Unified in-memory backend. It owns the short conversation records and the
/// long-memory records so applications can configure Memory with one value.
pub struct Memory {
    short: short::Memory,
    long: long::Memory,
}

impl Memory {
    pub fn new() -> Self {
        Self {
            short: short::Memory::new(),
            long: long::Memory::new(),
        }
    }

    pub fn with_vector_dimension(dimension: usize) -> Result<Self, Error> {
        Ok(Self {
            short: short::Memory::new(),
            long: long::Memory::with_vector_dimension(dimension)?,
        })
    }
}

impl Default for Memory {
    fn default() -> Self {
        Self::new()
    }
}

impl crate::components::memory::Memory for Memory {
    type Short = short::Memory;
    type Long = long::Memory;

    fn short(&self) -> &Self::Short {
        &self.short
    }

    fn long(&self) -> &Self::Long {
        &self.long
    }
}
