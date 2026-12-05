#![allow(dead_code, unused_imports, unused_variables, clippy::all)]

include!(concat!(env!("OUT_DIR"), "/heart_test_src/lib.rs"));

// The source mirror is compiled as this test target. Keep the same `halo::…`
// spelling used by the existing module tests without shadowing the library's
// public API or changing production visibility.
pub(crate) mod halo {
    pub(crate) use crate::*;
}
