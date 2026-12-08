//! The Go service generator as a WebAssembly module for `wasm32-unknown-unknown`, which
//! `protoc-gen-trevrpc-go` embeds and runs (see `trevrpc-go/cmd/protoc-gen-trevrpc-go`), so that a
//! Go module that pins the plugin in its `go.mod` runs the code generator's own Go generator.
//!
//! The module imports nothing and exports its memory and four functions, which the host calls in
//! order: `input(length)` sizes the request buffer and returns its address, where the host writes
//! the encoded `CodeGeneratorRequest`; `generate()` runs the generator and returns 0 when the
//! output is an encoded `CodeGeneratorResponse`, or 1 when it is an error message, for a request
//! that can't be decoded; `output()` and `output_length()` give the output's address and length.
//! The buffers stay the module's: the host writes and reads them between calls, while no Rust
//! code borrows them.
//!
//! Its only unsafe code is `#[unsafe(no_mangle)]` on the exports, whose names must not clash with
//! other symbols.

use std::sync::{Mutex, MutexGuard, PoisonError};

static INPUT: Mutex<Vec<u8>> = Mutex::new(Vec::new());
static OUTPUT: Mutex<Vec<u8>> = Mutex::new(Vec::new());

/// The buffer behind `mutex`. A panic aborts the module, so none is ever poisoned.
fn lock(mutex: &Mutex<Vec<u8>>) -> MutexGuard<'_, Vec<u8>> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Makes the request buffer `length` bytes long, and returns its address.
#[unsafe(no_mangle)]
pub extern "C" fn input(length: usize) -> *mut u8 {
    let mut input = lock(&INPUT);
    input.clear();
    input.resize(length, 0);
    input.as_mut_ptr()
}

/// Generates the response to the request in the request buffer into the output buffer: 0 for an
/// encoded `CodeGeneratorResponse`, 1 for an error message.
#[unsafe(no_mangle)]
pub extern "C" fn generate() -> u32 {
    let request = std::mem::take(&mut *lock(&INPUT));
    let (status, output) = match trevrpc_generators::go::generate(&request) {
        Ok(response) => (0, response),
        Err(error) => (1, error.into_bytes()),
    };
    *lock(&OUTPUT) = output;
    status
}

/// The address of the output buffer.
#[unsafe(no_mangle)]
pub extern "C" fn output() -> *const u8 {
    lock(&OUTPUT).as_ptr()
}

/// The length of the output buffer.
#[unsafe(no_mangle)]
pub extern "C" fn output_length() -> usize {
    lock(&OUTPUT).len()
}
