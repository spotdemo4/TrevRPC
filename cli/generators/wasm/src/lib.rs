//! One of `trevrpc`'s generators as a WebAssembly module for `wasm32-unknown-unknown`, which its
//! language's plugin embeds and runs, so that the plugin runs the code generator's own generator:
//! one module per language, built with that language's feature. `go` builds the module of
//! `protoc-gen-trevrpc-go` (`trevrpc-go/cmd/protoc-gen-trevrpc-go`), which runs it with wazero,
//! `js` the module of `protoc-gen-trevrpc-js` (`trevrpc-js/protoc-gen-trevrpc-js`), which runs it
//! with Node's WebAssembly, and `kotlin` the module of `protoc-gen-trevrpc-kotlin`
//! (`trevrpc-kotlin/protoc-gen-trevrpc-kotlin`), which runs it with Chicory.
//!
//! The module imports nothing and exports its memory and four functions, which the host calls in
//! order: `input(length)` sizes the request buffer and returns its address, where the host writes
//! the encoded `CodeGeneratorRequest`; `generate()` runs the generator and returns 0 when the
//! output is an encoded `CodeGeneratorResponse`, or 1 when it is an error message, for a request
//! that can't be decoded or an error the generator reports by failing; `output()` and
//! `output_length()` give the output's address and length.
//! A panic aborts the module, which traps `generate()`, with its message in the output.
//! The buffers stay the module's: the host writes and reads them between calls, while no Rust
//! code borrows them.
//!
//! Its only unsafe code is `#[unsafe(no_mangle)]` on the exports, whose names must not clash with
//! other symbols.

use std::panic::PanicHookInfo;
use std::sync::{Mutex, MutexGuard, PoisonError};

/// A generator: an encoded `CodeGeneratorRequest` to an encoded `CodeGeneratorResponse`, or an
/// error message.
type Generator = fn(&[u8]) -> Result<Vec<u8>, String>;

/// The generators of the languages whose features the crate is built with. A module has exactly
/// one; the workspace's tests and lints build the crate with none, or all.
const GENERATORS: &[Generator] = &[
    #[cfg(feature = "go")]
    trevrpc_generators::go::generate,
    #[cfg(feature = "js")]
    trevrpc_generators::js::generate,
    #[cfg(feature = "kotlin")]
    trevrpc_generators::kotlin::generate,
];

#[cfg(target_arch = "wasm32")]
const _: () = assert!(
    GENERATORS.len() == 1,
    "build the module with exactly one language's feature, such as --features go"
);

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
    std::panic::set_hook(Box::new(write_panic));
    let request = std::mem::take(&mut *lock(&INPUT));
    let (status, output) = match run(GENERATORS, &request) {
        Ok(response) => (0, response),
        Err(error) => (1, error.into_bytes()),
    };
    *lock(&OUTPUT) = output;
    status
}

/// Runs the one generator of `generators` on `request`.
fn run(generators: &[Generator], request: &[u8]) -> Result<Vec<u8>, String> {
    match generators {
        [generator] => generator(request),
        _ => Err(format!(
            "the module has {} generators, not one: build it with one language's feature",
            generators.len()
        )),
    }
}

/// Puts the message of a panic in the output buffer, where the host reads it when the panic aborts
/// the module.
fn write_panic(info: &PanicHookInfo<'_>) {
    // The generator panics without the buffer locked, unless it is the one writing it.
    if let Ok(mut output) = OUTPUT.try_lock() {
        *output = format!("the generator panicked: {info}").into_bytes();
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panic_leaves_its_message_in_the_output() {
        std::panic::set_hook(Box::new(write_panic));
        let panicked = std::panic::catch_unwind(|| panic!("no such message"));
        let _ = std::panic::take_hook();
        assert!(panicked.is_err());
        let output = String::from_utf8(lock(&OUTPUT).clone()).unwrap_or_default();
        assert!(
            output.starts_with("the generator panicked: ") && output.contains("no such message"),
            "{output}"
        );
    }

    /// A generator that answers with its request.
    #[expect(clippy::unnecessary_wraps, reason = "a Generator")]
    fn echo(request: &[u8]) -> Result<Vec<u8>, String> {
        Ok(request.to_vec())
    }

    #[test]
    fn the_one_generator_runs() {
        assert_eq!(run(&[echo], b"request"), Ok(b"request".to_vec()));
    }

    #[test]
    fn a_module_without_exactly_one_generator_fails_every_request() {
        let none: &[Generator] = &[];
        let two: &[Generator] = &[echo, echo];
        for generators in [none, two] {
            let error = run(generators, b"request").unwrap_err();
            assert!(error.contains("not one"), "{error}");
        }
    }
}
