//! The C interface of `src/compile.cc`: the only unsafe code of the crate.

use std::ffi::{c_char, c_int, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};

#[repr(C)]
#[derive(Clone, Copy)]
struct Slice {
    data: *const c_char,
    len: usize,
}

impl Slice {
    const fn of(bytes: &[u8]) -> Self {
        Self {
            data: bytes.as_ptr().cast(),
            len: bytes.len(),
        }
    }

    /// # Safety
    ///
    /// `data` must point to `len` bytes, or be null, that stay valid for `'a`.
    unsafe fn bytes<'a>(self) -> &'a [u8] {
        if self.data.is_null() || self.len == 0 {
            &[]
        } else {
            // SAFETY: the caller guarantees `data` points to `len` live bytes.
            unsafe { std::slice::from_raw_parts(self.data.cast(), self.len) }
        }
    }
}

#[repr(C)]
struct RawDiagnostic {
    warning: c_int,
    file: Slice,
    line: c_int,
    column: c_int,
    message: Slice,
}

/// A `libprotoc_shim_compilation`, which only the C++ side looks into.
#[repr(C)]
struct RawCompilation {
    _private: [u8; 0],
}

type OpenFn = unsafe extern "C" fn(*mut c_void, Slice, *mut Slice) -> c_int;

unsafe extern "C" {
    fn libprotoc_shim_compile(
        inputs: *const Slice,
        count: usize,
        open: OpenFn,
        context: *mut c_void,
    ) -> *mut RawCompilation;
    fn libprotoc_shim_compilation_ok(compilation: *const RawCompilation) -> c_int;
    fn libprotoc_shim_compilation_retained(compilation: *const RawCompilation) -> Slice;
    fn libprotoc_shim_compilation_stripped(compilation: *const RawCompilation) -> Slice;
    fn libprotoc_shim_compilation_diagnostic_count(compilation: *const RawCompilation) -> usize;
    fn libprotoc_shim_compilation_diagnostic(
        compilation: *const RawCompilation,
        index: usize,
    ) -> RawDiagnostic;
    fn libprotoc_shim_compilation_free(compilation: *mut RawCompilation);
    fn libprotoc_shim_can_skip_edition_check(name: Slice) -> c_int;
    fn libprotoc_shim_edition_name(edition: c_int, out: *mut c_char, capacity: usize) -> usize;
    fn libprotoc_shim_version() -> c_int;
    fn libprotoc_shim_version_suffix() -> Slice;
}

/// What opening a file found.
pub enum Opened {
    Found(Vec<u8>),
    NotFound,
    /// The file exists but can't be read, for this reason.
    Unreadable(String),
}

/// An error or warning of a compilation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    pub warning: bool,
    /// The import name of the file, or empty when it concerns no file.
    pub file: String,
    /// The line and column, from 0, when it has a location.
    pub location: Option<(u32, u32)>,
    pub message: String,
}

/// The outcome of [`compile`].
pub(crate) struct Compilation {
    pub ok: bool,
    /// Every file, each after the files it imports and imports for options, as an encoded
    /// `FileDescriptorSet` with source info, JSON names and every option, as protoc gives
    /// generators the files they don't generate.
    pub retained: Vec<u8>,
    /// The same files without their source-retention options, as protoc gives generators the files
    /// they generate and writes `--descriptor_set_out`.
    pub stripped: Vec<u8>,
    /// In the order libprotoc reported them.
    pub diagnostics: Vec<Diagnostic>,
}

/// The state of an `open` callback while libprotoc runs.
struct Opener<'a> {
    open: &'a mut dyn FnMut(&str) -> Opened,
    /// The content or error of the last open, which libprotoc copies before the next.
    last: Vec<u8>,
}

/// The `libprotoc_shim_open_fn` libprotoc calls, which runs the [`Opener`] that `context` points to.
unsafe extern "C" fn open_trampoline(context: *mut c_void, name: Slice, out: *mut Slice) -> c_int {
    // SAFETY: `compile` passes a pointer to its `Opener`, which outlives the compilation, and
    // libprotoc calls this from the thread that called `compile` only.
    let opener = unsafe { &mut *context.cast::<Opener<'_>>() };
    // SAFETY: libprotoc passes the name's bytes, valid for the call.
    let name = String::from_utf8_lossy(unsafe { name.bytes() }).into_owned();
    // A panic must not unwind into C++.
    let (code, last) = match catch_unwind(AssertUnwindSafe(|| (opener.open)(&name))) {
        Ok(Opened::Found(found)) => (0, found),
        Ok(Opened::NotFound) => (1, Vec::new()),
        Ok(Opened::Unreadable(reason)) => (2, reason.into_bytes()),
        Err(_) => (2, b"reading the file panicked".to_vec()),
    };
    opener.last = last;
    // SAFETY: libprotoc passes a valid pointer to fill, and copies the bytes before it calls
    // again or returns, while `opener.last` keeps them.
    unsafe { out.write(Slice::of(&opener.last)) };
    code
}

/// Compiles the files `inputs`, by import name, and every file they import, as protoc does,
/// reading each file with `open`.
pub(crate) fn compile(
    inputs: &[String],
    open: &mut dyn FnMut(&str) -> Opened,
) -> Result<Compilation, String> {
    let names: Vec<Slice> = inputs
        .iter()
        .map(|name| Slice::of(name.as_bytes()))
        .collect();
    let mut opener = Opener {
        open,
        last: Vec::new(),
    };
    // SAFETY: `names` and `opener` outlive the call, and the trampoline matches `OpenFn`.
    let raw = unsafe {
        libprotoc_shim_compile(
            names.as_ptr(),
            names.len(),
            open_trampoline,
            (&raw mut opener).cast(),
        )
    };
    if raw.is_null() {
        return Err("libprotoc ran out of memory".to_owned());
    }
    // SAFETY: `raw` is a live compilation until it is freed below, and the slices it returns
    // point into it.
    let compilation = unsafe {
        let count = libprotoc_shim_compilation_diagnostic_count(raw);
        let diagnostics = (0..count)
            .map(|index| {
                let diagnostic = libprotoc_shim_compilation_diagnostic(raw, index);
                Diagnostic {
                    warning: diagnostic.warning != 0,
                    file: String::from_utf8_lossy(diagnostic.file.bytes()).into_owned(),
                    location: u32::try_from(diagnostic.line)
                        .ok()
                        .zip(u32::try_from(diagnostic.column).ok()),
                    message: String::from_utf8_lossy(diagnostic.message.bytes()).into_owned(),
                }
            })
            .collect();
        let compilation = Compilation {
            ok: libprotoc_shim_compilation_ok(raw) != 0,
            retained: libprotoc_shim_compilation_retained(raw).bytes().to_vec(),
            stripped: libprotoc_shim_compilation_stripped(raw).bytes().to_vec(),
            diagnostics,
        };
        libprotoc_shim_compilation_free(raw);
        compilation
    };
    Ok(compilation)
}

/// Whether protoc skips its editions checks for the file `name`, such as the well-known types.
#[must_use]
pub fn can_skip_edition_check(name: &str) -> bool {
    // SAFETY: the name's bytes are valid for the call.
    unsafe { libprotoc_shim_can_skip_edition_check(Slice::of(name.as_bytes())) != 0 }
}

/// The name of `edition` as protoc's messages give it, such as `2024`.
#[must_use]
pub fn edition_name(edition: i32) -> String {
    let mut buffer = [0_u8; 64];
    // SAFETY: the buffer has room for `buffer.len()` bytes, which is all it writes.
    let length =
        unsafe { libprotoc_shim_edition_name(edition, buffer.as_mut_ptr().cast(), buffer.len()) };
    String::from_utf8_lossy(buffer.get(..length).unwrap_or_default()).into_owned()
}

/// libprotoc's version, which protoc gives generators as its own.
#[must_use]
pub fn version() -> crate::Version {
    // SAFETY: neither takes arguments, and the suffix is a static string.
    let (version, suffix) = unsafe {
        (
            libprotoc_shim_version(),
            String::from_utf8_lossy(libprotoc_shim_version_suffix().bytes()).into_owned(),
        )
    };
    crate::Version {
        major: version / 1_000_000,
        minor: version / 1000 % 1000,
        patch: version % 1000,
        suffix,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compiles_an_editions_file_and_reports_errors_with_their_location() {
        let files = [
            (
                "a.proto",
                "edition = \"2024\";\npackage a;\noption features.field_presence = IMPLICIT;\nmessage A { string name = 1; }\n",
            ),
            (
                "bad.proto",
                "syntax = \"proto3\";\nmessage B { int32 b = 1 }\n",
            ),
        ];
        let mut open = |name: &str| match files.iter().find(|(file, _)| *file == name) {
            Some((_, source)) => Opened::Found(source.as_bytes().to_vec()),
            None => Opened::NotFound,
        };
        let good = compile(&["a.proto".to_owned()], &mut open).unwrap();
        assert!(good.ok, "{:?}", good.diagnostics);
        assert!(good.retained.windows(7).any(|bytes| bytes == b"a.proto"));

        let bad = compile(&["bad.proto".to_owned()], &mut open).unwrap();
        assert!(!bad.ok);
        assert_eq!(
            bad.diagnostics,
            [Diagnostic {
                warning: false,
                file: "bad.proto".to_owned(),
                location: Some((1, 24)),
                message: "Expected \";\".".to_owned(),
            }]
        );

        let missing = compile(&["missing.proto".to_owned()], &mut open).unwrap();
        assert!(!missing.ok);
        assert!(
            missing
                .diagnostics
                .iter()
                .any(|diagnostic| diagnostic.message.contains("File not found")),
            "{:?}",
            missing.diagnostics
        );
    }

    #[test]
    fn names_editions_and_the_version_as_protoc_does() {
        assert_eq!(edition_name(1001), "2024");
        assert!(can_skip_edition_check("google/protobuf/descriptor.proto"));
        assert!(!can_skip_edition_check("app.proto"));
        let version = version();
        assert!(version.major >= 1 && version.minor >= 36, "{version:?}");
    }
}
