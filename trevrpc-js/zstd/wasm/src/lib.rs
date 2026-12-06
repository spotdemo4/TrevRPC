//! The libzstd WebAssembly module behind `@trevrpc/zstd`.
//!
//! A thin C ABI over the reference libzstd: compression and decompression contexts with the frame
//! parameters JavaScript chooses, digested dictionaries, one-shot compression and decompression,
//! and streaming that flushes or ends a frame on every call. JavaScript validates the parameters,
//! owns every handle and frees it.
//!
//! Every export takes and returns plain numbers: pointers into linear memory, sizes and flags.
//! Constructors return null on failure. The calls that produce output return its size, or a
//! failure's `ZSTD_ErrorCode` negated, which is what libzstd's own `size_t` error results are as
//! signed numbers; the others return 0 or a negated code.

use core::ffi::{c_int, c_void};
use std::alloc::{Layout, alloc, dealloc};

use zstd_sys::{
    ZSTD_CCtx, ZSTD_CCtx_refCDict, ZSTD_CCtx_setParameter, ZSTD_CDict, ZSTD_DCtx,
    ZSTD_DCtx_refDDict, ZSTD_DCtx_setParameter, ZSTD_DDict, ZSTD_EndDirective, ZSTD_ErrorCode,
    ZSTD_cParameter, ZSTD_compress2, ZSTD_compressBound, ZSTD_compressStream2, ZSTD_createCCtx,
    ZSTD_createCDict, ZSTD_createDCtx, ZSTD_createDDict, ZSTD_dParameter,
    ZSTD_decompress_usingDDict, ZSTD_decompressStream, ZSTD_estimateCStreamSize_usingCParams,
    ZSTD_estimateDStreamSize, ZSTD_freeCCtx, ZSTD_freeCDict, ZSTD_freeDCtx, ZSTD_freeDDict,
    ZSTD_getCParams, ZSTD_inBuffer, ZSTD_isError, ZSTD_outBuffer,
};

/// `ZSTD_f_zstd1_magicless`, the value of the format parameters (`ZSTD_c_format`, named
/// `ZSTD_c_experimentalParam2` in the stable header, and `ZSTD_d_format`, named
/// `ZSTD_d_experimentalParam1`).
const FORMAT_MAGICLESS: c_int = 1;

/// libzstd's default largest window a decompressing context accepts, `ZSTD_WINDOWLOG_LIMIT_DEFAULT`.
const WINDOW_LOG_LIMIT_DEFAULT: u32 = 27;

/// Allocates `size` bytes of linear memory for JavaScript to fill.
#[unsafe(no_mangle)]
pub extern "C" fn zs_alloc(size: usize) -> *mut u8 {
    Layout::from_size_align(size.max(1), 8).map_or(core::ptr::null_mut(), |layout| {
        // SAFETY: the layout has a non-zero size.
        unsafe { alloc(layout) }
    })
}

/// Frees memory from `zs_alloc`.
///
/// # Safety
///
/// `ptr` must come from `zs_alloc(size)` and not have been freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zs_free(ptr: *mut u8, size: usize) {
    if let Ok(layout) = Layout::from_size_align(size.max(1), 8) {
        // SAFETY: the caller passes a live allocation of this layout.
        unsafe { dealloc(ptr, layout) }
    }
}

/// The largest frame `zs_compress` writes for `len` bytes.
#[unsafe(no_mangle)]
pub extern "C" fn zs_compress_bound(len: usize) -> usize {
    // SAFETY: a pure function of its argument.
    unsafe { ZSTD_compressBound(len) }
}

/// Creates a compression context, or returns null: frames at `level` with a window of
/// `2^window_log` bytes (0 for the level's own), with or without the magic number, a checksum, the
/// content size and the dictionary ID. A referenced dictionary's own level takes precedence.
#[unsafe(no_mangle)]
pub extern "C" fn zs_cctx_new(
    level: c_int,
    window_log: c_int,
    magicless: u32,
    checksum: u32,
    content_size: u32,
    dictionary_id: u32,
) -> *mut ZSTD_CCtx {
    let params = [
        (ZSTD_cParameter::ZSTD_c_compressionLevel, level),
        (ZSTD_cParameter::ZSTD_c_windowLog, window_log),
        (
            ZSTD_cParameter::ZSTD_c_experimentalParam2,
            if magicless == 0 { 0 } else { FORMAT_MAGICLESS },
        ),
        (ZSTD_cParameter::ZSTD_c_checksumFlag, flag(checksum)),
        (ZSTD_cParameter::ZSTD_c_contentSizeFlag, flag(content_size)),
        (ZSTD_cParameter::ZSTD_c_dictIDFlag, flag(dictionary_id)),
    ];
    // SAFETY: the context is checked before use, only ever passed back to libzstd and freed on
    // failure.
    unsafe {
        let cctx = ZSTD_createCCtx();
        if cctx.is_null() {
            return cctx;
        }
        let ok = params
            .iter()
            .all(|&(param, value)| ZSTD_isError(ZSTD_CCtx_setParameter(cctx, param, value)) == 0);
        if !ok {
            ZSTD_freeCCtx(cctx);
            return core::ptr::null_mut();
        }
        cctx
    }
}

/// Makes the frames `cctx` starts from now on start from `cdict`, or from nothing when it is null.
/// Returns 0 or a negated error code.
///
/// # Safety
///
/// The handles must come from this module, and `cdict` must outlive every frame that uses it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zs_cctx_ref(cctx: *mut ZSTD_CCtx, cdict: *const ZSTD_CDict) -> isize {
    // SAFETY: the caller passes live handles.
    status(unsafe { ZSTD_CCtx_refCDict(cctx, cdict) })
}

/// Frees a compression context.
///
/// # Safety
///
/// `cctx` must come from `zs_cctx_new` and not have been freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zs_cctx_free(cctx: *mut ZSTD_CCtx) {
    // SAFETY: the caller passes a live context.
    unsafe {
        ZSTD_freeCCtx(cctx);
    }
}

/// Creates a decompression context, or returns null: frames with or without the magic number and
/// with a window of at most `2^window_log_max` bytes (0 for libzstd's default, 2^27).
#[unsafe(no_mangle)]
pub extern "C" fn zs_dctx_new(magicless: u32, window_log_max: c_int) -> *mut ZSTD_DCtx {
    let params = [
        (
            ZSTD_dParameter::ZSTD_d_experimentalParam1,
            if magicless == 0 { 0 } else { FORMAT_MAGICLESS },
        ),
        (ZSTD_dParameter::ZSTD_d_windowLogMax, window_log_max),
    ];
    // SAFETY: the context is checked before use, only ever passed back to libzstd and freed on
    // failure.
    unsafe {
        let dctx = ZSTD_createDCtx();
        if dctx.is_null() {
            return dctx;
        }
        let ok = params
            .iter()
            .all(|&(param, value)| ZSTD_isError(ZSTD_DCtx_setParameter(dctx, param, value)) == 0);
        if !ok {
            ZSTD_freeDCtx(dctx);
            return core::ptr::null_mut();
        }
        dctx
    }
}

/// Makes the frame that starts with the next streamed input decompress with `ddict`, or with no
/// dictionary when it is null. Returns 0 or a negated error code, `stage_wrong` inside a frame.
///
/// # Safety
///
/// The handles must come from this module, and `ddict` must outlive every frame that uses it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zs_dctx_ref(dctx: *mut ZSTD_DCtx, ddict: *const ZSTD_DDict) -> isize {
    // SAFETY: the caller passes live handles.
    status(unsafe { ZSTD_DCtx_refDDict(dctx, ddict) })
}

/// Frees a decompression context.
///
/// # Safety
///
/// `dctx` must come from `zs_dctx_new` and not have been freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zs_dctx_free(dctx: *mut ZSTD_DCtx) {
    // SAFETY: the caller passes a live context.
    unsafe {
        ZSTD_freeDCtx(dctx);
    }
}

/// Digests a dictionary for compression at `level`, or returns null. The dictionary is copied: a
/// zstd-format one, or raw content without the magic number.
///
/// # Safety
///
/// `dict` must point to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zs_cdict_new(
    dict: *const u8,
    len: usize,
    level: c_int,
) -> *mut ZSTD_CDict {
    // SAFETY: the caller passes a readable dictionary.
    unsafe { ZSTD_createCDict(dict.cast::<c_void>(), len, level) }
}

/// Frees a digested compression dictionary.
///
/// # Safety
///
/// `cdict` must come from `zs_cdict_new`, not have been freed, and not be used by any frame.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zs_cdict_free(cdict: *mut ZSTD_CDict) {
    // SAFETY: the caller passes a live dictionary nothing uses.
    unsafe {
        ZSTD_freeCDict(cdict);
    }
}

/// Digests a dictionary for decompression, or returns null. The dictionary is copied.
///
/// # Safety
///
/// `dict` must point to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zs_ddict_new(dict: *const u8, len: usize) -> *mut ZSTD_DDict {
    // SAFETY: the caller passes a readable dictionary.
    unsafe { ZSTD_createDDict(dict.cast::<c_void>(), len) }
}

/// Frees a digested decompression dictionary.
///
/// # Safety
///
/// `ddict` must come from `zs_ddict_new`, not have been freed, and not be used by any frame.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zs_ddict_free(ddict: *mut ZSTD_DDict) {
    // SAFETY: the caller passes a live dictionary nothing uses.
    unsafe {
        ZSTD_freeDDict(ddict);
    }
}

/// Compresses `src` into one frame in `dst` with `cdict`, or without a dictionary if it is null,
/// returning the frame size or a negated error code.
///
/// The context references the dictionary for this call only: the next call references its own,
/// so nothing reads a dictionary freed between calls.
///
/// # Safety
///
/// The handles must come from this module; `dst` and `src` must be valid for `cap` and `len`
/// bytes and must not overlap.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zs_compress(
    cctx: *mut ZSTD_CCtx,
    cdict: *const ZSTD_CDict,
    dst: *mut u8,
    cap: usize,
    src: *const u8,
    len: usize,
) -> isize {
    // SAFETY: the caller passes live handles and valid buffers.
    unsafe {
        let referenced = ZSTD_CCtx_refCDict(cctx, cdict);
        if ZSTD_isError(referenced) != 0 {
            return result(referenced);
        }
        result(ZSTD_compress2(
            cctx,
            dst.cast::<c_void>(),
            cap,
            src.cast::<c_void>(),
            len,
        ))
    }
}

/// Decompresses the frames in `src` into `dst` with `ddict`, or without a dictionary if it is
/// null, returning their content size or a negated error code (`dstSize_tooSmall` when it exceeds
/// `cap`).
///
/// # Safety
///
/// The handles must come from this module; `dst` and `src` must be valid for `cap` and `len`
/// bytes and must not overlap.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zs_decompress(
    dctx: *mut ZSTD_DCtx,
    ddict: *const ZSTD_DDict,
    dst: *mut u8,
    cap: usize,
    src: *const u8,
    len: usize,
) -> isize {
    // SAFETY: the caller passes live handles and valid buffers.
    unsafe {
        result(ZSTD_decompress_usingDDict(
            dctx,
            dst.cast::<c_void>(),
            cap,
            src.cast::<c_void>(),
            len,
            ddict,
        ))
    }
}

/// Compresses `src` through a streaming context and flushes it, or ends the frame when `end` is
/// nonzero, writing the chunk to `dst`. Returns the chunk size or a negated error code,
/// `dstSize_tooSmall` if `cap` was too small; the context cannot be used after a failure.
///
/// # Safety
///
/// `cctx` must come from `zs_cctx_new`; `dst` and `src` must be valid for `cap` and `len` bytes
/// and must not overlap.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zs_stream_compress(
    cctx: *mut ZSTD_CCtx,
    dst: *mut u8,
    cap: usize,
    src: *const u8,
    len: usize,
    end: u32,
) -> isize {
    let directive = if end == 0 {
        ZSTD_EndDirective::ZSTD_e_flush
    } else {
        ZSTD_EndDirective::ZSTD_e_end
    };
    let mut input = ZSTD_inBuffer {
        src: src.cast::<c_void>(),
        size: len,
        pos: 0,
    };
    let mut output = ZSTD_outBuffer {
        dst: dst.cast::<c_void>(),
        size: cap,
        pos: 0,
    };
    loop {
        // SAFETY: the caller passes a live context and valid buffers.
        let left =
            unsafe { ZSTD_compressStream2(cctx, &raw mut output, &raw mut input, directive) };
        // SAFETY: a pure function of its argument.
        if unsafe { ZSTD_isError(left) } != 0 {
            return result(left);
        }
        if left == 0 {
            return size(output.pos);
        }
        if output.pos == output.size {
            return error(ZSTD_ErrorCode::ZSTD_error_dstSize_tooSmall);
        }
    }
}

/// Decompresses `src` through a streaming context into `dst`. Returns how many bytes it wrote, or
/// a negated error code: `dstSize_tooSmall` if `dst` filled up before `src` was read, as libzstd
/// holds back output that does not fit. The context cannot be used after a failure.
///
/// # Safety
///
/// `dctx` must come from `zs_dctx_new`; `dst` and `src` must be valid for `cap` and `len` bytes
/// and must not overlap.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zs_stream_decompress(
    dctx: *mut ZSTD_DCtx,
    dst: *mut u8,
    cap: usize,
    src: *const u8,
    len: usize,
) -> isize {
    let mut input = ZSTD_inBuffer {
        src: src.cast::<c_void>(),
        size: len,
        pos: 0,
    };
    let mut output = ZSTD_outBuffer {
        dst: dst.cast::<c_void>(),
        size: cap,
        pos: 0,
    };
    while input.pos < input.size {
        let (read, written) = (input.pos, output.pos);
        // SAFETY: the caller passes a live context and valid buffers.
        let hint = unsafe { ZSTD_decompressStream(dctx, &raw mut output, &raw mut input) };
        // SAFETY: a pure function of its argument.
        if unsafe { ZSTD_isError(hint) } != 0 {
            return result(hint);
        }
        if input.pos == read && output.pos == written {
            return error(if output.pos == output.size {
                ZSTD_ErrorCode::ZSTD_error_dstSize_tooSmall
            } else {
                ZSTD_ErrorCode::ZSTD_error_noForwardProgress_inputEmpty
            });
        }
    }
    size(output.pos)
}

/// libzstd's estimate of the memory of a streaming compression context at `level` with a window
/// of `2^window_log` bytes (0 for the level's own).
#[unsafe(no_mangle)]
pub extern "C" fn zs_cstream_cost(level: c_int, window_log: u32) -> usize {
    // SAFETY: pure functions of their arguments.
    unsafe {
        let mut params = ZSTD_getCParams(level, 0, 0);
        if window_log != 0 {
            params.windowLog = window_log;
        }
        ZSTD_estimateCStreamSize_usingCParams(params)
    }
}

/// libzstd's estimate of the memory of a streaming decompression context for windows of at most
/// `2^window_log_max` bytes (0 for libzstd's default, 2^27).
#[unsafe(no_mangle)]
pub extern "C" fn zs_dstream_cost(window_log_max: u32) -> usize {
    let window_log = if window_log_max == 0 {
        WINDOW_LOG_LIMIT_DEFAULT
    } else {
        window_log_max
    };
    // SAFETY: a pure function of its argument.
    unsafe { ZSTD_estimateDStreamSize(1 << window_log) }
}

/// A libzstd parameter's value for a JavaScript flag.
fn flag(value: u32) -> c_int {
    c_int::from(value != 0)
}

/// Maps a libzstd size result to the size, or to the negated error code, which a `size_t` error
/// result already is as a signed number.
fn result(code: usize) -> isize {
    // SAFETY: a pure function of its argument.
    if unsafe { ZSTD_isError(code) } != 0 {
        return code.cast_signed();
    }
    size(code)
}

/// Maps a libzstd status result to 0 or the negated error code.
fn status(code: usize) -> isize {
    result(code).min(0)
}

/// A size as a result, or `GENERIC` for one too large to tell from an error.
fn size(value: usize) -> isize {
    isize::try_from(value).unwrap_or(error(ZSTD_ErrorCode::ZSTD_error_GENERIC))
}

/// The result of a failure with `code`.
fn error(code: ZSTD_ErrorCode) -> isize {
    -(code as isize)
}
