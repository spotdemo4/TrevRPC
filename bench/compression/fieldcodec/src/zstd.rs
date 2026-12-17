//! zstd as trevrpc-rust uses it (`src/compression/stream.rs` and `src/compression.rs`).

use zstd_safe::zstd_sys::ZSTD_EndDirective;
use zstd_safe::{CCtx, CParameter, DCtx, DParameter, FrameFormat, InBuffer, OutBuffer};

use crate::varint;

/// Stream compression's window, fixed by the protocol at 64 KiB.
const WINDOW_LOG: u32 = 16;
/// Bytes of messages after which the encoder ends a frame.
const FRAME_LIMIT: usize = 60 << 10;
/// COMPRESSION_MESSAGE compresses messages of this many bytes or more.
const MESSAGE_THRESHOLD: usize = 256;

fn cctx(level: i32, stream: bool) -> CCtx<'static> {
    let mut c = CCtx::create();
    let mut parameters = vec![
        CParameter::CompressionLevel(level),
        CParameter::ChecksumFlag(false),
        CParameter::DictIdFlag(true),
        CParameter::Format(FrameFormat::Magicless),
    ];
    if stream {
        parameters.push(CParameter::WindowLog(WINDOW_LOG));
        parameters.push(CParameter::ContentSizeFlag(false));
    } else {
        parameters.push(CParameter::ContentSizeFlag(true));
    }
    for p in parameters {
        c.set_parameter(p).expect("zstd parameter");
    }
    c
}

fn dctx() -> DCtx<'static> {
    let mut d = DCtx::create();
    d.set_parameter(DParameter::Format(FrameFormat::Magicless))
        .expect("zstd parameter");
    d.set_parameter(DParameter::WindowLogMax(WINDOW_LOG))
        .expect("zstd parameter");
    d
}

/// One direction's stream compression context: a `ZSTD_STREAM_MESSAGE` payload per message, the
/// message's length and then its chunk of the direction's frame.
pub struct StreamEncoder {
    context: CCtx<'static>,
    in_frame: usize,
}

impl StreamEncoder {
    pub fn new(level: i32) -> Self {
        Self {
            context: cctx(level, true),
            in_frame: 0,
        }
    }

    pub fn encode(&mut self, message: &[u8], out: &mut Vec<u8>) {
        varint::write(out, message.len() as u64);
        let in_frame = self.in_frame + message.len();
        let end = if in_frame >= FRAME_LIMIT {
            self.in_frame = 0;
            ZSTD_EndDirective::ZSTD_e_end
        } else {
            self.in_frame = in_frame;
            ZSTD_EndDirective::ZSTD_e_flush
        };
        out.reserve(zstd_safe::compress_bound(message.len()));
        let mut input = InBuffer::around(message);
        loop {
            if out.len() == out.capacity() {
                out.reserve(out.len().max(64));
            }
            let start = out.len();
            let mut output = OutBuffer::around_pos(out, start);
            let remaining = self
                .context
                .compress_stream2(&mut output, &mut input, end)
                .expect("zstd compress");
            if remaining == 0 && input.pos() == message.len() {
                return;
            }
        }
    }

    pub fn memory(&self) -> usize {
        self.context.sizeof()
    }
}

pub struct StreamDecoder {
    context: DCtx<'static>,
}

impl StreamDecoder {
    pub fn new() -> Self {
        Self { context: dctx() }
    }

    pub fn decode(&mut self, payload: &[u8], out: &mut Vec<u8>) -> Option<()> {
        let mut rest = payload;
        let n = usize::try_from(varint::read(&mut rest)?).ok()?;
        let start = out.len();
        out.reserve(n);
        let mut input = InBuffer::around(rest);
        // The chunk holds exactly this message, flushed, so it decodes to exactly n bytes.
        while out.len() - start < n || input.pos() < rest.len() {
            let before = (out.len(), input.pos());
            if out.len() == out.capacity() {
                out.reserve(64);
            }
            let pos = out.len();
            let mut output = OutBuffer::around_pos(out, pos);
            self.context
                .decompress_stream(&mut output, &mut input)
                .ok()?;
            if (out.len(), input.pos()) == before {
                return None;
            }
        }
        (out.len() - start == n).then_some(())
    }

    pub fn memory(&self) -> usize {
        self.context.sizeof()
    }
}

/// `COMPRESSION_MESSAGE`: each message of 256 bytes or more compressed on its own, without a
/// dictionary, when that makes it smaller. The payload's first byte says which (a stand-in for the
/// frame type, not counted in its size).
pub struct MessageEncoder {
    context: CCtx<'static>,
    scratch: Vec<u8>,
}

impl MessageEncoder {
    pub fn new(level: i32) -> Self {
        Self {
            context: cctx(level, false),
            scratch: Vec::new(),
        }
    }

    pub fn encode(&mut self, message: &[u8], out: &mut Vec<u8>) {
        if message.len() >= MESSAGE_THRESHOLD {
            self.scratch.clear();
            self.scratch
                .reserve(zstd_safe::compress_bound(message.len()));
            let n = self
                .context
                .compress2(&mut self.scratch, message)
                .expect("zstd compress");
            if n < message.len() {
                out.push(1);
                out.extend_from_slice(&self.scratch);
                return;
            }
        }
        out.push(0);
        out.extend_from_slice(message);
    }

    pub fn memory(&self) -> usize {
        self.context.sizeof()
    }
}

pub struct MessageDecoder {
    context: DCtx<'static>,
    scratch: Vec<u8>,
}

impl MessageDecoder {
    pub fn new() -> Self {
        let mut d = DCtx::create();
        d.set_parameter(DParameter::Format(FrameFormat::Magicless))
            .expect("zstd parameter");
        Self {
            context: d,
            scratch: Vec::with_capacity(1 << 20),
        }
    }

    pub fn decode(&mut self, payload: &[u8], out: &mut Vec<u8>) -> Option<()> {
        let (&flag, rest) = payload.split_first()?;
        if flag == 0 {
            out.extend_from_slice(rest);
            return Some(());
        }
        self.scratch.clear();
        self.context.decompress(&mut self.scratch, rest).ok()?;
        out.extend_from_slice(&self.scratch);
        Some(())
    }

    pub fn memory(&self) -> usize {
        self.context.sizeof()
    }
}
