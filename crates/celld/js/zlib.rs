// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! zlib: the one-shot `__zlib` op and the streaming compression backend.
//!
//! `CompressionStream` and `DecompressionStream` need output chunk by chunk,
//! so a stream keeps a live flate2 writer whose `Vec` sink is drained after
//! every push. The one-shot op has no such state and runs to completion.
//!
//! A live writer is native memory V8 neither sees nor bounds: a gzip encoder
//! holds roughly 300 KiB, a decoder roughly 75 KiB. Three rules bound it. The
//! table is an isolate slot, so retiring an isolate frees every stream it still
//! holds. JS releases a stream on its last flush, on cancel or abort, on a
//! failed transform, and through a `FinalizationRegistry` when a stream is
//! abandoned mid-flight. And an isolate holds at most [`MAX_LIVE_ZLIB_STREAMS`]
//! at once, so a tenant that keeps streams reachable, or outruns the collector,
//! is refused instead of growing the process.
use super::*;

/// The most decompressed output one call may buffer: 128 MiB, workerd's default
/// for one call (`Z_MAX_CHUNK` in its `zlib-util.h`), and no more than the
/// isolate has left of its backing-store budget. Past it the call throws a
/// `RangeError` instead of growing the process, which neither V8 nor the budget
/// sees until the bytes are handed to JS.
const MAX_DECOMPRESSED_BYTES: usize = 128 << 20;

/// Input fed to a decoding stream at a time, so its output is checked between
/// slices. Deflate expands at most about 1000 to 1, so a slice cannot take the
/// output more than about 16 MiB past the ceiling.
const STREAM_INPUT_SLICE: usize = 16 * 1024;

/// Decompressed output went past the ceiling of the call.
#[derive(Debug)]
struct OutputLimit(usize);

impl std::fmt::Display for OutputLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "decompressed output exceeds {} bytes", self.0)
    }
}

impl std::error::Error for OutputLimit {}

/// Compressed input that ended before its stream did.
#[derive(Debug)]
struct Incomplete;

impl std::fmt::Display for Incomplete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("unexpected end of file")
    }
}

impl std::error::Error for Incomplete {}

/// Bytes that follow the end of the compressed stream.
#[derive(Debug)]
struct Trailing;

impl std::fmt::Display for Trailing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("incorrect header check")
    }
}

impl std::error::Error for Trailing {}

/// A deflate or zlib decoder that knows whether it reached the end of its
/// stream. The writer types of flate2 do not say so, and a zlib or raw stream
/// that was cut short would read as one that ended.
struct Inflater {
    decoder: flate2::Decompress,
    out: Vec<u8>,
    ended: bool,
}

impl Inflater {
    fn new(zlib_header: bool) -> Self {
        Self {
            decoder: flate2::Decompress::new(zlib_header),
            out: Vec::new(),
            ended: false,
        }
    }

    /// Feed `input` and keep the output to `limit` bytes. Returns how much of
    /// the input the stream took: less than all of it when the stream ended
    /// inside it, in which case what is left follows the end.
    fn push(&mut self, input: &[u8], limit: usize, failure: &'static str) -> Result<usize> {
        use flate2::{FlushDecompress, Status};
        let mut used = 0;
        while !self.ended {
            if self.out.capacity() - self.out.len() < 4096 {
                self.out.reserve(32 * 1024);
            }
            let (before_in, before_out) = (self.decoder.total_in(), self.decoder.total_out());
            let status = self
                .decoder
                .decompress_vec(&input[used..], &mut self.out, FlushDecompress::None)
                .map_err(|_| anyhow!(failure))?;
            used += (self.decoder.total_in() - before_in) as usize;
            if self.out.len() > limit {
                return Err(OutputLimit(limit).into());
            }
            if matches!(status, Status::StreamEnd) {
                self.ended = true;
            } else if self.decoder.total_in() == before_in && self.decoder.total_out() == before_out
            {
                // With its last input taken the decoder can still hold output,
                // or bits it has not decoded: it is done only when a call does
                // nothing.
                if used == input.len() {
                    break;
                }
                return Err(anyhow!(failure));
            }
        }
        Ok(used)
    }

    fn finish(self) -> Result<Vec<u8>> {
        if !self.ended {
            return Err(Incomplete.into());
        }
        Ok(self.out)
    }
}

/// What one decompression call may produce in this isolate.
fn decompressed_limit(scope: &mut v8::PinScope) -> usize {
    let remaining = scope
        .get_slot::<Arc<HeapLimitState>>()
        .map_or(usize::MAX, |state| {
            state.external.cap().saturating_sub(state.external.used())
        });
    MAX_DECOMPRESSED_BYTES.min(remaining)
}

/// Throw `error`: a `RangeError` for the ceiling, otherwise a `TypeError` when
/// `type_error` and a plain `Error` when not.
fn throw_zlib_error(
    scope: &mut v8::PinScope,
    error: &anyhow::Error,
    text: String,
    type_error: bool,
    code: Option<(&str, i32)>,
) {
    let message = v8::String::new(scope, &text).unwrap_or_else(|| v8::String::empty(scope));
    let exception = if error.downcast_ref::<OutputLimit>().is_some() {
        v8::Exception::range_error(scope, message)
    } else if type_error {
        v8::Exception::type_error(scope, message)
    } else {
        v8::Exception::error(scope, message)
    };
    if let (Some((code, errno)), Some(object)) = (code, exception.to_object(scope)) {
        let key = v8::String::new(scope, "code").unwrap();
        let value = v8::String::new(scope, code).unwrap();
        object.set(scope, key.into(), value.into());
        let key = v8::String::new(scope, "errno").unwrap();
        let value = v8::Number::new(scope, f64::from(errno));
        object.set(scope, key.into(), value.into());
    }
    scope.throw_exception(exception);
}

pub(super) fn op_zlib(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    use std::io::Write;
    let mode = args.get(0).to_rust_string_lossy(scope);
    let bytes = view_bytes(args.get(1)).unwrap_or_default();
    let partial = args.get(2).boolean_value(scope);
    let limit = decompressed_limit(scope);
    let result = (|| -> Result<Vec<u8>> {
        match mode.as_str() {
            "gzip" => {
                let mut encoder =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                encoder.write_all(&bytes)?;
                Ok(encoder.finish()?)
            }
            "gunzip" => gunzip(&bytes, limit, partial),
            "deflate" => {
                let mut encoder =
                    flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
                encoder.write_all(&bytes)?;
                Ok(encoder.finish()?)
            }
            "inflate" => inflate(&bytes, true, limit, partial),
            "deflateRaw" => {
                let mut encoder =
                    flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
                encoder.write_all(&bytes)?;
                Ok(encoder.finish()?)
            }
            "inflateRaw" => inflate(&bytes, false, limit, partial),
            _ => Err(anyhow!("unsupported zlib operation")),
        }
    })();
    match result {
        Ok(bytes) => webcrypto_return_bytes(scope, rv, &bytes),
        Err(error) => {
            // Node's own words and codes for input that ends too soon, and for
            // bytes where a header should be.
            let code = if error.downcast_ref::<Incomplete>().is_some() {
                Some(("Z_BUF_ERROR", -5))
            } else if error.downcast_ref::<Trailing>().is_some()
                || error.downcast_ref::<BadHeader>().is_some()
            {
                Some(("Z_DATA_ERROR", -3))
            } else {
                None
            };
            let text = if code.is_some() {
                error.to_string()
            } else {
                format!("zlib: {error}")
            };
            throw_zlib_error(scope, &error, text, false, code);
        }
    }
}

/// Every member of a gzip input, as in Node: what follows a member is read as
/// another, unless it is zero padding, which ends the input. `partial` takes an
/// input that ended early for what it holds (`finishFlush: Z_SYNC_FLUSH`).
fn gunzip(bytes: &[u8], limit: usize, partial: bool) -> Result<Vec<u8>> {
    let mut rest = bytes;
    let mut out = Vec::new();
    loop {
        let mut gzip = GzipInflater::new();
        gzip.inflater.out = out;
        let used = gzip.push(rest, limit, "invalid stored block lengths")?;
        rest = &rest[used..];
        if partial && !gzip.complete() {
            return Ok(gzip.inflater.out);
        }
        out = gzip.finish()?;
        if rest.first().is_none_or(|byte| *byte == 0) {
            return Ok(out);
        }
    }
}

/// A zlib or raw deflate stream, whole. Bytes after its end are not read, as
/// in Node; one that ended before its stream did is an error unless `partial`.
fn inflate(bytes: &[u8], zlib_header: bool, limit: usize, partial: bool) -> Result<Vec<u8>> {
    let mut inflater = Inflater::new(zlib_header);
    inflater.push(bytes, limit, "invalid stored block lengths")?;
    if partial {
        return Ok(inflater.out);
    }
    inflater.finish()
}

/// Bytes where a gzip header should be that are not one.
#[derive(Debug)]
struct BadHeader;

impl std::fmt::Display for BadHeader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("incorrect header check")
    }
}

impl std::error::Error for BadHeader {}

/// A gzip decoder, in the steps of the format: a header, deflate data, and a
/// trailer of a checksum and a length. It knows where in them its input ended,
/// which the writer type of flate2 does not say for a cut-off trailer.
struct GzipInflater {
    header: Vec<u8>,
    header_done: bool,
    inflater: Inflater,
    crc: flate2::Crc,
    trailer: Vec<u8>,
}

impl GzipInflater {
    fn new() -> Self {
        Self {
            header: Vec::new(),
            header_done: false,
            inflater: Inflater::new(false),
            crc: flate2::Crc::new(),
            trailer: Vec::new(),
        }
    }

    /// The length of the header the bytes so far begin, when they hold it all.
    fn header_len(bytes: &[u8]) -> Result<Option<usize>> {
        if bytes.len() >= 2 && (bytes[0] != 0x1f || bytes[1] != 0x8b) {
            return Err(BadHeader.into());
        }
        if bytes.len() >= 3 && bytes[2] != 8 {
            return Err(BadHeader.into());
        }
        if bytes.len() < 10 {
            return Ok(None);
        }
        let flags = bytes[3];
        let mut at = 10;
        if flags & 0x04 != 0 {
            if bytes.len() < at + 2 {
                return Ok(None);
            }
            at += 2 + usize::from(u16::from_le_bytes([bytes[at], bytes[at + 1]]));
        }
        for flag in [0x08, 0x10] {
            if flags & flag != 0 {
                match bytes
                    .get(at..)
                    .and_then(|rest| rest.iter().position(|b| *b == 0))
                {
                    Some(zero) => at += zero + 1,
                    None => return Ok(None),
                }
            }
        }
        if flags & 0x02 != 0 {
            at += 2;
        }
        Ok((bytes.len() >= at).then_some(at))
    }

    /// Feed `input`, in whatever pieces it comes. Returns how much of it the
    /// member took: less than all of it when the member ended inside it.
    fn push(&mut self, mut input: &[u8], limit: usize, failure: &'static str) -> Result<usize> {
        let given = input.len();
        if !self.header_done {
            let already = self.header.len();
            self.header.extend_from_slice(input);
            let Some(length) = Self::header_len(&self.header)? else {
                return Ok(given);
            };
            self.header_done = true;
            input = &input[length - already..];
            self.header = Vec::new();
        }
        if !self.inflater.ended {
            let before = self.inflater.out.len();
            let used = self.inflater.push(input, limit, failure)?;
            self.crc.update(&self.inflater.out[before..]);
            input = &input[used..];
        }
        if !self.inflater.ended || input.is_empty() || self.complete() {
            return Ok(given - input.len());
        }
        let taken = input.len().min(8 - self.trailer.len());
        self.trailer.extend_from_slice(&input[..taken]);
        input = &input[taken..];
        if self.complete() {
            let crc = u32::from_le_bytes(self.trailer[..4].try_into().unwrap());
            let length = u32::from_le_bytes(self.trailer[4..].try_into().unwrap());
            if crc != self.crc.sum() || length != self.crc.amount() {
                return Err(anyhow!(failure));
            }
        }
        Ok(given - input.len())
    }

    /// Whether the member has been read to the end of its trailer.
    fn complete(&self) -> bool {
        self.trailer.len() == 8
    }

    fn finish(self) -> Result<Vec<u8>> {
        if !self.complete() {
            return Err(Incomplete.into());
        }
        Ok(self.inflater.out)
    }
}

/// One live `CompressionStream`/`DecompressionStream`: a stateful flate2
/// writer whose `Vec` sink is drained after every push, so output streams
/// chunk by chunk instead of arriving once at close.
enum ZlibStream {
    GzipEncode(flate2::write::GzEncoder<Vec<u8>>),
    /// A gzip decoder.
    GzipDecode(GzipInflater),
    ZlibEncode(flate2::write::ZlibEncoder<Vec<u8>>),
    RawEncode(flate2::write::DeflateEncoder<Vec<u8>>),
    /// A zlib or raw deflate decoder.
    Inflate(Inflater),
}

/// The writer types share `write`/`flush`/`get_mut`/`finish` but no trait, so
/// dispatch once here. The deflate and zlib decoder is not one of them.
macro_rules! zlib_each {
    ($stream:expr, $w:ident => $body:expr, $inflate:ident => $inflating:expr, $gzip:ident => $gunzipping:expr) => {
        match $stream {
            ZlibStream::GzipEncode($w) => $body,
            ZlibStream::ZlibEncode($w) => $body,
            ZlibStream::RawEncode($w) => $body,
            ZlibStream::Inflate($inflate) => $inflating,
            ZlibStream::GzipDecode($gzip) => $gunzipping,
        }
    };
}

impl ZlibStream {
    fn new(format: &str, decompress: bool) -> Option<ZlibStream> {
        use flate2::write as z;
        let level = flate2::Compression::default();
        let sink = Vec::new;
        Some(match (format, decompress) {
            ("gzip", false) => Self::GzipEncode(z::GzEncoder::new(sink(), level)),
            ("gzip", true) => Self::GzipDecode(GzipInflater::new()),
            ("deflate", false) => Self::ZlibEncode(z::ZlibEncoder::new(sink(), level)),
            ("deflate", true) => Self::Inflate(Inflater::new(true)),
            ("deflate-raw", false) => Self::RawEncode(z::DeflateEncoder::new(sink(), level)),
            ("deflate-raw", true) => Self::Inflate(Inflater::new(false)),
            _ => return None,
        })
    }

    fn decompress(&self) -> bool {
        matches!(self, Self::GzipDecode(_) | Self::Inflate(_))
    }

    /// Workerd's canonical message, matched by its conformance suite.
    fn failure(&self) -> &'static str {
        if self.decompress() {
            "Decompression failed."
        } else {
            "Compression failed."
        }
    }

    /// Write one chunk and return whatever output it produced, which a
    /// decoder keeps to `limit` bytes. Decoded
    /// output flows per chunk; encoders hold theirs until a full buffer
    /// accumulates (matching Workerd, whose suite reads a small message
    /// back as one chunk), with the rest arriving from `finish`. A
    /// decoder that stops consuming input has hit the end of the
    /// compressed stream, so leftover bytes are trailing garbage —
    /// Workerd's strict_compression_checks.
    fn push(&mut self, mut input: &[u8], limit: usize) -> Result<Vec<u8>> {
        use std::io::Write;
        const ENCODER_CHUNK: usize = 32 * 1024;
        let failure = self.failure();
        let decompress = self.decompress();
        let held = if decompress { 0 } else { ENCODER_CHUNK };
        zlib_each!(self, w => {
            while !input.is_empty() {
                let slice = if decompress {
                    &input[..input.len().min(STREAM_INPUT_SLICE)]
                } else {
                    input
                };
                let n = w.write(slice).map_err(|_| anyhow!(failure))?;
                // A decoder that took nothing has reached the end of its
                // stream: what is left is trailing.
                if n == 0 {
                    return Err(if decompress { Trailing.into() } else { anyhow!(failure) });
                }
                input = &input[n..];
                if decompress && w.get_ref().len() > limit {
                    return Err(OutputLimit(limit).into());
                }
            }
            if w.get_ref().len() < held { return Ok(Vec::new()); }
            Ok(std::mem::take(w.get_mut()))
        }, inflater => {
            let mut offset = 0;
            while offset < input.len() {
                let end = input.len().min(offset + STREAM_INPUT_SLICE);
                let used = inflater.push(&input[offset..end], limit, failure)?;
                // The stream ended inside the slice, or before it: what is
                // left follows the end.
                if used < end - offset {
                    return Err(Trailing.into());
                }
                offset = end;
            }
            Ok(std::mem::take(&mut inflater.out))
        }, gzip => {
            let mut offset = 0;
            while offset < input.len() {
                let end = input.len().min(offset + STREAM_INPUT_SLICE);
                let used = gzip.push(&input[offset..end], limit, failure)?;
                if used < end - offset {
                    return Err(Trailing.into());
                }
                offset = end;
            }
            Ok(std::mem::take(&mut gzip.inflater.out))
        })
    }

    /// Terminate the stream and return the final output. A decoder whose
    /// input ended before its stream did, a truncated gzip trailer included,
    /// errors here.
    fn finish(self) -> Result<Vec<u8>> {
        let failure = self.failure();
        zlib_each!(self, w => w.finish().map_err(|_| anyhow!(failure)),
            inflater => inflater.finish(), gzip => gzip.finish())
    }
}

/// The most native compression streams one isolate may hold at once.
///
/// Sized against the default 128 MiB V8 heap: 128 gzip encoders hold about
/// 38 MiB, decoders about a quarter of that. Reaching it means streams were
/// left open faster than the collector frees them; the constructor then throws
/// a `RangeError`.
const MAX_LIVE_ZLIB_STREAMS: usize = 128;

/// Live compression streams for one isolate, keyed by an id JS holds across
/// awaits.
///
/// An isolate slot, as `TextDecoders` is: a `CompressionStream` is a JS object,
/// so it never leaves the isolate that made it, and every op that touches it
/// runs under that isolate's `v8::Locker`, whichever tokio worker drives the
/// turn. A process-wide table was emptied only by JS, so a stream left open
/// stayed for the life of the process after its isolate was gone. Dropping the
/// isolate now drops the table.
///
/// Ids count up per isolate and are never reused, so a finalizer's late release
/// of a stream that already ended is a no-op.
#[derive(Default)]
struct ZlibStreams {
    live: HashMap<u64, ZlibStream>,
    next: u64,
    /// Dropped with the table, so a test can see the isolate's teardown
    /// release it. Never read: its drop is the observation.
    #[cfg(test)]
    #[allow(dead_code)]
    teardown_probe: Option<Arc<()>>,
}

/// The calling isolate's stream table, created on first use.
fn zlib_streams<'a>(scope: &'a mut v8::PinScope) -> &'a mut ZlibStreams {
    if scope.get_slot::<ZlibStreams>().is_none() {
        scope.set_slot(ZlibStreams::default());
    }
    scope.get_slot_mut::<ZlibStreams>().expect("just set")
}

fn zlib_stream_return(
    scope: &mut v8::PinScope,
    rv: v8::ReturnValue<v8::Value>,
    result: Result<Vec<u8>>,
) {
    match result {
        Ok(bytes) => webcrypto_return_bytes(scope, rv, &bytes),
        Err(error) => {
            let text = if error.downcast_ref::<OutputLimit>().is_some() {
                format!("zlib: {error}")
            } else if error.downcast_ref::<Incomplete>().is_some() {
                "Called close() on a decompression stream with incomplete data".to_string()
            } else if error.downcast_ref::<Trailing>().is_some() {
                "Trailing bytes after end of compressed data".to_string()
            } else if error.downcast_ref::<BadHeader>().is_some() {
                "Decompression failed.".to_string()
            } else {
                error.to_string()
            };
            throw_zlib_error(scope, &error, text, true, None);
        }
    }
}

/// `__zlib_stream_new(format, decompress)` -> id. JS validates the format
/// and throws the spec TypeError, so an unknown one here is a bug. An isolate
/// already holding [`MAX_LIVE_ZLIB_STREAMS`] gets a `RangeError` and no native
/// state.
pub(super) fn op_zlib_stream_new(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let format = args.get(0).to_rust_string_lossy(scope);
    let decompress = args.get(1).boolean_value(scope);
    let streams = zlib_streams(scope);
    if streams.live.len() >= MAX_LIVE_ZLIB_STREAMS {
        let message = v8::String::new(
            scope,
            &format!(
                "Too many open compression streams in this isolate (limit \
                 {MAX_LIVE_ZLIB_STREAMS}); close, cancel or abort the ones \
                 no longer in use."
            ),
        )
        .unwrap();
        let exception = v8::Exception::range_error(scope, message);
        scope.throw_exception(exception);
        return;
    }
    let Some(stream) = ZlibStream::new(&format, decompress) else {
        let message = super::v8_strings::message_string(
            scope,
            &format!(
                "Unsupported compression format: '{}'",
                format.chars().take(64).collect::<String>()
            ),
        );
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
        return;
    };
    streams.next += 1;
    let id = streams.next;
    streams.live.insert(id, stream);
    rv.set(v8::Number::new(scope, id as f64).into());
}

/// `__zlib_stream_push(id, view)` -> Uint8Array (possibly empty). An
/// error poisons the stream: its native state is dropped and the
/// TypeError errors both sides of the transform.
pub(super) fn op_zlib_stream_push(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let bytes = view_bytes(args.get(1)).unwrap_or_default();
    let limit = decompressed_limit(scope);
    let streams = &mut zlib_streams(scope).live;
    let result = match streams.get_mut(&id) {
        Some(stream) => {
            let out = stream.push(&bytes, limit);
            if out.is_err() {
                streams.remove(&id);
            }
            out
        }
        None => Err(anyhow!("zlib stream already closed")),
    };
    zlib_stream_return(scope, rv, result);
}

/// `__zlib_stream_end(id)` -> the final Uint8Array. Consumes the stream.
pub(super) fn op_zlib_stream_end(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let result = zlib_streams(scope)
        .live
        .remove(&id)
        .ok_or_else(|| anyhow!("zlib stream already closed"));
    zlib_stream_return(scope, rv, result.and_then(ZlibStream::finish));
}

/// `__zlib_stream_drop(id)` — cancelled/aborted transform cleanup, and the
/// `FinalizationRegistry` release of an abandoned stream. An id that already
/// ended is a no-op.
pub(super) fn op_zlib_stream_drop(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    zlib_streams(scope).live.remove(&id);
}

/// Native stream lifetimes: every way a stream ends releases its entry, the cap
/// refuses the stream past it, collection releases an abandoned stream, and
/// retiring the isolate releases whatever it still held. Every stream here is a
/// small deflate-raw decoder or a short round trip.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::js::{Compat, RequestBody, Worker, WorkerConfig, WorkerConfigOptions};
    use std::time::Instant;

    const SCRIPT: &str = r#"
const held = [];
async function drain(readable) {
  const reader = readable.getReader();
  let length = 0;
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    length += value.byteLength;
  }
  return length;
}
async function through(stream, input) {
  const writer = stream.writable.getWriter();
  const output = drain(stream.readable);
  await writer.write(input);
  await writer.close();
  return output;
}
export default {
  async fetch(request) {
    const url = new URL(request.url);
    const n = Number(url.searchParams.get("n") ?? 0);
    switch (url.pathname) {
      case "/roundtrip": {
        const input = new TextEncoder().encode("zlib ".repeat(4096));
        for (const format of ["gzip", "deflate", "deflate-raw"]) {
          await through(new CompressionStream(format), input);
        }
        return Response.json({ ok: true });
      }
      case "/release": {
        // Held, so only the stream's own ending can release its entry.
        const cancelled = new CompressionStream("gzip");
        held.push(cancelled);
        await cancelled.readable.cancel("done");
        const aborted = new DecompressionStream("deflate");
        held.push(aborted);
        await aborted.writable.abort("done");
        const poisoned = new DecompressionStream("gzip");
        held.push(poisoned);
        const writer = poisoned.writable.getWriter();
        const read = drain(poisoned.readable).then(() => "resolved", (e) => e.name);
        const wrote = await writer.write(new Uint8Array(16).fill(7))
          .then(() => "resolved", (e) => e.name);
        return Response.json({ wrote, read: await read });
      }
      case "/invalid": {
        // A chunk that is not a BufferSource is refused when the write is
        // accepted: only that write fails, and the stream and its native
        // entry stay as they were until the stream ends.
        const invalid = new CompressionStream("gzip");
        held.push(invalid);
        const iwrote = await invalid.writable.getWriter().write(123)
          .then(() => "resolved", (e) => e.name);
        return Response.json({ iwrote });
      }
      case "/fill":
        for (let i = 0; i < n; i++) held.push(new DecompressionStream("deflate-raw"));
        return Response.json({ ok: true });
      case "/one":
        try {
          held.push(new DecompressionStream("deflate-raw"));
          return Response.json({ ok: true });
        } catch (e) {
          return Response.json({ ok: false, name: e.name });
        }
      case "/cancel-one":
        await held.pop().readable.cancel("done");
        return Response.json({ ok: true });
      case "/abandon":
        for (let i = 0; i < n; i++) new DecompressionStream("deflate-raw");
        return Response.json({ ok: true });
    }
    return new Response("not found", { status: 404 });
  },
};
"#;

    /// Runs `test` on a thread created after V8 initialised: the protection-key
    /// access an isolate needs is inherited at thread creation.
    fn on_engine_thread(test: impl FnOnce() + Send + 'static) {
        crate::runtime::init_v8();
        crate::asyncrt::install_test_host_runtime();
        std::thread::spawn(test).join().expect("engine thread");
    }

    fn load() -> Worker {
        let config = WorkerConfig::new(WorkerConfigOptions {
            src: SCRIPT.to_string(),
            script_name: "compression-lifecycle".to_string(),
            compat: Compat::default(),
            ..Default::default()
        });
        Worker::load_config(Arc::new(config)).expect("load worker")
    }

    /// One request whose handler settles on promises alone, so its first turn
    /// is the whole request. Answers the JSON body.
    fn fetch(worker: &mut Worker, path: &str) -> serde_json::Value {
        let (reply, mut receive) = tokio::sync::oneshot::channel();
        let job = crate::WorkerJob::Fetch {
            queued_at: Instant::now(),
            entrypoint: None,
            invocation_limits: None,
            url: format!("http://test{path}"),
            method: "GET".to_string(),
            body: RequestBody::Bytes(bytes::Bytes::new()),
            headers: Vec::new(),
            request_id: None,
            tail_report: None,
            reply,
        };
        let (entry, started) = worker.turn_begin(job, None);
        drop(started);
        let mut entry = entry.expect("request starts");
        entry.abandon();
        drop(entry);
        let response = receive
            .try_recv()
            .expect("answered in one turn")
            .expect("ok answer");
        assert_eq!(response.status, 200, "{path} answered {}", response.status);
        serde_json::from_slice(&response.body).expect("json body")
    }

    fn live(worker: &Worker) -> usize {
        let inner = worker.inner.as_ref().expect("live worker");
        let (locker, _cells) = inner.lock();
        locker
            .get_slot::<ZlibStreams>()
            .map_or(0, |streams| streams.live.len())
    }

    /// A full collection, then the foreground tasks it posted: V8 runs
    /// `FinalizationRegistry` callbacks from one.
    fn collect(worker: &mut Worker) {
        worker.settle_heap();
        let inner = worker.inner.as_ref().expect("live worker");
        let (locker, _cells) = inner.lock();
        let platform = v8::V8::get_current_platform();
        for _ in 0..1024 {
            if !v8::Platform::pump_message_loop(&platform, &locker, false) {
                return;
            }
        }
        panic!("foreground tasks kept coming after 1024 runs");
    }

    #[test]
    fn round_trip_releases_on_flush() {
        on_engine_thread(|| {
            let mut worker = load();
            assert_eq!(fetch(&mut worker, "/roundtrip")["ok"], true);
            assert_eq!(live(&worker), 0);
        });
    }

    #[test]
    fn cancel_abort_and_push_error_release_while_held() {
        on_engine_thread(|| {
            let mut worker = load();
            let report = fetch(&mut worker, "/release");
            assert_eq!(report["wrote"], "TypeError", "{report}");
            assert_eq!(report["read"], "TypeError", "{report}");
            assert_eq!(live(&worker), 0);
        });
    }

    #[test]
    fn an_invalid_chunk_leaves_the_stream_live_until_it_ends() {
        on_engine_thread(|| {
            let mut worker = load();
            let report = fetch(&mut worker, "/invalid");
            assert_eq!(report["iwrote"], "TypeError", "{report}");
            assert_eq!(live(&worker), 1);
            assert_eq!(fetch(&mut worker, "/cancel-one")["ok"], true);
            assert_eq!(live(&worker), 0);
        });
    }

    #[test]
    fn the_stream_past_the_cap_is_refused() {
        on_engine_thread(|| {
            let mut worker = load();
            fetch(&mut worker, &format!("/fill?n={MAX_LIVE_ZLIB_STREAMS}"));
            assert_eq!(live(&worker), MAX_LIVE_ZLIB_STREAMS);
            let refused = fetch(&mut worker, "/one");
            assert_eq!(refused["ok"], false, "{refused}");
            assert_eq!(refused["name"], "RangeError", "{refused}");
            assert_eq!(live(&worker), MAX_LIVE_ZLIB_STREAMS);
            fetch(&mut worker, "/cancel-one");
            assert_eq!(live(&worker), MAX_LIVE_ZLIB_STREAMS - 1);
            assert_eq!(fetch(&mut worker, "/one")["ok"], true);
        });
    }

    #[test]
    fn abandoned_streams_release_after_collection() {
        on_engine_thread(|| {
            let mut worker = load();
            fetch(&mut worker, &format!("/abandon?n={MAX_LIVE_ZLIB_STREAMS}"));
            assert_eq!(live(&worker), MAX_LIVE_ZLIB_STREAMS);
            collect(&mut worker);
            assert_eq!(live(&worker), 0);
            assert_eq!(fetch(&mut worker, "/one")["ok"], true);
        });
    }

    #[test]
    fn retiring_an_isolate_releases_its_streams() {
        on_engine_thread(|| {
            let mut full = load();
            let mut other = load();
            fetch(&mut full, &format!("/fill?n={MAX_LIVE_ZLIB_STREAMS}"));
            assert_eq!(
                fetch(&mut other, "/one")["ok"],
                true,
                "the cap is per isolate"
            );
            let probe = Arc::new(());
            let released = Arc::downgrade(&probe);
            {
                let inner = full.inner.as_ref().expect("live worker");
                let (mut locker, _cells) = inner.lock();
                let streams = locker
                    .get_slot_mut::<ZlibStreams>()
                    .expect("the isolate made streams");
                assert_eq!(streams.live.len(), MAX_LIVE_ZLIB_STREAMS);
                streams.teardown_probe = Some(probe);
            }
            drop(full);
            assert!(
                released.upgrade().is_none(),
                "the retired isolate's stream table outlived it"
            );
            assert_eq!(live(&other), 1);
        });
    }

    /// What a snippet returns when it runs in a loaded isolate.
    fn eval(body: &str) -> String {
        let mut worker = load();
        worker.eval_internal_for_test(body)
    }

    /// [`eval`] in an isolate whose backing-store budget is `cap` bytes.
    fn eval_with_budget(cap: usize, body: &str) -> String {
        let mut worker = load();
        worker.set_external_limit_for_test(cap);
        worker.eval_internal_for_test(body)
    }

    /// 70 MiB of zeros under a 100 MiB budget: its own buffer and the 30 MiB or
    /// so the budget leaves are all a decompression has to grow into.
    const BUDGET: usize = 100 << 20;
    const BOMB: &str = r#"
        const plain = new Uint8Array(70 << 20);
        const gzipped = __celld.__zlib("gzip", plain);
        const deflated = __celld.__zlib("deflate", plain);
        const raw = __celld.__zlib("deflateRaw", plain);
    "#;

    #[test]
    fn a_one_shot_decompression_past_what_the_budget_leaves_throws_a_range_error() {
        on_engine_thread(|| {
            for (mode, input) in [
                ("gunzip", "gzipped"),
                ("inflate", "deflated"),
                ("inflateRaw", "raw"),
            ] {
                let out = eval_with_budget(
                    BUDGET,
                    &format!(
                        r#"{BOMB}
                    try {{ __celld.__zlib("{mode}", {input}); return "decoded"; }}
                    catch (error) {{ return error.name + ": " + error.message; }}"#
                    ),
                );
                assert!(
                    out.starts_with("RangeError: zlib: decompressed output"),
                    "{mode}: {out}"
                );
            }
        });
    }

    #[test]
    fn a_stream_push_past_what_the_budget_leaves_throws_a_range_error_and_ends_the_stream() {
        on_engine_thread(|| {
            let out = eval_with_budget(
                BUDGET,
                &format!(
                    r#"{BOMB}
                const id = __celld.__zlib_stream_new("gzip", true);
                const attempt = () => {{
                  try {{ __celld.__zlib_stream_push(id, gzipped); return "pushed"; }}
                  catch (error) {{ return error.name + ": " + error.message; }}
                }};
                return attempt() + "\n" + attempt();"#
                ),
            );
            let mut lines = out.lines();
            assert!(
                lines
                    .next()
                    .is_some_and(|line| line.starts_with("RangeError: zlib: decompressed output")),
                "{out}"
            );
            assert_eq!(
                lines.next(),
                Some("TypeError: zlib stream already closed"),
                "{out}"
            );
        });
    }

    /// `gunzipSync` of tens of megabytes is ordinary use, and is under the
    /// 128 MiB that one call may produce.
    #[test]
    fn a_50_mib_output_decodes_in_one_call() {
        on_engine_thread(|| {
            let out = eval(
                r#"
                const plain = new Uint8Array(50 << 20).fill(3);
                const results = [];
                for (const [pack, unpack] of [
                  ["gzip", "gunzip"], ["deflate", "inflate"], ["deflateRaw", "inflateRaw"],
                ]) {
                  const back = __celld.__zlib(unpack, __celld.__zlib(pack, plain));
                  results.push(back.length === plain.length && back[back.length - 1] === 3);
                }
                return results.join();"#,
            );
            assert_eq!(out, "true,true,true");
        });
    }

    /// The ceiling itself, without an isolate to hold the bytes.
    #[test]
    fn the_ceiling_of_one_call_is_128_mib() {
        use std::io::Write;
        let zeros = vec![0u8; 1 << 20];
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        for _ in 0..129 {
            encoder.write_all(&zeros).unwrap();
        }
        let gzipped = encoder.finish().unwrap();
        let decode = |limit| gunzip(&gzipped[..], limit, false);
        assert_eq!(MAX_DECOMPRESSED_BYTES, 128 << 20);
        assert!(decode(MAX_DECOMPRESSED_BYTES)
            .is_err_and(|e| e.downcast_ref::<OutputLimit>().is_some()));
        assert_eq!(
            decode(MAX_DECOMPRESSED_BYTES + (1 << 20)).unwrap().len(),
            129 << 20
        );
    }

    #[test]
    fn output_under_the_ceiling_still_decodes() {
        on_engine_thread(|| {
            let out = eval(
                r#"
                const plain = new Uint8Array(8 << 20).fill(7);
                const results = [];
                for (const [pack, unpack] of [
                  ["gzip", "gunzip"], ["deflate", "inflate"], ["deflateRaw", "inflateRaw"],
                ]) {
                  const back = __celld.__zlib(unpack, __celld.__zlib(pack, plain));
                  results.push(back.length === plain.length && back[back.length - 1] === 7);
                }
                const id = __celld.__zlib_stream_new("gzip", true);
                const streamed = __celld.__zlib_stream_push(id, __celld.__zlib("gzip", plain));
                results.push(streamed.length > 0 && streamed.length <= plain.length);
                return results.join();"#,
            );
            assert_eq!(out, "true,true,true,true");
        });
    }
}
