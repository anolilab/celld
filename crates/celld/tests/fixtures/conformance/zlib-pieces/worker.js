// Valid compressed streams that arrive in pieces: 200 random streams of 0 to 300
// KB per format (a third of them small), each cut into random pieces, and the
// small ones into single bytes. Every one decodes to the bytes it was made
// from. And every cut of a small stream is an error. The answer counts what
// went wrong, so it is the same on any runtime that is right.
const mulberry = (seed) => () => {
  seed = (seed + 0x6d2b79f5) | 0;
  let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
const checksum = (bytes) => {
  let hash = 2166136261;
  for (let i = 0; i < bytes.length; i++) hash = Math.imul(hash ^ bytes[i], 16777619) >>> 0;
  return `${bytes.length}:${hash}`;
};
// Bytes that compress, in runs and in noise, in different measures: a piece of
// input can expand to far more output than a decoder reserves room for.
const sample = (random, size) => {
  const bytes = new Uint8Array(size);
  const noise = random() ** 3;
  const longest = random() < 0.5 ? 64 : 8192;
  for (let i = 0; i < size; ) {
    const run = 1 + Math.floor(random() * longest);
    const value = Math.floor(random() * 256);
    for (let j = 0; j < run && i < size; j++, i++) bytes[i] = random() < noise ? Math.floor(random() * 256) : value;
  }
  return bytes;
};
const collect = async (readable) => {
  const parts = [];
  let length = 0;
  const reader = readable.getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    parts.push(value);
    length += value.byteLength;
  }
  const out = new Uint8Array(length);
  let at = 0;
  for (const part of parts) {
    out.set(part, at);
    at += part.byteLength;
  }
  return out;
};
const compress = async (format, bytes) =>
  collect(new Response(bytes).body.pipeThrough(new CompressionStream(format)));
const decodeInPieces = async (format, bytes, pieces) => {
  let at = 0;
  const source = new ReadableStream({
    pull(controller) {
      if (at >= bytes.length) return controller.close();
      const size = pieces(bytes.length - at);
      controller.enqueue(bytes.slice(at, at + size));
      at += size;
    },
  });
  return collect(source.pipeThrough(new DecompressionStream(format)));
};

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const format = url.searchParams.get("format");
    const random = mulberry(7);
    const result = { streams: 0, wrongInPieces: 0, wrongByteByByte: 0, byteByByte: 0, cuts: 0, cutsNotAnError: 0, failures: [] };
    for (let n = 0; n < 200; n++) {
      // A third of the streams are very compressible: a few hundred bytes of
      // input decode to hundreds of kilobytes, far more than a decoder reserves
      // room for at once.
      const squeezed = n % 3 === 1;
      const size = squeezed
        ? (n % 4 === 3 ? 32768 * (1 + (n % 9)) + n : 20000 + Math.floor(random() * 400000))
        : n % 3 === 0 ? Math.floor(random() * 2048) : Math.floor(random() * 300 * 1024);
      const original = squeezed ? new Uint8Array(size).map((_, at) => (n % 2 ? at / 5000 : 0)) : sample(random, size);
      const packed = await compress(format, original);
      result.streams++;
      try {
        const out = await decodeInPieces(format, packed, squeezed
          ? (left) => 1 + Math.floor(random() * Math.min(left, 400))
          : (left) => 1 + Math.floor(2 ** (random() * 16) % left));
        if (checksum(out) !== checksum(original)) result.wrongInPieces++;
      } catch (error) {
        result.wrongInPieces++;
        if (result.failures.length < 3) result.failures.push(`${n}: ${error.message}`);
      }
      if (size <= 2048) {
        result.byteByByte++;
        try {
          const out = await decodeInPieces(format, packed, () => 1);
          if (checksum(out) !== checksum(original)) result.wrongByteByByte++;
        } catch (error) {
          result.wrongByteByByte++;
          if (result.failures.length < 3) result.failures.push(`${n} byte by byte: ${error.message}`);
        }
      }
    }
    // Every cut of a small stream is an error.
    const small = await compress(format, Uint8Array.from({ length: 600 }, () => Math.floor(random() * 256)));
    for (let length = 0; length < small.length; length++) {
      result.cuts++;
      try {
        await decodeInPieces(format, small.slice(0, length), () => 7);
        result.cutsNotAnError++;
      } catch {
        // The error is the point.
      }
    }
    // How many streams were small, and how long a stream is, depends on the
    // compressor; what must hold does not.
    const { streams, wrongInPieces, wrongByteByByte, cutsNotAnError, failures } = result;
    return Response.json({
      streams, wrongInPieces, wrongByteByByte, cutsNotAnError, failures,
      exercised: result.byteByByte > 20 && result.cuts > 100,
    });
  },
};
