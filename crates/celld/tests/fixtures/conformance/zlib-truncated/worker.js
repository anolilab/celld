// Compressed input that ends too soon, or goes on after it ended, read by a
// DecompressionStream and by the synchronous functions of node:zlib.
// Each answer is how the read ended and how many bytes it gave.
import zlib from "node:zlib";

const encoder = new TextEncoder();
const info = (error) => `${error.name}${error.code ? `[${error.code}]` : ""}: ${String(error.message).split("\n")[0].slice(0, 80)}`;
const text = encoder.encode("hello deflate, hello deflate, hello deflate, hello deflate! ".repeat(8));

const drain = async (stream) => {
  const reader = stream.getReader();
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return total;
    total += value.byteLength;
  }
};
const compress = async (format) =>
  new Uint8Array(await new Response(new Response(text).body.pipeThrough(new CompressionStream(format))).arrayBuffer());
const cuts = (bytes) => ({
  "all of it": bytes.length,
  "minus 1 byte": bytes.length - 1,
  "minus 4 bytes": bytes.length - 4,
  "half": bytes.length >> 1,
  "2 bytes": 2,
  "1 byte": 1,
  "nothing": 0,
});
const viaStream = async (format, bytes) => {
  try {
    return "ok " + (await drain(new Response(bytes).body.pipeThrough(new DecompressionStream(format))));
  } catch (error) {
    return "rejected " + info(error);
  }
};
const names = { gzip: "gunzipSync", deflate: "inflateSync", "deflate-raw": "inflateRawSync" };
const viaSync = (format, bytes) => {
  try {
    return "ok " + zlib[names[format]](Buffer.from(bytes)).length;
  } catch (error) {
    return "rejected " + info(error);
  }
};
export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const format = url.searchParams.get("format");
    const packed = await compress(format);
    const out = {};
    const read = async (label, bytes) => {
      out[label] = {
        stream: await viaStream(format, bytes),
        sync: viaSync(format, bytes),
      };
    };
    for (const [label, length] of Object.entries(cuts(packed))) await read(`cut at ${label}`, packed.slice(0, length));
    await read("three bytes after the end", new Uint8Array([...packed, 1, 2, 3]));
    return Response.json(out);
  },
};
