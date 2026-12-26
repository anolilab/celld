// Streams the runtime builds itself (compression, identity, fixed length) and a
// plain TransformStream, in the states where a write, a cancel and an abort
// meet. Each route reports what the Worker saw as JSON. Nothing waits on wall
// time: every promise settles on a microtask drain or a read.
const encoder = new TextEncoder();
const decoder = new TextDecoder();
const info = (error) => ({ name: error?.name ?? String(error), message: error?.message ?? String(error) });
const settle = (promise) => promise.then(() => "ok", info);
const report = (value) => new Response(JSON.stringify(value), { headers: { "content-type": "application/json" } });
const attempt = (fn) => {
  try { return String(fn()); } catch (error) { return info(error); }
};

// What each sink-side stream is built from, by the `kind` of a request.
const make = async (kind) => {
  if (kind === "gzip") return { stream: new CompressionStream("gzip"), valid: encoder.encode("payload") };
  if (kind === "gunzip") {
    const packed = new Response(new Response(encoder.encode("payload payload")).body.pipeThrough(new CompressionStream("gzip")));
    return { stream: new DecompressionStream("gzip"), valid: new Uint8Array(await packed.arrayBuffer()) };
  }
  if (kind === "identity") return { stream: new IdentityTransformStream(), valid: new Uint8Array([9, 9, 9]) };
  return { stream: new FixedLengthStream(3), valid: new Uint8Array([9, 9, 9]) };
};

const build = async (kind) => {
  if (kind === "gzip") return { stream: new CompressionStream("gzip") };
  if (kind === "gunzip") return { stream: new DecompressionStream("gzip") };
  if (kind === "identity") return { stream: new IdentityTransformStream() };
  return { stream: new FixedLengthStream(Number(kind.slice("fixed".length)) || 4) };
};

const routes = {
  // A chunk that is not a BufferSource rejects only that write; both sides stay
  // usable and a valid write after it goes through. `readFirst` starts the
  // reading before the invalid write is issued, the other order after.
  async "/invalid-chunk"(url) {
    const kind = url.searchParams.get("kind");
    const out = {};
    for (const readFirst of [false, true]) {
      const { stream, valid } = await make(kind);
      const writer = stream.writable.getWriter();
      const reader = stream.readable.getReader();
      const parts = [];
      const drain = async () => {
        for (;;) {
          try {
            const { value, done } = await reader.read();
            if (done) return "done";
            parts.push(kind === "gunzip" ? decoder.decode(value) : value.byteLength);
          } catch (error) { return info(error); }
        }
      };
      let drained;
      let invalid;
      if (readFirst) {
        drained = drain();
        invalid = settle(writer.write(42));
      } else {
        invalid = settle(writer.write(42));
        drained = drain();
      }
      const result = { invalid: await invalid };
      result.valid = await settle(writer.write(valid));
      result.close = await settle(writer.close());
      result.closed = await settle(writer.closed);
      result.drain = await drained;
      result.output = kind === "gunzip" ? parts.join("") : parts.length > 0;
      out[readFirst ? "readFirst" : "invalidFirst"] = result;
    }
    return report(out);
  },

  // A source pipes chunks of the given types into the stream. A string is
  // taken as its UTF-8 bytes, and a chunk that is neither bytes nor a string
  // ends the pipe with an error, where a lone write() only refuses that chunk.
  async "/pipe-chunks"(url) {
    const kind = url.searchParams.get("kind");
    const types = url.searchParams.get("chunks").split(",");
    const make = { bytes: () => new Uint8Array([1, 2]), str: () => "text", num: () => 42, obj: () => ({ a: 1 }) };
    let at = 0;
    const log = [];
    const source = new ReadableStream({
      pull(controller) {
        if (at >= types.length) controller.close();
        else controller.enqueue(make[types[at++]]());
      },
      cancel: (reason) => log.push(`cancel:${info(reason).message}`),
    });
    const { readable, writable } = (await build(kind)).stream;
    const out = [];
    let read = "pending";
    // Nobody reads the readable when `reader=none`: the pipe still ends.
    if (url.searchParams.get("reader") !== "none") (async () => {
      const reader = readable.getReader();
      try {
        for (;;) {
          const { done, value } = await reader.read();
          if (done) { read = "done"; return; }
          out.push(kind === "gzip" || kind === "gunzip" ? "chunk" : value.byteLength);
        }
      } catch (error) { read = info(error); }
    })();
    const result = await source.pipeTo(writable).then(() => "ok", info);
    await new Promise((resolve) => setTimeout(resolve, 5));
    await new Promise((resolve) => setTimeout(resolve, 5));
    return report({ result, read, out: kind === "gzip" || kind === "gunzip" ? out.length > 0 : out, log });
  },

  // A write and a cancel of the readable in the same turn, on a plain
  // TransformStream that has not started its transform yet.
  async "/same-turn-cancel"() {
    const order = [];
    const ts = new TransformStream();
    const writer = ts.writable.getWriter();
    const write = writer.write("a").then(() => (order.push("write-ok"), "done"), (e) => (order.push("write-rejected"), info(e)));
    const ready = writer.ready.then(() => (order.push("ready-ok"), "ready-ok"), (e) => (order.push("ready-rejected"), info(e)));
    const closed = writer.closed.then(() => (order.push("closed-ok"), "closed"), (e) => (order.push("closed-rejected"), info(e)));
    await ts.readable.cancel("same-turn");
    const out = { write: await write, ready: await ready, closed: await closed, order };
    out.desiredSize = attempt(() => writer.desiredSize);
    out.writeAfter = await settle(writer.write("z"));
    writer.releaseLock();
    return report(out);
  },

  // Writes issued between abort() and the moment it settles, on an identity or
  // fixed-length stream: idle, and with a write already parked.
  async "/write-during-abort"(url) {
    const kind = url.searchParams.get("kind");
    const build = () => (kind === "identity" ? new IdentityTransformStream() : new FixedLengthStream(10));
    const track = (order, name, promise) => promise.then(
      () => (order.push(`${name}-ok`), "ok"),
      (error) => (order.push(`${name}-rejected`), info(error)));
    const idle = async () => {
      const writer = build().writable.getWriter();
      const order = [];
      const abort = track(order, "abort", writer.abort(new Error("abort-boom")));
      const valid = track(order, "valid", writer.write(new Uint8Array([1, 2, 3])));
      const invalid = track(order, "invalid", writer.write(42));
      const closed = track(order, "closed", writer.closed);
      const out = { abort: await abort, valid: await valid, invalid: await invalid, closed: await closed, order };
      out.ready = await settle(writer.ready);
      return out;
    };
    const parked = async () => {
      const writer = build().writable.getWriter();
      const order = [];
      const first = track(order, "first", writer.write(new Uint8Array([1])));
      const abort = track(order, "abort", writer.abort(new Error("abort-boom")));
      const late = track(order, "late", writer.write(new Uint8Array([2])));
      const closed = track(order, "closed", writer.closed);
      return { first: await first, abort: await abort, late: await late, closed: await closed, order };
    };
    return report({ idle: await idle(), parked: await parked() });
  },

  // On a plain TransformStream writer.closed rejects before the abort settles;
  // a write in the same turn rejects before either, and a write already running
  // in the transform still completes.
  async "/abort-order"() {
    const track = (order, name, promise) => promise.then(
      () => (order.push(`${name}-ok`), "ok"),
      (error) => (order.push(`${name}-rejected`), info(error)));
    const shape = async (settledStart) => {
      const writer = new TransformStream().writable.getWriter();
      if (settledStart) await writer.ready;
      const order = [];
      const abort = track(order, "abort", writer.abort(new Error("abort-boom")));
      const write = track(order, "write", writer.write("a"));
      const closed = track(order, "closed", writer.closed);
      return { abort: await abort, write: await write, closed: await closed, order };
    };
    const parked = async () => {
      let open;
      const gate = new Promise((resolve) => (open = resolve));
      let entered;
      const inside = new Promise((resolve) => (entered = resolve));
      const ts = new TransformStream({
        transform(chunk, controller) {
          entered();
          return gate.then(() => controller.enqueue(chunk));
        },
      });
      const writer = ts.writable.getWriter();
      const reader = ts.readable.getReader();
      const order = [];
      const read = reader.read().then(({ value, done }) => ({ value: String(value), done }), info);
      const first = track(order, "w1", writer.write("a"));
      await inside;
      const abort = track(order, "abort", writer.abort(new Error("abort-boom")));
      const second = track(order, "w2", writer.write("b"));
      const closed = track(order, "closed", writer.closed);
      open();
      return { first: await first, second: await second, abort: await abort, closed: await closed, read: await read, order };
    };
    return report({ noInflight: await shape(false), settledStart: await shape(true), parked: await parked() });
  },
};

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const route = routes[url.pathname];
    if (!route) return new Response("not found", { status: 404 });
    try {
      return await route(url);
    } catch (error) {
      return report({ uncaught: info(error) });
    }
  },
};
