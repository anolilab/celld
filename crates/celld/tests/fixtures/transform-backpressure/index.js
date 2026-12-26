// TransformStream backpressure: the writable side waits for the readable's
// consumer. Each check runs inside the isolate and reports "ok" or why not.
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const chunk = new Uint8Array(128 * 1024);

function equal(actual, expected, what) {
  if (actual !== expected)
    throw new Error(`${what}: got ${JSON.stringify(actual)}, want ${JSON.stringify(expected)}`);
}

// Settles to "pending" unless the promise settled within a short window.
async function state(promise) {
  let result = "pending";
  promise.then(
    () => (result = "resolved"),
    (error) => (result = `rejected:${error?.message ?? error}`),
  );
  await sleep(50);
  return result;
}

const checks = {
  // Nothing reads the readable, so the write and ready both wait.
  async write_waits_for_a_reader() {
    const { readable, writable } = new TransformStream();
    const writer = writable.getWriter();
    equal(await state(writer.write(chunk)), "pending", "write with no reader");
    equal(writer.desiredSize <= 0, true, "desiredSize");
    equal(await state(writer.ready), "pending", "ready with no reader");
    void readable;
  },
  // A read pulls: the parked write runs, resolves, and the reader gets it.
  async a_read_releases_the_write() {
    const { readable, writable } = new TransformStream();
    const writer = writable.getWriter();
    const write = writer.write("a");
    equal(await state(write), "pending", "write before read");
    const reader = readable.getReader();
    const first = await reader.read();
    equal(first.value, "a", "chunk");
    equal(await state(write), "resolved", "write after read");
  },
  // A producer that never sees a reader stays bounded.
  async a_stalled_producer_stays_bounded() {
    const { writable } = new TransformStream();
    const writer = writable.getWriter();
    let completed = 0;
    void (async () => {
      for (let i = 0; i < 512; i++) {
        await writer.write(chunk);
        completed++;
      }
    })().catch(() => {});
    await sleep(200);
    equal(completed <= 2, true, `completed writes ${completed}`);
  },
  // A readable high-water mark of 2 lets two chunks run ahead of the reader.
  async read_ahead_follows_the_readable_high_water_mark() {
    const { writable } = new TransformStream({}, undefined, { highWaterMark: 2 });
    const writer = writable.getWriter();
    const writes = [writer.write(1), writer.write(2), writer.write(3)];
    equal(await state(writes[0]), "resolved", "first write");
    equal(await state(writes[1]), "resolved", "second write");
    equal(await state(writes[2]), "pending", "third write");
  },
  async a_readable_cancel_releases_a_parked_write() {
    const { readable, writable } = new TransformStream();
    const writer = writable.getWriter();
    const write = writer.write("a");
    void readable.cancel(new Error("gone"));
    // Workerd resolves a write that was issued in the same turn as the cancel
    // of a plain transform: its start gate has not opened, so the write was
    // never dispatched. closed carries the reason.
    equal(await state(write), "resolved", "write issued in the turn of the cancel");
    equal(await state(writer.closed), "rejected:gone", "closed after cancel");
  },
  async an_abort_releases_a_parked_write() {
    const { writable } = new TransformStream();
    const writer = writable.getWriter();
    const write = writer.write("a");
    void writer.abort(new Error("stop")).catch(() => {});
    equal(await state(write), "rejected:stop", "parked write after abort");
  },
  async a_controller_error_releases_a_parked_write() {
    let controller;
    const { writable } = new TransformStream({ start: (c) => (controller = c) });
    const writer = writable.getWriter();
    const write = writer.write("a");
    equal(await state(write), "pending", "write before error");
    controller.error(new Error("broken"));
    equal(await state(write), "rejected:broken", "parked write after controller.error");
  },
  async a_terminate_releases_a_parked_write() {
    let controller;
    const { writable } = new TransformStream({ start: (c) => (controller = c) });
    const writer = writable.getWriter();
    const write = writer.write("a");
    controller.terminate();
    equal((await state(write)).startsWith("rejected:"), true, "parked write after terminate");
  },
  // error() and terminate() from start() run before the writable exists.
  async an_error_from_start_rejects_the_first_write() {
    const { writable } = new TransformStream({ start: (c) => c.error(new Error("early")) });
    const writer = writable.getWriter();
    equal(await state(writer.write("a")), "rejected:early", "write after start error");
  },
  async a_terminate_from_start_rejects_the_first_write() {
    const { writable } = new TransformStream({ start: (c) => c.terminate() });
    const writer = writable.getWriter();
    equal((await state(writer.write("a"))).startsWith("rejected:"), true, "write after start terminate");
  },
  // `controller.error(null)` is an error like any other.
  async a_null_error_from_start_rejects_the_first_write() {
    const { writable } = new TransformStream({ start: (c) => c.error(null) });
    const writer = writable.getWriter();
    equal(await state(writer.write("a")), "rejected:null", "write after a null start error");
  },
  // The writable keeps the first error from start(), as the readable does.
  async the_first_error_from_start_is_the_one_kept() {
    const { writable } = new TransformStream({
      start(c) {
        c.error(new Error("first"));
        c.error(new Error("second"));
      },
    });
    const writer = writable.getWriter();
    equal(await state(writer.write("a")), "rejected:first", "write");
    equal(await state(writer.closed), "rejected:first", "closed");
  },
  // A transformer cancel that fails ends the writable with that failure, and
  // a parked write is released with it; one that succeeds ends it with the
  // cancel reason.
  async a_failing_transformer_cancel_errors_the_writable_with_its_failure() {
    const { readable, writable } = new TransformStream({
      cancel() {
        throw new Error("cancel failed");
      },
    });
    const writer = writable.getWriter();
    const write = writer.write("a");
    const cancelled = state(readable.cancel(new Error("reason")));
    equal(await cancelled, "rejected:cancel failed", "readable.cancel");
    // The write fails with workerd's message for a readable that went away;
    // closed carries the failure.
    equal(await state(write), "rejected:The readable side of this TransformStream is no longer readable.", "parked write");
    equal(await state(writer.closed), "rejected:cancel failed", "closed");
  },
  async a_transformer_cancel_that_succeeds_errors_the_writable_with_the_reason() {
    const { readable, writable } = new TransformStream({ cancel() {} });
    const writer = writable.getWriter();
    const write = writer.write("a");
    equal(await state(readable.cancel(new Error("reason"))), "resolved", "readable.cancel");
    equal(await state(write), "rejected:The readable side of this TransformStream is no longer readable.", "parked write");
    equal(await state(writer.closed), "rejected:reason", "closed");
  },
  // The readable's pull follows the queued weight, not the chunk count: with
  // a sizing strategy and a high-water mark of 10, a write stays parked while
  // what is queued still weighs 10 or more.
  async a_weighted_readable_holds_writes_while_the_queue_is_heavy() {
    const { readable, writable } = new TransformStream(
      {},
      undefined,
      { highWaterMark: 10, size: (chunk) => chunk.length },
    );
    const writer = writable.getWriter();
    const writes = [
      writer.write("a"),
      writer.write("bbbbbbbbbbbb"),
      writer.write("c"),
    ];
    equal(await state(writes[0]), "resolved", "first write");
    equal(await state(writes[1]), "resolved", "second write");
    equal(await state(writes[2]), "pending", "third write while the queue weighs 13");
    const reader = readable.getReader();
    equal((await reader.read()).value, "a", "first chunk");
    // 12 are left: still over the mark, so nothing pulls.
    equal(await state(writes[2]), "pending", "third write while 12 remain");
    equal((await reader.read()).value, "bbbbbbbbbbbb", "second chunk");
    equal(await state(writes[2]), "resolved", "third write once the queue is light");
  },
  // `controller.error(null)` from flush is the stream's error like any other.
  async a_null_error_from_flush_is_the_close_error() {
    const { readable, writable } = new TransformStream({
      flush(controller) {
        controller.error(null);
      },
    });
    const writer = writable.getWriter();
    void readable.getReader().read().catch(() => {});
    equal(await state(writer.close()), "rejected:null", "close");
  },
  // A readable strategy whose size() throws errors the readable; the write
  // that enqueued it and the one parked behind it must not hang.
  async a_failing_size_releases_a_parked_write() {
    const { readable, writable } = new TransformStream(
      { transform: (c, controller) => controller.enqueue(c) },
      undefined,
      {
        highWaterMark: 1,
        size() {
          throw new Error("size failed");
        },
      },
    );
    const writer = writable.getWriter();
    const first = writer.write("a");
    const second = writer.write("b");
    const reader = readable.getReader();
    void reader.read().catch(() => {});
    equal((await state(first)).startsWith("rejected:"), true, "write whose size threw");
    equal((await state(second)).startsWith("rejected:"), true, "write behind it");
  },
  // The common shapes still flow: pipeThrough, a reader draining, a transform
  // that enqueues several chunks, and flush.
  async pipe_through_still_flows() {
    const source = new ReadableStream({
      start(controller) {
        for (const word of ["a", "b", "c"]) controller.enqueue(word);
        controller.close();
      },
    });
    const upper = new TransformStream({
      transform: (c, controller) => controller.enqueue(c.toUpperCase()),
      flush: (controller) => controller.enqueue("!"),
    });
    const out = [];
    for await (const part of source.pipeThrough(upper)) out.push(part);
    equal(out.join(""), "ABC!", "piped output");
  },
  async a_transform_may_enqueue_several_chunks() {
    const { readable, writable } = new TransformStream({
      transform(c, controller) {
        controller.enqueue(c);
        controller.enqueue(c + c);
      },
    });
    const writer = writable.getWriter();
    const written = writer.write("x").then(() => writer.close());
    const out = [];
    for await (const part of readable) out.push(part);
    await written;
    equal(out.join(","), "x,xx", "chunks");
  },
  // Text and compression streams sit on TransformStream; a producer that
  // writes before anyone reads must still get through them as before.
  async text_streams_still_flow() {
    const encoder = new TextEncoderStream();
    const writer = encoder.writable.getWriter();
    const written = writer.write("héllo").then(() => writer.close());
    const parts = [];
    for await (const part of encoder.readable) parts.push(part);
    await written;
    equal(parts.reduce((n, part) => n + part.length, 0), 6, "encoded bytes");
  },
  async compression_round_trip_still_flows() {
    const input = new TextEncoder().encode("round trip ".repeat(100));
    const compressed = new Blob([input]).stream().pipeThrough(new CompressionStream("gzip"));
    const text = await new Response(compressed.pipeThrough(new DecompressionStream("gzip"))).text();
    equal(text, "round trip ".repeat(100), "round trip");
  },
};

// How many 128 KiB writes the producer of /stall has completed.
let completed = 0;

export default {
  async fetch(request, env, ctx) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__ready") return new Response("ready");
    if (pathname === "/progress") return new Response(String(completed));
    if (pathname === "/stall") {
      // A response streamed through a TransformStream, with 64 MiB to send. A
      // client that does not read must hold the producer back: each write
      // resolves only once the pump took the chunk off the stream.
      const { readable, writable } = new TransformStream();
      ctx.waitUntil(
        (async () => {
          const writer = writable.getWriter();
          for (let index = 0; index < 512; index++) {
            await writer.write(chunk);
            completed++;
          }
          await writer.close();
        })().catch(() => {}),
      );
      return new Response(readable);
    }
    const results = {};
    for (const [name, check] of Object.entries(checks)) {
      try {
        await check();
        results[name] = "ok";
      } catch (error) {
        results[name] = `fail: ${error?.message ?? error}`;
      }
    }
    return Response.json(results);
  },
};
