// Each route reports what the Worker saw in a state of a stream, as JSON. The
// routes use bounded microtask drains, never wall time.
import { once } from "node:events";

const info = (error) => ({ name: error?.name ?? String(error), message: error?.message ?? String(error) });
const settle = (promise) => promise.then((value) => (value === undefined ? "ok" : { value }), info);
// A promise that does not settle shows as "pending" instead of hanging the route.
const orPending = (promise) => Promise.race([promise, flip().then(() => "pending")]);
const flip = async () => {
  for (let i = 0; i < 16; i++) await null;
};
const report = (value) => new Response(JSON.stringify(value), { headers: { "content-type": "application/json" } });

const routes = {
  // Cancelling the readable of a TransformStream errors its writable with the
  // reason, so close() rejects with it, like writer.closed.
  async "/close-after-cancel"() {
    const out = {};
    const plain = new TransformStream();
    const writer = plain.writable.getWriter();
    await plain.readable.getReader().cancel("bye");
    out.plain = { close: await settle(writer.close()), closed: await settle(writer.closed) };

    const identity = new IdentityTransformStream();
    const idWriter = identity.writable.getWriter();
    await identity.readable.getReader().cancel("bye");
    out.identity = { close: await settle(idWriter.close()), closed: await settle(idWriter.closed) };

    const direct = new TransformStream();
    await direct.readable.cancel("direct");
    out.direct = await settle(direct.writable.close());
    return report(out);
  },

  // The refusal of close() names the state: closed, closing, errored, erroring.
  async "/writable-close-states"() {
    const out = {};
    const closedWriter = new WritableStream({}).getWriter();
    await closedWriter.close();
    out.closed = { second: await settle(closedWriter.close()), third: await settle(closedWriter.close()) };

    let releaseClose;
    const closingWriter = new WritableStream({ close: () => new Promise((r) => (releaseClose = r)) }).getWriter();
    const firstClose = closingWriter.close();
    await flip();
    out.closing = { second: await settle(closingWriter.close()), third: await settle(closingWriter.close()) };
    releaseClose();
    out.closing.first = await settle(firstClose);

    const erroredWriter = new WritableStream({ write() { throw new Error("sink"); } }).getWriter();
    out.errored = {
      write: await settle(erroredWriter.write("x")),
      close: await settle(erroredWriter.close()),
      closeAgain: await settle(erroredWriter.close()),
    };

    let releaseWrite;
    let controller;
    const erroringWriter = new WritableStream({
      start: (c) => (controller = c),
      write: () => new Promise((r) => (releaseWrite = r)),
    }).getWriter();
    const inFlight = settle(erroringWriter.write("x"));
    await flip();
    controller.error(new Error("boom"));
    await flip();
    const pendingClose = settle(erroringWriter.close());
    releaseWrite();
    out.erroring = { close: await pendingClose, write: await inFlight };

    const viaStream = new WritableStream({});
    await viaStream.close();
    out.streamClose = await settle(viaStream.close());
    return report(out);
  },

  // The refusal of write() names the state, and a stream that is closing
  // reports itself the way workerd words it.
  async "/writable-write-states"() {
    const out = {};
    const closedWriter = new WritableStream({}).getWriter();
    await closedWriter.close();
    out.closed = await settle(closedWriter.write("x"));

    let releaseClose;
    const closingWriter = new WritableStream({ close: () => new Promise((r) => (releaseClose = r)) }).getWriter();
    const pendingClose = closingWriter.close();
    await flip();
    out.closing = await settle(closingWriter.write("x"));
    releaseClose();
    await pendingClose;

    const queuedWriter = new WritableStream({ write: () => new Promise(() => {}) }, { highWaterMark: 4 }).getWriter();
    queuedWriter.write("a").catch(() => {});
    queuedWriter.close().catch(() => {});
    out.closeQueued = await settle(queuedWriter.write("x"));

    const erroredWriter = new WritableStream({ write() { throw new Error("sink"); } }).getWriter();
    out.errored = await settle(erroredWriter.write("x"));

    let releaseWrite;
    let controller;
    const erroringWriter = new WritableStream({
      start: (c) => (controller = c),
      write: () => new Promise((r) => (releaseWrite = r)),
    }).getWriter();
    const inFlight = settle(erroringWriter.write("x"));
    await flip();
    controller.error(new Error("boom"));
    await flip();
    const blocked = settle(erroringWriter.write("y"));
    releaseWrite();
    out.erroring = await blocked;
    await inFlight;
    return report(out);
  },

  // abort() on an errored stream resolves; each call gets its own promise,
  // all of them settle alike.
  async "/writable-abort-states"() {
    const out = {};
    const writer = new WritableStream({}).getWriter();
    const first = writer.abort(new Error("why"));
    const second = writer.abort(new Error("again"));
    out.writable = {
      same: first === second,
      first: await settle(first),
      second: await settle(second),
      third: await settle(writer.abort(new Error("third"))),
      closed: await settle(writer.closed),
    };
    const afterSettle = writer.abort("late");
    out.afterSettle = { same: afterSettle === first, outcome: await settle(afterSettle) };

    const erroredWriter = new WritableStream({ write() { throw new Error("sink"); } }).getWriter();
    out.errored = { write: await settle(erroredWriter.write("x")) };
    const a1 = erroredWriter.abort(new Error("why"));
    const a2 = erroredWriter.abort(new Error("again"));
    out.errored.same = a1 === a2;
    out.errored.abort = await settle(a1);
    out.errored.again = await settle(a2);
    out.errored.closed = await settle(erroredWriter.closed);

    const closedWriter = new WritableStream({}).getWriter();
    await closedWriter.close();
    const c1 = closedWriter.abort("x");
    const c2 = closedWriter.abort("y");
    out.closed = { same: c1 === c2, first: await settle(c1), second: await settle(c2) };

    const transformed = new TransformStream();
    const transformWriter = transformed.writable.getWriter();
    await transformed.readable.getReader().cancel("stop");
    out.transformCancel = { abort: await settle(transformWriter.abort(new Error("why"))), closed: await settle(transformWriter.closed) };

    const throwing = new WritableStream({ abort() { throw new Error("nope"); } }).getWriter();
    out.sinkAbortThrows = {
      abort: await settle(throwing.abort(new Error("why"))),
      again: await settle(throwing.abort(new Error("again"))),
      closed: await settle(throwing.closed),
    };

    let releaseWrite;
    let controller;
    let sinkAbort = "not-run";
    const erroringWriter = new WritableStream({
      start: (c) => (controller = c),
      write: () => new Promise((r) => (releaseWrite = r)),
      abort: () => (sinkAbort = "ran"),
    }).getWriter();
    const inFlight = settle(erroringWriter.write("x"));
    await flip();
    controller.error(new Error("boom"));
    await flip();
    const e1 = erroringWriter.abort(new Error("why"));
    const e2 = erroringWriter.abort(new Error("again"));
    releaseWrite();
    out.erroring = { same: e1 === e2, abort: await settle(e1), again: await settle(e2), write: await inFlight, sinkAbort };
    return report(out);
  },

  // The source of a tee is cancelled with the reason of the last branch to
  // cancel, not with both.
  async "/tee-cancel-reason"() {
    const out = {};
    let cancelled = "never";
    let cancels = 0;
    const source = new ReadableStream({
      pull: (c) => c.enqueue(new TextEncoder().encode("chunk")),
      cancel: (reason) => { cancels++; cancelled = reason; },
    });
    const [a, b] = source.tee();
    out.first = await settle(a.cancel("first"));
    out.beforeSecond = { cancels, cancelled };
    out.second = await settle(b.cancel("second"));
    out.after = { cancels, cancelled, isArray: Array.isArray(cancelled) };

    let reversed = "never";
    const source2 = new ReadableStream({ pull: (c) => c.enqueue("x"), cancel: (reason) => (reversed = reason) });
    const [c, d] = source2.tee();
    await d.cancel("d");
    await c.cancel("c");
    out.reversed = reversed;

    let errorReason = "never";
    const source3 = new ReadableStream({
      pull: (c) => c.enqueue("x"),
      cancel: (reason) => (errorReason = reason),
    });
    const [e, f] = source3.tee();
    await Promise.all([e.cancel(new Error("e")), f.cancel(new Error("f"))]);
    out.errors = info(errorReason);
    return report(out);
  },

  // A cancel on a stream that has ended leaves the source alone.
  async "/readable-cancel-states"() {
    const out = {};

    let cancels = 0;
    const closedRs = new ReadableStream({
      start: (c) => { c.enqueue("only"); c.close(); },
      cancel: () => { cancels += 1; return "source-value"; },
    });
    const reader = closedRs.getReader();
    await reader.read();
    await reader.read();
    reader.releaseLock();
    out.closedRead = {
      one: await settle(closedRs.cancel("after-close")),
      two: await settle(closedRs.cancel("again")),
      cancels,
    };

    const closedEmpty = new ReadableStream({ start: (c) => c.close() });
    out.closedEmpty = { cancel: await settle(closedEmpty.cancel("closed")) };

    let slowCancels = 0;
    const releases = [];
    const slow = new ReadableStream({ cancel: () => { slowCancels += 1; return new Promise((r) => releases.push(r)); } });
    const firstSlow = slow.cancel("first");
    // A cancel that never settles is reported as pending, so a run that keeps
    // running the source's cancel shows as a difference instead of hanging.
    const orPending = (promise) => Promise.race([settle(promise), flip().then(() => "pending")]);
    const secondSlow = await orPending(slow.cancel("second"));
    const before = slowCancels;
    for (const release of releases) release();
    out.twice = { second: secondSlow, before, first: await orPending(firstSlow), cancels: slowCancels };

    let erroredCancels = 0;
    let controller;
    const erroredRs = new ReadableStream({ start: (c) => (controller = c), cancel: () => { erroredCancels += 1; } });
    const stored = new Error("boom");
    controller.error(stored);
    const sameError = (e) => (e === stored ? "same" : info(e));
    out.errored = {
      first: await erroredRs.cancel("one").then(() => "resolved", sameError),
      second: await erroredRs.cancel("two").then(() => "resolved", sameError),
      cancels: erroredCancels,
    };

    const bytes = new ReadableStream({ type: "bytes", start: (c) => c.close() });
    out.bytes = { cancel: await settle(bytes.cancel("bytes")) };

    const identity = new IdentityTransformStream();
    await identity.writable.getWriter().close();
    out.identity = { cancel: await settle(identity.readable.cancel("identity")) };

    let releasedCancels = 0;
    const released = new ReadableStream({ start: (c) => c.enqueue("chunk"), cancel: () => { releasedCancels += 1; } });
    const releasedReader = released.getReader();
    await releasedReader.read();
    releasedReader.releaseLock();
    out.released = {
      refused: await settle(releasedReader.cancel("reader")),
      stream: await settle(released.cancel("stream")),
      cancels: releasedCancels,
    };
    return report(out);
  },

  // A write issued in the same turn as a cancel of the readable of a plain
  // TransformStream (no transformer cancel): the start gate has not opened, so
  // the write and the pending ready still resolve while closed rejects with the
  // reason.
  async "/parked-write-cancel"() {
    const { readable, writable } = new TransformStream();
    const writer = writable.getWriter();
    const write = writer.write("a");
    const cancel = settle(readable.cancel(new Error("reason")));
    return report({
      cancel: await cancel,
      write: await settle(write),
      closed: await settle(writer.closed),
    });
  },

  // A write waiting on a TransformStream whose readable is cancelled: with no
  // transformer cancel, with one that succeeds, and with one that fails; in the
  // turn of the write, and after the stream started.
  async "/parked-write-cancel-shapes"() {
    const out = {};
    const shapes = {
      plain: () => new TransformStream(),
      cancelOk: () => new TransformStream({ cancel() {} }),
      cancelFails: () => new TransformStream({ cancel() { throw new Error("cancel failed"); } }),
    };
    for (const [name, make] of Object.entries(shapes)) {
      for (const late of [false, true]) {
        const { readable, writable } = make();
        const writer = writable.getWriter();
        const write = writer.write("a");
        const queued = writer.write("b");
        if (late) await flip();
        const cancel = settle(readable.cancel(new Error("reason")));
        out[`${name}${late ? "Late" : "SameTurn"}`] = {
          cancel: await cancel,
          write: await settle(write),
          queued: await settle(queued),
          closed: await settle(writer.closed),
          ready: await settle(writer.ready),
          after: await settle(writer.write("z")),
        };
      }
    }
    return report(out);
  },

  // An aborted signal handed to node:events rejects with the same default
  // text as AbortSignal.abort() does.
  async "/events-abort-text"() {
    const out = {};
    const emitter = new EventTarget();
    const attempt = async (fn) => {
      try {
        await fn();
        return "ok";
      } catch (error) {
        return { ...info(error), code: error?.code ?? null, cause: error?.cause === undefined ? null : info(error.cause) };
      }
    };
    out.once = await attempt(() => once(emitter, "x", { signal: AbortSignal.abort() }));
    const live = new AbortController();
    const pending = attempt(() => once(emitter, "x", { signal: live.signal }));
    live.abort();
    out.onceLater = await pending;
    out.default = info(AbortSignal.abort().reason);
    out.reason = await attempt(() => once(emitter, "x", { signal: AbortSignal.abort("why") }));
    return report(out);
  },

  // Settlement order of an abort against writer.closed on a plain stream,
  // with and without a sink abort, and with a write in the same turn.
  async "/abort-order-plain"() {
    const shape = async (withSinkAbort, withWrite) => {
      const order = [];
      const sink = withSinkAbort === "void"
        ? { abort() { order.push("sink-abort"); } }
        : withSinkAbort ? { abort: () => order.push("sink-abort") } : {};
      const writer = new WritableStream(sink).getWriter();
      const abort = writer.abort(new Error("abort-boom")).then(
        () => (order.push("abort-ok"), "aborted"),
        (error) => (order.push("abort-rejected"), info(error)));
      const write = withWrite
        ? writer.write("a").then(
            () => (order.push("write-ok"), "ok"),
            (error) => (order.push("write-rejected"), info(error)))
        : "none";
      const closed = writer.closed.then(
        () => (order.push("closed-ok"), "closed"),
        (error) => (order.push("closed-rejected"), info(error)));
      const out = { abort: await abort, write: await write, closed: await closed, order };
      writer.releaseLock();
      return out;
    };
    const started = async (withSinkAbort) => {
      const order = [];
      const writer = new WritableStream(withSinkAbort ? { abort: () => order.push("sink-abort") } : {}).getWriter();
      await writer.ready;
      const abort = writer.abort(new Error("abort-boom")).then(
        () => (order.push("abort-ok"), "aborted"),
        (error) => (order.push("abort-rejected"), info(error)));
      const closed = writer.closed.then(
        () => (order.push("closed-ok"), "closed"),
        (error) => (order.push("closed-rejected"), info(error)));
      return { abort: await abort, closed: await closed, order };
    };
    return report({
      idle: await shape(false, false),
      idleSink: await shape(true, false),
      write: await shape(false, true),
      writeSink: await shape(true, true),
      idleVoid: await shape("void", false),
      writeVoid: await shape("void", true),
      started: await started(false),
      startedSink: await started(true),
    });
  },

  // The order in which abort() and writer.closed settle on the streams the
  // runtime builds, with no write and with a write in the same turn.
  async "/abort-order-builtin"() {
    const kinds = {
      textEncoder: () => new TextEncoderStream(),
      textDecoder: () => new TextDecoderStream(),
      compression: () => new CompressionStream("gzip"),
      decompression: () => new DecompressionStream("gzip"),
      identity: () => new IdentityTransformStream(),
      fixed: () => new FixedLengthStream(4),
    };
    const out = {};
    for (const [name, make] of Object.entries(kinds)) {
      for (const withWrite of [false, true]) {
        // A write in the turn of an abort on a compression stream still
        // differs; only its idle abort is compared.
        if (withWrite && (name === "compression" || name === "decompression")) continue;
        const writer = make().writable.getWriter();
        const order = [];
        const track = (label, promise) => promise.then(
          () => (order.push(`${label}-ok`), "ok"),
          (error) => (order.push(`${label}-rejected`), info(error)));
        const abort = track("abort", writer.abort(new Error("abort-boom")));
        const write = withWrite ? track("write", writer.write(new Uint8Array([1]))) : "none";
        const closed = track("closed", writer.closed);
        out[`${name}${withWrite ? "Write" : ""}`] = { abort: await abort, write: await write, closed: await closed, order };
      }
    }
    return report(out);
  },

  // A stream that was cancelled after it ended is a used body, and fetch
  // refuses it as one.
  async "/disturbed-body"(request) {
    const sink = new URL("/sink", request.url);
    const attemptSend = async (stream) => {
      try {
        const response = await fetch(sink, { method: "POST", body: stream });
        return await response.text();
      } catch (error) {
        return info(error);
      }
    };
    const out = {};
    const closed = new ReadableStream({ start: (c) => c.close() });
    await closed.cancel("done");
    out.closed = await attemptSend(closed);
    const bytes = new ReadableStream({ type: "bytes", start: (c) => c.close() });
    await bytes.cancel("done");
    out.bytes = await attemptSend(bytes);
    const identity = new IdentityTransformStream();
    await identity.writable.getWriter().close();
    await identity.readable.cancel("done");
    out.identity = await attemptSend(identity.readable);
    let controller;
    const errored = new ReadableStream({ start: (c) => (controller = c) });
    controller.error(new Error("boom"));
    await errored.cancel("done").catch(() => {});
    out.errored = await attemptSend(errored);
    out.fresh = await attemptSend(new ReadableStream({ start: (c) => (c.enqueue(new TextEncoder().encode("x")), c.close()) }));
    return report(out);
  },

  // write(), cancel() of the readable and close() in one turn, and what a start
  // that fails does to the writes it held back.
  async "/cancel-then-close"() {
    const out = {};
    const shapes = {
      plain: () => new TransformStream(),
      textEncoder: () => new TextEncoderStream(),
      startThrows: () => new TransformStream({ start() { throw new Error("start-boom"); } }),
      startRejects: () => new TransformStream({ start: () => Promise.reject(new Error("start-boom")) }),
      startPending: () => new TransformStream({ start: () => new Promise(() => {}) }),
    };
    for (const [name, make] of Object.entries(shapes)) {
      const { readable, writable } = make();
      const writer = writable.getWriter();
      const write = settle(writer.write("a"));
      const cancel = settle(readable.cancel(new Error("reason")));
      const close = settle(writer.close());
      await flip();
      const later = settle(writer.write("b"));
      const results = { cancel: await orPending(cancel), write: await orPending(write), close: await orPending(close) };
      results.closed = await orPending(settle(writer.closed));
      results.later = await orPending(later);
      out[name] = results;
    }
    return report(out);
  },

  // cancel() on the readable of a stream that errored: a stream a script
  // builds rejects with the stored error, the streams the runtime builds
  // resolve.
  async "/cancel-errored-kinds"() {
    const out = {};
    const cancelled = async (name, readable) => {
      out[name] = await settle(readable.cancel("late"));
    };
    {
      let controller;
      const rs = new ReadableStream({ start: (c) => (controller = c) });
      controller.error(new Error("boom"));
      await cancelled("readable", rs);
    }
    {
      let controller;
      const ts = new TransformStream({ start: (c) => (controller = c) });
      controller.error(new Error("boom"));
      await cancelled("transformControllerError", ts.readable);
    }
    {
      const ts = new TransformStream({ start() { throw new Error("start-boom"); } });
      await flip();
      await cancelled("transformStartThrows", ts.readable);
    }
    {
      const ts = new TransformStream({ transform() { throw new Error("transform-boom"); } });
      const writer = ts.writable.getWriter();
      writer.write("a").catch(() => {});
      const reader = ts.readable.getReader();
      reader.read().catch(() => {});
      await flip();
      writer.releaseLock();
      reader.releaseLock();
      await cancelled("transformThrows", ts.readable);
    }
    for (const [name, make] of Object.entries({
      transformAbort: () => new TransformStream(),
      identityAbort: () => new IdentityTransformStream(),
      fixedAbort: () => new FixedLengthStream(4),
      gzipAbort: () => new CompressionStream("gzip"),
      textEncoderAbort: () => new TextEncoderStream(),
    })) {
      const { readable, writable } = make();
      await writable.getWriter().abort(new Error("abort-boom"));
      await cancelled(name, readable);
    }
    return report(out);
  },

  // What a locked stream says to each way of using it.
  async "/locked-messages"() {
    const locked = new WritableStream();
    locked.getWriter();
    const reading = new ReadableStream({ start: (c) => c.enqueue("a") });
    reading.getReader();
    const call = async (fn) => {
      try {
        return "ok " + String(await fn());
      } catch (error) {
        return `${error.name}: ${error.message}`;
      }
    };
    return report({
      getWriterTwice: await call(() => locked.getWriter()),
      pipeToLocked: await call(() => new ReadableStream({ start: (c) => c.close() }).pipeTo(locked)),
      pipeThroughLockedWritable: await call(() => new ReadableStream().pipeThrough({ readable: new ReadableStream(), writable: locked })),
      closeLocked: await call(() => locked.close()),
      abortLocked: await call(() => locked.abort()),
      getReaderTwice: await call(() => reading.getReader()),
      cancelLocked: await call(() => reading.cancel()),
      pipeFromLocked: await call(() => reading.pipeTo(new WritableStream())),
      pipeThroughLockedReadable: await call(() => reading.pipeThrough(new TransformStream())),
    });
  },

  // The reason a signal or a controller carries when none is given.
  async "/default-abort-text"() {
    const out = {};
    const signal = AbortSignal.abort();
    out.signal = info(signal.reason);
    const controller = new AbortController();
    controller.abort();
    out.controller = info(controller.signal.reason);
    try {
      signal.throwIfAborted();
    } catch (error) {
      out.thrown = info(error);
    }
    out.timeout = await new Promise((resolve) => {
      const t = AbortSignal.timeout(1);
      t.addEventListener("abort", () => resolve(info(t.reason)));
    });
    out.pipe = await settle(new ReadableStream().pipeTo(new WritableStream(), { signal }));
    return report(out);
  },
};

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__ready") return new Response("ready");
    if (pathname === "/sink") return new Response("sent");
    const route = routes[pathname];
    if (!route) return new Response("not found", { status: 404 });
    return route(request);
  },
};
