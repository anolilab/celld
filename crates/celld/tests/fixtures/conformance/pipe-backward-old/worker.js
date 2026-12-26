// A pipeTo whose destination fails or closes under it: what the pipe settles
// with, and what the source was cancelled with. From compatibility date
// 2026-11-17 (pipe_to_backward_propagation) a failure of the destination is
// passed back to the source and the pipe rejects with it; before that date the
// pipe fulfils. The same routes run on both sides of the date.
const info = (error) => ({ name: error?.name ?? String(error), message: error?.message ?? String(error) });
const report = (value) => new Response(JSON.stringify(value), { headers: { "content-type": "application/json" } });
const turn = () => new Promise((resolve) => setTimeout(resolve, 0));
// A pipe that never settles shows as "pending" instead of hanging the route.
const orPending = (promise) => Promise.race([promise, new Promise((resolve) => setTimeout(() => resolve("pending"), 300))]);
const reasonOf = (reason) => (reason === null ? null : info(reason));

// A destination whose first write errors it through its controller.
const failingDestination = () => {
  let controller;
  return new WritableStream({
    start(c) { controller = c; },
    write() { controller.error(new Error("dest-broken")); },
  });
};

// A destination whose close is running and stays running until `release()`.
const closingDestination = async (log) => {
  let release;
  let started;
  const running = new Promise((resolve) => (started = resolve));
  const destination = new WritableStream({
    close() {
      log.push("sink-close");
      started();
      return new Promise((resolve) => (release = resolve));
    },
  });
  const writer = destination.getWriter();
  const closing = writer.close();
  writer.releaseLock();
  return { destination, running, closing, release: () => release() };
};

const routes = {
  // A write errors the destination while it runs: no write failed, the pipe
  // has nothing to reject with on the old date.
  async "/dest-error-completing"() {
    let cancelled = null;
    const source = new ReadableStream({ start: (c) => c.enqueue("a"), cancel: (reason) => (cancelled = reason) });
    const outcome = await source.pipeTo(failingDestination()).then(() => "done", info);
    return report({ outcome, cancelled: reasonOf(cancelled), sourceLocked: source.locked });
  },

  // The source's cancel fails: the pipe reports that failure.
  async "/dest-error-cancel-fails"() {
    let cancelled = null;
    const source = new ReadableStream({
      start: (c) => c.enqueue("a"),
      cancel: (reason) => {
        cancelled = reason;
        return Promise.reject(new Error("cancel-fail"));
      },
    });
    const outcome = await source.pipeTo(failingDestination()).then(() => "done", info);
    return report({ outcome, cancelled: reasonOf(cancelled), sourceLocked: source.locked });
  },

  async "/dest-error-prevent-cancel"() {
    let cancelCalled = false;
    const source = new ReadableStream({ start: (c) => c.enqueue("a"), cancel: () => (cancelCalled = true) });
    const outcome = await source.pipeTo(failingDestination(), { preventCancel: true }).then(() => "done", info);
    return report({ outcome, cancelCalled, sourceLocked: source.locked });
  },

  // A write the destination's sink fails: the pipe rejects with that failure on
  // both sides of the date.
  async "/dest-write-fails"() {
    let cancelled = null;
    const source = new ReadableStream({ start: (c) => c.enqueue("a"), cancel: (reason) => (cancelled = reason) });
    const destination = new WritableStream({ write() { throw new Error("write-boom"); } });
    const outcome = await source.pipeTo(destination).then(() => "done", info);
    return report({ outcome, cancelled: reasonOf(cancelled), sourceLocked: source.locked });
  },

  // The destination had already errored when the pipe started.
  async "/dest-already-errored"() {
    let cancelled = null;
    const source = new ReadableStream({ start: (c) => c.enqueue("a"), cancel: (reason) => (cancelled = reason) });
    let controller;
    const destination = new WritableStream({ start: (c) => (controller = c) });
    controller.error(new Error("already"));
    await turn();
    const outcome = await source.pipeTo(destination).then(() => "done", info);
    return report({ outcome, cancelled: reasonOf(cancelled), sourceLocked: source.locked });
  },

  // The source errors while the pipe is running: the destination is aborted.
  async "/source-error"() {
    let aborted = null;
    let controller;
    const source = new ReadableStream({ start: (c) => (controller = c) });
    const destination = new WritableStream({ abort: (reason) => (aborted = reason) });
    const pipe = source.pipeTo(destination).then(() => "done", info);
    await turn();
    controller.error(new Error("source-broken"));
    const outcome = await pipe;
    return report({ outcome, aborted: reasonOf(aborted) });
  },

  // A destination that never had room for a chunk (a high-water mark of 0) fails
  // while the whole source is still unsent, or one that was closing when the
  // pipe began has a close that fails. The chunk is sent to it, or the pipe is
  // refused: it is not a success, from any kind of source.
  async "/never-room"() {
    const encoder = new TextEncoder();
    const sources = {
      script: () => new ReadableStream({ start: (c) => c.enqueue("a") }),
      transform: () => { const t = new TransformStream(); t.writable.getWriter().write("a").catch(() => {}); return t.readable; },
      identity: () => { const t = new IdentityTransformStream(); t.writable.getWriter().write(encoder.encode("a")).catch(() => {}); return t.readable; },
      pulled: () => { let n = 0; return new ReadableStream({ async pull(c) { await null; n++ ? c.close() : c.enqueue("a"); } }, { highWaterMark: 0 }); },
    };
    const run = async (source, destination, after) => {
      const outcome = Promise.race([source.pipeTo(destination).then(() => "ok", (e) => `rejected ${info(e).message}`), turn().then(() => turn()).then(() => "pending")]);
      after?.();
      return outcome;
    };
    const out = {};
    for (const [name, make] of Object.entries(sources)) {
      for (const [how, close] of Object.entries({
        ok: () => {},
        throws: () => { throw new Error("close-failed"); },
        rejects: async () => { throw new Error("close-failed"); },
      })) {
        let got = 0;
        const destination = new WritableStream({ write() { got++; }, close });
        const writer = destination.getWriter();
        writer.closed.catch(() => {});
        writer.close().catch(() => {});
        writer.releaseLock();
        out[`closing, close ${how}, ${name} source`] = `${await run(make(), destination)} got=${got}`;
      }
      for (const when of ["same turn", "later"]) {
        let controller;
        let got = 0;
        const destination = new WritableStream({ start(c) { controller = c; }, write() { got++; } }, { highWaterMark: 0 });
        await turn();
        const fail = () => controller.error(new Error("dst"));
        out[`hwm 0 fails ${when}, ${name} source`] = `${await run(make(), destination, () => (when === "later" ? setTimeout(fail, 1) : fail()))} got=${got}`;
      }
    }
    return report(out);
  },

  // The destination errors while the pipe waits for the source, with no write
  // outstanding.
  async "/dest-error-idle"() {
    let cancelled = null;
    const source = new ReadableStream({ cancel: (reason) => (cancelled = reason) });
    let controller;
    const destination = new WritableStream({ start: (c) => (controller = c) });
    const pipe = source.pipeTo(destination).then(() => "done", info);
    await turn();
    controller.error(new Error("dest-idle"));
    const outcome = await pipe;
    return report({ outcome, cancelled: reasonOf(cancelled), sourceLocked: source.locked });
  },

  // The destination was already closing when the pipe started.
  async "/dest-closing-idle"() {
    const log = [];
    const { destination, running, closing, release } = await closingDestination(log);
    const source = new ReadableStream({ cancel: (reason) => log.push("cancel:" + info(reason).message) });
    const pipe = source.pipeTo(destination).then(() => "done", info);
    await running;
    await turn();
    release();
    await closing.catch(() => {});
    return report({ outcome: await orPending(pipe), log, sourceLocked: source.locked });
  },

  async "/dest-closing-write"() {
    const log = [];
    const { destination, running, closing, release } = await closingDestination(log);
    const source = new ReadableStream({
      start: (c) => c.enqueue("a"),
      cancel: (reason) => log.push("cancel:" + info(reason).message),
    });
    const pipe = source.pipeTo(destination).then(() => "done", info);
    await running;
    await turn();
    release();
    await closing.catch(() => {});
    return report({ outcome: await orPending(pipe), log, sourceLocked: source.locked });
  },

  // The readable of a TransformStream is cancelled while a pipe feeds its
  // writable and nothing is waiting on a read.
  async "/feeder-cancel-idle"() {
    let cancelled = null;
    const source = new ReadableStream({ start: (c) => (c.enqueue("a"), c.enqueue("b")), cancel: (reason) => (cancelled = reason) });
    const ts = new TransformStream();
    const outcome = source.pipeTo(ts.writable).then(() => "done", info);
    const reader = ts.readable.getReader();
    const read = () => reader.read().then(({ value, done }) => ({ value: String(value), done }), info);
    const first = await read();
    const second = await read();
    reader.releaseLock();
    await ts.readable.cancel("bye");
    return report({
      first,
      second,
      outcome: await outcome,
      cancelled: cancelled === null ? null : String(cancelled),
      sourceLocked: source.locked,
    });
  },
};

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__ready") return new Response("ready");
    const route = routes[pathname];
    if (!route) return new Response("not found", { status: 404 });
    return route();
  },
};
