// WritableStream writer release. Each route returns "ok" or the failure.
const timeout = (ms) => new Promise((resolve) => setTimeout(() => resolve("timeout"), ms));

const routes = {
  // A writer released while a write sits in the queue behind a sink that has
  // not started: the queue is dropped, so the next writer's ready must resolve.
  async readyAfterRelease() {
    let start;
    const stream = new WritableStream(
      { start: () => new Promise((resolve) => (start = resolve)) },
      { highWaterMark: 1 },
    );
    const first = stream.getWriter();
    first.write("a").catch(() => {});
    first.releaseLock();
    const second = stream.getWriter();
    const outcome = await Promise.race([second.ready.then(() => "ready"), timeout(500)]);
    start();
    return outcome === "ready" ? "ok" : `ready stayed pending: ${outcome}`;
  },
  // A write the sink is still running keeps occupying capacity after its
  // writer released the lock: the next writer's ready waits for it.
  async readyWaitsForAnInFlightWrite() {
    let finish;
    const stream = new WritableStream(
      { write: () => new Promise((resolve) => (finish = resolve)) },
      { highWaterMark: 1 },
    );
    const first = stream.getWriter();
    const write = first.write("a");
    first.releaseLock();
    const second = stream.getWriter();
    const before = await Promise.race([second.ready.then(() => "ready"), timeout(300)]);
    if (before !== "timeout") return `ready resolved during the write: ${before}`;
    if (second.desiredSize !== 0) return `desiredSize ${second.desiredSize}`;
    finish();
    await write;
    const after = await Promise.race([second.ready.then(() => "ready"), timeout(500)]);
    return after === "ready" ? "ok" : "ready stayed pending after the write";
  },
  // While the stream is erroring the writer reports the queue formula, which
  // is negative once a queued write is past the high-water mark; null is for
  // an errored stream.
  async desiredSizeWhileErroring() {
    let release;
    const stream = new WritableStream(
      { write: () => new Promise((resolve) => (release = resolve)) },
      { highWaterMark: 1 },
    );
    const writer = stream.getWriter();
    const a = writer.write("a").catch(() => {});
    const b = writer.write("b").catch(() => {});
    const aborted = writer.abort("stop").catch(() => {});
    const erroring = writer.desiredSize;
    release();
    await Promise.all([a, b, aborted]);
    return erroring === -1 ? "ok" : `desiredSize while erroring: ${erroring}`;
  },
};

export default {
  async fetch(request) {
    const route = new URL(request.url).pathname.slice(1);
    if (route === "__ready") return new Response("ready");
    if (!routes[route]) return new Response("no route", { status: 404 });
    return new Response(await routes[route]());
  },
};
