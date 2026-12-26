// Atomics.wait would hold the isolate with no CPU for any limit to measure, so
// it is refused on a Worker's main thread, as on workerd. The non-blocking
// Atomics operations stay.
const attempt = (run) => {
  try {
    return { ok: true, value: run() };
  } catch (error) {
    return { ok: false, name: error?.name };
  }
};
export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const cell = new Int32Array(new SharedArrayBuffer(8));
    if (url.pathname === "/wait")
      return Response.json(attempt(() => Atomics.wait(cell, 0, 0, 0)));
    if (url.pathname === "/notify")
      return Response.json(attempt(() => Atomics.notify(cell, 0, 1)));
    if (url.pathname === "/op")
      return Response.json(attempt(() => {
        Atomics.store(cell, 0, 7);
        return Atomics.add(cell, 0, 3) + Atomics.load(cell, 0);
      }));
    return new Response("not found", { status: 404 });
  },
};
