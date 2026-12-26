// Pipes whose destination never had room for a chunk (a high-water mark of 0)
// and fails while the whole source is unsent, or was closing when the pipe
// began and whose close fails, from four kinds of source. Each answer is how the
// pipe ended and how many chunks the destination got. Before
// pipe_to_backward_propagation workerd itself ends some of these pipes as a
// success with nothing delivered; celld refuses them.
const info = (error) => ({ name: error?.name ?? String(error), message: error?.message ?? String(error) });
const report = (value) => new Response(JSON.stringify(value), { headers: { "content-type": "application/json" } });
const turn = () => new Promise((resolve) => setTimeout(resolve, 0));

const routes = {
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
};

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__ready") return new Response("ready");
    const route = routes[pathname];
    return route ? route() : new Response("not found", { status: 404 });
  },
};
