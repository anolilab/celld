// A Worker that makes a great many marks and never clears them. `counter` lives
// in the isolate's memory: it shows whether the isolate was reset on the way.
let counter = 0;

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/storm") {
      const count = Number(url.searchParams.get("n"));
      for (let i = 0; i < count; i++) performance.mark(`m${i}`);
      counter += 1;
      return Response.json({ counter, entries: performance.getEntries().length });
    }
    if (url.pathname === "/state") {
      const entries = performance.getEntries();
      return Response.json({
        counter,
        entries: entries.length,
        newest: entries.at(-1)?.name ?? null,
        oldest: entries[0]?.name ?? null,
      });
    }
    return new Response("not found", { status: 404 });
  },
};
