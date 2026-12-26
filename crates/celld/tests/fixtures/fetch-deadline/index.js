// Fetches a URL the test gives and reports how it ended, with the time it took.
const failure = (error) => ({
  ok: false,
  type: error instanceof TypeError,
  message: String(error?.message ?? error),
});

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const target = url.searchParams.get("url");
    const started = Date.now();
    const elapsed = () => Date.now() - started;
    try {
      const response = await fetch(target);
      // `chunks` reads the body piece by piece and says how many came before it
      // ended; `text` reads it whole.
      if (url.pathname === "/chunks") {
        const reader = response.body.getReader();
        let chunks = 0;
        try {
          for (;;) {
            const read = await reader.read();
            if (read.done) return Response.json({ ok: true, chunks, ms: elapsed() });
            chunks += 1;
          }
        } catch (error) {
          return Response.json({ ...failure(error), chunks, ms: elapsed() });
        }
      }
      // `paused` reads one piece, does not read for `pause` milliseconds, and
      // then reads the rest.
      if (url.pathname === "/paused") {
        const reader = response.body.getReader();
        let chunks = 0;
        try {
          for (;;) {
            const read = await reader.read();
            if (read.done) return Response.json({ ok: true, chunks, ms: elapsed() });
            chunks += 1;
            if (chunks === 1) {
              await new Promise((resolve) => setTimeout(resolve, Number(url.searchParams.get("pause"))));
            }
          }
        } catch (error) {
          return Response.json({ ...failure(error), chunks, ms: elapsed() });
        }
      }
      return Response.json({ ok: true, status: response.status, text: await response.text(), ms: elapsed() });
    } catch (error) {
      return Response.json({ ...failure(error), ms: elapsed() });
    }
  },
};
