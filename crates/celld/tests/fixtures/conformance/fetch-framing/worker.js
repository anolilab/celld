// Sends requests that name their own framing, Host or Connection to this
// Worker's own `/sink`, which reports how each arrived.
const settle = async (run) => {
  try {
    return { ok: true, value: await run() };
  } catch (error) {
    return { ok: false, message: String(error?.message ?? error) };
  }
};

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/sink") {
      const body = await request.text();
      const header = (name) => request.headers.get(name);
      return Response.json({
        method: request.method,
        host: header("host"),
        connection: header("connection"),
        contentLength: header("content-length"),
        transferEncoding: header("transfer-encoding"),
        body,
      });
    }
    const sink = new URL("/sink", request.url).toString();
    const twice = new Headers();
    twice.append("content-length", "2");
    twice.append("content-length", "3");
    const cases = {
      "/false-length": { method: "POST", body: "hello", headers: { "content-length": "2" } },
      "/upper-case-length": { method: "POST", body: "hello", headers: { "Content-LENGTH": "2" } },
      "/chunked": { method: "POST", body: "hello", headers: { "transfer-encoding": "chunked" } },
      "/length-twice": { method: "POST", body: "hello", headers: twice },
      "/get-with-length": { headers: { "content-length": "5" } },
      "/empty-body": { method: "POST", body: "", headers: { "content-length": "9" } },
      "/no-body": { method: "POST", headers: { "content-length": "9" } },
      "/host": { headers: { host: "example.test" } },
      "/connection": { headers: { connection: "close" } },
    };
    const init = cases[url.pathname];
    if (init === undefined) return new Response("not found", { status: 404 });
    return Response.json(await settle(async () => (await fetch(sink, init)).json()));
  },
};
