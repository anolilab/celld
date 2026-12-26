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
        keepAlive: header("keep-alive"),
        te: header("te"),
        trailer: header("trailer"),
        upgrade: header("upgrade"),
        proxyConnection: header("proxy-connection"),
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
      "/keep-alive": { headers: { "keep-alive": "timeout=5" } },
      "/te": { headers: { te: "trailers" } },
      "/trailer": { headers: { trailer: "x-foo" } },
      "/upgrade-other": { headers: { upgrade: "h2c" } },
      "/proxy-connection": { headers: { "proxy-connection": "keep-alive" } },
      "/delete-no-body": { method: "DELETE" },
      "/put-no-body": { method: "PUT" },
      "/patch-no-body": { method: "PATCH" },
      "/options-no-body": { method: "OPTIONS" },
    };
    // What a script sets on its own response: the host frames it and owns the
    // connection.
    const answers = {
      "/answer-keep-alive": { "keep-alive": "timeout=5" },
      "/answer-te": { te: "trailers" },
      "/answer-trailer": { trailer: "x-foo" },
      "/answer-upgrade": { upgrade: "h2c" },
      "/answer-connection": { connection: "close" },
      "/answer-length": { "content-length": "2" },
      "/answer-chunked": { "transfer-encoding": "chunked" },
    };
    if (answers[url.pathname] !== undefined) {
      return new Response("hello world", {
        headers: { ...answers[url.pathname], "content-type": "text/plain", "x-kept": "1" },
      });
    }
    const init = cases[url.pathname];
    if (init === undefined) return new Response("not found", { status: 404 });
    return Response.json(await settle(async () => (await fetch(sink, init)).json()));
  },
};
