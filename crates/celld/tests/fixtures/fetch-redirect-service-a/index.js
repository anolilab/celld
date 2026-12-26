// Calls a service whose answer is a redirect, and reports how the redirect was
// followed. The redirect leaves through this Worker's own `/echo`.
const encoder = new TextEncoder();

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/echo") {
      const header = (name) => request.headers.get(name);
      return Response.json({
        method: request.method,
        authorization: header("authorization"),
        cookie: header("cookie"),
        keep: header("x-keep"),
        body: await request.text(),
      });
    }
    const query = url.searchParams;
    const target = new URL(request.url);
    if (query.get("far") === "1") target.hostname = "localhost";
    const to = new URL("/echo", target).toString();
    const body = query.get("body") === "stream"
      ? new ReadableStream({
        start(controller) {
          controller.enqueue(encoder.encode("payload"));
          controller.close();
        },
      })
      : query.get("body") === "buffer" ? "payload" : undefined;
    const init = {
      method: body === undefined ? "GET" : "POST",
      redirect: query.get("redirect") ?? "follow",
      headers: { authorization: "a", cookie: "c=1", "x-keep": "k" },
    };
    if (body !== undefined) init.body = body;
    try {
      const response = await env.B.fetch(
        `http://b/move?status=${query.get("status")}&to=${encodeURIComponent(to)}`,
        init,
      );
      const text = await response.text();
      return Response.json({
        ok: true,
        status: response.status,
        redirected: response.redirected,
        location: response.headers.get("location"),
        text,
      });
    } catch (error) {
      return Response.json({
        ok: false,
        type: error instanceof TypeError,
        message: String(error?.message ?? error),
      });
    }
  },
};
