// Calls a service whose answer is a redirect, and reports how the redirect was
// followed. The redirect names the service's own `/echo`, or another host.
const encoder = new TextEncoder();

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    // The redirect mode that the service sees of a request passed to it.
    if (url.pathname.startsWith("/mode/")) {
      switch (url.pathname) {
        case "/mode/service-incoming": return env.B.fetch(request);
        case "/mode/service-copy": return env.B.fetch(new Request(request));
        case "/mode/service-follow": return env.B.fetch(new Request(request, { redirect: "follow" }));
        case "/mode/service-fresh": return env.B.fetch("http://x/mode");
      }
    }
    const query = url.searchParams;
    const to = query.get("far") === "1" ? "http://elsewhere.invalid/echo" : "http://b/echo";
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
