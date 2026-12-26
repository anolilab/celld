// The target of the service binding. `/echo` says what it was asked; every other
// path answers with a redirect.
export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname.startsWith("/mode")) return Response.json({ redirect: request.redirect });
    if (url.pathname === "/echo") {
      const header = (name) => request.headers.get(name);
      return Response.json({
        url: request.url,
        method: request.method,
        authorization: header("authorization"),
        cookie: header("cookie"),
        keep: header("x-keep"),
        body: await request.text(),
      });
    }
    await request.text();
    return new Response(null, {
      status: Number(url.searchParams.get("status")),
      headers: { location: url.searchParams.get("to") },
    });
  },
};
