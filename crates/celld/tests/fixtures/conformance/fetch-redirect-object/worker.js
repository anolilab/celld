// A redirect that an object answers goes back to the object, whatever host its
// `Location` names. The caller's headers are told apart by what the object saw.
export class Mover {
  constructor(ctx) {
    this.ctx = ctx;
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/echo") {
      return Response.json({
        url: request.url,
        method: request.method,
        authorization: request.headers.get("authorization"),
        cookie: request.headers.get("cookie"),
        keep: request.headers.get("x-keep"),
        body: await request.text(),
      });
    }
    const status = Number(url.searchParams.get("status") ?? 302);
    await request.text();
    return new Response(null, {
      status,
      headers: { location: url.searchParams.get("to") ?? "http://elsewhere.invalid/echo" },
    });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const query = url.searchParams;
    const stub = env.MOVER.get(env.MOVER.idFromName("m"));
    const init = {
      method: query.get("body") ? "POST" : "GET",
      redirect: query.get("redirect") ?? "follow",
      headers: { authorization: "a", cookie: "c=1", "x-keep": "k" },
    };
    if (query.get("body")) init.body = query.get("body");
    try {
      const response = await stub.fetch(
        `http://object/move?status=${query.get("status") ?? 302}&to=${encodeURIComponent(query.get("to") ?? "http://elsewhere.invalid/echo")}`,
        init,
      );
      return Response.json({
        status: response.status,
        redirected: response.redirected,
        location: response.headers.get("location"),
        text: await response.text(),
      });
    } catch (error) {
      return Response.json({ error: String(error?.message ?? error) });
    }
  },
};
