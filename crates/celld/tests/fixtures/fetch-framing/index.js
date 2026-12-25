// Two requests to one origin, the first naming its own framing, Host and
// Connection. The origin reports what it saw.
export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const origin = url.searchParams.get("origin");
    const first = await fetch(origin, {
      method: "POST",
      body: "hello",
      headers: {
        "content-length": "2",
        "transfer-encoding": "chunked",
        host: "example.test",
        connection: "close",
      },
    });
    const firstAnswer = await first.text();
    const second = await fetch(origin, { method: "POST", body: "world" });
    return Response.json([firstAnswer, await second.text()]);
  },
};
