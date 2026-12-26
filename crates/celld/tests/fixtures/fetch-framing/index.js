// Two requests to one origin, the first naming its own framing, Host and
// Connection. The origin reports what it saw.
export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    // A HEAD answer states the length of the representation, whatever the
    // Worker put in the response.
    if (url.pathname === "/head") {
      return new Response("hello", { headers: { "content-length": "99" } });
    }
    const origin = url.searchParams.get("origin");
    // A request passed on whole, its body a stream of the host's.
    if (url.pathname === "/proxy") return fetch(new Request(origin, request));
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
