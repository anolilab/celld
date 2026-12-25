// A request that holds its body open and unread, and a request that tries to
// hand the response a stream other than its own.
export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    // Holds its own streamed body unread for a while, then reads it.
    if (url.pathname === "/holder") {
      await new Promise((resolve) => setTimeout(resolve, 3000));
      const bytes = await request.arrayBuffer();
      return new Response(`held ${bytes.byteLength}`);
    }
    // Answers with its own body stream, after naming the stream the way a
    // script that read the name off a property would.
    if (url.pathname === "/forward") {
      const stream = request.body;
      const own = stream?.__celldStreamId;
      const shift = Number(url.searchParams.get("shift"));
      if (typeof own === "number") stream.__celldStreamId = own + shift;
      return new Response(stream);
    }
    return new Response("not found", { status: 404 });
  },
};
