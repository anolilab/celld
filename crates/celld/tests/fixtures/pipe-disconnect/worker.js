// A pipe whose destination feeds an answer, and the client of the answer goes
// away. `/last` says how the pipe ended. `/closed` pipes into a stream that was
// closed before the pipe began.
let last = "none";
const encoder = new TextEncoder();

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/last") return new Response(last);
    if (url.pathname === "/closed") {
      const closed = new WritableStream({});
      await closed.close();
      const body = request.method === "POST" ? request.body : new Response("data").body;
      return new Response(await body.pipeTo(closed).then(() => "RESOLVED", (error) => `rejected ${error.message}`));
    }
    last = "pending";
    let sent = 0;
    const source = new ReadableStream({
      async pull(controller) {
        await new Promise((resolve) => setTimeout(resolve, 5));
        if (sent++ < 400) controller.enqueue(encoder.encode("x".repeat(8192)));
        else controller.close();
      },
    });
    const kind = url.searchParams.get("kind");
    const stream = kind === "gzip" ? new CompressionStream("gzip")
      : kind === "transform" ? new TransformStream() : new IdentityTransformStream();
    ctx.waitUntil(source.pipeTo(stream.writable).then(
      () => { last = `RESOLVED after ${sent} of 400 chunks`; },
      (error) => { last = `rejected after ${sent}: ${error.message}`; },
    ));
    return new Response(stream.readable);
  },
};
