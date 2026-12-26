// The answer is the readable of a byte stream that a pipe feeds with
// `preventAbort` and a chunk the stream refuses. The stream must not be left
// open for ever: the answer ends in an error, within moments, as on workerd.
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const { readable, writable } = url.searchParams.get("kind") === "gzip"
      ? new CompressionStream("gzip")
      : new IdentityTransformStream();
    const chunks = [new Uint8Array([65, 66]), { a: 1 }];
    let at = 0;
    const source = new ReadableStream({
      pull(controller) {
        const chunk = chunks[at++];
        if (chunk) controller.enqueue(chunk);
        else controller.close();
      },
    });
    ctx.waitUntil(source.pipeTo(writable, { preventAbort: true }).catch(() => {}));
    return new Response(readable);
  },
};
