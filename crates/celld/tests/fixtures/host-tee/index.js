// Tee of a request body. The body is a platform stream, so the tee runs in the
// host: the Worker reads one branch to the end before it touches the other.
async function count(stream) {
  const reader = stream.getReader();
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return total;
    total += value.byteLength;
  }
}

// The count a read ended with, or the message it failed with.
async function message(promise) {
  try {
    return await promise;
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }
}

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__ready") return new Response("ready");
    if (pathname === "/sequential") {
      // One branch to the end, then the other.
      const [first, second] = request.body.tee();
      const a = await count(first);
      const b = await count(second);
      return Response.json({ a, b });
    }
    if (pathname === "/concurrent") {
      const [first, second] = request.body.tee();
      const [a, b] = await Promise.all([count(first), count(second)]);
      return Response.json({ a, b });
    }
    if (pathname === "/payload") return new Response(new Uint8Array(1 << 20));
    if (pathname === "/fetch-tee") {
      // The response body is teed inside a reaction, after the fetch settled.
      return fetch(new URL("/payload", request.url)).then(async (res) => {
        const [first, second] = res.body.tee();
        const [a, b] = await Promise.all([count(first), count(second)]);
        return Response.json({ a, b });
      });
    }
    if (pathname === "/lockstep") {
      // One chunk from each branch in turn.
      const [first, second] = request.body.tee();
      const ra = first.getReader();
      const rb = second.getReader();
      let a = 0;
      let b = 0;
      for (;;) {
        const x = await ra.read();
        const y = await rb.read();
        if (!x.done) a += x.value.byteLength;
        if (!y.done) b += y.value.byteLength;
        if (x.done && y.done) break;
      }
      return Response.json({ a, b });
    }
    if (pathname === "/skew") {
      // The first branch is read whole; the second is not touched until it
      // is far past the budget.
      const [first, second] = request.body.tee();
      const a = await count(first);
      const b = await message(count(second));
      return Response.json({ a, b });
    }
    if (pathname === "/chain") {
      // A tee of a branch of a tee: the copies share one budget.
      const [first, rest] = request.body.tee();
      const [second, third] = rest.tee();
      const a = await count(first);
      const b = await message(count(second));
      const c = await message(count(third));
      return Response.json({ a, b, c });
    }
    return new Response("no route", { status: 404 });
  },
};
