import { DurableObject } from "cloudflare:workers";

// A Durable Object that answers with the body it was sent.
export class Echo extends DurableObject {
  fetch(request) {
    return new Response(request.body);
  }
}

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

// Copies and shared fetches that outlive the request that made them.
const kept = {};
let inflight;
let gate;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export default {
  async fetch(request, env, ctx) {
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
    if (pathname === "/pause") {
      // One copy goes to the client, the other is drained in the background.
      const [first, second] = request.body.tee();
      ctx.waitUntil(count(second).catch(() => {}));
      return new Response(first);
    }
    if (pathname === "/do-tee") {
      // A body that went through a Durable Object, then teed here.
      const stub = env.ECHO.get(env.ECHO.idFromName("echo"));
      const res = await stub.fetch("http://echo/", { method: "POST", body: request.body });
      const [first, second] = res.body.tee();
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
    if (pathname === "/keep") {
      // A copy kept in a global and read by a later event.
      const res = await fetch(new URL("/big", request.url));
      kept.copy = res.clone();
      return Response.json({ a: await count(res.body) });
    }
    if (pathname === "/kept") return Response.json({ a: await count(kept.copy.body) });
    if (pathname === "/shared") {
      // Two events sharing one in-flight fetch, each reading a clone.
      inflight ??= fetch(new URL("/big", request.url));
      const copy = (await inflight).clone();
      return Response.json({ a: await count(copy.body) });
    }
    if (pathname === "/late-arm") {
      // A reaction that tees after the request that armed it has ended.
      const res = await fetch(new URL("/big", request.url));
      new Promise((resolve) => (gate = resolve)).then(() => {
        kept.late = res.body.tee();
      });
      return Response.json({ armed: true });
    }
    if (pathname === "/late-fire") {
      gate();
      await sleep(100);
      return Response.json({ fired: true });
    }
    if (pathname === "/late-read") {
      const [x, y] = kept.late;
      return Response.json({ a: await message(count(x)), b: await message(count(y)) });
    }
    if (pathname === "/big") return new Response(new Uint8Array(8 << 20));
    if (pathname === "/abandon") {
      // A fetch response is cloned and only the original is read: the copy
      // is dropped unread, and must not outlive the request.
      const res = await fetch(new URL("/big", request.url));
      const copy = res.clone();
      void copy;
      return Response.json({ a: await count(res.body) });
    }
    if (pathname === "/handback") {
      // One copy is the answer, the other is drained after it.
      const res = await fetch(new URL("/big", request.url));
      const copy = res.clone();
      ctx.waitUntil(count(copy.body).catch(() => {}));
      return new Response(res.body);
    }
    if (pathname === "/keep") {
      // A copy kept in a global and read by a later event.
      const res = await fetch(new URL("/big", request.url));
      kept.copy = res.clone();
      return Response.json({ a: await count(res.body) });
    }
    if (pathname === "/kept") return Response.json({ a: await count(kept.copy.body) });
    if (pathname === "/shared") {
      // Two events sharing one in-flight fetch, each reading a clone.
      inflight ??= fetch(new URL("/big", request.url));
      const copy = (await inflight).clone();
      return Response.json({ a: await count(copy.body) });
    }
    if (pathname === "/late-arm") {
      // A reaction that tees after the request that armed it has ended.
      const res = await fetch(new URL("/big", request.url));
      new Promise((resolve) => (gate = resolve)).then(() => {
        kept.late = res.body.tee();
      });
      return Response.json({ armed: true });
    }
    if (pathname === "/late-fire") {
      gate();
      await sleep(100);
      return Response.json({ fired: true });
    }
    if (pathname === "/late-read") {
      const [x, y] = kept.late;
      return Response.json({ a: await message(count(x)), b: await message(count(y)) });
    }
    if (pathname === "/big") return new Response(new Uint8Array(8 << 20));
    if (pathname === "/abandon") {
      // A fetch response is cloned and only the original is read: the copy
      // is dropped unread, and must not outlive the request.
      const res = await fetch(new URL("/big", request.url));
      const copy = res.clone();
      void copy;
      return Response.json({ a: await count(res.body) });
    }
    if (pathname === "/handback") {
      // One copy is the answer, the other is drained after it.
      const res = await fetch(new URL("/big", request.url));
      const copy = res.clone();
      ctx.waitUntil(count(copy.body).catch(() => {}));
      return new Response(res.body);
    }
    if (pathname === "/relay") {
      // One copy goes on to another request while the original is read.
      const res = await fetch(new URL("/big", request.url));
      const copy = res.clone();
      const echoed = await fetch(new URL("/echo", request.url), {
        method: "POST",
        body: copy.body,
        duplex: "half",
      });
      const [a, b] = await Promise.all([count(res.body), count(echoed.body)]);
      return Response.json({ a, b });
    }
    return new Response("no route", { status: 404 });
  },
};
