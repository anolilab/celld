import { DurableObject } from "cloudflare:workers";
// Loading node:fs gives every request a token that names it inside another
// request's microtask checkpoint (see /x/*).
import fs from "node:fs";
void fs;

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

// Two requests in one isolate: A parks on a gate that B opens, so A's code
// runs inside B's microtask checkpoint.
const cross = { gates: {}, parked: {}, stash: {} };
function gateFor(name) {
  if (!cross.gates[name]) {
    let open;
    const promise = new Promise((resolve) => (open = resolve));
    cross.gates[name] = { promise, open };
  }
  return cross.gates[name];
}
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
    if (pathname === "/x/park") {
      const name = new URL(request.url).searchParams.get("name");
      const mode = new URL(request.url).searchParams.get("mode");
      const gate = gateFor(name);
      const res = await fetch(new URL("/big", request.url));
      if (mode === "retire") {
        // The reaction outlives this request: it tees after the request ended.
        gate.promise.then(() => {
          cross.stash[name] = res.body.tee();
        });
        cross.parked[name] = true;
        return Response.json({ armed: true });
      }
      cross.parked[name] = true;
      await gate.promise;
      const [x, y] = res.body.tee();
      if (mode === "stash") {
        cross.stash[name] = [x];
        return Response.json({ ended: true });
      }
      // Read one copy, then wait for a later request (after the one that ran
      // this checkpoint has ended) before reading the other.
      const a = await count(x);
      await gateFor(name + "-second").promise;
      const b = await message(count(y));
      return Response.json({ a, b });
    }
    if (pathname === "/x/parked") {
      const name = new URL(request.url).searchParams.get("name");
      return new Response(String(cross.parked[name] === true));
    }
    if (pathname === "/x/release") {
      const name = new URL(request.url).searchParams.get("name");
      const after = new URL(request.url).searchParams.get("after");
      gateFor(name).open();
      // B ends soon after the release unless it still has something to read.
      await sleep(after === "stash" ? 400 : 50);
      if (after === "stash") {
        return Response.json({ read: await message(count(cross.stash[name][0])) });
      }
      return Response.json({ released: true });
    }
    if (pathname === "/x/second") {
      const name = new URL(request.url).searchParams.get("name");
      gateFor(name + "-second").open();
      // Parked requests resumed here are driven by this turn: stay up for them.
      await sleep(1500);
      return Response.json({ opened: true });
    }
    if (pathname === "/x/stash") {
      const name = new URL(request.url).searchParams.get("name");
      const [x, y] = cross.stash[name];
      return Response.json({ a: await message(count(x)), b: await message(count(y)) });
    }
    if (pathname === "/big") return new Response(new Uint8Array(8 << 20));
    if (pathname === "/echo") return new Response(request.body);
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
