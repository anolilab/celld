// Answers that come from an object, a service, a loaded Worker or the assets,
// and what a Worker can do with them; the init of a Response that a script can
// see; the listeners that a fetch leaves on a signal; and an abort that comes
// from another request.
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

const NO_BODY = ["204", "205", "304"];

const answer = async (request) => {
  const status = new URL(request.url).searchParams.get("status");
  if (status) {
    return new Response(NO_BODY.includes(status) ? null : "body", {
      status: Number(status),
      headers: { "x-a": "1" },
    });
  }
  return Response.json({ method: request.method });
};

export class Named extends WorkerEntrypoint {
  fetch(request) {
    return answer(request);
  }
}

// What an object of this isolate keeps between its calls.
const shared = {};

// Reads the first piece of the answer, says that it waits for the next, and
// reports how the wait ended.
const waitForTheNextPiece = async (state, origin) => {
  state.controller = new AbortController();
  state.reading = false;
  const response = await fetch(`${origin}/slow`, { signal: state.controller.signal });
  const reader = response.body.getReader();
  await reader.read();
  const next = reader.read();
  state.reading = true;
  try {
    await next;
    return { ok: true };
  } catch (error) {
    return { ok: false, name: error.name, message: error.message };
  }
};

export class Obj extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    const path = url.pathname;
    if (path === "/leak") return this.leak(url);
    if (path === "/shared/start") {
      return Response.json(await waitForTheNextPiece(this, url.searchParams.get("origin")));
    }
    if (path === "/shared/state") return Response.json({ reading: this.reading === true });
    if (path === "/shared/abort") {
      this.controller.abort(new Error("another call"));
      return new Response("aborted");
    }
    return answer(request);
  }

  // An answer of each kind, as a call of this object returns it.
  answerOf(kind) {
    switch (kind) {
      case "bytes": return new Response(new Uint8Array([1, 2]));
      case "null": return new Response(null, { status: 204 });
      case "string": return new Response("s");
      default: return new Response(new Blob(["b"]).stream(), { status: 201 });
    }
  }

  // Fetches `n` times with one signal, as `how` says, and counts the listeners
  // that the signal still holds.
  async leak(url) {
    const origin = url.searchParams.get("origin");
    const n = Number(url.searchParams.get("n"));
    const how = url.searchParams.get("how");
    const controller = new AbortController();
    const signal = controller.signal;
    let live = 0;
    const add = signal.addEventListener;
    const remove = signal.removeEventListener;
    signal.addEventListener = function (...args) {
      live += 1;
      return add.apply(this, args);
    };
    signal.removeEventListener = function (...args) {
      live -= 1;
      return remove.apply(this, args);
    };
    // In a function of its own, so that the last answer is not held by this one.
    const fetchAll = async () => {
      for (let i = 0; i < n; i += 1) {
        const response = await fetch(`${origin}/tiny`, {
          signal,
          method: how === "head" ? "HEAD" : "GET",
        });
        if (how === "read") await response.text();
        else if (how === "tee") {
          const [a, b] = response.body.tee();
          await Promise.all([new Response(a).text(), new Response(b).text()]);
        } else if (how === "clone") {
          const copy = response.clone();
          await Promise.all([response.text(), copy.text()]);
        } else if (how === "cancel") await response.body.cancel();
      }
    };
    await fetchAll();
    const left = live;
    // What is left, for the unread bodies, goes with them once they are
    // collected: make garbage until it does, or give up.
    let rounds = 0;
    if (how === "unread") {
      while (live > 0 && rounds < 60) {
        rounds += 1;
        const garbage = [];
        for (let i = 0; i < 200; i += 1) garbage.push(new Array(10000).fill({}));
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
    }
    return Response.json({ how, left, afterwards: live, rounds });
  }
}

const target = (env, kind) => ({
  obj: () => env.OBJ.get(env.OBJ.idFromName("a")),
  self: () => env.SELF,
  named: () => env.NAMED,
  assets: () => env.ASSETS,
  loader: () => env.LOADER.get("w", () => ({
    compatibilityDate: "2026-01-01",
    mainModule: "m.js",
    modules: {
      "m.js": `export default { async fetch(request) {
        const s = new URL(request.url).searchParams.get("status");
        return new Response(["204", "205", "304"].includes(s) ? null : "body", { status: Number(s) });
      } };`,
    },
  })).getEntrypoint(),
})[kind]();

// The answer of a target that has no body: for the assets, the `304` that an
// unchanged file gives.
const answerWithoutBody = async (env, kind, status) => {
  if (kind === "assets") {
    const first = await env.ASSETS.fetch("http://t/a");
    await first.text();
    return env.ASSETS.fetch(new Request("http://t/a", {
      headers: { "if-none-match": first.headers.get("etag") },
    }));
  }
  return target(env, kind).fetch(`http://t/in?status=${status}`);
};

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const query = (name) => url.searchParams.get(name);
    const [, op, kind] = url.pathname.split("/");
    try {
      switch (op) {
        case "__ready": return new Response("ready");
        case "in": return await answer(request);
        // The answer of a target, passed on and rebuilt as a Worker that adds a
        // header does.
        case "rebuild": {
          const t = await answerWithoutBody(env, kind, query("status"));
          const r = new Response(t.body, t);
          r.headers.set("x-seen", `${t.status} ${t.body === null ? "null" : "body"}`);
          return r;
        }
        case "rewrite": {
          const t = await answerWithoutBody(env, kind, query("status"));
          return new HTMLRewriter().on("p", {}).transform(t);
        }
        // An answer of an object that crosses an RPC call.
        case "rpc": {
          const r = await env.OBJ.get(env.OBJ.idFromName("a")).answerOf(kind);
          return Response.json({
            status: r.status,
            type: r.headers.get("content-type"),
            length: (await r.arrayBuffer()).byteLength,
          });
        }
        // What a script that watches the init of a Response can learn, and what
        // it can make of it.
        case "init": {
          const symbols = [];
          const watcher = new Proxy({}, {
            get(target, key) {
              if (typeof key === "symbol") symbols.push(key);
              return target[key];
            },
          });
          new Response("x", watcher);
          try { new Request("http://a/", watcher); } catch { /* not the point */ }
          new Request(new Request("http://a/", { method: "POST", body: "b" }), watcher);
          // A Response that is replaced sees what the harness builds, if the
          // harness builds it through the global.
          const real = globalThis.Response;
          const inits = [];
          globalThis.Response = new Proxy(real, {
            construct(target, args, newTarget) {
              if (args[1] !== undefined && args[1] !== null) inits.push(args[1]);
              return Reflect.construct(target, args, newTarget);
            },
          });
          try {
            await target(env, "obj").fetch("http://t/in?status=200");
            await target(env, "self").fetch("http://t/in?status=200");
            await target(env, "loader").fetch("http://t/in?status=200");
          } catch { /* the targets answer */ }
          globalThis.Response = real;
          for (const init of inits) symbols.push(...Object.getOwnPropertySymbols(init));
          // Every key that was seen is tried as the mark of an init that is not
          // checked, and every init that was seen is made a Response again with
          // a status that is not one.
          const forged = [];
          const attempt = (init) => {
            try { forged.push(new real("b", init).status); } catch (error) { forged.push(error.name); }
          };
          for (const symbol of symbols) attempt({ [symbol]: true, status: 700 });
          for (const init of inits) attempt({ ...init, status: 700 });
          attempt({ status: 700 });
          return Response.json({ seen: symbols.map(String), replaced: inits.length, forged });
        }
        case "leak": return await env.OBJ.get(env.OBJ.idFromName(`leak-${kind}`))
          .fetch(new Request(`http://t/leak?how=${kind}&${url.searchParams}`));
        // An answer that is passed on to the client while its signal aborts.
        case "abortpass": {
          const controller = new AbortController();
          const response = await fetch(`${query("origin")}/slow`, { signal: controller.signal });
          ctx.waitUntil(new Promise((resolve) => setTimeout(resolve, 300))
            .then(() => controller.abort(new Error("why"))));
          return response;
        }
        // A script that puts its own classes in place, as a library that
        // instruments them does. They stay, so a test has a server for it.
        case "replaced": {
          if (kind === "headers") {
            globalThis.Headers = class extends Map {
              constructor(init) { super(init === undefined ? [] : [...init]); }
            };
            return new Response("own headers");
          }
          globalThis.Response = class extends Response {};
          if (kind === "fetch") return await fetch(`${query("origin")}/`);
          if (kind === "rewrite")
            return new HTMLRewriter().transform(await fetch(`${query("origin")}/`));
          return await env.OBJ.get(env.OBJ.idFromName("a")).fetch("http://t/");
        }
        // The signal of one request aborts the fetch of another.
        case "shared": {
          if (kind === "start") return Response.json(await waitForTheNextPiece(shared, query("origin")));
          if (kind === "state") return Response.json({ reading: shared.reading === true });
          if (kind === "abort") {
            shared.controller.abort(new Error("another request"));
            return new Response("aborted");
          }
          break;
        }
        // The same, in an object that lives on between its calls.
        case "object": {
          const stub = env.OBJ.get(env.OBJ.idFromName("lives-on"));
          return await stub.fetch(new Request(`http://t/shared/${kind}${url.search}`));
        }
      }
    } catch (error) {
      return new Response(`THREW ${error.name}: ${error.message}`, { status: 500 });
    }
    return new Response("?", { status: 404 });
  },
};
