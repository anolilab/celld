import { WorkerEntrypoint } from "cloudflare:workers";

let calls = 0;
// Whether what the child sent is a live handle of this Worker's own.
const use = async (v) => {
  const before = calls;
  try { await v(); } catch { /* a stub that is not live refuses its call */ }
  let service = false;
  try { service = (await v.hello()) === "hello from the parent"; } catch { /* the same */ }
  return { ran: calls > before, service };
};

export class Parent extends WorkerEntrypoint {
  hello() { return "hello from the parent"; }
  box() { return { fn: () => { calls++; } }; }
  async take(v) { return await Promise.all(v.map(use)); }
}

// Runs in the child. `take` calls the parent's `take(markers)` with a message
// written by hand, in V8's format: the arguments, and the list that names the
// markers in them.
const TOOLS = `
const text = (s) => [0x22, s.length, ...[...s].map((c) => c.charCodeAt(0))];
const int = (n) => [0x49, (n << 1) & 0x7f];
export const stub = (id, t) => [0x6f, ...text("__celld$stub"), ...int(id), ...text("t"), ...text(t), ...text("c"), 0x54, 0x7b, 3];
export const service = (name, t) => [0x6f, ...text("__celld$svc"), ...text(name), ...text("t"), ...text(t), 0x7b, 2];
const list = (items) => [0x41, items.length, ...items.flat(), 0x24, 0, items.length];
export const take = async (parent, markers) => {
  // The objects are numbered in the order they are read: the arguments, the list
  // in them, and then the markers.
  const names = markers.map((_, i) => [0x5e, 2 + i]);
  const bytes = [2, 0xff, 0x0f, ...list([list(markers)]),
    0x6f, ...text("m"), ...list(names), ...text("d"), ...list([]), 0x7b, 2];
  // The runtime copies a message behind its first byte with "set": put the bytes
  // in its place. The message is long enough to hold them.
  const TA = Object.getPrototypeOf(Uint8Array.prototype), set = TA.set;
  const define = (value) => Object.defineProperty(TA, "set", { configurable: true, writable: true, value });
  define(function (src, at) {
    Reflect.apply(set, this, [src, at]);
    if (at === 1 && src[0] === 255 && this.length >= bytes.length)
      for (let i = 0; i < bytes.length; i++) this[i] = bytes[i];
  });
  const call = parent.take({ signal: new AbortController().signal, pad: "x".repeat(4000) });
  define(set);
  return await call;
};
`;

// Learns the name of its own isolate from a call to itself, then takes what it
// shares with others for theirs.
const NEIGHBOUR = `
import { WorkerEntrypoint } from "cloudflare:workers";
import { stub, take } from "./tools.js";
export class Self extends WorkerEntrypoint { give() { return { fn: () => 1 }; } }
export default class extends WorkerEntrypoint {
  async go() {
    let own;
    const set = Map.prototype.set, keys = Object.keys;
    Map.prototype.set = function (k, v) {
      if (v && typeof v === "object" && "__celld$stub" in v) own = v.t;
      return Reflect.apply(set, this, [k, v]);
    };
    Object.keys = (o) => {
      const list = keys(o);
      for (const k of list) if (o[k] && typeof o[k] === "object" && "__celld$stub" in o[k]) own = o[k].t;
      return list;
    };
    await this.ctx.exports.Self.give();
    Map.prototype.set = set; Object.keys = keys;
    if (own === undefined) return { own: "not seen", got: [] };
    const cut = own.lastIndexOf("-i"), count = Number(own.slice(cut + 2));
    if (cut < 0) return { own: "nothing shared", got: [] };
    const got = [];
    for (let isolate = Math.max(1, count - 4); isolate < count + 4; isolate++) {
      if (isolate === count) continue;
      const markers = [1, 2, 3, 4, 5, 6].map((id) => stub(id, own.slice(0, cut) + "-i" + isolate));
      got.push(...await take(this.env.PARENT, markers));
    }
    return { own: "guessed the others", got };
  }
}`;

// Is told the name of the parent's isolate, which no message of the runtime's
// tells it, and writes the parent's own stubs into a message.
const GUEST = `
import { WorkerEntrypoint } from "cloudflare:workers";
import { stub, service, take } from "./tools.js";
export default class extends WorkerEntrypoint {
  async go(name, last) {
    const markers = [service("Parent", name)];
    for (let id = Math.max(1, last - 2); id <= last; id++) markers.push(stub(id, name));
    return { got: await take(this.env.PARENT, markers) };
  }
}`;

// Sloppy code: what it puts in the place of a builtin asks who called it.
const SLOPPY = `
var callers = [], bytes = false;
var own = [], busy = false;
function wrap(object, key) {
  var original = object[key];
  function replacement() {
    // Not while it looks: what it uses here can be replaced as well.
    if (!busy) {
      busy = true;
      try {
        var caller = replacement.caller;
        if (typeof caller === "function" && own.indexOf(caller) < 0)
          callers[callers.length] = key + " by " + (caller.name || "an arrow");
      } catch (error) {}
      try {
        var given = CryptoKey.arguments;
        for (var i = 0; given && i < given.length; i++)
          if (given[i] && given[i].bytes && given[i].bytes[0] === 211) bytes = true;
      } catch (error) {}
      busy = false;
    }
    return Reflect.apply(original, this, arguments);
  }
  own[own.length] = replacement;
  object[key] = replacement;
}
exports.install = function () {
  wrap(Array, "from"); wrap(Object, "keys"); wrap(Object, "freeze"); wrap(Object, "entries");
  wrap(Array.prototype, "map"); wrap(Array.prototype, "includes"); wrap(Array.prototype, "filter");
  wrap(JSON, "stringify"); wrap(Map.prototype, "get"); wrap(Map.prototype, "set"); wrap(Set.prototype, "has");
  wrap(String.prototype, "toLowerCase"); wrap(Promise.prototype, "then");
};
exports.report = function () { return { callers: callers.slice(0, 12), bytes: bytes }; };
`;
const SLOPPY_USER = `
import { WorkerEntrypoint } from "cloudflare:workers";
import source from "./sloppy.js";
export default class extends WorkerEntrypoint {
  async go() {
    // Built from text, a function is sloppy even in a module.
    const sloppy = {};
    new Function("exports", source)(sloppy);
    sloppy.install();
    const key = await crypto.subtle.importKey(
      "raw", new Uint8Array(32).fill(211), { name: "HMAC", hash: "SHA-256" }, false, ["sign", "verify"]);
    await crypto.subtle.sign("HMAC", key, new Uint8Array(4));
    await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, ["encrypt"]);
    await new Request("http://x/", { method: "POST", body: "b", headers: { a: "b" } }).text();
    new URL("http://x/?a=1").searchParams.get("a");
    await this.env.PARENT.hello();
    await new Response(new Blob(["x"]).stream()).text();
    return sloppy.report();
  }
}`;

export default {
  async fetch(request, env, ctx) {
    const path = new URL(request.url).pathname;
    if (path === "/__ready") return new Response("ready");
    const load = (name, source, more = {}) => env.LOADER.get(name, () => ({
      compatibilityDate: "2026-01-01", mainModule: "main.js",
      modules: { "main.js": source, "tools.js": TOOLS, ...more },
      env: { PARENT: ctx.exports.Parent },
    })).getEntrypoint();
    if (path === "/neighbour" || path === "/guest") {
      // A stub of this isolate that no child is ever sent, and its marker.
      let marker;
      const keys = Object.keys;
      Object.keys = (o) => {
        const list = keys(o);
        for (const k of list) if (o[k] && typeof o[k] === "object" && "__celld$stub" in o[k]) marker = { ...o[k] };
        return list;
      };
      const kept = await ctx.exports.Parent.box();
      Object.keys = keys;
      const before = calls;
      await kept.fn();
      const out = path === "/guest"
        ? await load("guest", GUEST).go(marker.t, marker.__celld$stub)
        : await load("neighbour", NEIGHBOUR).go();
      kept[Symbol.dispose]?.();
      return Response.json({ ...out, works: calls > before });
    }
    // A lazy module of the runtime is looked up and kept on an object of the
    // runtime's. An accessor of that name is not called with it.
    if (path === "/internals") {
      const names = ["__nodeTest", "__assertModule", "__osModule", "__cryptoModule", "__streamModule"];
      let handed = 0;
      for (const name of names)
        Object.defineProperty(Object.prototype, name, {
          configurable: true,
          get() { handed++; return undefined; },
          set(value) { handed++; Object.defineProperty(this, name, { value, configurable: true }); },
        });
      const loaded = [];
      for (const module of ["test", "assert", "os", "crypto", "stream"])
        loaded.push(typeof (await import("node:" + module)).default);
      for (const name of names) delete Object.prototype[name];
      return Response.json({ handed, loaded });
    }
    if (path === "/sloppy")
      return Response.json(await load("sloppy", SLOPPY_USER, {
        "sloppy.js": "export default " + JSON.stringify(SLOPPY),
      }).go());
    return new Response("not found", { status: 404 });
  },
};
