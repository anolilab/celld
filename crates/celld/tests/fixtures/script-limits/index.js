// Scripts that ask for more than the host allows, next to requests that must
// keep working after them.
import { DurableObject } from "cloudflare:workers";

// Kept across requests, so a script can hold what it allocates.
const kept = [];

// What a script does when it asks for more than it may.
const growth = {
  // Many small objects, never stopping on its own.
  objects() {
    for (const a = []; ; ) a.push({});
  },
  // The same, but held by the module, so the heap stays full afterwards.
  retained() {
    for (;;) kept.push({});
  },
  buffer: (n) => new ArrayBuffer(n).byteLength,
  fill() {
    for (const a = []; ; ) a.push(new Array(2000).fill(1.5));
  },
  fillobj() {
    for (const a = []; ; ) a.push(new Array(2000).fill({}));
  },
  typed() {
    for (const a = []; ; ) a.push(new Float64Array(2000));
  },
  str() {
    for (const a = []; ; ) a.push("x".repeat(5000) + a.length);
  },
  map() {
    const m = new Map();
    for (let i = 0; ; i++) m.set(i, { i });
  },
  warm() {
    // The loop runs in a function that was optimised before the long call.
    const grow = (n, a) => {
      for (let i = 0; i < n; i++) a.push(new Array(2000).fill(1.5));
    };
    for (let k = 0; k < 20000; k++) grow(2, []);
    grow(Infinity, []);
  },
  inner() {
    // The loop calls a function that is optimised after a while.
    const make = () => new Array(2000).fill(1.5);
    for (const a = []; ; ) a.push(make());
  },
  arr() {
    for (const a = []; ; ) a.push(new Array(2000));
  },
};

function describe(error) {
  return { name: error?.name, message: String(error?.message ?? error) };
}

async function grow(kind, n) {
  try {
    return Response.json({ result: growth[kind](n) });
  } catch (error) {
    return Response.json({ error: describe(error) });
  }
}

export class Cell extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS rows (v TEXT)");
  }

  insert(value) {
    this.ctx.storage.sql.exec("INSERT INTO rows (v) VALUES (?)", value);
  }

  async alarm(info) {
    const count = (await this.ctx.storage.get("alarms")) ?? 0;
    await this.ctx.storage.put("alarms", count + 1);
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS attempts (n INTEGER)");
    this.ctx.storage.sql.exec("INSERT INTO attempts VALUES (?)", info?.retryCount ?? -1);
    await this.ctx.storage.sync();
    if (await this.ctx.storage.get("overrun-alarm")) growth.objects();
  }

  async fetch(request) {
    const url = new URL(request.url);
    const op = url.pathname.split("/")[3];
    const q = url.searchParams;
    if (op === "put") {
      await this.ctx.storage.put("k", q.get("v"));
      return new Response("stored");
    }
    if (op === "get") return new Response(String((await this.ctx.storage.get("k")) ?? "missing"));
    if (op === "insert") {
      this.insert(q.get("v"));
      return new Response("inserted");
    }
    if (op === "rows") {
      const rows = [...this.ctx.storage.sql.exec("SELECT v FROM rows ORDER BY rowid")];
      return Response.json(rows.map((row) => row.v));
    }
    if (op === "grow") return grow(q.get("kind"), Number(q.get("n")));
    // A refused buffer makes V8 ask for room while the heap is nearly empty, so
    // the script is not stopped; then garbage that fills most of the heap and
    // that nothing keeps.
    if (op === "garbage") {
      let refused = "no";
      try {
        new ArrayBuffer(2 ** 40);
      } catch (error) {
        refused = error.name;
      }
      let junk = [];
      for (let i = 0; i < Number(q.get("n")); i++) junk.push({ i });
      junk = null;
      return new Response(refused);
    }
    // Each of these writes a row and then fills the heap before it finishes.
    if (op === "tx-sync") {
      this.ctx.storage.transactionSync(() => {
        this.insert("in-transaction");
        growth.retained();
      });
    }
    if (op === "tx") {
      await this.ctx.storage.transaction(async () => {
        this.insert("in-transaction");
        growth.retained();
      });
    }
    if (op === "block") {
      await this.ctx.blockConcurrencyWhile(async () => {
        this.insert("in-block");
        growth.retained();
      });
    }
    if (op === "set-alarm") {
      await this.ctx.storage.setAlarm(Date.now() + Number(q.get("ms")));
      return new Response("armed");
    }
    // An alarm that fills the heap each time it runs.
    if (op === "overrun-alarm") {
      await this.ctx.storage.put("overrun-alarm", true);
      await this.ctx.storage.setAlarm(Date.now() + 100);
      return new Response("armed");
    }
    if (op === "attempts") {
      const rows = this.ctx.storage.sql.exec("SELECT n FROM attempts ORDER BY rowid").toArray();
      return Response.json(rows.map((row) => row.n));
    }
    if (op === "next-alarm") return Response.json({ at: await this.ctx.storage.getAlarm() });
    if (op === "alarms") return new Response(String((await this.ctx.storage.get("alarms")) ?? 0));
    return new Response("unknown", { status: 404 });
  }
}

// What a loaded Worker does when asked to grow.
const LOADED = `
  const kept = [];
  export default {
    async fetch(request) {
      const kind = new URL(request.url).searchParams.get("kind");
      if (kind === "ok") return new Response("ok");
      if (kind === "retained") for (;;) kept.push({});
      for (const a = []; ; ) a.push({});
    },
  };
`;

// A loaded Worker with a CPU limit: one loop per kind, each of which runs until
// something ends it.
const LOOPS = `
  export default {
    async fetch(request) {
      const kind = new URL(request.url).searchParams.get("kind");
      let x = 1;
      if (kind === "spin") for (;;) ;
      if (kind === "sum") for (;;) x = x * 1.0000001 + 1;
      if (kind === "call") { const f = (v) => v + 1; for (;;) x = f(x); }
      if (kind === "random") for (;;) x = Math.random();
      if (kind === "fillcpu") for (;;) new Array(2000).fill(1.5);
      if (kind === "warmcpu") {
        const g = (n) => { for (let i = 0; i < n; i++) new Array(2000).fill(1.5); };
        for (let k = 0; k < 30000; k++) g(2);
        g(1e9);
      }
      if (kind === "newarr") for (;;) new Array(2000);
      if (kind === "obj") for (;;) ({ a: x++ });
      if (kind === "json") for (;;) JSON.parse("[1,2]");
      if (kind === "fillstore") for (let a; ; ) a = new Array(2000).fill(1.5);
      if (kind === "str") for (;;) "x".repeat(2000);
      if (kind === "wasm") {
        const bytes = new Uint8Array([0,97,115,109,1,0,0,0,1,4,1,96,0,0,3,2,1,0,7,5,1,1,102,0,0,10,9,1,7,0,3,64,12,0,11,11]);
        new WebAssembly.Instance(new WebAssembly.Module(bytes)).exports.f();
      }
      if (kind === "regex") /(a+)+b/.test("a".repeat(60));
      if (kind === "sort") for (;;) Array.from({ length: 3000 }, (_, i) => (i * 7919) % 3001).sort((a, b) => a - b);
      if (kind === "gen") { function* g() { for (;;) yield new Array(2000).fill(1.5); } for (const v of g()); }
      return new Response("done");
    },
  };
`;

// Reports whether a call threw, and what.
function attempt(call) {
  try {
    return { result: call() };
  } catch (error) {
    return { error: describe(error) };
  }
}

const probes = {
  atomicsWait: () => {
    const cell = new Int32Array(new SharedArrayBuffer(4));
    return Atomics.wait(cell, 0, 0, 1000);
  },
  decoder: (q) => {
    const decoder = new TextDecoder(q.get("label"));
    return [decoder.encoding, decoder.decode(new Uint8Array([97]))];
  },
  decoderStream: (q) => {
    const decoder = new TextDecoder(q.get("label"));
    return decoder.decode(new Uint8Array([97]), { stream: true });
  },
  decoderLatin1Huge: () =>
    new TextDecoder("latin1").decode(new Uint8Array(2e8).fill(0x80)).length,
  urlHuge: () => new URL("http://a/?" + "é".repeat(9.5e7)).href.length,
  base64Huge: () => Buffer.alloc(4.2e8).toString("base64").length,
  patternHuge: () => new URLPattern({ pathname: "/" + "é".repeat(6e7) }).pathname.length,
  // A prototype that serializes to something other than the fields.
  patternPolluted: (q) => {
    const saved = Object.getOwnPropertyDescriptor(Object.prototype, "toJSON");
    Object.prototype.toJSON = () => 5;
    try {
      const pattern = new URLPattern({ pathname: "/a/:id" });
      const test = pattern.test({ pathname: "/a/1" });
      const exec = pattern.exec({ pathname: "/a/1" });
      return { pathname: pattern.pathname, test, id: exec?.pathname.groups.id };
    } finally {
      delete Object.prototype.toJSON;
      if (saved) Object.defineProperty(Object.prototype, "toJSON", saved);
    }
  },
  patternReplacedStringify: () => {
    const saved = JSON.stringify;
    JSON.stringify = () => "nonsense";
    try {
      const pattern = new URLPattern({ pathname: "/b" });
      return { pathname: pattern.pathname, test: pattern.test({ pathname: "/b" }) };
    } finally {
      JSON.stringify = saved;
    }
  },
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const q = url.searchParams;
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/ping") return new Response("pong");
    if (url.pathname === "/grow") return grow(q.get("kind"), Number(q.get("n")));
    if (url.pathname === "/probe") {
      const probe = probes[q.get("name")];
      return probe ? Response.json(attempt(() => probe(q))) : new Response("no such probe", { status: 404 });
    }
    if (url.pathname === "/cpu") {
      const stub = env.LOADER.get("loops", () => ({
        compatibilityDate: "2025-01-01",
        mainModule: "loops.js",
        modules: { "loops.js": LOOPS },
        limits: { cpuMs: 300 },
      })).getEntrypoint();
      try {
        const response = await stub.fetch(`http://loops/?kind=${q.get("kind")}`);
        return new Response(await response.text(), { status: response.status });
      } catch (error) {
        return Response.json({ error: describe(error) }, { status: 500 });
      }
    }
    if (url.pathname.startsWith("/loaded/")) {
      const stub = env.LOADER.get("grower", () => ({
        compatibilityDate: "2025-01-01",
        mainModule: "grower.js",
        modules: { "grower.js": LOADED },
      })).getEntrypoint();
      try {
        const response = await stub.fetch(`http://grower/?kind=${q.get("kind") ?? "objects"}`);
        return new Response(await response.text(), { status: response.status });
      } catch (error) {
        return Response.json({ error: describe(error) }, { status: 500 });
      }
    }
    if (url.pathname.startsWith("/do/")) {
      const name = url.pathname.split("/")[2];
      return env.OBJ.get(env.OBJ.idFromName(name)).fetch(request);
    }
    return new Response("not found", { status: 404 });
  },
};
