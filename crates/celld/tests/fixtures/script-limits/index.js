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

// Reports whether a call threw, and what.
function attempt(call) {
  try {
    return { result: call() };
  } catch (error) {
    return { error: describe(error) };
  }
}

const probes = {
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
