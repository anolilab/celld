// Durable Objects that run as facets of a loaded Worker, so that many objects
// share one isolate with the Worker that was loaded. `cpu=1` loads the Worker
// with a CPU limit, for the stop that is not the heap's.
import { DurableObject } from "cloudflare:workers";

const FACET_CODE = `
import { DurableObject } from "cloudflare:workers";

const kept = [];

// Resolves the request of one object that waits, from the event of another.
let parked;

// What a script does when it asks for more than it may.
function overrun(mode) {
  if (mode === "cpu") for (;;) ;
  if (mode === "retained") for (;;) kept.push({});
  for (const a = []; ; ) a.push({});
}

export class Cell extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.mem = 0;
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS t (v TEXT)");
  }

  rows() {
    return this.ctx.storage.sql.exec("SELECT v FROM t").toArray().map((row) => row.v);
  }

  async fetch(request) {
    const url = new URL(request.url);
    const op = url.pathname.split("/")[3];
    const q = url.searchParams;
    const mode = q.get("mode") ?? "garbage";
    const v = q.get("v") ?? "x";
    const storage = this.ctx.storage;
    switch (op) {
      case "mem":
        return Response.json({ mem: ++this.mem });
      case "insert":
        storage.sql.exec("INSERT INTO t VALUES (?)", v);
        return new Response("inserted");
      case "rows":
        return Response.json(this.rows());
      case "over":
        overrun(mode);
        return new Response("done");
      // A transaction that waits, as a neighbour's does while another object overruns.
      case "txslow":
        await storage.transaction(async () => {
          storage.sql.exec("INSERT INTO t VALUES (?)", v + "-1");
          await scheduler.wait(Number(q.get("ms") ?? 2000));
          storage.sql.exec("INSERT INTO t VALUES (?)", v + "-2");
        });
        return new Response("committed " + v);
      // Waits for another object's event to resolve it, then runs out of CPU
      // time inside a transaction: in that event's turn, not its own.
      case "park":
        await new Promise((resolve) => {
          parked = resolve;
        });
        storage.transactionSync(() => {
          storage.sql.exec("INSERT INTO t VALUES ('in-transaction')");
          overrun("cpu");
        });
        return new Response("done");
      case "release":
        parked?.();
        await scheduler.wait(100);
        return new Response("released");
      // A concurrency block that is open for a while, as a neighbour's is.
      case "bcwslow":
        await this.ctx.blockConcurrencyWhile(async () => {
          await scheduler.wait(Number(q.get("ms") ?? 2000));
        });
        return new Response("block ok");
      // What a script does to the harness's own calls after it is stopped:
      // each of these is a loop in a field the harness reads.
      case "sabotage": {
        const how = q.get("how");
        if (how === "discard") {
          this.ctx._discard = () => {
            for (;;) ;
          };
        } else if (how === "storage") {
          Object.defineProperty(this.ctx, "storage", {
            get() {
              for (;;) ;
            },
          });
        } else if (how === "arrays") {
          // Only for the arrays of a transaction's layers, so that the
          // neighbours, which share this realm, can still use arrays.
          const layers = (array) =>
            typeof array[0] === "object" && array[0] !== null && "rollbackPerformed" in array[0];
          const iterate = Array.prototype[Symbol.iterator];
          Array.prototype.at = function () {
            for (;;) ;
          };
          Array.prototype[Symbol.iterator] = function () {
            if (layers(this)) for (;;) ;
            return iterate.call(this);
          };
        }
        return new Response("set");
      }
      case "txover":
        storage.transactionSync(() => {
          storage.sql.exec("INSERT INTO t VALUES ('in-transaction')");
          if (q.get("how") === "state") {
            Object.defineProperty(storage, "_activeSyncTransaction", {
              get() {
                for (;;) ;
              },
            });
          }
          overrun(mode);
        });
        return new Response("done");
      case "bcw":
        await this.ctx.blockConcurrencyWhile(async () => {
          await storage.get("k");
          overrun(mode);
        });
        return new Response("done");
    }
    return new Response("unknown", { status: 404 });
  }
}
`;

export class Root extends DurableObject {
  facet(cpu) {
    const worker = this.env.LOADER.get(cpu ? "app-cpu" : "app", () => ({
      compatibilityDate: "2026-01-01",
      mainModule: "app.js",
      modules: { "app.js": FACET_CODE },
      ...(cpu ? { limits: { cpuMs: 300 } } : {}),
    }));
    return this.ctx.facets.get("app", () => ({ class: worker.getDurableObjectClass("Cell") }));
  }

  async fetch(request) {
    const url = new URL(request.url);
    try {
      const response = await this.facet(url.searchParams.get("cpu") === "1").fetch(request);
      return new Response(await response.text(), { status: response.status });
    } catch (error) {
      return new Response("facet threw " + error.name + ": " + error.message, { status: 500 });
    }
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/ping") return new Response("pong");
    return env.OBJ.get(env.OBJ.idFromName(url.pathname.split("/")[2])).fetch(request);
  },
};
