// Durable Objects that run as facets of a loaded Worker, so that many objects
// share one isolate with the Worker that was loaded. `cpu=1` loads the Worker
// with a CPU limit, for the stop that is not the heap's.
import { DurableObject } from "cloudflare:workers";

const FACET_CODE = `
import { DurableObject } from "cloudflare:workers";

const kept = [];

// Resolves the request of one object that waits, from the event of another.
let parked;
// How many events wait for the gate that the block of another object hands out.
let waiting = 0;
// A promise that one object's event settles and another's waits for, and how
// many events wait for it.
let shared;
let sharedResolve;
let waiters = 0;
function sharedPromise() {
  shared ??= new Promise((resolve) => {
    sharedResolve = resolve;
  });
  return shared;
}
// The gate of the concurrency block of one object, for another to wait on.
let exposed;

// Honest work: about three milliseconds a unit.
function work(units) {
  for (let i = 0, x = 0; i < units * 1e5; i++) x += Math.sqrt(i);
}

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
    // A constructor that overruns, with a promise settled first.
    if (ctx.storage.kv.get("ctor")) {
      ctx.storage.kv.put("ctor", 0);
      sharedPromise();
      sharedResolve();
      overrun("cpu");
    }
    if (ctx.storage.kv.get("arm")) {
      ctx.storage.kv.put("arm", 0);
      ctx.blockConcurrencyWhile(async () => {
        await ctx.storage.get("k");
        overrun("cpu");
      });
    }
  }

  rows() {
    return this.ctx.storage.sql.exec("SELECT v FROM t").toArray().map((row) => row.v);
  }

  // Called by another object's stub: the object aborts in the middle of a call.
  abortByCall() {
    sharedPromise();
    sharedResolve();
    this.ctx.abort("by the object");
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
      // A block that hands its gate to another object, waits until that object
      // waits for it, and then runs out of CPU time. The cleanup after the stop
      // settles the gate, and the code of the other object runs in it.
      case "gateblock":
        await this.ctx.blockConcurrencyWhile(async () => {
          exposed = this.ctx._gate;
          while (waiting === 0) await scheduler.wait(5);
          overrun("cpu");
        });
        return new Response("done");
      // Waits for the gate of another object's block, and then overruns inside
      // a transaction of its own object, in the cleanup of the other's stop.
      case "aftergate":
        while (exposed === undefined) await scheduler.wait(5);
        waiting++;
        await exposed;
        storage.transactionSync(() => {
          storage.sql.exec("INSERT INTO t VALUES ('in-cleanup')");
          if (mode === "abort") this.ctx.abort("the object aborts itself");
          overrun(mode);
        });
        return new Response("done");
      // Waits for another object's event to settle a promise, then does honest
      // work that is well under the CPU limit.
      case "waitshared":
        waiters++;
        await sharedPromise();
        work(Number(q.get("units") ?? 0));
        storage.sql.exec("INSERT INTO t VALUES ('waiter')");
        return new Response("waiter done");
      // An answered event leaves a continuation that starts an operation and
      // handles its refusal with honest work or with a loop.
      case "leave": {
        sharedPromise().then(async () => {
          try {
            await fetch("http://127.0.0.1:9/");
          } catch {
            if (q.get("honest")) work(Number(q.get("honest")));
            if (q.get("loop")) for (;;);
          }
        });
        return new Response("left");
      }
      // Settles the promise after a timer, in a later turn.
      case "resolvelater":
        sharedPromise();
        await scheduler.wait(10);
        sharedResolve();
        return new Response("resolved later");
      // The object aborts, or the process exits, with a promise settled first:
      // in the handler, after an await, in a timer's callback.
      case "abort":
        sharedPromise();
        sharedResolve();
        this.ctx.abort("by the object");
        return new Response("unreached");
      case "abortafter":
        sharedPromise();
        await Promise.resolve();
        sharedResolve();
        this.ctx.abort("by the object");
        return new Response("unreached");
      case "aborttimer":
        sharedPromise();
        setTimeout(() => {
          sharedResolve();
          this.ctx.abort("by the object");
        }, 20);
        await scheduler.wait(500);
        return new Response("late");
      case "exitafter":
        sharedPromise();
        await Promise.resolve();
        sharedResolve();
        process.exit(3);
        return new Response("unreached");
      // Code that catches the abort and goes on.
      case "abortcatch":
        sharedPromise();
        sharedResolve();
        try {
          this.ctx.abort("by the object");
        } catch (error) {
          globalThis.caught = { message: error.message, stack: String(error.stack) };
        }
        return new Response("survived");
      case "abortblock":
        try {
          this.ctx.abort("by the object");
        } catch {}
        await this.ctx.blockConcurrencyWhile(async () => {});
        return new Response("survived");
      case "abortspin":
        try {
          this.ctx.abort("by the object");
        } catch {}
        for (;;) {
          try {
            await storage.get("k");
            break;
          } catch {}
        }
        return new Response("survived");
      case "abortunlock":
        try {
          this.ctx.abort("by the object");
        } catch {}
        this.ctx._aborted = false;
        try {
          storage.sql.exec("INSERT INTO t VALUES ('after-abort')");
        } catch {}
        return new Response("survived");
      case "abortretry":
        try {
          this.ctx.abort("by the object");
        } catch {}
        for (let i = 0; i < 5; i++) {
          try {
            await fetch("http://127.0.0.1:9/");
          } catch {}
        }
        return new Response("survived");
      case "caught":
        return Response.json(globalThis.caught ?? null);
      case "waiters":
        return new Response(String(waiters));
      // Settles it, and then runs out of CPU time, before its first await or
      // after one.
      case "resolveloop":
        sharedPromise();
        if (q.get("after")) await Promise.resolve();
        sharedResolve();
        overrun("cpu");
        return new Response("done");
      // The continuation of a promise another object settles runs out of CPU time.
      case "armctor":
        storage.kv.put("ctor", 1);
        return new Response("armed");
      // Settles it after a timer, and then runs out of CPU time, in a later turn.
      case "laterloop":
        sharedPromise();
        await scheduler.wait(20);
        sharedResolve();
        overrun("cpu");
        return new Response("done");
      case "overrunafter":
        waiters++;
        await sharedPromise();
        overrun("cpu");
        return new Response("done");
      case "resolve":
        sharedPromise();
        sharedResolve();
        return new Response("resolved");
      // An idle object keeps a chain on that promise in a field, and its next
      // event waits for the chain.
      case "armfield":
        this.ready = sharedPromise().then(() => "resolved");
        return new Response("armed");
      case "useready":
        return new Response(await (this.ready ?? Promise.resolve("fresh")));
      // A callback of a timer runs out of CPU time.
      case "timerloop":
        setTimeout(() => overrun("cpu"), 5);
        await scheduler.wait(200);
        return new Response("late");
      // Public API: a transaction that waits, and a second one queued behind
      // it whose outcome another object waits for. Aborting this object's facet
      // rejects the queued one.
      case "queuetx": {
        const first = storage.transaction(async () => {
          await scheduler.wait(20000);
        });
        first.catch(() => {});
        exposed = storage.transaction(async () => {}).then(
          () => {},
          () => {},
        );
        await first;
        return new Response("done");
      }
      case "waiting":
        return new Response(String(waiting));
      // Waits for that outcome, and then runs an ordinary transaction.
      case "aftergatetx":
        while (exposed === undefined) await scheduler.wait(5);
        waiting++;
        await exposed;
        await storage.transaction(async () => {
          storage.sql.exec("INSERT INTO t VALUES ('honest')");
        });
        return new Response("honest done");
      // The same, and the transaction overruns.
      case "aftergateasync":
        while (exposed === undefined) await scheduler.wait(5);
        waiting++;
        await exposed;
        await storage.transaction(async () => {
          storage.sql.exec("INSERT INTO t VALUES ('in-cleanup')");
          overrun("cpu");
        });
        return new Response("done");
      case "busy":
        work(Number(q.get("units") ?? 40));
        return new Response("busy done");
      // A constructor that overruns while it initialises, with public API only.
      case "arm":
        storage.kv.put("arm", 1);
        return new Response("armed");
      case "late":
        overrun("cpu");
        return new Response("done");
      // A block whose callback overruns, with a loop in a field the harness
      // reads when it ends the block.
      case "blockloop":
        await this.ctx.blockConcurrencyWhile(async () => {
          await storage.get("k");
          Object.defineProperty(storage, "_transactionRoot", {
            get() {
              for (;;);
            },
          });
          overrun("cpu");
        });
        return new Response("done");
      // A block whose callback overruns, with a loop that runs when its gate
      // settles: code of the object runs in the microtasks of the cleanup.
      case "blockgate":
        await this.ctx.blockConcurrencyWhile(async () => {
          await storage.get("k");
          this.ctx._gate.then(() => {
            for (;;);
          });
          overrun("cpu");
        });
        return new Response("done");
      // A block that the budget of the handler ends, with a loop in what the
      // harness calls to end it.
      case "hangblock":
        this.ctx._endStorage = () => {
          for (;;);
        };
        await this.ctx.blockConcurrencyWhile(async () => {
          await scheduler.wait(20000);
        });
        return new Response("done");
      // Collects every record the harness keeps for an object, as it is
      // stored in a map, so that look can say whether one hands out the
      // storage of another object.
      case "collect": {
        const set = Map.prototype.set;
        globalThis.seen = [];
        Map.prototype.set = function (key, value) {
          if (value && typeof value === "object" && typeof value.cell === "string") {
            globalThis.seen.push(value);
          }
          return set.call(this, key, value);
        };
        return new Response("collecting");
      }
      case "touch":
        await new Promise((resolve) => setTimeout(resolve, 5));
        await new Promise((resolve) => setTimeout(resolve, 5));
        return new Response("touched");
      case "look": {
        const seen = globalThis.seen ?? [];
        const reached = seen.filter((record) => record.storage !== undefined);
        return Response.json({ seen: seen.length, reached: reached.length });
      }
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
      if (url.pathname.endsWith("/abort-by-call")) {
        await this.facet(url.searchParams.get("cpu") === "1").abortByCall();
        return new Response("unreached");
      }
      if (url.pathname.endsWith("/abortfacet")) {
        this.facet(url.searchParams.get("cpu") === "1");
        await this.ctx.facets._abort("app", new Error("aborted by the root"));
        return new Response("aborted");
      }
      const response = await this.facet(url.searchParams.get("cpu") === "1").fetch(request);
      return new Response(await response.text(), { status: response.status });
    } catch (error) {
      return new Response("facet threw " + error.name + ": " + error.message, { status: 500 });
    }
  }
}

// A loaded Worker with a CPU limit, for requests that share its isolate.
const LOOPS = "export default { async fetch(request) { const kind = new URL(request.url).searchParams.get('kind'); if (kind === 'sleep') { await new Promise((resolve) => setTimeout(resolve, 1500)); return new Response('slept'); } if (kind === 'awaitloop') { await 0; for (;;); } if (kind === 'spin') for (;;); return new Response('ok'); } };";

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/ping") return new Response("pong");
    if (url.pathname === "/loops") {
      const stub = env.LOADER.get("loops", () => ({
        compatibilityDate: "2026-01-01",
        mainModule: "loops.js",
        modules: { "loops.js": LOOPS },
        limits: { cpuMs: 300 },
      })).getEntrypoint();
      try {
        const response = await stub.fetch("http://loops/?kind=" + url.searchParams.get("kind"));
        return new Response(await response.text(), { status: response.status });
      } catch (error) {
        return new Response(String(error.message), { status: 500 });
      }
    }
    return env.OBJ.get(env.OBJ.idFromName(url.pathname.split("/")[2])).fetch(request);
  },
};
