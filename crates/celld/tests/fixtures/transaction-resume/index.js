import { AsyncLocalStorage } from "node:async_hooks";
import { DurableObject, RpcTarget, WorkerEntrypoint } from "cloudflare:workers";

const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// Keeps the isolate for a while. The clock stands still during a turn.
const busy = () => {
  let x = 0;
  for (let i = 0; i < 300_000_000; i++) x = (x * 31 + i) | 0;
  return x;
};

// A stub of the object that another object calls.
class Writer extends RpcTarget {
  constructor(cell) {
    super();
    this.cell = cell;
  }

  async run(ms, label) {
    this.cell.parked++;
    await pause(ms);
    const inside = this.cell.open;
    this.cell.insert(label);
    return inside;
  }
}

// A stub that the other object hands out.
class Desk extends RpcTarget {
  async work(ms) {
    await pause(ms);
    return "done";
  }
}

// Shared by the objects of an isolate.
let settleElsewhere;

export class Far extends DurableObject {
  async settle(ms) {
    await pause(ms);
    settleElsewhere("settled");
  }

  desk() {
    return new Desk();
  }

  fetch(request) {
    const url = new URL(request.url);
    return pause(Number(url.searchParams.get("ms"))).then(() => new Response("far"));
  }

  invoke(target, ms, label) {
    return target.run(ms, label);
  }
}

// Its first instance throws in the constructor, with a transaction open and a
// second one behind it.
let builds = 0;
export class Broken extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    if (++builds > 1) return;
    const started = () => ctx.storage.transaction(async (t) => {
      await t.put("broken", 1);
      await pause(300);
    }).catch(() => {});
    started();
    started();
    throw new Error("the constructor threw");
  }

  async fetch() {
    await this.ctx.storage.transaction(async (t) => {
      await pause(20);
      await t.put("served", 1);
    });
    return new Response("served");
  }
}

export class Hung extends WorkerEntrypoint {
  wait() {
    return new Promise(() => {});
  }
}

export class Part extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    const ms = Number(url.searchParams.get("ms"));
    await this.ctx.storage.transaction(async (t) => {
      await t.put("part", 1);
      await pause(ms);
    });
    return new Response("part");
  }
}

export class Cell extends DurableObject {
  // A transaction of `/hold` is open.
  open = false;
  parked = 0;
  log = [];

  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS rows (label TEXT)");
  }

  insert(label) {
    this.ctx.storage.sql.exec("INSERT INTO rows VALUES (?)", label);
  }

  far() {
    return this.env.FAR.get(this.env.FAR.idFromName("far"));
  }

  // A call to a Worker that a loader runs.
  loaded(ms) {
    return this.env.LOADER.get("pause", () => ({
      compatibilityDate: "2026-01-01",
      mainModule: "pause.js",
      modules: {
        "pause.js": `export default {
          async fetch(request) {
            const ms = Number(new URL(request.url).searchParams.get("ms"));
            await new Promise((resolve) => setTimeout(resolve, ms));
            return new Response("loaded");
          },
        };`,
      },
    })).getEntrypoint().fetch(`http://loaded/?ms=${ms}`);
  }

  part() {
    return this.ctx.facets.get("part", () => ({ class: this.ctx.exports.Part }));
  }

  async hold(ms, commits) {
    return await this.ctx.storage
      .transaction(async () => {
        this.open = true;
        try {
          this.insert("held");
          await pause(ms);
          if (!commits) throw new Error("rolled back");
          return "committed";
        } finally {
          this.open = false;
        }
      })
      .catch((error) => error.message);
  }

  async fetch(request) {
    const url = new URL(request.url);
    const { storage } = this.ctx;
    const param = (name, otherwise) => url.searchParams.get(name) ?? otherwise;
    // `at` is a time on the clock, so that events started one after the other
    // finish at the times the test chose.
    const at = param("at");
    const wait = (otherwise) =>
      at === undefined ? Number(param("ms", otherwise)) : Number(at) - Date.now();
    const ms = wait(500);
    switch (url.pathname) {
      case "/parked":
        return Response.json(this.parked);
      case "/log":
        return Response.json(this.log);
      case "/rows": {
        const rows = [...storage.sql.exec("SELECT label FROM rows")].map((r) => r.label);
        if ((await storage.get("late")) === 1) rows.push("kv");
        return Response.json(rows);
      }
      // An event that waits for an operation, and writes when it resumes.
      case "/late": {
        const label = param("label", "late");
        const started = Date.now();
        const resumed = {
          timer: () => pause(ms),
          call: () => this.far().fetch(`http://far/?ms=${ms}`),
          loaded: () => this.loaded(ms),
          stub: () => this.far().invoke(new Writer(this), ms, label),
          // Counted once it has the stub, so the transaction opens in the call.
          desk: async () => {
            const desk = await this.far().desk();
            this.parked++;
            await desk.work(wait(500));
          },
          // Resumed by `/hold-shared`, or by the end of `/lender`.
          shared: () => new Promise((resolve) => { this.share = resolve; }),
          lent: () => this.lent.catch(() => {}),
        }[param("via", "timer")]();
        // The stub counts itself, once its method runs in this object.
        if (!["stub", "desk"].includes(param("via"))) this.parked++;
        let inside;
        try {
          inside = await resumed;
        } catch (error) {
          this.log.push(`${label} ended ${this.open ? "inside" : "outside"}`);
          throw error;
        }
        const via = param("via", "timer");
        if (via !== "stub") inside = this.open;
        this.log.push(label);
        const write = param("write", "sql");
        if (write === "none") storage.sql.exec("SELECT count(*) FROM rows").one();
        else if (write === "forged") {
          // Claims in turn to be each block that the open transaction can have.
          let wrote = false;
          await Promise.all(Array.from({ length: 40 }, (_, block) =>
            AsyncLocalStorage.prototype.run.call("celld.stubCall", ["", block], () =>
              storage.transaction(async () => {
                if (wrote) return;
                wrote = true;
                this.insert(label);
              }))));
        } else if (write === "sync") storage.transactionSync(() => this.insert(label));
        else if (write === "kv") await storage.put("late", 1);
        else if (via !== "stub") this.insert(label);
        return Response.json({ inside, waited: Date.now() - started - ms >= 500 });
      }
      // Settles, inside a transaction, a promise that another event awaits.
      case "/hold-shared":
        return new Response(await storage.transaction(async () => {
          this.share();
          await pause(ms);
          throw new Error("rolled back");
        }).catch((error) => error.message));
      // Waits for an operation whose promise another event awaits too.
      case "/lender":
        this.lent = this.far().fetch(`http://far/?ms=${ms}`);
        this.parked++;
        await this.lent;
        return new Response("lent");
      // Resets the object when it resumes.
      case "/reset":
        this.parked++;
        await pause(ms);
        this.ctx.abort("asked");
        return new Response("not reached");
      // Two transactions in the line. The event goes on after the second.
      case "/two": {
        const first = this.hold(ms, false);
        const second = storage.transaction(() => pause(10)).then(() => "ran", (e) => e.message);
        await first;
        return new Response(await second);
      }
      // Awaits an entrypoint call that nothing settles, and that the host ends in
      // the next turn. `/hold-next` waits for that turn while this one is busy.
      case "/hung":
        this.parked++;
        await pause(ms);
        this.busy = busy();
        await this.ctx.exports.Hung.wait().catch(() => {});
        this.insert("late");
        return new Response("ok");
      // Writes and answers, which waits for the proof of the write.
      case "/write":
        this.parked++;
        await pause(ms);
        this.insert("written");
        return new Response("written");
      case "/hold-next":
        await pause(ms);
        return new Response(await this.hold(Number(param("for", 1000)), false));
      // Leaves a timer behind: the event waits for nothing, until it is ended.
      case "/timer":
        setTimeout(() => {
          this.log.push(this.open ? "timer inside" : "timer outside");
          this.insert("timer");
        }, ms);
        this.parked++;
        await new Promise(() => {});
        return new Response("not reached");
      // Runs for a moment first, so it takes over the timers that are due soon.
      case "/hold-later":
        await pause(100);
        return new Response(await this.hold(wait(1500), false));
      // Holds a transaction open after its answer.
      case "/hold-on":
        this.ctx.waitUntil(this.hold(wait(1500), false));
        return new Response("holds");
      case "/hold":
        return new Response(await this.hold(wait(1500), param("end") === "commit"));
      // A block that goes on after its transaction has ended.
      case "/block":
        await this.ctx.blockConcurrencyWhile(async () => {
          await this.hold(700, false);
          await pause(2500);
          this.log.push("block ends");
        });
        return new Response("block ended");
      // A block of this object, while an accessor on `Array.prototype` offers the
      // name of another one: how much longer than its 100 ms it took, and how often
      // the accessor was handed a value.
      case "/named": {
        const named = `Cell:${this.env.CELL.idFromName(param("other"))}`;
        let handed = 0;
        Object.defineProperty(Array.prototype, 2, {
          configurable: true,
          get: () => named,
          set(value) {
            handed++;
            Object.defineProperty(this, 2, { value, writable: true, enumerable: true, configurable: true });
          },
        });
        try {
          const began = Date.now();
          await this.ctx.blockConcurrencyWhile(() => pause(100));
          return Response.json({ over: Date.now() - began - 100, handed });
        } finally {
          delete Array.prototype[2];
        }
      }
      // Everything a transaction may wait for: it all belongs to it.
      case "/own": {
        const steps = [];
        await storage.transaction(async (t) => {
          await pause(20);
          steps.push("operation");
          await new Promise((resolve) => {
            setTimeout(() => {
              this.insert("timer");
              resolve();
            }, 50);
          });
          steps.push("timer");
          await t.transaction(async () => {
            await pause(20);
            this.insert("nested");
          });
          await storage.transaction(async () => {
            await pause(20);
            this.insert("reentrant");
          });
          steps.push("nested");
          await this.far().invoke(new Writer(this), 50, "callback");
          steps.push("callback");
          const work = pause(50).then(() => this.insert("waitUntil"));
          this.ctx.waitUntil(work);
          await work;
          steps.push("waitUntil");
          await (await this.part().fetch("http://part/?ms=50")).text();
          steps.push("facet");
          await (await this.loaded(50)).text();
          steps.push("loaded");
        });
        return Response.json(steps);
      }
      // Holds a transaction open in a facet, which has a database of its own.
      case "/part":
        return new Response(await (await this.part().fetch(`http://part/?ms=${wait(1500)}`)).text());
      // Settles in its transaction a promise that other work of its own awaits.
      case "/settles-own": {
        let settle;
        const settled = new Promise((resolve) => { settle = resolve; });
        const other = settled.then(() => this.insert("other")).catch((error) => error.message);
        const said = await storage.transaction(async () => {
          settle();
          await pause(100);
          throw new Error("rolled back");
        }).catch((error) => error.message);
        return Response.json([said, await other]);
      }
      // Waits in a transaction for a promise that another object settles, while
      // other work of its own is held back.
      case "/settled-elsewhere": {
        const settled = new Promise((resolve) => { settleElsewhere = resolve; });
        const other = pause(100);
        const call = this.far().settle(1000);
        const said = await storage.transaction(() => settled);
        await Promise.all([other, call]);
        return new Response(said);
      }
      // Waits in a transaction for what only `/provider` gives.
      case "/awaits-provider":
        try {
          await storage.transaction(async (t) => {
            await t.put("uncommitted", 1);
            await new Promise((resolve) => { this.provide = resolve; });
          });
          return new Response("ended");
        } catch (error) {
          return new Response(error.message);
        }
      case "/provider":
        this.parked++;
        await pause(ms);
        this.provide();
        return new Response("provided");
      case "/alarm":
        await storage.setAlarm(Date.now());
        return new Response("set");
      default:
        return new Response("unknown", { status: 404 });
    }
  }

  async alarm() {
    this.parked++;
    await pause(500);
    this.log.push(this.open ? "alarm inside" : "alarm outside");
    this.insert("alarm");
  }
}

export default {
  fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/broken")
      return env.BROKEN.get(env.BROKEN.idFromName("one")).fetch(request);
    if (url.pathname === "/send") {
      return env.JOBS.send(url.searchParams.get("at")).then(() => new Response("sent"));
    }
    const name = url.searchParams.get("cell") ?? "one";
    return env.CELL.get(env.CELL.idFromName(name)).fetch(request);
  },
  async queue(batch, env) {
    const cell = env.CELL.get(env.CELL.idFromName("one"));
    for (const message of batch.messages) {
      await cell.fetch(`http://cell/late?label=queue&at=${message.body}`);
    }
  },
  async email(message, env) {
    const cell = env.CELL.get(env.CELL.idFromName("one"));
    const at = message.headers.get("subject");
    const answer = await cell.fetch(`http://cell/late?label=email&at=${at}`);
    if (!answer.ok) message.setReject(await answer.text());
  },
};
