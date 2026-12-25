import { DurableObject, RpcTarget } from "cloudflare:workers";

const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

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

export class Far extends DurableObject {
  fetch(request) {
    const url = new URL(request.url);
    return pause(Number(url.searchParams.get("ms"))).then(() => new Response("far"));
  }

  invoke(target, ms, label) {
    return target.run(ms, label);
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
          stub: () => this.far().invoke(new Writer(this), ms, label),
        }[param("via", "timer")]();
        // The stub counts itself, once its method runs in this object.
        if (param("via") !== "stub") this.parked++;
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
        if (write === "sync") storage.transactionSync(() => this.insert(label));
        else if (write === "kv") await storage.put("late", 1);
        else if (via !== "stub") this.insert(label);
        return Response.json({ inside, waited: Date.now() - started - ms >= 500 });
      }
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
      // Everything a transaction may wait for: it all belongs to it.
      case "/own": {
        const before = pause(100);
        const steps = [];
        const callback = new Promise((resolve) => {
          setTimeout(() => {
            this.insert("timer");
            resolve();
          }, 150);
        });
        await storage.transaction(async (t) => {
          await pause(20);
          await before;
          steps.push("operation");
          await callback;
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
        });
        return Response.json(steps);
      }
      // Holds a transaction open in a facet, which has a database of its own.
      case "/part":
        return new Response(await (await this.part().fetch(`http://part/?ms=${wait(1500)}`)).text());
      // Inside a plain block, two transactions are queued. The second waits for
      // an operation that its event started before, and that finishes while the
      // first is open.
      case "/behind": {
        const operation = pause(900);
        await pause(200);
        this.parked++;
        const value = await storage.transaction(async () => {
          await operation;
          return "went on";
        });
        return new Response(value);
      }
      case "/first": {
        await this.ctx.blockConcurrencyWhile(() => pause(500));
        return new Response("first");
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
    return env.CELL.get(env.CELL.idFromName("one")).fetch(request);
  },
};
