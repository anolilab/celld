// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
import { DurableObject } from "cloudflare:workers";

// What the second of two stalled transactions came to, kept where the object's
// reset cannot clear it.
let stalled = "none";

export class Cell extends DurableObject {
  tx(label, log) {
    return this.ctx.storage
      .transaction(async (t) => {
        log.push(`${label} callback ran`);
        await t.get(label);
        await t.put(label, `${label}-committed`);
      })
      .then(
        () => log.push(`${label} ok`),
        (error) => log.push(`${label} rejected: ${error.message}`),
      );
  }

  async fetch(request) {
    const mode = new URL(request.url).searchParams.get("mode");
    const log = [];
    if (mode === "stall-start") {
      // The first transaction never settles. The second queues behind it.
      stalled = "pending";
      this.ctx.storage.transaction(() => new Promise(() => {})).catch(() => {});
      this.ctx.storage
        .transaction(async (t) => {
          await t.put("second", 1);
        })
        .then(
          () => {
            stalled = "committed";
          },
          (error) => {
            stalled = `rejected: ${error.message}`;
          },
        );
      return new Response("started");
    }
    if (mode === "stall-outcome") return new Response(stalled);
    if (mode === "block-after-queued") {
      // A block called after a queued transaction waits on that transaction.
      const first = this.tx("first", log);
      const second = this.tx("second", log);
      await this.ctx.blockConcurrencyWhile(async () => {
        await second;
      });
      await first;
      const stored = Object.fromEntries(await this.ctx.storage.list());
      return Response.json({ mode, log, stored });
    }
    if (mode === "overlap-then-third") {
      // Two transactions start together; a third starts once the first has
      // settled, while the second still waits for its turn.
      const a = this.tx("a", log);
      const b = this.tx("b", log);
      await a;
      const c = this.tx("c", log);
      await Promise.all([b, c]);
    } else if (mode === "background-settle") {
      // A background job runs one transaction after another while the handler
      // claims its own.
      const job = (async () => {
        await this.tx("stage", log);
        await this.tx("settle", log);
      })();
      this.ctx.waitUntil(job);
      await this.tx("claim-next", log);
      await this.tx("rearm", log);
      await job;
    } else {
      throw new Error(`unknown mode ${mode}`);
    }
    const stored = Object.fromEntries(await this.ctx.storage.list());
    return Response.json({ mode, log, stored });
  }
}

// Each mode runs on its own object, so the two cannot share state.
// The object whose constructor starts a transaction and then takes a block.
export class Starter extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.order = [];
    this.ctx.storage.transaction(async (t) => {
      await t.put("starter", 1);
      await new Promise((resolve) => setTimeout(resolve, 100));
    });
    this.ctx.blockConcurrencyWhile(async () => {
      await new Promise((resolve) => setTimeout(resolve, 400));
      this.order.push("block done");
    });
  }

  async fetch() {
    this.order.push("event ran");
    return Response.json(this.order);
  }
}

// Two events, B already inside the object. B's transaction takes its slot
// behind A's before A's block has begun, and B's callback needs something A
// does only after A's own transaction has returned. B must not run under A's
// gate: A's block would wait for B, and A's transaction for its block.
export class Rider extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.aDone = new Promise((resolve) => {
      this.resolveADone = resolve;
    });
    this.parked = false;
  }

  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/rider/parked") return new Response(String(this.parked));
    if (path === "/rider/b") {
      await new Promise((resolve) => {
        this.unpark = resolve;
        this.parked = true;
      });
      await this.ctx.storage.transaction(async (t) => {
        await this.aDone;
        await t.put("b", 1);
      });
      return new Response("b ok");
    }
    // A takes its slot in the same turn that lets B go on, so B's is behind it.
    this.unpark();
    await this.ctx.storage.transaction(async (t) => {
      await t.put("a", 1);
    });
    this.resolveADone();
    return new Response("a ok");
  }
}

// A plain block holds the gate while another event, already inside, asks for a
// transaction. The block then runs a transaction of its own, which comes later
// in call order but belongs to the event that holds the gate, so it cannot
// wait for the one queued behind the gate.
export class Holder extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.parked = false;
  }

  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/holder/parked") return new Response(String(this.parked));
    if (path === "/holder/b") {
      await new Promise((resolve) => {
        this.unpark = resolve;
        this.parked = true;
      });
      await this.ctx.storage.transaction(async (t) => {
        await t.put("b", 1);
      });
      return new Response("b ok");
    }
    await this.ctx.blockConcurrencyWhile(async () => {
      this.unpark();
      await new Promise((resolve) => setTimeout(resolve, 100));
      await this.ctx.storage.transaction(async (t) => {
        await t.put("held", 1);
      });
    });
    return new Response("held ok");
  }
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// Two events inside the object. B holds the gate by a block and lets A go on;
// A then takes a block of its own that awaits a transaction. Neither may wait
// for the other until the block limit.
export class Pair extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.parked = false;
  }

  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/pair/parked") return new Response(String(this.parked));
    if (path === "/pair/a") {
      // A wakes on timers of its own, so its turns are not B's.
      this.parked = true;
      while (!this.flag) await sleep(10);
      await this.ctx.blockConcurrencyWhile(async () => {
        await this.ctx.storage.transaction(async (t) => {
          await t.put("a", 1);
        });
      });
      return new Response("a ok");
    }
    await this.ctx.blockConcurrencyWhile(async () => {
      this.flag = true;
      await sleep(300);
    });
    return new Response("b ok");
  }
}

// A constructor that starts a transaction and does not await it, with no block.
export class Mig extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.order = [];
    this.ctx.storage
      .transaction(async (t) => {
        await sleep(200);
        await t.put("migrated", 1);
        this.order.push("migration done");
      })
      .catch((error) => this.order.push(`migration failed: ${error.message}`));
  }

  async fetch() {
    this.order.push("event ran");
    return Response.json(this.order);
  }
}

// An event already inside the object parks, then queues a transaction behind
// another event's and answers without waiting for it. `park` is the parked
// event; `hold` lets it go on and starts the transaction it queues behind.
export class Late extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.parked = false;
  }

  async park(waitUntil) {
    await new Promise((resolve) => {
      this.unpark = resolve;
      this.parked = true;
    });
    const second = this.ctx.storage.transaction(async (t) => {
      await t.put("late", 1);
    });
    second.catch(() => {});
    if (waitUntil) this.ctx.waitUntil(second.catch(() => {}));
    return "answered";
  }

  hold() {
    this.unpark();
    this.ctx.storage.transaction(async (t) => {
      await sleep(300);
      await t.put("first", 1);
    });
    return "held";
  }

  async fetch(request) {
    const url = new URL(request.url);
    switch (url.pathname) {
      case "/late/parked":
        return new Response(String(this.parked));
      case "/late/get":
        return Response.json({
          first: (await this.ctx.storage.get("first")) ?? null,
          late: (await this.ctx.storage.get("late")) ?? null,
        });
      case "/late/hold":
        return new Response(this.hold());
      default:
        return new Response(await this.park(url.searchParams.get("wu") === "1"));
    }
  }

  rpcPark(waitUntil) {
    return this.park(waitUntil);
  }

  rpcHold() {
    return this.hold();
  }
}

// Calls run in the order they are made: two transactions, a block, then a
// transaction that rolls back, which must not take the block's writes with it.
export class Order extends DurableObject {
  async fetch() {
    const log = [];
    const tx = (label, fail) =>
      this.ctx.storage
        .transaction(async (t) => {
          log.push(label);
          await t.put(label, 1);
          await sleep(20);
          if (fail) throw new Error("rolled back");
        })
        .catch(() => log.push(`${label} rejected`));
    const a = tx("A", false);
    const b = tx("B", false);
    const c = this.ctx.blockConcurrencyWhile(async () => {
      log.push("C start");
      await this.ctx.storage.put("C", 1);
      await sleep(50);
      log.push("C end");
    });
    const d = tx("D", true);
    await Promise.all([a, b, c, d]);
    return Response.json({ log, c: (await this.ctx.storage.get("C")) ?? null });
  }
}


// What the events of the `Line` object did, in order, kept where the object's
// reset cannot clear it. Every request runs in the one isolate.
const lineLog = [];

// Events inside the object while another holds its gate by a block. Each takes
// a place in the line by a transaction, and the log says which of them ran.
export class Line extends DurableObject {
  tx(name, fail = false) {
    return this.ctx.storage
      .transaction(async (t) => {
        lineLog.push(`${name} ran`);
        await t.put(name, 1);
        if (fail) throw new Error("rolled back");
      })
      .then(
        () => lineLog.push(`${name} ok`),
        () => lineLog.push(`${name} rejected`),
      );
  }

  async fetch(request) {
    const url = new URL(request.url);
    const name = url.searchParams.get("name") ?? "";
    switch (url.pathname) {
      case "/line/state":
        return Response.json({ parked: this.parked ?? 0, log: lineLog });
      case "/line/reset":
        lineLog.length = 0;
        return new Response("reset");
      case "/line/park": {
        // Inside the object until the holder lets go, then takes a place.
        this.parked = (this.parked ?? 0) + 1;
        if (url.searchParams.get("resume") === "1") {
          // Resumed in the holder's own turn, so its call is made there.
          await new Promise((resolve) => (this.resumers ??= []).push(resolve));
        } else {
          while (!this.go) await sleep(10);
        }
        await sleep(Number(url.searchParams.get("after") ?? 0));
        const mode = url.searchParams.get("mode");
        if (mode === "await") {
          await this.tx(name);
          return new Response(`${name} done`);
        }
        const queued = this.tx(name);
        // Answers at once with the transaction still queued.
        if (mode === "wait-until") this.ctx.waitUntil(queued);
        return new Response(`${name} answered`);
      }
      case "/line/hold": {
        // Holds the gate by a block and answers, the block still running.
        this.go = true;
        const ms = Number(url.searchParams.get("ms") ?? 3000);
        const block = this.ctx.blockConcurrencyWhile(async () => {
          lineLog.push("hold start");
          await sleep(ms);
          lineLog.push("hold end");
        });
        for (const resume of this.resumers ?? []) resume();
        // The holder is the event a budget retires while it holds the gate.
        if (url.searchParams.get("mode") === "wait-until") this.ctx.waitUntil(block);
        return new Response("held");
      }
      case "/line/tx":
        await this.tx(name);
        return new Response(`${name} done`);
      case "/line/throw": {
        // A callback that throws gives its place to the next transaction.
        const first = this.tx("first", true);
        const second = this.tx("second");
        await Promise.all([first, second]);
        return Response.json(lineLog);
      }
      default:
        return new Response("unknown", { status: 404 });
    }
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (new URL(request.url).pathname === "/starter") {
      return env.STARTER.get(env.STARTER.idFromName("starter")).fetch(request);
    }
    const path = new URL(request.url).pathname;
    if (path.startsWith("/rider/"))
      return env.RIDER.get(env.RIDER.idFromName("rider")).fetch(request);
    if (path.startsWith("/pair/"))
      return env.PAIR.get(env.PAIR.idFromName("pair")).fetch(request);
    if (path === "/mig")
      return env.MIG.get(env.MIG.idFromName("mig")).fetch(request);
    if (path === "/order")
      return env.ORDER.get(env.ORDER.idFromName("order")).fetch(request);
    if (path.startsWith("/late/")) {
      const stub = env.LATE.get(env.LATE.idFromName(url.searchParams.get("name") ?? "late"));
      if (path === "/late/rpc-park")
        return new Response(await stub.rpcPark(url.searchParams.get("wu") === "1"));
      if (path === "/late/rpc-hold") return new Response(await stub.rpcHold());
      return stub.fetch(request);
    }
    if (path.startsWith("/line/"))
      return env.LINE.get(env.LINE.idFromName("line")).fetch(request);
    if (path.startsWith("/holder/"))
      return env.HOLDER.get(env.HOLDER.idFromName("holder")).fetch(request);
    if (new URL(request.url).pathname === "/__ready") {
      return new Response("ready");
    }
    const mode = new URL(request.url).searchParams.get("mode") ?? "none";
    return env.CELL.get(env.CELL.idFromName(mode)).fetch(request);
  },
};
