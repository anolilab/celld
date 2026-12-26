// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
import { DurableObject, RpcTarget } from "cloudflare:workers";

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
        const after = Number(url.searchParams.get("after") ?? 0);
        if (after > 0) await sleep(after);
        const mode = url.searchParams.get("mode");
        if (mode === "await") {
          await this.tx(name);
          return new Response(`${name} done`);
        }
        if (mode === "await-wait-until") {
          const queued = this.tx(name);
          this.ctx.waitUntil(queued);
          await queued;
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

// What the events of the `Nest` object did, in order.
const nestLog = [];

// A callback the block of `Nest` hands to another object, which calls it back.
class Callback extends RpcTarget {
  constructor(ctx) {
    super();
    this.ctx = ctx;
  }

  async run() {
    await this.ctx.storage.transaction(async (t) => {
      nestLog.push("callback ran");
      await t.put("callback", 1);
    });
    return "ran";
  }
}

// Another object, which opens a transaction of its own and calls back.
export class Far extends DurableObject {
  async invoke(target) {
    return await target.run();
  }

  async tx() {
    await this.ctx.storage.transaction(async (t) => {
      await t.put("far", 1);
    });
    return "far";
  }
}

// Calls that nest under a block or a transaction, and events one resumes from
// its own turn.
export class Nest extends DurableObject {
  async tx(name, ms = 0) {
    await this.ctx.storage.transaction(async (t) => {
      nestLog.push(`${name} ran`);
      await t.put(name, 1);
      await sleep(ms);
      nestLog.push(`${name} end`);
    });
  }

  // Waits until another event resumes it, from that event's turn.
  parkUntilResumed() {
    return new Promise((resolve) => {
      (this.resumers ??= []).push(resolve);
    });
  }

  resumeAll() {
    for (const resume of this.resumers ?? []) resume();
  }

  async parkUntilGo() {
    this.parked = (this.parked ?? 0) + 1;
    while (!this.go) await sleep(10);
  }

  async fetch(request) {
    const url = new URL(request.url);
    const far = () => this.env.FAR.get(this.env.FAR.idFromName("far"));
    switch (url.pathname) {
      case "/nest/log":
        return Response.json({ log: nestLog, parked: this.parked ?? 0 });
      case "/nest/method":
        await this.ctx.blockConcurrencyWhile(() => this.tx("method"));
        return new Response("ok");
      case "/nest/far":
        await this.ctx.storage.transaction(async (t) => {
          await far().tx();
          await t.put("near", 1);
        });
        return new Response("ok");
      case "/nest/wait-until":
        await this.ctx.blockConcurrencyWhile(async () => {
          const tx = this.tx("wait-until");
          this.ctx.waitUntil(tx);
          await tx;
        });
        return new Response("ok");
      // A transaction hands out a callback that opens a transaction.
      case "/nest/tx-callback":
        await this.ctx.storage.transaction(async (t) => {
          await t.put("outer", 1);
          await far().invoke(new Callback(this.ctx));
        });
        await this.ctx.storage.transaction(async (t) => {
          await t.put("after", 1);
        });
        return Response.json(Object.fromEntries(await this.ctx.storage.list()));
      case "/nest/callback":
        await this.ctx.blockConcurrencyWhile(async () => {
          await far().invoke(new Callback(this.ctx));
        });
        return new Response("ok");
      // Resumed by `/nest/resume`, so the call is made in that event's turn.
      case "/nest/a-tx": {
        this.parked = (this.parked ?? 0) + 1;
        await this.parkUntilResumed();
        await this.tx("a", 400);
        return new Response("a ok");
      }
      case "/nest/a-job": {
        this.parked = (this.parked ?? 0) + 1;
        await this.parkUntilResumed();
        // The job starts outside the block and opens its transaction inside it.
        const job = (async () => {
          await sleep(100);
          await this.tx("job");
        })();
        await this.ctx.blockConcurrencyWhile(() => job);
        return new Response("a ok");
      }
      case "/nest/a-wait-until": {
        this.parked = (this.parked ?? 0) + 1;
        await this.parkUntilResumed();
        await this.ctx.blockConcurrencyWhile(async () => {
          const tx = this.tx("a-wait-until");
          this.ctx.waitUntil(tx);
          await tx;
        });
        return new Response("a ok");
      }
      case "/nest/resume":
        this.resumeAll();
        // The resuming event keeps running, so its turns are not idle ones.
        await sleep(Number(url.searchParams.get("stay") ?? 0));
        return new Response("resumed");
      case "/nest/b-tx":
        this.resumeAll();
        await sleep(100);
        await this.tx("b");
        return new Response("b ok");
      // A waiter inside the object, and what ends the object under it.
      case "/nest/waiter":
        await this.parkUntilGo();
        try {
          await this.tx("waiter");
          return new Response("waiter ok");
        } catch (error) {
          return new Response(`waiter failed: ${error.message}`);
        }
      case "/nest/aborter":
        await this.parkUntilGo();
        // After the waiter has taken its place.
        await sleep(300);
        this.ctx.abort("a third event aborted");
        return new Response("aborted");
      case "/nest/hold-then-abort":
        this.go = true;
        this.ctx.blockConcurrencyWhile(async () => {
          await sleep(300);
          this.ctx.abort("the holder aborted");
          await sleep(10_000);
        });
        return new Response("held");
      // A stub another event mints during this block does not belong to it.
      case "/nest/x-hold":
        this.go = true;
        await this.ctx.blockConcurrencyWhile(async () => {
          nestLog.push("x start");
          await sleep(600);
          nestLog.push("x end");
        });
        return new Response("x ok");
      case "/nest/y-callback":
        await this.parkUntilGo();
        await sleep(100);
        await far().invoke(new Callback(this.ctx));
        return new Response("y ok");
      case "/nest/hold":
        this.go = true;
        this.ctx.blockConcurrencyWhile(() => sleep(8000));
        return new Response("held");
      // A block waits for a transaction another event starts after it began.
      case "/nest/other-tx":
        await this.parkUntilGo();
        this.otherTx = this.tx("other");
        this.otherTx.catch(() => {});
        return new Response("other started");
      case "/nest/block-awaits-other":
        this.go = true;
        try {
          await this.ctx.blockConcurrencyWhile(async () => {
            while (!this.otherTx) await sleep(10);
            await this.otherTx;
          });
          return new Response("block ok");
        } catch (error) {
          return new Response(`block failed: ${error.message}`);
        }
      default:
        return new Response("unknown", { status: 404 });
    }
  }
}

// An object whose constructor takes two places in the line: a slow block that
// counts, and a second one behind it. A client that goes while the first runs
// must neither rebuild the object nor run the first block twice.
let slowBuilds = 0;
export class Slow extends DurableObject {
  constructor(state, env) {
    super(state, env);
    slowBuilds++;
    this.ctx.blockConcurrencyWhile(async () => {
      await sleep(1500);
      const count = (await this.ctx.storage.get("count")) ?? 0;
      await this.ctx.storage.put("count", count + 1);
    });
    this.ctx.blockConcurrencyWhile(async () => {
      await this.ctx.storage.put("second", 1);
    });
  }

  async fetch() {
    return Response.json({
      builds: slowBuilds,
      count: (await this.ctx.storage.get("count")) ?? null,
      second: (await this.ctx.storage.get("second")) ?? null,
    });
  }
}

// Handles of the objects this class built, kept where a reset cannot clear them.
const staleCtxs = [];
export class Stale extends DurableObject {
  constructor(state, env) {
    super(state, env);
    staleCtxs.push(this.ctx);
  }

  async fetch(request) {
    switch (new URL(request.url).pathname) {
      case "/stale/abort":
        this.ctx.abort("reset by the test");
        return new Response("aborted");
      case "/stale/abort-in-transaction":
        await this.ctx.storage.transaction(async (t) => {
          await t.put("uncommitted", 1);
          this.ctx.abort("inside a transaction");
        });
        return new Response("not reached");
      case "/stale/abort-in-nested-transaction":
        await this.ctx.storage.transaction(async (t) => {
          await t.put("uncommitted-outer", 1);
          await t.transaction(async (inner) => {
            await inner.put("uncommitted", 1);
            this.ctx.abort("inside a nested transaction");
          });
        });
        return new Response("not reached");
      case "/stale/read":
        return Response.json({
          uncommitted: (await this.ctx.storage.get("uncommitted")) ?? null,
          outer: (await this.ctx.storage.get("uncommitted-outer")) ?? null,
        });
      case "/stale/write": {
        // A write of the object that was reset must not reach this one.
        const old = staleCtxs[0];
        const outcomes = {};
        for (const [name, run] of [
          ["put", () => old.storage.put("stale", 1)],
          ["kv", () => old.storage.kv.put("stale-kv", 1)],
          ["get", () => old.storage.get("stale")],
          ["sql", () => old.storage.sql.exec("select 1")],
        ]) {
          try {
            await run();
            outcomes[name] = "returned";
          } catch (error) {
            outcomes[name] = error.message;
          }
        }
        await this.ctx.storage.put("other", 1);
        return Response.json({
          outcomes,
          same: staleCtxs[0] === this.ctx,
          stale: (await this.ctx.storage.get("stale")) ?? null,
          staleKv: (await this.ctx.storage.get("stale-kv")) ?? null,
        });
      }
      default:
        return new Response("unknown", { status: 404 });
    }
  }
}

// What the old callbacks of the `Reset` object did, where its reset cannot clear it.
const resetLog = [];

// A callback of the `Reset` object that another object calls. It starts a
// transaction that nothing ends and does not wait for it, so the call is over
// while the transaction is open, and the event that called drives its limit.
class Opener extends RpcTarget {
  constructor(ctx) {
    super();
    this.ctx = ctx;
  }

  async run() {
    this.ctx.storage
      .transaction(async (t) => {
        await t.put("opened", 1);
        await new Promise(() => {});
      })
      .catch((error) => resetLog.push(`opened rejected: ${error.message}`));
    await sleep(100);
    return "opened";
  }
}

// Objects that reset while a transaction is open on their connection: a
// transaction past its limit, a holder retired at its budget, a block that
// failed after it started one, and a `process.exit` inside one. What the object
// that replaces it reads and commits must not depend on the old callback.
export class Reset extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    const note = (text) => resetLog.push(text);
    switch (url.pathname) {
      case "/reset/state":
        return Response.json({
          values: Object.fromEntries(await this.ctx.storage.list()),
          log: resetLog,
        });
      case "/reset/commit":
        await this.ctx.storage.transaction(async (t) => {
          await t.put("next", 1);
        });
        return new Response("ok");
      // The next event of the object: it starts a transaction, writes, and then
      // rolls it back after the old callback has had its time to settle.
      case "/reset/replacement":
        try {
          await this.ctx.storage.transaction(async (t) => {
            await t.put("n1", 1);
            await sleep(Number(url.searchParams.get("ms") ?? 2000));
            throw new Error("the replacement rolls back");
          });
        } catch {}
        return new Response("done");
      case "/reset/limit":
        // Answers at once; its transaction writes and never settles in time.
        this.ctx.storage
          .transaction(async (t) => {
            await t.put("limit", 1);
            await sleep(31_000);
            note("limit settled");
          })
          .catch((error) => note(`limit rejected: ${error.message}`));
        return new Response("started");
      case "/reset/held":
        // The holder is retired at its budget while its transaction is open.
        this.ctx.waitUntil(
          this.ctx.storage.transaction(async (t) => {
            await t.put("held", 1);
            // Nothing ends this wait, so nothing but the object's reset can end
            // the transaction.
            await new Promise(() => {});
          }),
        );
        return new Response("held");
      case "/reset/failed-block":
        this.ctx
          .blockConcurrencyWhile(async () => {
            // Nested: a transaction the block starts and does not await.
            this.ctx.storage
              .transaction(async (t) => {
                await t.put("inner", 1);
                await sleep(500);
                note("inner settled");
              })
              .catch((error) => note(`inner rejected: ${error.message}`));
            throw new Error("the block failed");
          })
          .catch(() => {});
        return new Response("started");
      case "/reset/callback": {
        const far = this.env.FAR.get(this.env.FAR.idFromName("far"));
        return new Response(await far.invoke(new Opener(this.ctx)));
      }
      case "/reset/exit":
        await this.ctx.storage.transaction(async (t) => {
          await t.put("exit", 1);
          process.exit(1);
        });
        return new Response("not reached");
      default:
        return new Response("unknown", { status: 404 });
    }
  }
}

// Its first instance throws in the constructor, after it asked for a put and two
// transactions. The second one is served, and reports what is stored
// once the callbacks of the first have had their time to settle.
const thrownLog = [];
export class Thrown extends DurableObject {
  constructor(state, env) {
    super(state, env);
    thrownLog.push("built");
    if (thrownLog.length > 1) return;
    const { storage } = this.ctx;
    storage.put("queued", 1);
    const migrate = (name) =>
      storage
        .transaction(async (t) => {
          thrownLog.push(`${name} ran`);
          await t.put(name, 1);
          await sleep(300);
        })
        .catch(() => {});
    migrate("first");
    migrate("second");
    throw new Error("the constructor threw");
  }

  async fetch() {
    await this.ctx.storage.transaction(async (t) => {
      await t.put("next", 1);
    });
    await sleep(1000);
    return Response.json({
      values: Object.fromEntries(await this.ctx.storage.list()),
      log: thrownLog,
    });
  }
}

// Its first instance throws in the constructor, after it asked for a block that
// takes long. The second one is served, and reports whether that block ran.
const thrownBlockLog = [];
export class ThrownBlock extends DurableObject {
  constructor(state, env) {
    super(state, env);
    thrownBlockLog.push("built");
    if (thrownBlockLog.length > 1) return;
    this.ctx.blockConcurrencyWhile(async () => {
      thrownBlockLog.push("the block ran");
      await sleep(20_000);
    }).catch(() => {});
    throw new Error("the constructor threw");
  }

  fetch() {
    return Response.json(thrownBlockLog);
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
    if (path.startsWith("/reset/"))
      return env.RESET.get(env.RESET.idFromName("reset")).fetch(request);
    if (path === "/thrown")
      return env.THROWN.get(env.THROWN.idFromName("thrown")).fetch(request);
    if (path === "/thrown-block")
      return env.THROWN_BLOCK.get(env.THROWN_BLOCK.idFromName("thrown")).fetch(request);
    if (path.startsWith("/slow/"))
      return env.SLOW.get(env.SLOW.idFromName("slow")).fetch(request);
    if (path.startsWith("/stale/"))
      return env.STALE.get(env.STALE.idFromName("stale")).fetch(request);
    if (path.startsWith("/nest/"))
      return env.NEST.get(env.NEST.idFromName("nest")).fetch(request);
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
