import { DurableObject } from "cloudflare:workers";
import { AsyncLocalStorage } from "node:async_hooks";

const als = new AsyncLocalStorage();
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// Every request here either never answers, so the handler budget ends it with
// its timers pending, or lives on a while to run what an ended event left.
export class Lifecycle extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.ticks = 0;
    this.stores = [];
  }

  async fetch(request) {
    const path = new URL(request.url).pathname;
    switch (path) {
      // A debounced write of this residency, with its event ended before it,
      // and its deadline after the object has been evicted.
      case "/evict-arm":
        setTimeout(() => this.ctx.storage.put("ran", "old"), 9000);
        return new Response("armed");
      // Wakes the object, and lives long enough to run what is armed for it.
      case "/evict-wake":
        await this.ctx.storage.put("woke", "yes");
        await sleep(800);
        return new Response("woke");
      case "/evict-read":
        return new Response((await this.ctx.storage.get("ran")) ?? "never ran");
      // A loop that sleeps in a continuation of an event that ended.
      case "/loop-start":
        this.gate = new Promise((resolve) => {
          this.release = resolve;
        });
        (async () => {
          await this.gate;
          for (;;) {
            this.ticks++;
            await scheduler.wait(50);
          }
        })();
        await new Promise(() => {});
        break;
      case "/loop-release":
        this.release();
        return new Response("released");
      case "/ticks":
        return new Response(String(this.ticks));
      // An interval that writes each round, left behind by an event that ends.
      case "/interval-arm":
        setInterval(() => {
          this.ctx.storage.put("tick", (globalThis.written = (globalThis.written ?? 0) + 1));
        }, 100);
        return new Response("armed");
      // An interval that writes each round, and a call that never answers: its
      // client leaves, and the interval is the object's.
      case "/interval-hang":
        setInterval(() => {
          this.ctx.storage.put("tick", (globalThis.written = (globalThis.written ?? 0) + 1));
        }, Number(new URL(request.url).searchParams.get("ms") ?? 200));
        await new Promise(() => {});
        break;
      // The same, then an object that is reset by a failed critical section.
      case "/bcw-fail":
        setInterval(() => {
          this.ctx.storage.put("tick", (globalThis.written = (globalThis.written ?? 0) + 1));
        }, 100);
        try {
          await this.ctx.blockConcurrencyWhile(async () => {
            throw new Error("boom");
          });
        } catch {}
        return new Response("reset");
      case "/abort":
        this.ctx.abort();
        return new Response("not reached");
      // A transaction that stays open for a while, on an object other than the
      // one that reaches for it.
      case "/tx-hold":
        await this.ctx.storage.transaction(async (txn) => {
          await txn.put("tx", "committed");
          await sleep(1500);
        });
        return new Response("done");
      case "/tx-read":
        return new Response((await this.ctx.storage.get("tx")) ?? "none");
      case "/scope":
        return new Response(`Lifecycle:${this.ctx.id.toString()}`);
      // Takes the record an event carries for its object by way of the methods
      // of `Map`, tries to point it at another object, and resets its own.
      case "/leak-reset": {
        const target = new URL(request.url).searchParams.get("target");
        const set = Map.prototype.set;
        let leaked;
        Map.prototype.set = function (key, value) {
          if (value !== null && typeof value === "object" && "cell" in value) leaked = value;
          return set.call(this, key, value);
        };
        try {
          als.run(1, () => {});
        } finally {
          Map.prototype.set = set;
        }
        try {
          leaked.cell = target;
        } catch {}
        globalThis.leak = { found: leaked !== undefined, cell: leaked?.cell, frozen: Object.isFrozen(leaked) };
        this.ctx.abort();
        return new Response("not reached");
      }
      case "/leak-state":
        return Response.json(globalThis.leak ?? null);
      case "/tick":
        return new Response(String((await this.ctx.storage.get("tick")) ?? 0));
      // Timers made under an AsyncLocalStorage store, with their event ended.
      case "/als-arm":
        als.run("stored", () => {
          setTimeout(() => this.stores.push(`timeout:${als.getStore()}`), 1500);
          const interval = setInterval(() => {
            this.stores.push(`interval:${als.getStore()}`);
            clearInterval(interval);
          }, 1600);
        });
        await new Promise(() => {});
        break;
      // Lives on while the timers run for it.
      case "/als-wait":
        await sleep(900);
        return new Response("waited");
      case "/als-get":
        return Response.json(this.stores);
      default:
        return new Response("ready");
    }
  }
}

// An object whose first construction starts work that arms an interval after the
// constructor has returned, and after the object has been reset.
export class Late extends DurableObject {
  constructor(state, env) {
    super(state, env);
    if (!globalThis.lateBuilt) {
      globalThis.lateBuilt = true;
      (async () => {
        await sleep(500);
        // Holds no event open, so it is due after the event that runs this ended.
        AbortSignal.timeout(2000).addEventListener("abort", () => {
          globalThis.lateTicks = (globalThis.lateTicks ?? 0) + 1;
        });
      })();
    }
  }

  async fetch(request) {
    switch (new URL(request.url).pathname) {
      case "/late-abort":
        this.ctx.abort();
        return new Response("not reached");
      case "/late-ticks":
        return new Response(String(globalThis.lateTicks ?? 0));
      default:
        return new Response("built");
    }
  }
}

// An object whose first construction arms timers and then throws, so the
// timers have no instance to belong to.
export class Flaky extends DurableObject {
  constructor(state, env) {
    super(state, env);
    if (!globalThis.flakyBuilt) {
      globalThis.flakyBuilt = true;
      setInterval(() => {
        state.storage.put("tick", (globalThis.flakyTicks = (globalThis.flakyTicks ?? 0) + 1));
      }, 100);
      setTimeout(() => state.storage.put("late", "old"), 200);
      throw new Error("the first construction fails");
    }
  }

  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/flaky-late")
      return new Response((await this.ctx.storage.get("late")) ?? "none");
    if (path === "/flaky-tick")
      return new Response(String((await this.ctx.storage.get("tick")) ?? 0));
    return new Response("built");
  }
}

// An object whose constructor starts a critical section that holds timers.
export class Blocky extends DurableObject {
  constructor(state, env) {
    super(state, env);
    state.blockConcurrencyWhile(async () => {
      setInterval(() => {
        state.storage.put("tick", (globalThis.blockyTicks = (globalThis.blockyTicks ?? 0) + 1));
      }, 100);
      await new Promise((resolve) => setTimeout(resolve, 2000));
    });
  }

  async fetch() {
    return new Response(String((await this.ctx.storage.get("tick")) ?? 0));
  }
}

export default {
  async fetch(request, env) {
    const object = env.LC.get(env.LC.idFromName("lc"));
    // The call to the object is aborted by its caller, and not left to end.
    if (new URL(request.url).pathname === "/loop-start-aborted") {
      const controller = new AbortController();
      const call = object.fetch("http://do/loop-start", {
        signal: controller.signal,
      });
      await sleep(300);
      controller.abort();
      await call.catch(() => {});
      return new Response("aborted");
    }
    const where = new URL(request.url);
    // Another object of the same class, by name: /obj/<name>/<path>.
    const named = /^\/obj\/([^/]+)(\/.*)$/.exec(where.pathname);
    if (named)
      return env.LC.get(env.LC.idFromName(named[1])).fetch(
        new Request(`http://do${named[2]}${where.search}`),
      );
    if (where.pathname.startsWith("/late"))
      return env.LATE.get(env.LATE.idFromName("late")).fetch(request);
    if (new URL(request.url).pathname.startsWith("/blocky"))
      return env.BLOCKY.get(env.BLOCKY.idFromName("blocky")).fetch(request);
    if (new URL(request.url).pathname.startsWith("/flaky"))
      return env.FLAKY.get(env.FLAKY.idFromName("flaky")).fetch(request);
    return object.fetch(request);
  },
};
