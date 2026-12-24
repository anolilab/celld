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

// B is parked inside the object, then A starts a transaction whose callback
// never settles and B queues a transaction behind it. When A's client hangs up
// A's event is retired with its block still open, and B's queued transaction
// must be rejected then, not at the block limit.
export class Retiree extends DurableObject {
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/retiree/b") {
      await new Promise((resolve) => {
        this.unpark = resolve;
      });
      try {
        await this.ctx.storage.transaction(async (t) => {
          await t.put("b", 1);
        });
        return new Response("committed");
      } catch (error) {
        return new Response(`rejected: ${error.message}`);
      }
    }
    this.unpark();
    await this.ctx.storage.transaction(() => new Promise(() => {}));
    return new Response("unreachable");
  }
}

export default {
  fetch(request, env) {
    if (new URL(request.url).pathname === "/starter") {
      return env.STARTER.get(env.STARTER.idFromName("starter")).fetch(request);
    }
    const path = new URL(request.url).pathname;
    if (path.startsWith("/rider/"))
      return env.RIDER.get(env.RIDER.idFromName("rider")).fetch(request);
    if (path.startsWith("/retiree/"))
      return env.RETIREE.get(env.RETIREE.idFromName("retiree")).fetch(request);
    if (path.startsWith("/holder/"))
      return env.HOLDER.get(env.HOLDER.idFromName("holder")).fetch(request);
    if (new URL(request.url).pathname === "/__ready") {
      return new Response("ready");
    }
    const mode = new URL(request.url).searchParams.get("mode") ?? "none";
    return env.CELL.get(env.CELL.idFromName(mode)).fetch(request);
  },
};
