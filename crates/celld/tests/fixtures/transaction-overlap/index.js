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

export default {
  fetch(request, env) {
    if (new URL(request.url).pathname === "/starter") {
      return env.STARTER.get(env.STARTER.idFromName("starter")).fetch(request);
    }
    if (new URL(request.url).pathname === "/__ready") {
      return new Response("ready");
    }
    const mode = new URL(request.url).searchParams.get("mode") ?? "none";
    return env.CELL.get(env.CELL.idFromName(mode)).fetch(request);
  },
};
