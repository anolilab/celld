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
        setTimeout(() => this.ctx.storage.put("ran", "old"), 5000);
        await new Promise(() => {});
        break;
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
    return object.fetch(request);
  },
};
