import { DurableObject, RpcStub, RpcTarget } from "cloudflare:workers";

// The same class twice: once in a Worker that a loader makes, once exported by
// this Worker and never bound, so a facet can take it from `ctx.exports`.
const FACET_CODE = `
  import { DurableObject, RpcTarget, RpcStub } from "cloudflare:workers";
  class Counter extends RpcTarget {
    constructor(state) { super(); this.state = state; }
    async bump() {
      const n = (await this.state.storage.get("n") ?? 0) + 1;
      await this.state.storage.put("n", n);
      return n;
    }
  }
  export class App extends DurableObject {
    async fetch(request) {
      const path = new URL(request.url).pathname;
      if (path.endsWith("/own")) {
        const stub = new RpcStub(new Counter(this.ctx));
        return new Response("own " + await stub.bump());
      }
      if (path.endsWith("/abort-tx")) {
        this.ctx.storage.transaction(async (t) => {
          await t.put("left", 1);
          await new Promise(() => {});
        }).catch(() => {});
        await scheduler.wait(50);
        this.ctx.abort("enough");
        return new Response("unreached");
      }
      if (path.endsWith("/put")) { await this.ctx.storage.put("v", "kept"); return new Response("put"); }
      if (path.endsWith("/get")) return new Response("v " + await this.ctx.storage.get("v"));
      if (path.endsWith("/left")) return new Response("left " + await this.ctx.storage.get("left"));
      return new Response("body " + (await request.text()).length);
    }
    counter() { return new Counter(this.ctx); }
    async callback(cb) { return "cb " + await cb.hit(); }
  }
`;

class Counter extends RpcTarget {
  constructor(state) { super(); this.state = state; }
  async bump() {
    const n = (await this.state.storage.get("n") ?? 0) + 1;
    await this.state.storage.put("n", n);
    return n;
  }
}

export class Inner extends DurableObject {
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path.endsWith("/own")) {
      const stub = new RpcStub(new Counter(this.ctx));
      return new Response("own " + await stub.bump());
    }
    if (path.endsWith("/abort-tx")) {
      this.ctx.storage.transaction(async (t) => {
        await t.put("left", 1);
        await new Promise(() => {});
      }).catch(() => {});
      await scheduler.wait(50);
      this.ctx.abort("enough");
      return new Response("unreached");
    }
    if (path.endsWith("/put")) { await this.ctx.storage.put("v", "kept"); return new Response("put"); }
    if (path.endsWith("/get")) return new Response("v " + await this.ctx.storage.get("v"));
    if (path.endsWith("/left")) return new Response("left " + await this.ctx.storage.get("left"));
    return new Response("not found", { status: 404 });
  }
  counter() { return new Counter(this.ctx); }
}

export class Host extends DurableObject {
  loaded() {
    const worker = this.env.LOADER.get("app-v1", () => ({
      compatibilityDate: "2025-01-01",
      mainModule: "app.js",
      modules: { "app.js": FACET_CODE },
    }));
    return this.ctx.facets.get("loaded", () => ({ class: worker.getDurableObjectClass("App") }));
  }
  inner() {
    return this.ctx.facets.get("inner", () => ({ class: this.ctx.exports.Inner }));
  }
  async fetch(request) {
    const path = new URL(request.url).pathname;
    const facet = path.startsWith("/f/loaded/") ? this.loaded() : this.inner();
    if (path.endsWith("/rpc-target")) {
      const counter = await facet.counter();
      return new Response("counter " + await counter.bump());
    }
    return facet.fetch(request);
  }
}

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/__ready") return new Response("ready");
    if (path.startsWith("/f/")) return env.HOST.getByName("h").fetch(request);
    return new Response("not found", { status: 404 });
  },
};
