import { DurableObject } from "cloudflare:workers";

// A facet that leaves a timeout signal behind after it answers, and reports
// whether its listener ran. The same class runs as a class of this script and
// as one a Worker Loader loads.
const CHILD = `
  import { DurableObject } from "cloudflare:workers";
  export class Child extends DurableObject {
    async fetch(request) {
      if (new URL(request.url).pathname === "/arm") {
        AbortSignal.timeout(500).addEventListener("abort", () => {
          this.ctx.storage.kv.put("fired", "yes");
        });
        return new Response("armed");
      }
      return new Response(this.ctx.storage.kv.get("fired") ?? "no");
    }
  }
`;

export class Child extends DurableObject {
  async fetch(request) {
    if (new URL(request.url).pathname === "/arm") {
      AbortSignal.timeout(500).addEventListener("abort", () => {
        this.ctx.storage.kv.put("fired", "yes");
      });
      return new Response("armed");
    }
    return new Response(this.ctx.storage.kv.get("fired") ?? "no");
  }
}

export class Supervisor extends DurableObject {
  facet(kind) {
    if (kind === "own") {
      return this.ctx.facets.get("own", () => ({ class: this.ctx.exports.Child }));
    }
    const worker = this.env.LOADER.get("child-v1", () => ({
      compatibilityDate: "2025-01-01",
      mainModule: "child.js",
      modules: { "child.js": CHILD },
    }));
    return this.ctx.facets.get("loaded", () => ({
      class: worker.getDurableObjectClass("Child"),
    }));
  }

  fetch(request) {
    const [, kind, op] = new URL(request.url).pathname.split("/");
    return this.facet(kind).fetch(new Request(`http://facet/${op}`));
  }
}

export default {
  fetch(request, env) {
    if (new URL(request.url).pathname === "/__ready") {
      return new Response("ready");
    }
    return env.SUPERVISOR.getByName("only").fetch(request);
  },
};
