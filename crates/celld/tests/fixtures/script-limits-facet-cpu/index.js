// A facet of a loaded Worker with a CPU limit, which runs out of CPU time in
// the middle of a transaction.
import { DurableObject } from "cloudflare:workers";
const CODE = `
  import { DurableObject } from "cloudflare:workers";
  export class App extends DurableObject {
    constructor(ctx, env) { super(ctx, env); ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS rows (v TEXT)"); }
    async fetch(request) {
      const op = new URL(request.url).pathname.split("/")[1];
      const sql = this.ctx.storage.sql;
      if (op === "insert") { sql.exec("INSERT INTO rows VALUES (?)", "x" + Math.random()); return new Response("ok"); }
      if (op === "rows") return Response.json([...sql.exec("SELECT v FROM rows")].map(r => r.v));
      if (op === "spin-tx") this.ctx.storage.transactionSync(() => { sql.exec("INSERT INTO rows VALUES ('IN_TX')"); for (;;) {} });
      return new Response("?");
    }
  }
`;
export class Sup extends DurableObject {
  facet() {
    const worker = this.env.LOADER.get("app", () => ({
      compatibilityDate: "2025-01-01", mainModule: "app.js", modules: { "app.js": CODE },
      limits: { cpuMs: 300 },
    }));
    return this.ctx.facets.get("app", () => ({ class: worker.getDurableObjectClass("App") }));
  }
  async fetch(request) {
    const path = new URL(request.url).pathname;
    try {
      const r = await this.facet().fetch(new Request("http://facet" + path));
      return new Response(await r.text(), { status: r.status });
    } catch (e) { return new Response("threw " + e.message, { status: 500 }); }
  }
}
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    return env.SUP.get(env.SUP.idFromName("s")).fetch(request);
  },
};
