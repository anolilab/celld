import { DurableObject } from "cloudflare:workers";

const tick = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class Cell extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.schema();
  }
  schema() {
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS rows (id INTEGER PRIMARY KEY, kb INTEGER, body BLOB)");
    sql.exec("CREATE TABLE IF NOT EXISTS big (id INTEGER PRIMARY KEY, body BLOB)");
  }
  blob(kb) {
    return new Uint8Array(kb * 1024).fill(kb & 255).buffer;
  }
  async fetch(request) {
    const url = new URL(request.url);
    const id = Number(url.searchParams.get("id"));
    const kb = Number(url.searchParams.get("kb") ?? "1");
    const n = Number(url.searchParams.get("n") ?? "1");
    const storage = this.ctx.storage;
    const sql = storage.sql;
    const row = () => sql.exec("INSERT OR REPLACE INTO rows VALUES (?, ?, ?)", id, 1, this.blob(1));
    const bulk = () => {
      for (let part = 0; part * 1800 < kb; part++) {
        sql.exec("INSERT OR REPLACE INTO big VALUES (?, ?)", part, this.blob(Math.min(1800, kb)));
      }
    };
    switch (url.pathname) {
      case "/put":
        row();
        return new Response("ok");
      // An import: transactions back to back, each larger than the
      // 1000-page autocheckpoint of the object's own connection.
      case "/bulk":
        for (let i = 0; i < n; i++) storage.transactionSync(bulk);
        row();
        return new Response("ok");
      // An import that prepares its rows inside the transaction: 5.4 MB and
      // some work for each commit.
      case "/import":
        for (let i = 0; i < n; i++) {
          storage.transactionSync(() => {
            sql.exec("DELETE FROM big WHERE id = 0");
            for (let part = 0; part * 1800 < kb; part++) {
              const body = new Uint8Array(1800 * 1024);
              let x = id + i;
              for (let j = 0; j < 10_000_000; j++) {
                x = (Math.imul(x, 1103515245) + 12345) | 0;
                body[j % body.length] = x >>> 16;
              }
              sql.exec("INSERT OR REPLACE INTO big VALUES (?, ?)", part, body.buffer);
            }
          });
        }
        row();
        return new Response("ok");
      // The same, giving the event loop back between two transactions.
      case "/bulkasync":
        for (let i = 0; i < n; i++) {
          storage.transactionSync(bulk);
          await tick(0);
        }
        row();
        return new Response("ok");
      // A transaction that spills into the log and rolls back, with no write
      // after it: the log ends in frames that no commit follows.
      case "/spill":
        try {
          storage.transactionSync(() => {
            bulk();
            throw new Error("rolled back");
          });
        } catch {}
        return new Response("ok");
      case "/rollback":
        try {
          storage.transactionSync(() => {
            bulk();
            throw new Error("rolled back");
          });
        } catch {}
        row();
        return new Response("ok");
      case "/transaction":
        try {
          await storage.transaction(async (txn) => {
            await txn.put("k" + (id % 7), "v".repeat(1000));
            await tick(1200);
            if (id % 2) throw new Error("rolled back");
          });
        } catch {}
        row();
        return new Response("ok");
      case "/ddl":
        sql.exec(`CREATE TABLE IF NOT EXISTS extra${id} (v)`);
        sql.exec(`DROP TABLE extra${id}`);
        row();
        return new Response("ok");
      case "/deleteall":
        await storage.deleteAll();
        this.schema();
        row();
        return new Response("ok");
      default:
        return new Response([...sql.exec("SELECT id FROM rows ORDER BY id")].map((r) => r.id).join(","));
    }
  }
}

export default {
  fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    return env.CELL.get(env.CELL.idFromName(url.searchParams.get("o") ?? "0")).fetch(request);
  },
};
