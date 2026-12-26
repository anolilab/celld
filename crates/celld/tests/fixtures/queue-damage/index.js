// A Queue consumer that writes to a Durable Object, and a dead-letter queue to
// count what the consumer gave up on.
import { DurableObject } from "cloudflare:workers";

export class Cell extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS rows (id INTEGER PRIMARY KEY, body BLOB)");
  }
  put(id) {
    this.ctx.storage.sql.exec(
      "INSERT OR REPLACE INTO rows VALUES (?, ?)",
      id,
      new Uint8Array(900).buffer,
    );
  }
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/put") {
      this.put(Number(url.searchParams.get("id")));
      return new Response("ok");
    }
    return new Response(
      [...this.ctx.storage.sql.exec("SELECT id FROM rows ORDER BY id")].map((row) => row.id).join(","),
    );
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const cell = url.searchParams.get("o") ?? "0";
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/send") {
      await env.Q.send({ cell, id: Number(url.searchParams.get("id")) });
      return new Response("sent");
    }
    if (url.pathname === "/dead-letters") {
      return new Response(String((await env.DEAD.metrics()).backlogCount));
    }
    return env.CELL.get(env.CELL.idFromName(cell)).fetch(request);
  },
  async queue(batch, env) {
    for (const message of batch.messages) {
      const { cell, id } = message.body;
      await env.CELL.get(env.CELL.idFromName(cell)).fetch(`https://cell/put?id=${id}`);
      message.ack();
    }
  },
};
