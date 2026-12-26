// An object that calls another object from inside `storage.transaction()`.
import { DurableObject } from "cloudflare:workers";

export class Far extends DurableObject {
  async fetch() {
    return new Response("far");
  }
}

export class Cell extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS rows (label TEXT)");
  }
  insert(label) {
    this.ctx.storage.sql.exec("INSERT INTO rows VALUES (?)", label);
  }
  async call() {
    const far = this.env.FAR.get(this.env.FAR.idFromName("far"));
    return (await far.fetch("http://far/")).text();
  }
  async fetch(request) {
    const path = new URL(request.url).pathname;
    const storage = this.ctx.storage;
    const started = Date.now();
    const answer = async (said) => Response.json({ said, ms: Date.now() - started });
    switch (path) {
      // The call is the only thing in the transaction.
      case "/neither":
        return answer(await storage.transaction(() => this.call()));
      // A write that is committed before the transaction, then the call.
      case "/before":
        this.insert("before");
        return answer(await storage.transaction(() => this.call()));
      // A write inside the transaction, then the call.
      case "/inside":
        return answer(
          await storage.transaction(async () => {
            this.insert("inside");
            return this.call();
          }),
        );
      // The key-value write of `storage.put`, inside the transaction.
      case "/put-inside":
        return answer(
          await storage.transaction(async () => {
            await storage.put("k", 1);
            return this.call();
          }),
        );
      // Both, and a write after the call, still inside.
      case "/both":
        this.insert("before");
        return answer(
          await storage.transaction(async () => {
            this.insert("inside");
            const said = await this.call();
            this.insert("after the call");
            return said;
          }),
        );
      // The same outside a transaction: the call waits for the write.
      case "/outside":
        this.insert("outside");
        return answer(await this.call());
      // A write and a call of the event itself, beside a transaction that
      // writes and calls.
      case "/par":
        return answer(
          await Promise.all([
            storage.transaction(async () => {
              this.insert("tx");
              return this.call();
            }),
            (async () => {
              this.insert("outside");
              return this.call();
            })(),
          ]),
        );
      // Another event calls while the transaction holds uncommitted rows, then
      // the transaction calls.
      case "/race-read":
        return answer(
          await Promise.all([
            storage.transaction(async () => {
              this.insert("tx");
              await new Promise((r) => setTimeout(r, 30));
              return this.call();
            }),
            (async () => {
              await new Promise((r) => setTimeout(r, 10));
              return this.call();
            })(),
          ]),
        );
      case "/race-write":
        return answer(
          await Promise.all([
            storage.transaction(async () => {
              this.insert("tx");
              await new Promise((r) => setTimeout(r, 30));
              return this.call();
            }),
            (async () => {
              await new Promise((r) => setTimeout(r, 10));
              this.insert("outside");
              return this.call();
            })(),
          ]),
        );
      // The transaction and an outside writer inside one block.
      case "/block":
        return answer(
          await this.ctx.blockConcurrencyWhile(async () =>
            Promise.all([
              storage.transaction(async () => {
                this.insert("tx");
                await new Promise((r) => setTimeout(r, 20));
                return this.call();
              }),
              (async () => {
                await this.call();
                this.insert("outside");
                return this.call();
              })(),
            ]),
          ),
        );
      // A write and a call from an alarm-like background event.
      case "/late":
        this.ctx.waitUntil(
          (async () => {
            await new Promise((r) => setTimeout(r, 10));
            this.insert("late");
            await this.call();
          })(),
        );
        return answer(
          await storage.transaction(async () => {
            this.insert("tx");
            await new Promise((r) => setTimeout(r, 40));
            return this.call();
          }),
        );
      // Two requests: this one holds a transaction with a write open for
      // `ms` and then calls.
      case "/hold": {
        const ms = Number(new URL(request.url).searchParams.get("ms") ?? "300");
        return answer(
          await storage.transaction(async () => {
            this.insert("held");
            await new Promise((r) => setTimeout(r, ms));
            return this.call();
          }),
        );
      }
      // This one writes and calls, or only calls, beside it.
      case "/beside": {
        const url = new URL(request.url);
        await new Promise((r) => setTimeout(r, Number(url.searchParams.get("after") ?? "100")));
        if (url.searchParams.get("write") === "1") this.insert("beside");
        return answer(await this.call());
      }
      case "/rows":
        return Response.json(
          [...storage.sql.exec("SELECT label FROM rows ORDER BY rowid")].map((row) => row.label),
        );
    }
    return new Response("not found", { status: 404 });
  }
}

export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname === "/__ready") return new Response("ready");
    return env.CELL.get(env.CELL.idFromName("cell")).fetch(request);
  },
};
