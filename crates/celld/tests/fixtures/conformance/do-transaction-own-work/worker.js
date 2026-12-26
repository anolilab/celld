import { DurableObject, RpcStub, RpcTarget } from "cloudflare:workers";

// What an event does beside its own `storage.transaction()`. Each case runs in an
// object of its own and says what the transaction gave, or "limit" for one that
// ended at the limit of 30 seconds, and what is stored afterwards.

// How long work takes that is to outlast the start of a transaction, and how long
// a transaction takes that is to outlast the work.
const WORK = 500;
const LONG = 1200;

const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

class Writer extends RpcTarget {
  constructor(write) {
    super();
    this.write = write;
  }

  run(label) {
    return this.write(label);
  }
}

class Desk extends RpcTarget {
  async work(ms) {
    await pause(ms);
    return "worked";
  }
}

export class Far extends DurableObject {
  async fetch() {
    await pause(WORK);
    return new Response("far");
  }

  desk() {
    return new Desk();
  }

  async callBack(writer, label) {
    await pause(50);
    return await writer.run(label);
  }

  // Keeps the stub, and calls it when this call is over.
  keep(writer, label) {
    const kept = writer.dup();
    this.ctx.waitUntil(pause(200).then(() => kept.run(label)));
  }
}

export class Cell extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS rows (label TEXT)");
  }

  insert(label) {
    this.ctx.storage.sql.exec("INSERT INTO rows VALUES (?)", label);
    return "wrote";
  }

  async stored() {
    const rows = [...this.ctx.storage.sql.exec("SELECT label FROM rows")].map((row) => row.label);
    if ((await this.ctx.storage.get("put")) !== undefined) rows.push("put");
    return rows;
  }

  async run(name, commits, origin) {
    const { storage } = this.ctx;
    const far = this.env.FAR.get(this.env.FAR.idFromName("far"));
    const transaction = (body) =>
      storage.transaction(async () => {
        this.insert("transaction");
        await body();
        if (!commits) throw new Error("rolled back");
        return "committed";
      }).catch((error) => error.message);
    const long = () => transaction(() => pause(LONG));
    const [what, kind] = name.split(" ");
    const desk = kind === "stub" ? await far.desk() : undefined;
    // Work that takes a while, by what it waits for.
    const work = {
      timer: () => pause(WORK),
      fetch: async () => (await fetch(`${origin}/slow`)).text(),
      call: async () => (await far.fetch("http://far/")).text(),
      stub: () => desk.work(WORK),
    };
    switch (what) {
      // A write of the same turn.
      case "beside-sql":
        return (await Promise.all([long(), this.insert("beside")]))[0];
      case "beside-put":
        return (await Promise.all([long(), storage.put("put", 1)]))[0];
      // A write that comes while the transaction is open.
      case "branch":
      case "branch-put": {
        const branch = async () => {
          await work[kind]();
          if (what === "branch") this.insert("beside");
          else await storage.put("put", 1);
        };
        return (await Promise.all([long(), branch()]))[0];
      }
      case "branch-transaction": {
        const branch = async () => {
          await pause(WORK);
          await storage.transaction(async () => this.insert("beside"));
        };
        return (await Promise.all([long(), branch()]))[0];
      }
      // A timer that nothing waits for.
      case "timer-callback": {
        let ran;
        const callback = new Promise((resolve) => { ran = resolve; });
        setTimeout(() => ran(this.insert("beside")), WORK);
        const said = await long();
        await callback;
        return said;
      }
      // Work that a transaction left behind, beside the next one.
      case "left-behind": {
        let left;
        await storage.transaction(async () => {
          left = pause(WORK).then(() => this.insert("beside"));
        });
        const said = await long();
        await left;
        return said;
      }
      // Work of the block around the transaction.
      case "block":
        return await this.ctx.blockConcurrencyWhile(async () => {
          const branch = pause(WORK).then(() => this.insert("beside"));
          const said = await long();
          await branch;
          return said;
        });
      // Work from before the transaction that it awaits.
      case "awaits": {
        const pending = work[kind]();
        return await transaction(() => pending);
      }
      case "awaits-write": {
        const pending = work[kind]().then(() => this.insert("before"));
        return await transaction(() => pending);
      }
      case "awaits-in-block":
        return await this.ctx.blockConcurrencyWhile(() => {
          const pending = pause(WORK);
          return transaction(() => pending);
        });
      case "awaits-callback": {
        const callback = new Promise((resolve) => setTimeout(resolve, WORK));
        return await transaction(() => callback);
      }
      case "awaits-piped-body": {
        const { body } = await fetch(`${origin}/drip`);
        const reader = body.pipeThrough(new TransformStream()).getReader();
        await reader.read();
        return await transaction(() => this.drain(reader));
      }
      case "calls-older-stub": {
        const stub = new RpcStub(new Writer((label) => this.insert(label)));
        return await transaction(() => stub.run("stub"));
      }
      // What a transaction can wait for.
      case "awaits-finished": {
        const pending = pause(10);
        await pause(100);
        return await transaction(() => pending);
      }
      case "awaits-get": {
        const pending = storage.get("nothing");
        return await transaction(() => pending);
      }
      case "reads-body": {
        const { body } = await fetch(`${origin}/drip`);
        const reader = body.getReader();
        await reader.read();
        return await transaction(() => this.drain(reader));
      }
      case "calls-older-desk": {
        const desk = await far.desk();
        return await transaction(() => desk.work(50));
      }
      case "passes-stub":
        return await transaction(() =>
          far.callBack(new Writer((label) => this.insert(label)), "stub"));
      case "leaves-stub":
        return await transaction(async () => {
          let called;
          const call = new Promise((resolve) => { called = resolve; });
          await far.keep(new Writer((label) => called(this.insert(label))), "stub");
          await call;
        });
      case "starts-all-inside":
        return await transaction(async () => {
          await Promise.all([
            pause(20),
            work.fetch(),
            work.call(),
            storage.get("nothing"),
            storage.transaction(async () => {
              await pause(20);
              this.insert("nested");
            }),
          ]);
          setTimeout(() => this.insert("timer"), 20);
          await pause(150);
        });
    }
    throw new Error(`no case ${name}`);
  }

  async drain(reader) {
    while (!(await reader.read()).done);
  }
}

// The cases that end with a commit and with a rollback, and those that end one way.
// The ones with a stub are few enough for one isolate, which a stub cannot leave
// in celld.
const others = ["timer", "fetch", "call"];
const tables = {
  "/stubs": {
    both: ["branch stub", "leaves-stub", "passes-stub"],
    once: ["awaits stub", "awaits-write stub", "calls-older-desk", "calls-older-stub"],
  },
  "/table": {
    both: [
      "beside-sql",
      "beside-put",
      ...others.map((kind) => `branch ${kind}`),
      "branch-put timer",
      "branch-transaction",
      "timer-callback",
      "left-behind",
      "block",
      "starts-all-inside",
    ],
    once: [
      ...others.map((kind) => `awaits ${kind}`),
      ...others.map((kind) => `awaits-write ${kind}`),
      "awaits-in-block",
      "awaits-callback",
      "awaits-piped-body",
      "awaits-finished",
      "awaits-get",
      "reads-body",
    ],
  },
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/slow") return pause(WORK).then(() => new Response("slow"));
    if (url.pathname === "/drip") {
      let left = 4;
      return new Response(new ReadableStream({
        async pull(controller) {
          await pause(50);
          if (left-- === 0) controller.close();
          else controller.enqueue(new TextEncoder().encode("drop"));
        },
      }));
    }
    const { both, once } = tables[url.pathname];
    const cases = [
      ...both.flatMap((name) => [
        [`${name}, commit`, name, true],
        [`${name}, rollback`, name, false],
      ]),
      ...once.map((name) => [name, name, true]),
    ];
    const table = await Promise.all(cases.map(async ([key, name, commits]) => {
      const cell = () => env.CELL.get(env.CELL.idFromName(key));
      // In celld the event goes on after the reset, and gives the error itself.
      const said = await cell().run(name, commits, url.origin).catch((error) => error.message);
      const limit = said.includes("waited for too long");
      return [key, [limit ? "limit" : said, ...await cell().stored()]];
    }));
    return Response.json(Object.fromEntries(table));
  },
};
