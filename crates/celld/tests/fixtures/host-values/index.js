import { DurableObject } from "cloudflare:workers";

// Objects the runtime owns have their state out of the reach of the
// serializer, which would write an empty object for one. Each place a value
// is written out (storage, a queue message of content type `v8`, an RPC call
// to another isolate) refuses them with a DataCloneError and writes nothing.

const CHILD = `
  import { WorkerEntrypoint } from "cloudflare:workers";
  export default class extends WorkerEntrypoint {
    echo(value) { return value; }
  }
`;

const attempt = async (run) => {
  try {
    await run();
    return { ok: true };
  } catch (error) {
    return { ok: false, name: error?.name, message: String(error?.message) };
  }
};

const hostValues = {
  key: () => crypto.subtle.generateKey({ name: "HMAC", hash: "SHA-256" }, true, ["sign"]),
  readable: () => new ReadableStream({ start(controller) { controller.close(); } }),
  writable: () => new WritableStream(),
  transform: () => new TransformStream(),
  request: () => new Request("https://example.com/"),
  response: () => new Response("x"),
  headers: () => new Headers({ a: "1" }),
  formData: () => new FormData(),
  blob: () => new Blob(["x"]),
  file: () => new File(["x"], "x.txt"),
  signal: () => new AbortController().signal,
  // A key whose prototype was taken away is still a key.
  keyWithoutPrototype: async () => {
    const key = await crypto.subtle.generateKey({ name: "HMAC", hash: "SHA-256" }, true, ["sign"]);
    Object.setPrototypeOf(key, null);
    return key;
  },
};

export class Box extends DurableObject {
  async store() {
    const storage = this.ctx.storage;
    const out = {};
    for (const [name, make] of Object.entries(hostValues)) {
      out[name] = {
        single: await attempt(async () => storage.put(`single-${name}`, await make())),
        nested: await attempt(async () => storage.put(`nested-${name}`, { a: [await make()] })),
        batch: await attempt(async () => storage.put({ [`batch-${name}`]: await make() })),
        written: [...(await storage.list()).keys()].filter((key) => key.endsWith(`-${name}`)),
      };
    }
    return out;
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/storage") {
      return Response.json(await env.BOX.getByName("a").store());
    }
    if (url.pathname === "/queue") {
      const out = {};
      for (const [name, make] of Object.entries(hostValues)) {
        out[name] = {
          single: await attempt(async () => env.JOBS.send(await make(), { contentType: "v8" })),
          nested: await attempt(async () =>
            env.JOBS.send({ a: [await make()] }, { contentType: "v8" })),
          batch: await attempt(async () =>
            env.JOBS.sendBatch([{ body: await make(), contentType: "v8" }])),
        };
      }
      out.plain = await attempt(() => env.JOBS.send({ a: [1, new Map([["k", 1]])] }, { contentType: "v8" }));
      const { backlogCount } = await env.JOBS.metrics();
      out.backlogCount = backlogCount;
      return Response.json(out);
    }
    if (url.pathname === "/rpc") {
      const child = env.LOADER.get("child", () => ({
        compatibilityDate: "2025-01-01",
        mainModule: "child.js",
        modules: { "child.js": CHILD },
      })).getEntrypoint();
      const out = {};
      for (const name of ["key", "formData", "headers", "blob", "request", "response", "transform"]) {
        out[name] = await attempt(async () => child.echo(await hostValues[name]()));
      }
      out.plain = await attempt(() => child.echo({ a: [1, new Map([["k", 1]])] }));
      return Response.json(out);
    }
    return new Response("not found", { status: 404 });
  },
};
