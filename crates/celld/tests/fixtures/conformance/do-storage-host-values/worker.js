import { DurableObject } from "cloudflare:workers";

// Objects the runtime owns (a key, a stream, a form) cannot be stored in a
// Durable Object, and a key or a form cannot cross an RPC call: each is
// refused with a DataCloneError that names the type, and nothing is written.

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
  formData: () => new FormData(),
  // A key whose prototype was taken away, and an object that only has a key's
  // prototype: the first is still a key, the second never was one.
  keyWithoutPrototype: async () => {
    const key = await crypto.subtle.generateKey({ name: "HMAC", hash: "SHA-256" }, true, ["sign"]);
    Object.setPrototypeOf(key, null);
    return key;
  },
  keyShapedObject: () => Object.create(CryptoKey.prototype),
  signal: () => new AbortController().signal,
};

// What storage keeps of the classes workerd stores, and what it refuses of the
// others. The record is what a read gives back: the class and its content.
const more = {
  blob: [() => new Blob(["hello"], { type: "text/plain" }), async (v) => ({ ctor: v?.constructor?.name, size: v?.size, type: v?.type, text: await v?.text?.() })],
  headers: [() => new Headers({ a: "1", b: "2" }), (v) => ({ ctor: v?.constructor?.name, entries: [...(v ?? [])] })],
  requestWithoutBody: [() => new Request("https://example.com/a?b=1", { headers: { "x-a": "1" } }), (v) => ({ ctor: v?.constructor?.name, url: v?.url, method: v?.method, hasBody: v?.body != null, headers: [...(v?.headers ?? [])] })],
  responseWithoutBody: [() => new Response(null, { status: 201, statusText: "Made", headers: { "x-a": "1" } }), (v) => ({ ctor: v?.constructor?.name, status: v?.status, statusText: v?.statusText, hasBody: v?.body != null, headers: [...(v?.headers ?? [])] })],
  requestWithBody: [() => new Request("https://example.com/", { method: "POST", body: "x" }), () => null],
  responseWithBody: [() => new Response("x"), () => null],
  file: [() => new File(["x"], "x.txt"), () => null],
  url: [() => new URL("https://example.com/"), () => null],
  urlSearchParams: [() => new URLSearchParams("a=1"), () => null],
  event: [() => new Event("x"), () => null],
  textDecoder: [() => new TextDecoder(), () => null],
  textEncoder: [() => new TextEncoder(), (v) => ({ ctor: v?.constructor?.name })],
  messagePort: [() => new MessageChannel().port1, () => null],
  abortController: [() => new AbortController(), () => null],
  error: [() => new RangeError("r"), (v) => ({ ctor: v?.constructor?.name, message: v?.message })],
};

export class Box extends DurableObject {
  echo(value) {
    return value;
  }

  async keep() {
    const storage = this.ctx.storage;
    const out = {};
    for (const [name, [make, describe]] of Object.entries(more)) {
      const stored = await attempt(() => storage.put(`more-${name}`, make()));
      out[name] = { stored };
      if (stored.ok) {
        out[name].back = await attempt(async () => {
          const back = await storage.get(`more-${name}`);
          out[name].description = await describe(back);
        });
      }
    }
    return out;
  }

  async store() {
    const storage = this.ctx.storage;
    const out = {};
    for (const [name, make] of Object.entries(hostValues)) {
      out[name] = {
        single: await attempt(async () => storage.put(`single-${name}`, await make())),
        nested: await attempt(async () => storage.put(`nested-${name}`, { a: [await make()] })),
        batch: await attempt(async () => storage.put({ [`batch-${name}`]: await make() })),
        // Nothing a refused put carried was written.
        written: [...(await storage.list()).keys()].filter((key) => key.endsWith(`-${name}`)),
      };
    }
    // What storage can hold is unchanged.
    await storage.put("plain", { a: [1, "two", new Date(0), new Map([["k", 1]])], b: new Uint8Array([1, 2]) });
    const plain = await storage.get("plain");
    out.plain = { a: plain.a.length, map: [...plain.a[3]], bytes: [...plain.b] };
    return out;
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const box = env.BOX.getByName("a");
    if (url.pathname === "/storage") return Response.json(await box.store());
    if (url.pathname === "/keep") return Response.json(await box.keep());
    if (url.pathname === "/rpc") {
      const out = {};
      for (const name of ["key", "formData"]) {
        out[name] = await attempt(async () => box.echo(await hostValues[name]()));
      }
      return Response.json(out);
    }
    return new Response("not found", { status: 404 });
  },
};
