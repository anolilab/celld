import { DurableObject } from "cloudflare:workers";

// The runtime marks what it sends over RPC and into storage with keys of its
// own: `__celld$stub`, `__celld$do` and the like. A key a script wrote that
// spells one of them would be taken for the runtime's, so a value that has to
// be rewritten on its way (it carries a function, a stub) is refused when one
// of its objects has such a key. A value that is plain data all through is
// not rewritten and keeps every key it has.

const KEYS = [
  "__celld$stub", "__celld$svc", "__celld$do", "__celld$hdr", "__celld$blob",
  "__celld$req", "__celld$res", "__celld$rs", "__celld$ws", "__celld$sig", "__celld$disp",
];

// What a call did, as text: "ok" or the error name. A call that answers with a
// stub is not looked into.
const outcome = async (run) => {
  try {
    await run();
    return "ok";
  } catch (error) {
    return error.name;
  }
};

// A value the runtime has to rewrite (`thing` is a function, or a stub of a
// Durable Object that storage can keep) with a reserved key on one object: at
// the top, nested, inside an array, and on an array itself.
const shapes = (key, thing) => ({
  top: () => ({ thing, [key]: 1, t: "x" }),
  nested: () => ({ inner: { thing, deeper: { [key]: 1 } } }),
  inArray: () => [{ thing }, { [key]: 1 }],
  onArray: () => {
    const array = [thing];
    array[key] = 1;
    return array;
  },
});

export class Box extends DurableObject {
  echo(value) {
    return value;
  }

  // A reply that holds a function and a reserved key.
  reply(key) {
    return shapes(key, () => {}).top();
  }

  // A stub of a Durable Object makes the value one the storage rewrites.
  async store(key, shape) {
    const stub = this.env.BOX.getByName("other");
    await this.ctx.storage.put("k", shapes(key, stub)[shape]());
  }

  async storePlain(key) {
    await this.ctx.storage.put("p", { [key]: "kept", also: [1, 2] });
    return await this.ctx.storage.get("p");
  }

  async read() {
    return (await this.ctx.storage.get("k")) ?? null;
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const box = env.BOX.getByName("a");
    const out = {};
    for (const key of KEYS) {
      const result = {};
      for (const [shape, make] of Object.entries(shapes(key, () => {}))) {
        result[`argument.${shape}`] = await outcome(() => box.echo(make()));
        result[`storage.${shape}`] = await outcome(() => box.store(key, shape));
      }
      result.reply = await outcome(() => box.reply(key));
      result.plain = await box.storePlain(key);
      out[key] = result;
    }
    // Nothing a refused store carried is left behind.
    out.left = await box.read();
    // A plain value, and an ordinary function-bearing one, still cross.
    const value = await box.echo({ a: [1, { b: 2 }], fn: () => 1 });
    out.ordinary = [value.a, typeof value.fn];
    return Response.json(out);
  },
};
