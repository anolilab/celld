// What each call of a KV binding says when it is refused, as data.
const attempt = async (run) => {
  try {
    return { ok: true, value: await run() };
  } catch (error) {
    return { ok: false, name: error?.name, message: String(error?.message) };
  }
};
const now = () => Math.floor(Date.now() / 1000);

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const kv = env.KV;
    const out = {};
    // Names.
    for (const [label, key] of [["empty", ""], ["dot", "."], ["dotdot", ".."], ["longKey", "k".repeat(513)]]) {
      out[`get ${label}`] = await attempt(() => kv.get(key));
      out[`put ${label}`] = await attempt(() => kv.put(key, "v"));
      out[`delete ${label}`] = await attempt(() => kv.delete(key));
      out[`getWithMetadata ${label}`] = await attempt(() => kv.getWithMetadata(key));
      out[`getBulk ${label}`] = await attempt(() => kv.get(["fine", key]));
    }
    out["dots in a longer name"] = await attempt(async () => {
      await kv.put("a.", "1");
      await kv.put("..b", "2");
      await kv.put("a/../b", "3");
      return [await kv.get("a."), await kv.get("..b"), await kv.get("a/../b")];
    });
    // Expiry.
    out["ttl 59"] = await attempt(() => kv.put("t", "v", { expirationTtl: 59 }));
    out["ttl 60"] = await attempt(() => kv.put("t", "v", { expirationTtl: 60 }));
    out["ttl 0"] = await attempt(() => kv.put("t", "v", { expirationTtl: 0 }));
    out["ttl NaN"] = await attempt(() => kv.put("t", "v", { expirationTtl: "x" }));
    out["expiration past"] = await attempt(() => kv.put("e", "v", { expiration: now() - 10 }));
    out["expiration now"] = await attempt(() => kv.put("e", "v", { expiration: now() }));
    out["expiration in 30 s"] = await attempt(() => kv.put("e", "v", { expiration: now() + 30 }));
    out["expiration in 120 s"] = await attempt(() => kv.put("e", "v", { expiration: now() + 120 }));
    // Listing.
    out["list limit 1001"] = await attempt(() => kv.list({ limit: 1001 }));
    out["list limit 1000"] = await attempt(async () => (await kv.list({ limit: 1000 })).list_complete);
    out["list limit 1"] = await attempt(async () => (await kv.list({ limit: 1 })).keys.length);
    out["list bad cursor"] = await attempt(() => kv.list({ cursor: "not a cursor!" }));
    // Reads.
    out["get type bogus"] = await attempt(() => kv.get("a.", "bogus"));
    out["get type number"] = await attempt(() => kv.get("a.", 5));
    out["get type object bogus"] = await attempt(() => kv.get("a.", { type: "bogus" }));
    out["get type text"] = await attempt(() => kv.get("a.", "text"));
    out["get type object"] = await attempt(() => kv.get("a.", { type: "arrayBuffer" }).then((b) => b.byteLength));
    out["bulk metadata"] = await attempt(async () => {
      await kv.put("with", "v", { metadata: { n: 1 } });
      const map = await kv.getWithMetadata(["with", "absent"]);
      return [...map.entries()];
    });
    out["bulk get"] = await attempt(async () => [...(await kv.get(["with", "absent"])).entries()]);
    return Response.json(out);
  },
};
