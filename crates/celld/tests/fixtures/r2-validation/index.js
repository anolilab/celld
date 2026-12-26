// What each call of an R2 binding says when it is refused, as data.
const attempt = async (run) => {
  try {
    return { ok: true, value: await run() };
  } catch (error) {
    return { ok: false, name: error?.name, message: String(error?.message) };
  }
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const r2 = env.BUCKET;
    const out = {};
    // Names.
    for (const [label, key] of [
      ["dot", "."], ["dotdot", ".."], ["dir dot", "a/./b"], ["dir dotdot", "a/../b"],
      ["leading dot segment", "./a"], ["trailing dotdot", "a/.."], ["dots in a name", "a..b"],
      ["hidden", ".hidden"], ["trailing dot", "a."], ["empty", ""], ["long", "k".repeat(1025)],
    ]) {
      out[`put ${label}`] = await attempt(() => r2.put(key, "v"));
      out[`get ${label}`] = await attempt(() => r2.get(key));
      out[`head ${label}`] = await attempt(() => r2.head(key));
      out[`delete ${label}`] = await attempt(() => r2.delete(key));
    }
    out["delete many dots"] = await attempt(() => r2.delete(["fine", "a/../b"]));
    out["multipart dots"] = await attempt(() => r2.createMultipartUpload("a/../b"));
    out["resume dots"] = await attempt(async () => r2.resumeMultipartUpload("a/../b", "id").key);
    // Listing.
    await r2.put("l/1", "1");
    await r2.put("l/2", "2");
    await r2.put("l/3", "3");
    for (const limit of [0, -1, -2, 1, 2, 1000, 1001, 2 ** 31, null, "5", "x", 1.5, NaN]) {
      out[`list limit ${typeof limit} ${String(limit)}`] = await attempt(async () => {
        const page = await r2.list({ prefix: "l/", limit });
        return { keys: page.objects.map((o) => o.key), truncated: page.truncated, cursor: typeof page.cursor };
      });
    }
    // A cursor is opaque: it is a string that the listing hands back, and what
    // is not one names nothing.
    out["list pages"] = await attempt(async () => {
      const first = await r2.list({ prefix: "l/", limit: 2 });
      const second = await r2.list({ prefix: "l/", limit: 2, cursor: first.cursor });
      return {
        first: first.objects.map((o) => o.key),
        truncated: first.truncated,
        second: second.objects.map((o) => o.key),
        secondTruncated: second.truncated,
        plainKey: first.cursor === "l/2",
      };
    });
    for (const cursor of ["l/1", "l/2", "not a cursor", "celld-r2-cursor-v1.!!!", "celld-r2-cursor-v1.", "", "x".repeat(5000)]) {
      out[`list cursor ${cursor.slice(0, 24)}`] = await attempt(async () => {
        const page = await r2.list({ prefix: "l/", cursor });
        return { keys: page.objects.map((o) => o.key), truncated: page.truncated };
      });
    }
    // A cursor that a page answered with, and one made by hand from the same key.
    out["list cursor made by hand"] = await attempt(async () => {
      const first = await r2.list({ prefix: "l/", limit: 1 });
      const prefix = "celld-r2-cursor-v1.";
      const made = prefix + btoa("l/1").replaceAll("+", "-").replaceAll("/", "_").replaceAll("=", "");
      const page = await r2.list({ prefix: "l/", cursor: made });
      return { sameCursor: made === first.cursor, keys: page.objects.map((o) => o.key), prefix };
    });
    out["list cursor number"] = await attempt(() => r2.list({ prefix: "l/", cursor: 5 }));
    out["list prefix number"] = await attempt(() => r2.list({ prefix: 5 }));
    out["list include not array"] = await attempt(() => r2.list({ include: "customMetadata" }));
    // Metadata, ranges.
    out["metadata 8 KiB"] = await attempt(() => r2.put("m1", "v", { customMetadata: { k: "x".repeat(8192 - 1) } }));
    out["metadata over 8 KiB"] = await attempt(() => r2.put("m2", "v", { customMetadata: { k: "x".repeat(8192) } }));
    await r2.put("range", "0123456789");
    for (const [label, range] of [
      ["offset past end", { offset: 20 }],
      ["offset at end", { offset: 10 }],
      ["offset last", { offset: 9 }],
      ["length past end", { offset: 5, length: 100 }],
      ["suffix", { suffix: 3 }],
      ["suffix long", { suffix: 100 }],
      ["suffix zero", { suffix: 0 }],
    ]) {
      out[`range ${label}`] = await attempt(async () => {
        const object = await r2.get("range", { range });
        return object === null ? null : await object.text();
      });
    }
    return Response.json(out);
  },
};
