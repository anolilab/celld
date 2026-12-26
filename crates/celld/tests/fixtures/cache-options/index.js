// The options of `match()` and `delete()` on a cache, and what each says.
const attempt = async (run) => {
  try {
    return { ok: true, value: await run() };
  } catch (error) {
    return { ok: false, name: error?.name, message: String(error?.message) };
  }
};

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const key = "https://example.com/a";
    const cache = caches.default;
    const out = {};
    for (const [label, options] of [
      ["none", undefined],
      ["null", null],
      ["empty", {}],
      ["ignoreMethod", { ignoreMethod: true }],
      ["ignoreSearch", { ignoreSearch: true }],
      ["ignoreSearch false", { ignoreSearch: false }],
      ["ignoreSearch undefined", { ignoreSearch: undefined }],
      ["ignoreVary", { ignoreVary: true }],
      ["ignoreVary false", { ignoreVary: false }],
    ]) {
      out[`match ${label}`] = await attempt(async () => (await cache.match(key, options)) === undefined);
      out[`delete ${label}`] = await attempt(() => cache.delete(key, options));
    }
    return Response.json(out);
  },
};
