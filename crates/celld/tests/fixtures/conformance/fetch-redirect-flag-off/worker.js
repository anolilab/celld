// Without `fetch_redirect_error`, `redirect: "error"` is refused and says which
// flag allows it.
const settle = async (run) => {
  try {
    return { ok: true, value: await run() };
  } catch (error) {
    return {
      ok: false,
      type: error instanceof TypeError,
      message: String(error?.message ?? error),
    };
  }
};

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const mode = url.pathname.slice(1);
    return Response.json(await settle(async () =>
      (await fetch(new URL("/__ready", request.url), { redirect: mode })).status));
  },
};
