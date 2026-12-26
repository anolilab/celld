// Fetches this Worker's own `/moved` and `/hop`, which redirect, and reports
// what each fetch returned or how it failed.
const encoder = new TextEncoder();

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

const oneChunk = (text) =>
  new ReadableStream({
    start(controller) {
      controller.enqueue(encoder.encode(text));
      controller.close();
    },
  });

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const own = (path) => new URL(path, request.url).toString();
    const other = new URL(request.url);
    other.hostname = "localhost";
    const far = new URL("/echo", other).toString();
    const near = own("/echo");
    const moved = (status, to) =>
      own(`/moved?status=${status}&to=${encodeURIComponent(to)}`);

    // The targets.
    if (url.pathname === "/echo") {
      const header = (name) => request.headers.get(name);
      return Response.json({
        method: request.method,
        authorization: header("authorization"),
        cookie: header("cookie"),
        proxyAuthorization: header("proxy-authorization"),
        keep: header("x-keep"),
        contentType: header("content-type"),
        body: await request.text(),
      });
    }
    if (url.pathname === "/moved") {
      const headers = {};
      if (url.searchParams.has("to")) headers.location = url.searchParams.get("to");
      return new Response(null, {
        status: Number(url.searchParams.get("status")),
        headers,
      });
    }
    if (url.pathname === "/hop") {
      const hop = Number(url.searchParams.get("n"));
      return new Response(null, { status: 302, headers: { location: `/hop?n=${hop + 1}` } });
    }

    const headers = {
      authorization: "a",
      cookie: "c=1",
      "proxy-authorization": "p",
      "x-keep": "k",
      "content-type": "text/x-foo",
    };
    const echoed = (target, init) =>
      settle(async () => (await fetch(target, init)).json());
    const cases = {
      "/followed": () => settle(async () => {
        const response = await fetch(moved(302, "/echo"));
        return { status: response.status, redirected: response.redirected, url: response.url };
      }),
      "/manual": () => settle(async () => {
        const response = await fetch(moved(302, "/echo"), { redirect: "manual" });
        return {
          status: response.status,
          redirected: response.redirected,
          url: response.url,
          location: response.headers.get("location"),
        };
      }),
      // The credentials of an address are not sent as `Authorization`.
      "/userinfo-direct": () => settle(async () => {
        const target = new URL(near);
        target.username = "u";
        target.password = "p";
        const response = await fetch(target.toString());
        return { echoed: await response.json(), url: response.url.replace(/:\d+/, ":<port>") };
      }),
      "/userinfo-redirect": () => settle(async () => {
        const target = new URL(near);
        target.username = "u";
        target.password = "p";
        const response = await fetch(moved(302, target.toString()));
        return { echoed: await response.json(), url: response.url.replace(/:\d+/, ":<port>") };
      }),
      "/plain": () => settle(async () => {
        const response = await fetch(near);
        return { redirected: response.redirected, url: response.url };
      }),
      "/too-many": () => settle(async () => (await fetch(own("/hop?n=0"))).status),
      "/bad-location": () => settle(async () => (await fetch(moved(302, "http://"))).status),
      "/no-location": () => settle(async () => {
        const response = await fetch(own("/moved?status=302"));
        return { status: response.status, redirected: response.redirected };
      }),
      "/head": () => settle(async () => {
        const response = await fetch(moved(301, "/echo"), { method: "HEAD" });
        return { status: response.status, redirected: response.redirected };
      }),
      "/cross-origin": () => echoed(moved(302, far), { headers }),
      "/same-origin": () => echoed(moved(302, near), { headers }),
      "/post-302": () => echoed(moved(302, near), { method: "POST", body: "payload", headers }),
      "/put-302": () => echoed(moved(302, near), { method: "PUT", body: "payload", headers }),
      "/post-303": () => echoed(moved(303, near), { method: "POST", body: "payload", headers }),
      "/post-307": () => echoed(moved(307, near), { method: "POST", body: "payload", headers }),
      "/stream-307": () => echoed(moved(307, near), { method: "POST", body: oneChunk("payload") }),
      "/stream-303": () => echoed(moved(303, near), { method: "POST", body: oneChunk("payload") }),
      "/stream-302-post": () => echoed(moved(302, near), { method: "POST", body: oneChunk("payload") }),
      "/stream-302-put": () => echoed(moved(302, near), { method: "PUT", body: oneChunk("payload") }),
      "/error-mode": () => settle(async () =>
        (await fetch(moved(302, near), { redirect: "error" })).status),
      "/error-mode-no-location": () => settle(async () =>
        (await fetch(own("/moved?status=302"), { redirect: "error" })).status),
      "/error-mode-no-redirect": () => settle(async () =>
        (await fetch(near, { redirect: "error" })).status),
      "/unknown-mode": () => settle(async () =>
        (await fetch(near, { redirect: "bogus" })).status),
      "/connection-refused": () => settle(async () => (await fetch("http://127.0.0.1:1/")).status),
    };
    const run = cases[url.pathname];
    if (run === undefined) return new Response("not found", { status: 404 });
    return Response.json(await run());
  },
};
