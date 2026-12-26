// The code points of a header value, in hex, so a test compares what the
// Worker saw exactly: the body stays ASCII whatever bytes the headers carried.
const codes = (value) =>
  value === null
    ? "MISSING"
    : [...value].map((c) => c.codePointAt(0).toString(16)).join(",");

export class Echo {
  async fetch(request) {
    if (new URL(request.url).pathname === "/set") {
      return new Response("set", { headers: { "x-echo-cookie": "x=caf\u00e9" } });
    }
    const cookie = request.headers.get("cookie");
    return new Response(JSON.stringify({ cookie: codes(cookie) }), {
      headers: { "x-echo-cookie": cookie ?? "MISSING" },
    });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/echo") {
      return new Response(
        JSON.stringify({
          cookie: codes(request.headers.get("cookie")),
          probe: codes(request.headers.get("x-probe")),
          broken: codes(request.headers.get("x-broken")),
        }),
      );
    }
    if (url.pathname === "/reflect") {
      // The request's cookie back on the response: the wire must carry the
      // exact bytes through the UTF-8 encoding of the string.
      const cookie = request.headers.get("cookie");
      return new Response("reflected", {
        headers: { "x-echo-cookie": cookie ?? "MISSING" },
      });
    }
    if (url.pathname === "/proxy") {
      // The cookie out through a subrequest: the origin sees the bytes.
      const cookie = request.headers.get("cookie") ?? "MISSING";
      const res = await fetch(`http://127.0.0.1:${url.searchParams.get("origin")}/observe`, {
        headers: { cookie },
      });
      return new Response(await res.text());
    }
    if (url.pathname === "/object") {
      // The cookie to an object that may live on another node, and the
      // object's reply header back.
      const stub = env.ECHO.get(env.ECHO.idFromName(url.searchParams.get("name") ?? "one"));
      const upstream = await stub.fetch(
        new Request("https://echo.invalid/", {
          headers: { cookie: request.headers.get("cookie") ?? "" },
        }),
      );
      const data = await upstream.json();
      return new Response(JSON.stringify(data), {
        headers: { "x-echo-cookie": upstream.headers.get("x-echo-cookie") ?? "MISSING" },
      });
    }
    if (url.pathname === "/object-out") {
      // A cookie the Worker makes up, to an object that may live on another
      // node: the request's own cookie plays no part.
      const stub = env.ECHO.get(env.ECHO.idFromName(url.searchParams.get("name") ?? "one"));
      const upstream = await stub.fetch(
        new Request("https://echo.invalid/", { headers: { cookie: "x=caf\u00e9" } }),
      );
      return new Response(await upstream.text());
    }
    if (url.pathname === "/object-back") {
      // A header the object makes up, back from an object that may live on
      // another node: what the Worker reads is what the object set.
      const stub = env.ECHO.get(env.ECHO.idFromName(url.searchParams.get("name") ?? "one"));
      const upstream = await stub.fetch(new Request("https://echo.invalid/set"));
      return new Response(codes(upstream.headers.get("x-echo-cookie")));
    }
    return new Response("not found", { status: 404 });
  },
};
