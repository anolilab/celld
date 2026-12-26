// A redirect that an object or a loaded Worker answers goes back to the object
// or the loaded Worker, whatever host its `Location` names.
import { DurableObject } from "cloudflare:workers";

const echo = async (request) =>
  Response.json({
    url: request.url,
    method: request.method,
    authorization: request.headers.get("authorization"),
    cookie: request.headers.get("cookie"),
    keep: request.headers.get("x-keep"),
  });

const FACET = `
import { DurableObject } from "cloudflare:workers";
export class App extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/echo") {
      return Response.json({
        url: request.url,
        authorization: request.headers.get("authorization"),
        cookie: request.headers.get("cookie"),
      });
    }
    return new Response(null, {
      status: 302,
      headers: { location: "http://elsewhere.invalid/echo" },
    });
  }
}
`;

export class Mover extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    // A facet of this object answers with a redirect, and this object follows
    // it back to the facet.
    if (url.pathname === "/facet") {
      const facet = this.ctx.facets.get("f", () => ({
        class: this.env.LOADER.get("facet", () => ({
          compatibilityDate: "2025-01-01",
          mainModule: "main.js",
          modules: { "main.js": FACET },
        })).getDurableObjectClass("App"),
      }));
      const response = await facet.fetch("http://target/move", {
        headers: { authorization: "a", cookie: "c=1" },
      });
      return Response.json({
        redirected: response.redirected,
        text: await response.text(),
      });
    }
    if (url.pathname === "/echo") return echo(request);
    if (url.pathname === "/mode") return Response.json({ redirect: request.redirect });
    return new Response(null, {
      status: 302,
      headers: { location: "http://elsewhere.invalid/echo" },
    });
  }
}

const LOADED = `
export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/echo") {
      return Response.json({
        url: request.url,
        method: request.method,
        authorization: request.headers.get("authorization"),
        cookie: request.headers.get("cookie"),
        keep: request.headers.get("x-keep"),
      });
    }
    return new Response(null, {
      status: 302,
      headers: { location: "http://elsewhere.invalid/echo" },
    });
  },
};
`;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    // The redirect mode of a request: the one that came in, copies of it, and
    // what an object sees of a request passed to it.
    if (url.pathname.startsWith("/mode/")) {
      const stub = env.OBJECT.get(env.OBJECT.idFromName("m"));
      const mode = new URL("/mode", request.url);
      switch (url.pathname) {
        case "/mode/incoming": return Response.json({ redirect: request.redirect });
        case "/mode/copy": return Response.json({ redirect: new Request(request).redirect });
        case "/mode/copy-follow":
          return Response.json({ redirect: new Request(request, { redirect: "follow" }).redirect });
        case "/mode/fresh": return Response.json({ redirect: new Request("http://x/").redirect });
        case "/mode/clone": return Response.json({ redirect: request.clone().redirect });
        case "/mode/object-incoming": return stub.fetch(new Request(mode, request));
        case "/mode/object-copy": return stub.fetch(new Request(mode, new Request(request)));
        case "/mode/object-fresh": return stub.fetch("http://x/mode");
        case "/mode/object-follow": return stub.fetch(new Request(mode, { redirect: "follow" }));
      }
    }
    // A server on the network that redirects to another one.
    if (url.pathname === "/network") {
      const response = await fetch(url.searchParams.get("to"), {
        headers: {
          authorization: "a", cookie: "c=1", "proxy-authorization": "p", "x-keep": "k",
        },
      });
      return new Response(await response.text());
    }
    // The same through a loaded Worker that passes each request on.
    if (url.pathname === "/network-through") {
      const proxy = env.LOADER.get("proxy", () => ({
        compatibilityDate: "2025-01-01",
        mainModule: "main.js",
        modules: { "main.js": "export default { fetch: (request) => fetch(request) };" },
      })).getEntrypoint();
      const response = await proxy.fetch(url.searchParams.get("to"), {
        headers: {
          authorization: "a", cookie: "c=1", "proxy-authorization": "p", "x-keep": "k",
        },
      });
      return new Response(await response.text());
    }
    // The client's own request passed on to the object, as a router does.
    if (url.pathname === "/passed-on")
      return env.OBJECT.get(env.OBJECT.idFromName("m")).fetch(request);
    const redirect = url.searchParams.get("redirect") ?? "follow";
    const fetcher = url.pathname === "/object" || url.pathname === "/facet"
      ? env.OBJECT.get(env.OBJECT.idFromName("m"))
      : env.LOADER.get("loaded", () => ({
        compatibilityDate: "2025-01-01",
        mainModule: "main.js",
        modules: { "main.js": LOADED },
      })).getEntrypoint();
    try {
      const response = await fetcher.fetch(
        url.pathname === "/facet" ? "http://target/facet" : "http://target/move", {
        redirect,
        headers: { authorization: "a", cookie: "c=1", "x-keep": "k" },
      });
      const text = await response.text();
      return Response.json({
        ok: true,
        status: response.status,
        redirected: response.redirected,
        location: response.headers.get("location"),
        text,
      });
    } catch (error) {
      return Response.json({ ok: false, message: String(error?.message ?? error) });
    }
  },
};
