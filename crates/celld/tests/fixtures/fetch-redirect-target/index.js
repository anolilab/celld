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
