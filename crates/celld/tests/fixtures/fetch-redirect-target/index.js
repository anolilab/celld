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

export class Mover extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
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
    const fetcher = url.pathname === "/object"
      ? env.OBJECT.get(env.OBJECT.idFromName("m"))
      : env.LOADER.get("loaded", () => ({
        compatibilityDate: "2025-01-01",
        mainModule: "main.js",
        modules: { "main.js": LOADED },
      })).getEntrypoint();
    try {
      const response = await fetcher.fetch("http://target/move", {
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
