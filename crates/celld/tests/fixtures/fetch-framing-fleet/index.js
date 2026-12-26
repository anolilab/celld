import { DurableObject } from "cloudflare:workers";

// What a call to the object looked like when it got there.
export class Echo extends DurableObject {
  async fetch(request) {
    const body = await request.text();
    return Response.json({
      method: request.method,
      contentLength: request.headers.get("content-length"),
      transferEncoding: request.headers.get("transfer-encoding"),
      body,
    });
  }
}

const twice = new Headers();
twice.append("content-length", "2");
twice.append("content-length", "3");

// Calls whose headers state a framing their message does not have.
const calls = {
  "get-with-length": { headers: { "content-length": "9" } },
  "post-with-body": { method: "POST", body: "hello", headers: { "content-length": "2" } },
  "post-without-body": { method: "POST", headers: { "content-length": "9" } },
  "length-twice": { method: "POST", body: "hello", headers: twice },
  "odd-case": { method: "POST", body: "hello", headers: { "Content-LENGTH": "2" } },
  "chunked": { method: "POST", body: "hello", headers: { "transfer-encoding": "chunked" } },
  "delete-without-body": { method: "DELETE", headers: { "content-length": "9" } },
  "plain": { method: "POST", body: "whole" },
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const stub = env.ECHO.get(env.ECHO.idFromName(url.searchParams.get("name") ?? "one"));
    // A body passed on to the object, with a length that a script says.
    if (url.pathname === "/stream") {
      const header = url.searchParams.get("header");
      return stub.fetch("http://object/", {
        method: "POST",
        body: request.body,
        headers: header === null ? {} : { "content-length": header },
      });
    }
    const init = calls[url.searchParams.get("call")];
    return stub.fetch("http://object/", init);
  },
};
