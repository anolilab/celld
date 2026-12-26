// The code points of the header values the Worker received, in hex.
const codes = (value) =>
  value === null
    ? "MISSING"
    : [...value].map((c) => c.codePointAt(0).toString(16)).join(",");

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    return new Response(
      JSON.stringify({
        cookie: codes(request.headers.get("cookie")),
        probe: codes(request.headers.get("x-probe")),
      }),
      { headers: { "content-type": "application/json" } },
    );
  },
};
