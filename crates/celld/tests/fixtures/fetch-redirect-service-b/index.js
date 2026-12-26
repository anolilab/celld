// The target of the service binding: it answers every request with a redirect.
export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    await request.text();
    return new Response(null, {
      status: Number(url.searchParams.get("status")),
      headers: { location: url.searchParams.get("to") },
    });
  },
};
