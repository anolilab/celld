export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    // The binding serves this script's own files.
    const asset = await env.ASSETS.fetch(new Request("http://assets/hello.txt"));
    return Response.json({
      status: asset.status,
      text: await asset.text(),
      name: asset.headers.get("x-name"),
    });
  },
};
