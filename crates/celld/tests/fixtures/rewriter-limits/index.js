// A rewriter whose handler is slow, and a Worker Loader parent whose children
// hold rewriters open, to see what one request or one script may take.

// Holds every rewriter it opens: its handler never answers, so each parser
// thread stays parked until the request ends.
const HOLDER_CODE = `
  export default {
    async fetch(request) {
      const each = Number(new URL(request.url).searchParams.get("each"));
      let opened = 0;
      let refused = 0;
      let reason = "";
      const held = [];
      for (let i = 0; i < each; i++) {
        try {
          held.push(
            new HTMLRewriter()
              .on("p", { element: () => new Promise(() => {}) })
              .transform(new Response("<p>x</p>")),
          );
          opened++;
        } catch (error) {
          refused++;
          reason ||= error.name + ": " + error.message;
        }
      }
      // Keep them until the other children have tried theirs.
      await new Promise((resolve) => setTimeout(resolve, 3000));
      return Response.json({ opened, refused, reason });
    },
  };
`;

// One promise that every request shares, settled by a timer that the first
// request to ask for it starts.
let config = null;
const memo = () => (config ??= new Promise((resolve) => setTimeout(resolve, 1500)));

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/rewrite") {
      const slow = new HTMLRewriter()
        .on("p", {
          async element(element) {
            await new Promise((resolve) => setTimeout(resolve, 1500));
            element.setAttribute("seen", "1");
          },
        })
        .transform(new Response("<p>hi</p>"));
      return new Response(await slow.text());
    }
    // A request that starts the shared promise and stays open past it.
    if (url.pathname === "/config/open") {
      await memo();
      await new Promise((resolve) => setTimeout(resolve, 3000));
      return new Response("opened");
    }
    // A rewriter whose handler waits on the same promise.
    if (url.pathname === "/config/rewrite") {
      const rewritten = new HTMLRewriter()
        .on("p", {
          async element(element) {
            await memo();
            element.setAttribute("config", "1");
          },
        })
        .transform(new Response("<p>hi</p><p>there</p>"));
      return new Response(await rewritten.text());
    }
    // /hold?children=N&each=M: N loaded Workers each try to hold M rewriters.
    if (url.pathname === "/hold") {
      const children = Number(url.searchParams.get("children"));
      const each = url.searchParams.get("each");
      const answers = await Promise.all(
        Array.from({ length: children }, (_, i) =>
          env.LOADER.get(`holder-${i}`, () => ({
            compatibilityDate: "2025-01-01",
            mainModule: "holder.js",
            modules: { "holder.js": HOLDER_CODE },
          }))
            .getEntrypoint()
            .fetch(`http://holder/?each=${each}`)
            .then((response) => response.json()),
        ),
      );
      return Response.json(answers);
    }
    return new Response("not found", { status: 404 });
  },
};
