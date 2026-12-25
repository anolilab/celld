import { WorkerEntrypoint } from "cloudflare:workers";

let reports = 0;

// A Tail Worker whose `tail()` takes a little while, as a real one does.
export class Tailer extends WorkerEntrypoint {
  async tail(events) {
    await new Promise((resolve) => setTimeout(resolve, 300));
    reports += events.length;
  }
}

// Answers at once and leaves `waitUntil` work that nothing settles, so its
// invocation ends at the limit and the report exists only then.
const CHILD = `
  export default {
    fetch(request, env, ctx) {
      ctx.waitUntil(new Promise(() => {}));
      return new Response("child");
    },
  };
`;

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/reports") return new Response(String(reports));
    const worker = env.LOADER.get("child", () => ({
      compatibilityDate: "2025-01-01",
      mainModule: "main.js",
      modules: { "main.js": CHILD },
      tails: [ctx.exports.Tailer({ props: {} })],
    }));
    return await worker.getEntrypoint().fetch("http://child/");
  },
};
