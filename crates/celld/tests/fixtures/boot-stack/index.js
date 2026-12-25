// How deep a script may recurse while its module loads and while it serves a
// request. V8 allows one stack allowance from the top of the thread's stack, so
// a module that loads on a thread whose stack is mostly used already sees a
// smaller depth than a request does.
function depth() {
  let reached = 0;
  const recurse = () => {
    reached++;
    recurse();
  };
  try {
    recurse();
  } catch {}
  return reached;
}

const atModuleScope = depth();

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    return Response.json({
      atModuleScope,
      inRequest: depth(),
      // A built-in that loads when the module imports it is defined.
      crypto: typeof (await import("node:crypto")).createHash,
    });
  },
};
