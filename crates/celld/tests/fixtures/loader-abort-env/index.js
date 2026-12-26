// A Worker that loads another and calls it. The loaded Worker reports what it
// saw: whether the call it was given was cancelled, and what `process.env`
// held.

const CHILD = `
  let state = "idle";
  const read = () => ({
    atLoad: globalThis.process?.env?.GREETING ?? null,
    now: globalThis.process?.env?.GREETING ?? null,
    number: globalThis.process?.env?.NUMBER ?? null,
    object: globalThis.process?.env?.OBJECT ?? null,
    keys: Object.keys(globalThis.process?.env ?? {}).sort(),
  });
  const atLoad = read();
  export default {
    async fetch(request, env) {
      const url = new URL(request.url);
      if (url.pathname === "/state") return new Response(state);
      if (url.pathname === "/env") {
        return Response.json({
          atLoad,
          now: read(),
          processEnvType: typeof globalThis.process?.env,
          envGreeting: env.GREETING ?? null,
          envNumber: env.NUMBER ?? null,
        });
      }
      if (url.pathname === "/hang") {
        state = "running";
        await new Promise((resolve) => {
          request.signal.addEventListener("abort", () => {
            state = "aborted";
            resolve();
          });
        });
        return new Response("done");
      }
      return new Response("not found", { status: 404 });
    },
  };
`;

const load = (env, flags) => (loader, name) =>
  loader.get(name, () => ({
    compatibilityDate: "2026-01-01",
    compatibilityFlags: flags,
    mainModule: "child.js",
    modules: { "child.js": CHILD },
    env,
  })).getEntrypoint();

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/process-env") {
      const mode = url.searchParams.get("mode");
      const flags = mode === "off" ? [] : ["nodejs_compat"];
      const extra = mode === "no-populate" ? ["nodejs_compat_do_not_populate_process_env"] : [];
      const child = load(
        { GREETING: "hi", NUMBER: 7, OBJECT: { a: 1 } },
        [...flags, ...extra],
      )(env.LOADER, `env-${mode}`);
      return child.fetch("http://child/env");
    }
    if (url.pathname === "/start") {
      // The caller starts a call, waits until the loaded Worker holds it, then
      // cancels it and answers at once: the call's caller ends with the cancel.
      const child = load(undefined, [])(env.LOADER, "abort");
      const controller = new AbortController();
      const call = child.fetch("http://child/hang", { signal: controller.signal });
      call.catch(() => {});
      for (let i = 0; i < 100; i++) {
        if ((await (await child.fetch("http://child/state")).text()) === "running") break;
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      controller.abort();
      return new Response("cancelled");
    }
    if (url.pathname === "/late-abort") {
      // The call outlives the answer: a timer in the background cancels it.
      const child = load(undefined, [])(env.LOADER, "abort-late");
      const controller = new AbortController();
      child.fetch("http://child/hang", { signal: controller.signal }).catch(() => {});
      ctx.waitUntil(new Promise((resolve) => setTimeout(() => {
        controller.abort();
        resolve();
      }, 400)));
      return new Response("answered");
    }
    if (url.pathname === "/state-late") {
      const child = load(undefined, [])(env.LOADER, "abort-late");
      return child.fetch("http://child/state");
    }
    if (url.pathname === "/await-abort") {
      // The caller waits on the call, and a timer cancels it.
      const child = load(undefined, [])(env.LOADER, "abort-awaited");
      const controller = new AbortController();
      setTimeout(() => controller.abort(), 300);
      try {
        await child.fetch("http://child/hang", { signal: controller.signal });
        return new Response("answered");
      } catch (error) {
        return new Response(`caller:${error.name}`);
      }
    }
    if (url.pathname === "/state-awaited") {
      const child = load(undefined, [])(env.LOADER, "abort-awaited");
      return child.fetch("http://child/state");
    }
    if (url.pathname === "/start-cold") {
      // The same, before the loaded Worker has even loaded: the call is cancelled
      // at once and the caller answers in the same turn.
      const child = load(undefined, [])(env.LOADER, "abort-cold");
      const controller = new AbortController();
      const call = child.fetch("http://child/hang", { signal: controller.signal });
      call.catch(() => {});
      controller.abort();
      return new Response("cancelled");
    }
    if (url.pathname === "/state-cold") {
      const child = load(undefined, [])(env.LOADER, "abort-cold");
      return child.fetch("http://child/state");
    }
    if (url.pathname === "/state") {
      const child = load(undefined, [])(env.LOADER, "abort");
      return child.fetch("http://child/state");
    }
    return new Response("not found", { status: 404 });
  },
};
