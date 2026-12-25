// What `structuredClone` knows about the classes it clones, and the ones it
// refuses, is the runtime's own. A script cannot find it, so it cannot make
// a class of its own look like one of them, and no script code of its own runs
// while a value is being cloned.

const attempt = (run) => {
  try {
    run();
    return "ok";
  } catch (error) {
    return error.name;
  }
};

export default {
  async fetch(request) {
    if (new URL(request.url).pathname === "/__ready") return new Response("ready");
    const out = {};

    // No symbol on a class the runtime owns, or on its instances, names what
    // the runtime knows about cloning it.
    const key = await crypto.subtle.generateKey({ name: "HMAC", hash: "SHA-256" }, true, ["sign"]);
    const holders = [
      Blob.prototype, File.prototype, DOMException.prototype, CryptoKey.prototype,
      Request.prototype, Response.prototype, Headers.prototype, URL.prototype,
      new Blob(["x"]), new DOMException("m", "DataError"), key,
    ];
    out.symbolsWithBrandName = holders.flatMap((holder) =>
      Object.getOwnPropertySymbols(holder).map(String).filter((name) => /clone|host/i.test(name)));

    // Genuine values clone, with their content.
    const blob = structuredClone(new Blob(["hi"], { type: "text/plain" }));
    out.blob = { isBlob: blob instanceof Blob, size: blob.size, type: blob.type, text: await blob.text() };
    const file = structuredClone(new File(["hi"], "a.txt", { type: "text/plain" }));
    out.file = { isFile: file instanceof File, name: file.name, text: await file.text() };
    const exception = structuredClone(new DOMException("boom", "DataError"));
    out.exception = { isException: exception instanceof DOMException, name: exception.name, message: exception.message };
    out.plain = structuredClone({ a: [1, { b: new Date(0) }], m: new Map([["k", 1]]) });

    // Classes that cannot be cloned are refused, alone and inside a value.
    for (const [name, make] of Object.entries({
      key: () => key,
      request: () => new Request("https://example.com/"),
      response: () => new Response("x"),
      headers: () => new Headers({ a: "1" }),
      url: () => new URL("https://example.com/"),
      port: () => new MessageChannel().port1,
    })) {
      out[`refuses.${name}`] = attempt(() => structuredClone(make()));
      out[`refuses.${name}.nested`] = attempt(() => structuredClone({ inside: [make()] }));
    }

    // An object whose prototype is a proxy is not asked anything: the proxy's
    // traps do not run while the value is cloned.
    let traps = 0;
    const count = () => { traps++; };
    const spy = new Proxy(Object.prototype, {
      get(target, property, receiver) { count(); return Reflect.get(target, property, receiver); },
      has(target, property) { count(); return Reflect.has(target, property); },
      getPrototypeOf(target) { count(); return Reflect.getPrototypeOf(target); },
      getOwnPropertyDescriptor(target, property) { count(); return Reflect.getOwnPropertyDescriptor(target, property); },
    });
    structuredClone(Object.create(spy, { a: { value: 1, enumerable: true } }));
    out.trapsRun = traps;
    return Response.json(out);
  },
};
