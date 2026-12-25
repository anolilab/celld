import { DurableObject, RpcStub, RpcTarget } from "cloudflare:workers";

class Thing extends RpcTarget {
  hello() {
    return "hi";
  }
}

export class Box extends DurableObject {
  ping() {
    return "pong";
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    // Application code runs in the harness's realm and can replace the
    // methods of WeakMap.prototype. The tables that map a stub to what it
    // stands for must not pass through them.
    const proto = WeakMap.prototype;
    const originals = { get: proto.get, set: proto.set, has: proto.has };
    const seen = [];
    for (const name of ["get", "set", "has"]) {
      proto[name] = function (...args) {
        seen.push(this);
        return originals[name].apply(this, args);
      };
    }
    let objectStub;
    let rpcStub;
    try {
      objectStub = env.BOX.getByName("a");
      await objectStub.ping();
      rpcStub = new RpcStub(new Thing());
    } finally {
      Object.assign(proto, originals);
    }
    const holds = (stub) => seen.some((table) => originals.get.call(table, stub) !== undefined);
    return Response.json({
      objectStubLeaked: holds(objectStub),
      rpcStubLeaked: holds(rpcStub),
      hello: await rpcStub.hello(),
    });
  },
};
