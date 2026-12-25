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

// The methods of the collection prototypes can be replaced by Worker code. The
// tables the runtime keeps behind stubs, requests and contexts must not pass
// through them: a method that records `this` must never be handed one.
const PROTOTYPES = [Map.prototype, Set.prototype, WeakMap.prototype, WeakSet.prototype];
const METHODS = ["get", "set", "has", "delete", "add", "forEach", "values", "keys", "entries", "clear"];

function observe(seen) {
  const saved = [];
  for (const proto of PROTOTYPES) {
    for (const name of METHODS) {
      const original = Object.getOwnPropertyDescriptor(proto, name);
      if (original === undefined) continue;
      saved.push([proto, name, original]);
      Object.defineProperty(proto, name, {
        ...original,
        value: function (...args) {
          seen.push(this);
          return original.value.apply(this, args);
        },
      });
    }
  }
  return () => {
    for (const [proto, name, original] of saved) Object.defineProperty(proto, name, original);
  };
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const seen = [];
    const stop = observe(seen);
    const thing = new Thing();
    let objectStub;
    let rpcStub;
    try {
      objectStub = env.BOX.getByName("a");
      await objectStub.ping();
      rpcStub = new RpcStub(thing);
      await rpcStub.hello();
    } finally {
      stop();
    }
    const get = WeakMap.prototype.get;
    const has = WeakMap.prototype.has;
    const eachMap = Map.prototype.forEach;
    const eachSet = Set.prototype.forEach;
    const mentions = (value) => value === thing || value?.target === thing || value?.entry?.target === thing;
    const holdsStub = (table, stub) => {
      if (table instanceof WeakMap) return get.call(table, stub) !== undefined;
      if (table instanceof WeakSet) return has.call(table, stub);
      return false;
    };
    const holdsThing = (table) => {
      let found = false;
      const visit = (value) => {
        if (mentions(value)) found = true;
      };
      if (table instanceof Map) eachMap.call(table, visit);
      if (table instanceof Set) eachSet.call(table, visit);
      return found;
    };
    return Response.json({
      objectStubLeaked: seen.some((table) => holdsStub(table, objectStub)),
      rpcStubLeaked: seen.some((table) => holdsStub(table, rpcStub)),
      entriesLeaked: seen.some(holdsThing),
      hello: await rpcStub.hello(),
    });
  },
};
