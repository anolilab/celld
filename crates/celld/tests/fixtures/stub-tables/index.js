import { DurableObject, RpcStub, RpcTarget, WorkerEntrypoint } from "cloudflare:workers";

export class Loop extends WorkerEntrypoint {
  echo(value) {
    return value;
  }

  // The entrypoint's own view of itself, for a probe to tell it from other values.
  static isLoop(value) {
    return value instanceof Loop;
  }
}

class Thing extends RpcTarget {
  hello() {
    return "hi";
  }
}

export class Box extends DurableObject {
  ping() {
    return "pong";
  }

  // The object's own view of itself, for a probe to tell it from other values.
  static isBox(value) {
    return value instanceof Box;
  }

  echo(value) {
    return value;
  }

  // A value that holds a stub of a Durable Object, which storage rewrites.
  async keep(name) {
    await this.ctx.storage.put("kept", { stub: this.env.BOX.getByName(name) });
  }
}

// The methods of the collection prototypes can be replaced by Worker code. The
// tables the runtime keeps behind stubs, requests and contexts must not pass
// through them: a method that records `this` must never be handed one.
const PROTOTYPES = [Map.prototype, Set.prototype, WeakMap.prototype, WeakSet.prototype];
const METHODS = ["get", "set", "has", "delete", "add", "forEach", "values", "keys", "entries", "clear"];

// What an element or property read that falls through to a prototype, and an
// append through a replaced method, hand to Worker code.
const INDEXES = ["0", "1", "2", "3"];
const NAMES = [
  "scope", "script", "entrypoint", "props", "propsSc",
  "owner", "section", "holder", "released", "name", "context", "reaction",
];
// Property names a descriptor literal reads: a getter for one of them on
// `Object.prototype` is what a descriptor without it inherits.
const DESCRIPTOR_NAMES = ["get", "set", "value"];

function observe(seen, names, calls = false, onReceiver = () => {}) {
  // The observer must not itself pass through what it replaces: it keeps what
  // it needs, and builds every descriptor without a prototype.
  const defineProperty = Reflect.defineProperty;
  const create = Object.create;
  const getOwn = Object.getOwnPropertyDescriptor;
  const descriptor = (fields) => {
    const made = create(null);
    const keys = Object.keys(fields);
    for (let i = 0; i < keys.length; i++) made[keys[i]] = fields[keys[i]];
    return made;
  };
  const restore = [];
  const define = (target, key, fields) => {
    const original = getOwn(target, key);
    restore[restore.length] = () => {
      if (original === undefined) Reflect.deleteProperty(target, key);
      else defineProperty(target, key, original);
    };
    defineProperty(target, key, descriptor({ configurable: true, ...fields }));
  };
  const record = (value) => {
    defineProperty(seen, seen.length, descriptor({
      value, writable: true, enumerable: true, configurable: true,
    }));
  };
  for (const proto of PROTOTYPES) {
    for (const name of METHODS) {
      const original = getOwn(proto, name);
      if (original === undefined) continue;
      define(proto, name, {
        ...original,
        value: function (...args) {
          record(this);
          record(args);
          onReceiver(this);
          return original.value.apply(this, args);
        },
      });
    }
  }
  const push = Array.prototype.push;
  define(Array.prototype, "push", {
    writable: true,
    value: function (...args) {
      record(this);
      record(args);
      return push.apply(this, args);
    },
  });
  // The functions a call goes through when something calls a method on an
  // object: a script can replace them, and is then handed the object.
  const reflectApply = Reflect.apply;
  for (const [holder, key] of calls ? [
    [Function.prototype, "apply"], [Function.prototype, "call"], [Function.prototype, "bind"],
    [Reflect, "apply"], [Reflect, "construct"], [Reflect, "get"],
  ] : []) {
    const original = getOwn(holder, key);
    define(holder, key, {
      ...original,
      value: function (...args) {
        record(this);
        record(args);
        return reflectApply(original.value, this, args);
      },
    });
  }
  // `Symbol.species` of `Array`: `map`, `filter`, `slice` and the like build their
  // result with the constructor it names, and then store what they read in it.
  const makeArray = (length) => new Array(length);
  for (const holder of calls ? [Array] : []) {
    define(holder, Symbol.species, {
      get() {
        return function (length) {
          const made = makeArray(length);
          record(made);
          return made;
        };
      },
    });
  }
  const iterator = Array.prototype[Symbol.iterator];
  define(Array.prototype, Symbol.iterator, {
    writable: true,
    value: function () {
      record(this);
      return iterator.call(this);
    },
  });
  for (const key of INDEXES) {
    define(Array.prototype, key, { get: () => undefined, set: record });
  }
  for (const key of names) {
    define(Object.prototype, key, {
      get() {
        record(this);
        return undefined;
      },
      set(value) {
        record(this);
        record(value);
      },
    });
  }
  return () => {
    for (let i = restore.length - 1; i >= 0; i--) restore[i]();
  };
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const seen = [];
    const thing = new Thing();
    let objectStub;
    let rpcStub;
    const stop = observe(seen, [...INDEXES, ...NAMES]);
    try {
      objectStub = env.BOX.getByName("a");
      await objectStub.ping();
      rpcStub = new RpcStub(thing);
      await rpcStub.hello();
    } finally {
      stop();
    }
    // What the runtime writes into a value that it rewrites on its way (a
    // marker for a function, a stub, a stored stub) must not be handed to the
    // methods of the collection prototypes either.
    const markerSeen = [];
    const stopMarkers = observe(markerSeen, []);
    try {
      await objectStub.echo({ run() {}, nested: [{ inner() {} }] });
      await objectStub.keep("b");
      await ctx.exports.Loop.echo({ f() {} });
    } finally {
      stopMarkers();
    }
    // Calls made on the objects of the callee: its instance is not handed to a
    // function that a script replaced, the array iterator and the species
    // getters included.
    const callSeen = [];
    const stopCalls = observe(callSeen, [], true);
    try {
      await objectStub.ping();
      await objectStub.echo([1, 2, 3]);
      await ctx.exports.Loop.echo([{ f() {} }]);
      await objectStub.keep("c");
    } finally {
      stopCalls();
    }
    // The table of sockets holds those of every object of the isolate.
    const socketSeen = [];
    const eachOfMap = Map.prototype.forEach;
    let socketTable = false;
    const stopSockets = observe(socketSeen, [], false, (table) => {
      if (table instanceof Map) {
        eachOfMap.call(table, (value) => {
          if (value instanceof WebSocket) socketTable = true;
        });
      }
    });
    try {
      const socket = new WebSocket("ws://127.0.0.1:9/never");
      socket.addEventListener("error", () => {});
      await new Promise((resolve) => setTimeout(resolve, 100));
      socket.close();
    } catch {
      // A socket that cannot open is not what is asked.
    } finally {
      stopSockets();
    }
    const isCallee = (value) => Box.isBox(value) || Loop.isLoop(value);
    const instanceLeaked = callSeen.some((value) =>
      isCallee(value) || (Array.isArray(value) && value.some(isCallee)));
    const isMarker = (value) =>
      value !== null && typeof value === "object" &&
      Object.getOwnPropertyNames(value).some((name) => name.startsWith("__celld$"));
    const holdsMarker = (value) =>
      isMarker(value) || (Array.isArray(value) && value.some(isMarker));
    // The same calls again with the names a property descriptor reads. The
    // runtime may refuse a call it can no longer describe; what it must not do
    // is hand a stub or a record to the getter.
    const stopDescriptors = observe(seen, DESCRIPTOR_NAMES);
    try {
      await objectStub.ping();
      await rpcStub.hello();
      new RpcStub(thing);
    } catch {
      // Refusing is allowed.
    } finally {
      stopDescriptors();
    }
    const get = WeakMap.prototype.get;
    const has = WeakMap.prototype.has;
    const eachMap = Map.prototype.forEach;
    const eachSet = Set.prototype.forEach;
    const mentions = (value) => value === thing || value?.target === thing || value?.entry?.target === thing;
    const seenValues = (value) => (Array.isArray(value) ? value.some(mentions) : mentions(value));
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
      valuesLeaked: seen.some(seenValues),
      markersLeaked: markerSeen.some(holdsMarker),
      instanceLeaked,
      socketsLeaked: socketTable,
      hello: await rpcStub.hello(),
    });
  },
};
