import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

const HOUR = 60 * 60 * 1000;

// How long each signal below lives. The event that makes it answers in a few
// milliseconds, so it has ended long before the signal fires.
const SHORT = 1000;

const aborted = (signal) =>
  signal.aborted
    ? Promise.resolve()
    : new Promise((resolve) => signal.addEventListener("abort", resolve));

// An entrypoint of the Worker's own isolate that waits for the signal it is
// handed and nothing else.
export class Waiter extends WorkerEntrypoint {
  async wait(signal) {
    await aborted(signal);
    return "aborted";
  }
}

// An object that makes `AbortSignal.timeout` signals in one call and uses them
// in another, or leaves them behind.
export class Holder extends DurableObject {
  constructor(state, env) {
    super(state, env);
    // Made when the object is built, by the event that first reaches it.
    this.constructorSignal = AbortSignal.timeout(SHORT);
    this.fired = false;
    this.received = "none";
  }

  // Called by another object: waits for the signal in `waitUntil` work.
  receive(signal) {
    this.ctx.waitUntil(
      aborted(signal).then(() => {
        this.received = "aborted";
      }),
    );
    return "waiting";
  }

  state() {
    return this.received;
  }

  // Runs when a timeout listener left behind sets an alarm.
  async alarm() {
    this.alarmRan = true;
  }

  async fetch(request) {
    const url = new URL(request.url);
    switch (url.pathname) {
      case "/touch":
        return new Response("touched");
      // A signal made in the constructor, awaited by a later call.
      case "/constructor-signal":
        await aborted(this.constructorSignal);
        return new Response("aborted");
      // A signal one call stores on `this` and the next one awaits.
      case "/store":
        this.stored = AbortSignal.timeout(SHORT);
        return new Response("stored");
      case "/await-stored":
        await aborted(this.stored);
        return new Response("aborted");
      // The same stored signal, handed to `fetch` by the next call.
      case "/fetch-stored": {
        try {
          await fetch(url.searchParams.get("target"), { signal: this.stored });
          return new Response("answered");
        } catch (error) {
          return new Response(error.name);
        }
      }
      // An accepted WebSocket that a timeout listener closes.
      case "/socket": {
        const [client, server] = Object.values(new WebSocketPair());
        server.accept();
        if (url.searchParams.get("listener") === "1") {
          server.addEventListener("message", () => {});
        }
        AbortSignal.timeout(SHORT).addEventListener("abort", () => {
          server.close(1000, "timeout");
        });
        return new Response(null, { status: 101, webSocket: client });
      }
      // A listener left behind after the reply that updates object state.
      case "/leave-listener":
        AbortSignal.timeout(SHORT).addEventListener("abort", () => {
          this.fired = true;
        });
        return new Response("armed");
      case "/fired":
        return new Response(String(this.fired));
      // Eight listeners with one deadline, which must run in the order made.
      case "/order-arm":
        this.order = [];
        for (let n = 0; n < 8; n++) {
          AbortSignal.timeout(SHORT).addEventListener("abort", () => {
            this.order.push(n);
          });
        }
        return new Response("armed");
      case "/order":
        return new Response((this.order ?? []).join(","));
      // A listener that writes, and a call that holds the object in a
      // transaction it rolls back while the listener is due.
      case "/gate-arm":
        AbortSignal.timeout(300).addEventListener("abort", () => {
          this.ctx.storage.put("cb", "ran");
        });
        return new Response("armed");
      case "/gate-tx":
        try {
          await this.ctx.storage.transaction(async (txn) => {
            await txn.put("tx", 1);
            await new Promise((resolve) => setTimeout(resolve, 900));
            txn.rollback();
          });
        } catch {}
        return new Response("rolled back");
      case "/gate-cb":
        return new Response(String((await this.ctx.storage.get("cb")) ?? "none"));
      // An interval whose callbacks outlast its period, left behind by a
      // request whose client hung up.
      case "/slow-interval":
        this.inflight = 0;
        this.most = 0;
        setInterval(async () => {
          this.most = Math.max(this.most, ++this.inflight);
          await new Promise((resolve) => setTimeout(resolve, 12000));
          this.inflight--;
        }, 200);
        await new Promise(() => {});
        break;
      case "/most":
        return new Response(String(this.most ?? 0));
      // A listener whose callback opens a transaction, and a call that holds
      // the object in one while it is due.
      case "/tx-arm":
        AbortSignal.timeout(300).addEventListener("abort", () => {
          this.ctx.storage.transaction(async (txn) => {
            await txn.put("woken", "yes");
          });
        });
        return new Response("armed");
      case "/tx-hold":
        await this.ctx.storage.transaction(async (txn) => {
          await txn.put("held", "yes");
          await new Promise((resolve) => setTimeout(resolve, 900));
        });
        return new Response("committed");
      case "/tx-read":
        return new Response(
          `${(await this.ctx.storage.get("held")) ?? "none"},${(await this.ctx.storage.get("woken")) ?? "none"}`,
        );
      // A listener left behind, then an abort inside a transaction.
      case "/abort-in-tx":
        AbortSignal.timeout(400).addEventListener("abort", () => {
          this.ctx.storage.put("after-abort", "old");
        });
        await this.ctx.storage.transaction(async (txn) => {
          await txn.put("in-tx", "yes");
          this.ctx.abort();
        });
        return new Response("not reached");
      case "/after-abort":
        return new Response(
          `${(await this.ctx.storage.get("in-tx")) ?? "none"},${(await this.ctx.storage.get("after-abort")) ?? "none"}`,
        );
      // Calls that are still running when the object is aborted, or reset by
      // a failed critical section: they wait on a timer, or on a signal that
      // a `fetch` takes.
      case "/sleep-2s":
        await new Promise((resolve) => setTimeout(resolve, 2000));
        return new Response("slept");
      case "/fetch-signal":
        try {
          await fetch(url.searchParams.get("target"), {
            signal: AbortSignal.timeout(2000),
          });
          return new Response("answered");
        } catch (error) {
          return new Response(error.name);
        }
      case "/abort-now":
        this.ctx.abort();
        return new Response("not reached");
      case "/fail-block":
        try {
          await this.ctx.blockConcurrencyWhile(async () => {
            throw new Error("boom");
          });
        } catch {}
        return new Response("reset");
      // A call that arms an interval after the object was aborted and rebuilt,
      // in its handler and in `waitUntil` work, and counts its rounds.
      case "/late-interval":
        await new Promise((resolve) =>
          setTimeout(resolve, Number(url.searchParams.get("sleep") ?? 1000)),
        );
        setInterval(() => {
          globalThis.lateRounds = (globalThis.lateRounds ?? 0) + 1;
        }, 100);
        await new Promise(() => {});
        break;
      case "/late-wait-until":
        this.ctx.waitUntil(
          (async () => {
            await new Promise((resolve) => setTimeout(resolve, 1000));
            setInterval(() => {
              globalThis.lateRounds = (globalThis.lateRounds ?? 0) + 1;
            }, 100);
            await new Promise(() => {});
          })(),
        );
        return new Response("waiting");
      case "/late-rounds":
        return new Response(String(globalThis.lateRounds ?? 0));
      // A callback that never settles, and one that waits on its own signal.
      case "/stuck-callback":
        setTimeout(async () => {
          await new Promise(() => {});
        }, 10);
        return new Response("ok");
      case "/self-wait":
        setTimeout(async () => {
          await aborted(AbortSignal.timeout(1000));
          this.waited = (this.waited ?? 0) + 1;
        }, 10);
        return new Response("ok");
      case "/waited":
        return new Response(String(this.waited ?? 0));
      // A listener that records that it ran, due after `?ms=`.
      case "/listener-arm":
        AbortSignal.timeout(Number(url.searchParams.get("ms") ?? 1000)).addEventListener(
          "abort",
          () => {
            this.hit = true;
          },
        );
        return new Response("armed");
      case "/listener-hit":
        return new Response(String(this.hit === true));
      // A listener left behind that sets an alarm when it runs.
      case "/leave-alarm":
        AbortSignal.timeout(SHORT).addEventListener("abort", () => {
          this.ctx.storage.setAlarm(Date.now() + 200);
        });
        return new Response("armed");
      case "/alarm-ran":
        return new Response(String(this.alarmRan === true));
      // `waitUntil` work that waits for a signal that fires in an hour.
      case "/wait-until-hour":
        this.ctx.waitUntil(aborted(AbortSignal.timeout(HOUR)));
        return new Response("waiting");
      // The same, for a signal an earlier call made.
      case "/store-hour":
        this.hour = AbortSignal.timeout(HOUR);
        return new Response("stored");
      case "/wait-until-stored":
        this.ctx.waitUntil(aborted(this.hour));
        return new Response("waiting");
      // Sends a signal to another object and does not wait for the call.
      case "/send-signal": {
        const receiver = this.env.HOLDER.get(this.env.HOLDER.idFromName("receiver"));
        receiver.receive(AbortSignal.timeout(SHORT)).catch(() => {});
        return new Response("sent");
      }
      case "/received":
        return new Response(this.received);
      // A signal that nothing waits on.
      case "/bare":
        AbortSignal.timeout(HOUR);
        return new Response("armed");
      default:
        return new Response("not found", { status: 404 });
    }
  }
}

const holder = (env, name) => env.HOLDER.get(env.HOLDER.idFromName(name));

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const [, route, name] = url.pathname.split("/");
    switch (route) {
      case "__ready":
        return new Response("ready");
      // A timeout signal handed to an entrypoint call that waits for it.
      case "entry-signal":
        return new Response(await ctx.exports.Waiter.wait(AbortSignal.timeout(300)));
      // Something that answers only when it is aborted.
      case "slow":
        await new Promise((resolve) => setTimeout(resolve, 20000));
        return new Response("late");
      case "socket": {
        const response = await holder(env, name).fetch(
          new Request(`http://do/socket?listener=${url.searchParams.get("listener")}`, {
            headers: { Upgrade: "websocket" },
          }),
        );
        const socket = response.webSocket;
        socket.accept();
        return new Response(
          await Promise.race([
            new Promise((resolve) => socket.addEventListener("close", () => resolve("closed"))),
            new Promise((resolve) => setTimeout(() => resolve("open"), 8000)),
          ]),
        );
      }
      case "fetch-signal":
        return holder(env, name).fetch(
          new Request(`http://do/fetch-signal?target=${encodeURIComponent(`${url.origin}/slow/x`)}`),
        );
      case "fetch-stored":
        return holder(env, name).fetch(
          new Request(`http://do/fetch-stored?target=${encodeURIComponent(`${url.origin}/slow/x`)}`),
        );
      default:
        return holder(env, name).fetch(new Request(`http://do/${route}${url.search}`));
    }
  },
};
