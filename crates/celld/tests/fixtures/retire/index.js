import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

const HOUR = 60 * 60 * 1000;

// An entrypoint the Worker calls in its own isolate, which waits for an
// `AbortSignal.timeout` and nothing else.
export class Timed extends WorkerEntrypoint {
  async wait() {
    await new Promise((resolve) => {
      AbortSignal.timeout(100).addEventListener("abort", resolve);
    });
    return "aborted";
  }
}

// `pin` answers at once and leaves a referenced interval behind it, the way an
// event that never awaits its own timer does. Each tick is stored, so a
// count that moves later shows JavaScript still running.
export class Pinned extends DurableObject {
  signal(name) {
    return this.env.PIN.get(this.env.PIN.idFromName(`signal-${name}`)).fetch(
      "http://do/mark",
    );
  }
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/ticks") {
      return new Response(String((await this.ctx.storage.get("ticks")) ?? 0));
    }
    // Still running when the object's move to a new deployment ends it.
    if (url.pathname === "/stay") {
      await new Promise((resolve) => setTimeout(resolve, 5000));
      return new Response("stayed");
    }
    // Starts storage work after its handler has returned, from a leftover
    // timer, and keeps the outcome for `/late-outcome`.
    if (url.pathname === "/late") {
      this.late = "pending";
      setTimeout(async () => {
        try {
          await this.ctx.storage.transaction(async (txn) => {
            await this.signal("late");
            await txn.put("late", 1);
            await new Promise((resolve) => setTimeout(resolve, 300));
            await txn.put("late2", 1);
          });
          this.late = "committed";
        } catch (error) {
          this.late = `rejected: ${error.message}`;
        }
      }, 100);
      return new Response("started");
    }
    if (url.pathname === "/late-outcome") {
      return new Response(this.late ?? "none");
    }
    if (url.pathname === "/late-keys") {
      const keys = [...(await this.ctx.storage.list()).keys()];
      return new Response(keys.filter((key) => key.startsWith("late")).join(","));
    }
    // A client that hangs up ends this event while it waits. The handlers its
    // rejected wait runs must not write or start anything.
    if (url.pathname === "/do-guarded") {
      this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS guarded (k TEXT)");
      this.outcome = {};
      await this.signal("guarded");
      try {
        await this.env.PIN.get(this.env.PIN.idFromName("stay")).fetch(
          "http://do/stay",
        );
      } catch (error) {
        this.outcome.ended = error.message;
        try {
          this.ctx.storage.sql.exec("INSERT INTO guarded VALUES ('caught')");
          this.outcome.write = "written";
        } catch (refused) {
          this.outcome.write = refused.message;
        }
        try {
          await fetch("http://127.0.0.1:1/");
          this.outcome.fetch = "answered";
        } catch (refused) {
          this.outcome.fetch = refused.message;
        }
      }
      return new Response("guarded");
    }
    if (url.pathname === "/guarded-outcome") {
      const rows = this.ctx.storage.sql
        .exec("SELECT count(*) AS n FROM guarded")
        .one().n;
      return new Response(JSON.stringify({ ...this.outcome, rows }));
    }
    // Holds a transaction open, waiting for ever. The object's move to a new
    // deployment ends the event inside it, and the rejection that unwinds it
    // must be able to roll the transaction back.
    if (url.pathname === "/tx-hold") {
      await this.ctx.storage.transaction(async (txn) => {
        await txn.put("tx", 1);
        await this.signal("tx");
        await new Promise((resolve) => setTimeout(resolve, HOUR));
      });
      return new Response("committed");
    }
    if (url.pathname === "/tx-value") {
      return new Response(String((await this.ctx.storage.get("tx")) ?? "none"));
    }
    // A transaction shuts the object's input gate, so an event that entered
    // one is reported through an object of its own.
    if (url.pathname === "/mark") {
      this.marked = true;
      return new Response("marked");
    }
    if (url.pathname === "/marked") {
      return new Response(this.marked ? "entered" : "waiting");
    }
    if (url.pathname === "/tx-value") {
      return new Response(String((await this.ctx.storage.get("tx")) ?? "none"));
    }
    // Waits for `/late-release`, which runs in another event. When the client
    // has hung up by then, this handler's event is over and its context gone.
    if (url.pathname === "/do-late-write") {
      this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS late (k TEXT)");
      this.lateWrite = {};
      request.signal.addEventListener("abort", () => {
        this.lateAborted = true;
      });
      await this.signal("lw");
      await new Promise((resolve) => {
        this.release = resolve;
      });
      try {
        this.ctx.storage.sql.exec("INSERT INTO late VALUES ('after')");
        this.lateWrite.write = "written";
      } catch (refused) {
        this.lateWrite.write = refused.message;
      }
      return new Response("late");
    }
    if (url.pathname === "/late-aborted") {
      return new Response(this.lateAborted ? "aborted" : "running");
    }
    if (url.pathname === "/late-release") {
      this.release?.();
      await new Promise((resolve) => setTimeout(resolve, 100));
      const rows = this.ctx.storage.sql
        .exec("SELECT count(*) AS n FROM late")
        .one().n;
      return new Response(JSON.stringify({ ...this.lateWrite, rows }));
    }
    // Answers at once and leaves a continuation behind that writes once
    // `/orphan-release` runs in another event. The event that started it has
    // completed normally, and its context is gone by then.
    if (url.pathname === "/orphan") {
      this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS orphan (k TEXT)");
      this.orphan = {};
      (async () => {
        await new Promise((resolve) => {
          this.orphanRelease = resolve;
        });
        try {
          this.ctx.storage.sql.exec("INSERT INTO orphan VALUES ('after')");
          this.orphan.write = "written";
        } catch (refused) {
          this.orphan.write = refused.message;
        }
      })();
      return new Response("started");
    }
    if (url.pathname === "/orphan-release") {
      this.orphanRelease?.();
      await new Promise((resolve) => setTimeout(resolve, 100));
      const rows = this.ctx.storage.sql
        .exec("SELECT count(*) AS n FROM orphan")
        .one().n;
      return new Response(JSON.stringify({ ...this.orphan, rows }));
    }
    // Starts its readiness timer once, in whichever request comes first, and
    // every request waits on it. It is 1.5 s long, more than the time the
    // first request is given to hang up, and less than a request's budget.
    if (url.pathname === "/lazy-init") {
      request.signal.addEventListener("abort", () => {
        this.lazyAborted = true;
      });
      this.lazyStarted = true;
      this.ready ??= new Promise((resolve) => setTimeout(resolve, 1500));
      await this.ready;
      return new Response("ready");
    }
    if (url.pathname === "/lazy-state") {
      return new Response(
        this.lazyAborted ? "aborted" : this.lazyStarted ? "waiting" : "none",
      );
    }
    // Leaves a continuation that starts a call to another object once
    // `/release-stale` runs in a later event. The event that armed it has
    // retired by then, so the call cannot be handed back to it.
    if (url.pathname === "/arm-stale") {
      this.gate = new Promise((resolve) => {
        this.releaseGate = resolve;
      });
      this.handoff = "unset";
      this.gate.then(() => {
        this.env.PIN.get(this.env.PIN.idFromName("nap-target"))
          .fetch("http://do/nap")
          .then(
            () => {
              this.handoff = "answered";
            },
            (error) => {
              this.handoff = `rejected: ${error.message}`;
            },
          );
      });
      return new Response("armed");
    }
    if (url.pathname === "/release-stale") {
      this.releaseGate?.();
      return new Response("released");
    }
    if (url.pathname === "/handoff-outcome") {
      return new Response(this.handoff ?? "none");
    }
    // Answers at once with `waitUntil` work that `/wu-release` settles from
    // another event, and a leftover timer an answered object event keeps.
    if (url.pathname === "/wu-hold") {
      this.ctx.waitUntil(
        new Promise((resolve) => {
          this.wuRelease = resolve;
        }),
      );
      setTimeout(() => {}, HOUR);
      return new Response("held");
    }
    if (url.pathname === "/wu-release") {
      this.wuRelease?.();
      return new Response("released");
    }
    // `waitUntil` work that holds a transaction open for an hour.
    if (url.pathname === "/wu-tx") {
      this.ctx.waitUntil(
        this.ctx.storage.transaction(async (txn) => {
          await txn.put("wu", 1);
          await new Promise((resolve) => setTimeout(resolve, HOUR));
        }),
      );
      return new Response("tx");
    }
    if (url.pathname === "/wu-value") {
      return new Response(String((await this.ctx.storage.get("wu")) ?? "none"));
    }
    // Answers at once and leaves an `AbortSignal.timeout` behind it. Nothing
    // waits on that timer, so it must not keep the answered event alive.
    if (url.pathname === "/abort-timeout") {
      AbortSignal.timeout(HOUR);
      return new Response("armed");
    }
    // A handler that waits on an `AbortSignal.timeout` and nothing else still
    // sees it fire.
    if (url.pathname === "/abort-timeout-fires") {
      await new Promise((resolve) => {
        AbortSignal.timeout(100).addEventListener("abort", resolve);
      });
      return new Response("aborted");
    }
    // The delay converts as `setTimeout`'s does, to a signed 32-bit integer, so
    // one that does not fit fires at once instead of in weeks.
    if (url.pathname === "/abort-timeout-big") {
      const outcomes = [];
      for (const ms of [2 ** 31, Infinity]) {
        outcomes.push(
          await new Promise((resolve) => {
            AbortSignal.timeout(ms).addEventListener("abort", () => resolve("aborted"));
          }),
        );
      }
      return new Response(outcomes.join(","));
    }
    // A listener that throws must not stop the signal from aborting, and its
    // error must be reported, not dropped.
    if (url.pathname === "/abort-timeout-throws") {
      const signal = AbortSignal.timeout(50);
      signal.addEventListener("abort", () => {
        throw new Error("abort listener failed");
      });
      await new Promise((resolve) => setTimeout(resolve, 400));
      return new Response(String(signal.aborted));
    }
    if (url.pathname === "/nap") {
      await new Promise((resolve) => setTimeout(resolve, 200));
      return new Response("napped");
    }
    // Answers, then leaves work behind that is still running when its
    // deployment is retired.
    if (url.pathname === "/hang") {
      this.ctx.waitUntil(new Promise((resolve) => setTimeout(resolve, HOUR)));
      return new Response("hung");
    }
    let ticks = 0;
    setInterval(() => this.ctx.storage.put("ticks", ++ticks), 100);
    return new Response("pinned");
  }
}

// `/pin` answers at once and leaves a timer behind it in `waitUntil`. `/spin`
// does so after a long first turn. Either one keeps its isolate in use for an
// hour, longer than any test runs.
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    switch (url.pathname) {
      case "/__ready":
        return new Response("ready");
      case "/version":
        return new Response("v1");
      case "/entry-abort-timeout":
        return new Response(await ctx.exports.Timed.wait());
      // The same call, with the answer sent first and the call kept alive.
      case "/entry-abort-timeout-wait-until": {
        const call = ctx.exports.Timed.wait();
        ctx.waitUntil(call);
        return new Response(await call);
      }
      case "/pin":
        ctx.waitUntil(new Promise((resolve) => setTimeout(resolve, HOUR)));
        return new Response("pinned");
      // A promise for work another event started stays reachable after that
      // event ended. `/stash` leaves one behind and waits on it, so a client
      // that hangs up ends the event; `/await-stash` waits on it again.
      case "/stash":
        request.signal.addEventListener("abort", () => {
          globalThis.stashAborted = true;
        });
        globalThis.stashed = env.PIN.get(env.PIN.idFromName("stay")).fetch(
          new Request("http://do/stay"),
        );
        return await globalThis.stashed;
      case "/stash-state":
        return new Response(
          globalThis.stashAborted ? "aborted" : globalThis.stashed ? "waiting" : "none",
        );
      case "/await-stash":
        if (!globalThis.stashed) return new Response("nothing stashed");
        try {
          return new Response(await (await globalThis.stashed).text());
        } catch (error) {
          return new Response(`rejected: ${error.message}`);
        }
      // The object's event ends when the client of this request hangs up.
      case "/do-guarded":
        return env.PIN.get(env.PIN.idFromName("guarded")).fetch(request);
      case "/do-guarded-outcome":
        return env.PIN.get(env.PIN.idFromName("guarded")).fetch(
          new Request("http://do/guarded-outcome"),
        );
      // A stateless Worker, with no object behind it, ended the same way. Its
      // catch block writes through D1.
      case "/d1-guarded": {
        await env.DB.exec("CREATE TABLE IF NOT EXISTS guarded (k TEXT)");
        globalThis.d1Outcome = {};
        request.signal.addEventListener("abort", () => {
          globalThis.d1Aborted = true;
        });
        globalThis.d1Started = true;
        try {
          await env.PIN.get(env.PIN.idFromName("stay")).fetch("http://do/stay");
        } catch (error) {
          globalThis.d1Outcome.ended = error.message;
          try {
            await env.DB.prepare("INSERT INTO guarded VALUES ('caught')").run();
            globalThis.d1Outcome.write = "written";
          } catch (refused) {
            globalThis.d1Outcome.write = refused.message;
          }
        }
        return new Response("guarded");
      }
      case "/d1-state":
        return new Response(
          globalThis.d1Aborted ? "aborted" : globalThis.d1Started ? "waiting" : "none",
        );
      case "/d1-outcome": {
        const rows = await env.DB.prepare("SELECT count(*) AS n FROM guarded").first("n");
        return new Response(JSON.stringify({ ...globalThis.d1Outcome, rows }));
      }
      case "/do-lw-entered":
        return env.PIN.get(env.PIN.idFromName("signal-lw")).fetch(
          new Request("http://do/marked"),
        );
      case "/do-late-aborted":
        return env.PIN.get(env.PIN.idFromName("late-write")).fetch(
          new Request("http://do/late-aborted"),
        );
      case "/do-guarded-entered":
        return env.PIN.get(env.PIN.idFromName("signal-guarded")).fetch(
          new Request("http://do/marked"),
        );
      case "/do-late-write":
        return env.PIN.get(env.PIN.idFromName("late-write")).fetch(request);
      case "/do-orphan":
        return env.PIN.get(env.PIN.idFromName("orphan")).fetch(
          new Request("http://do/orphan"),
        );
      case "/do-orphan-release":
        return env.PIN.get(env.PIN.idFromName("orphan")).fetch(
          new Request("http://do/orphan-release"),
        );
      case "/do-late-release":
        return env.PIN.get(env.PIN.idFromName("late-write")).fetch(
          new Request("http://do/late-release"),
        );
      case "/do-tx-entered":
      case "/do-late-entered":
        return env.PIN.get(
          env.PIN.idFromName(`signal-${url.pathname.split("-")[1]}`),
        ).fetch(new Request("http://do/marked"));
      case "/do-tx-hold":
      case "/do-tx-value":
        return env.PIN.get(env.PIN.idFromName("tx")).fetch(
          new Request(`http://do/${url.pathname.slice("/do-".length)}`),
        );
      case "/do-late":
      case "/do-late-outcome":
      case "/do-late-keys":
        return env.PIN.get(env.PIN.idFromName("late")).fetch(
          new Request(`http://do/${url.pathname.slice("/do-".length)}`),
        );
      case "/do-pin":
        return env.PIN.get(env.PIN.idFromName("a")).fetch(request);
      case "/do-hang":
        return env.PIN.get(
          env.PIN.idFromName(`hang-${url.searchParams.get("n")}`),
        ).fetch(new Request("http://do/hang"));
      case "/do-nap":
        return env.PIN.get(
          env.PIN.idFromName(`hang-${url.searchParams.get("n")}`),
        ).fetch(new Request("http://do/nap"));
      case "/do-stay":
        return env.PIN.get(env.PIN.idFromName("stay")).fetch(
          new Request("http://do/stay"),
        );
      case "/do-lazy-init":
      case "/do-lazy-state":
        return env.PIN.get(env.PIN.idFromName("lazy")).fetch(
          new Request(`http://do/${url.pathname.slice("/do-".length)}`),
        );
      case "/do-wu-hold":
      case "/do-wu-release":
      case "/do-wu-tx":
      case "/do-wu-value":
        return env.PIN.get(env.PIN.idFromName("wu")).fetch(
          new Request(`http://do/${url.pathname.slice("/do-".length)}`),
        );
      // A streamed response whose chunks `waitUntil` work writes, one a
      // second for three seconds.
      case "/stream-wait-until": {
        const { readable, writable } = new TransformStream();
        const writer = writable.getWriter();
        ctx.waitUntil(
          (async () => {
            for (const chunk of ["a", "b", "c"]) {
              await new Promise((resolve) => setTimeout(resolve, 1000));
              await writer.write(new TextEncoder().encode(chunk));
            }
            await writer.close();
          })(),
        );
        return new Response(readable);
      }
      case "/do-arm-stale":
      case "/do-release-stale":
      case "/do-handoff-outcome":
        return env.PIN.get(env.PIN.idFromName("stale")).fetch(
          new Request(`http://do/${url.pathname.slice("/do-".length)}`),
        );
      case "/do-abort-timeout":
        return env.PIN.get(env.PIN.idFromName("abort-timeout")).fetch(
          new Request("http://do/abort-timeout"),
        );
      case "/do-abort-timeout-big":
        return env.PIN.get(env.PIN.idFromName("abort-timeout")).fetch(
          new Request("http://do/abort-timeout-big"),
        );
      case "/do-abort-timeout-fires":
        return env.PIN.get(env.PIN.idFromName("abort-timeout")).fetch(
          new Request("http://do/abort-timeout-fires"),
        );
      case "/do-abort-timeout-throws":
        return env.PIN.get(env.PIN.idFromName("abort-timeout")).fetch(
          new Request("http://do/abort-timeout-throws"),
        );
      case "/do-ticks":
        return env.PIN.get(env.PIN.idFromName("a")).fetch(
          new Request("http://do/ticks"),
        );
      // Still in its first turn when the retire deadline passes, then
      // leaves work behind it.
      case "/spin": {
        // The clock stands still inside a turn, so count instead: several
        // seconds of work.
        let n = 0;
        for (let i = 0; i < 6e9; i++) n += i;
        if (n < 0) return new Response("never");
        ctx.waitUntil(new Promise((resolve) => setTimeout(resolve, HOUR)));
        return new Response("spun");
      }
      default:
        return new Response("not found", { status: 404 });
    }
  },
};
