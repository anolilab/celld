// User Timing: performance.mark and measure, the entry list, and observers.
// The clock of a Worker stands still while JavaScript runs, so every time here
// is the same number within a request; the checks read relations, not values.
const info = (error) => ({ name: error?.name ?? String(error), message: error?.message ?? String(error) });
// The clock is the time of the last I/O and is a large number, so a time is
// reported as "now" when the answer is built: the clock of workerd moves a few
// milliseconds while the Worker runs, and the one of celld stands still.
const relative = (key, value) => {
  if ((key === "startTime" || key === "duration") && typeof value === "number" && value > 1e11) {
    return "now";
  }
  return value;
};
const report = (value) => {
  const body = JSON.stringify(value, function (key, item) { return relative(key, item); });
  return new Response(body, { headers: { "content-type": "application/json" } });
};
const attempt = (fn) => {
  try {
    return fn();
  } catch (error) {
    return { threw: info(error) };
  }
};
const shape = (entry) => (entry && typeof entry === "object" ? {
  name: entry.name,
  entryType: entry.entryType,
  startTime: entry.startTime,
  duration: entry.duration,
  detail: "detail" in entry ? entry.detail : "absent",
  tag: Object.prototype.toString.call(entry),
  json: entry.toJSON(),
} : entry);
const turn = () => new Promise((resolve) => setTimeout(resolve, 0));

const routes = {
  async "/surface"() {
    const names = ["Performance", "PerformanceEntry", "PerformanceMark", "PerformanceMeasure", "PerformanceObserver", "PerformanceObserverEntryList", "PerformanceResourceTiming"];
    const out = { globals: {} };
    for (const name of names) out.globals[name] = typeof globalThis[name];
    out.members = Object.fromEntries(
      ["mark", "measure", "getEntries", "getEntriesByName", "getEntriesByType", "clearMarks", "clearMeasures", "now", "toJSON", "timeOrigin"]
        .map((name) => [name, typeof performance[name]]),
    );
    out.instance = performance instanceof Performance;
    out.tag = Object.prototype.toString.call(performance);
    out.supportedFresh = attempt(() => PerformanceObserver.supportedEntryTypes !== PerformanceObserver.supportedEntryTypes);
    out.supportedDescriptor = attempt(() => {
      const d = Object.getOwnPropertyDescriptor(PerformanceObserver, "supportedEntryTypes");
      return { writable: d.writable, enumerable: d.enumerable, configurable: d.configurable, hasGet: typeof d.get };
    });
    out.markIsEntry = attempt(() => new PerformanceMark("m") instanceof PerformanceEntry);
    out.entryConstructor = attempt(() => new PerformanceEntry());
    out.measureConstructor = attempt(() => new PerformanceMeasure());
    out.listConstructor = attempt(() => new PerformanceObserverEntryList());
    return report(out);
  },

  async "/entries"() {
    const out = {};
    performance.clearMarks();
    performance.clearMeasures();
    performance.mark("x");
    performance.mark("y");
    performance.mark("x");
    performance.measure("x", "x", "y");
    out.all = performance.getEntries().map((entry) => `${entry.entryType}:${entry.name}`);
    out.byName = performance.getEntriesByName("x").map((entry) => entry.entryType);
    out.byNameType = performance.getEntriesByName("x", "mark").map((entry) => entry.entryType);
    out.byType = performance.getEntriesByType("mark").length;
    out.byTypeOther = performance.getEntriesByType("resource").length;
    out.copy = performance.getEntries() !== performance.getEntries();
    performance.clearMarks("x");
    out.afterClearName = performance.getEntries().map((entry) => `${entry.entryType}:${entry.name}`);
    performance.clearMeasures("nope");
    out.afterClearMissing = performance.getEntries().length;
    performance.clearMeasures();
    out.afterClearMeasures = performance.getEntries().map((entry) => `${entry.entryType}:${entry.name}`);
    performance.clearMarks();
    out.afterClear = performance.getEntries().length;
    out.entryJson = attempt(() => performance.mark("z", { detail: { a: 1 } }).toJSON());
    out.entryNoDetailJson = attempt(() => performance.mark("w").toJSON());
    out.performanceJson = attempt(() => performance.toJSON());
    out.entriesAcrossTurns = await (async () => {
      performance.mark("kept");
      await turn();
      return performance.getEntriesByName("kept").length;
    })();
    performance.clearMarks();
    return report(out);
  },

  // What each clear call removes, from the same starting set.
  async "/clear"() {
    const fill = () => {
      performance.clearMarks();
      performance.clearMeasures();
      performance.mark("x");
      performance.mark("y");
      performance.measure("x", "x", "y");
      performance.measure("y", "x", "y");
    };
    const left = () => performance.getEntries().map((entry) => `${entry.entryType}:${entry.name}`);
    const out = {};
    for (const [label, call] of [
      ["marksByName", () => performance.clearMarks("x")],
      ["marksAll", () => performance.clearMarks()],
      ["marksUndefined", () => performance.clearMarks(undefined)],
      ["marksNull", () => performance.clearMarks(null)],
      ["measuresByName", () => performance.clearMeasures("x")],
      ["measuresAll", () => performance.clearMeasures()],
    ]) {
      fill();
      call();
      out[label] = left();
    }
    performance.clearMarks();
    performance.clearMeasures();
    return report(out);
  },

  // Observers: whether and when a callback runs, in which order, and what is
  // buffered. Everything is read after bounded turns of the event loop.
  async "/observer"() {
    performance.clearMarks();
    performance.clearMeasures();
    const out = { log: [] };
    out.construct = attempt(() => typeof new PerformanceObserver(() => {}));
    out.constructNoCallback = attempt(() => new PerformanceObserver());
    out.constructBadCallback = attempt(() => new PerformanceObserver(5));
    const first = new PerformanceObserver((list, observer) => {
      out.log.push(`first:${list.getEntries().map((entry) => entry.name).join(",")}`);
      out.firstArgs = { list: Object.prototype.toString.call(list), observer: observer === first };
    });
    const second = new PerformanceObserver((list) => {
      out.log.push(`second:${list.getEntries().map((entry) => entry.name).join(",")}`);
    });
    out.observeNone = attempt(() => first.observe({}));
    out.observeBadType = attempt(() => first.observe({ entryTypes: ["nope"] }));
    out.observeBoth = attempt(() => first.observe({ entryTypes: ["mark"], type: "mark" }));
    first.observe({ entryTypes: ["mark", "measure"] });
    second.observe({ type: "mark" });
    performance.mark("a");
    performance.mark("b");
    out.syncLog = out.log.slice();
    out.takeBefore = attempt(() => first.takeRecords().map((entry) => entry.name));
    for (let i = 0; i < 4; i++) await turn();
    out.afterTurns = out.log.slice();
    performance.measure("m", "a", "b");
    performance.mark("c");
    for (let i = 0; i < 4; i++) await turn();
    out.afterSecondBatch = out.log.slice();
    out.takeAfter = attempt(() => first.takeRecords().map((entry) => entry.name));
    first.disconnect();
    performance.mark("d");
    for (let i = 0; i < 4; i++) await turn();
    out.afterDisconnect = out.log.slice();
    second.disconnect();
    performance.clearMarks();
    performance.clearMeasures();
    return report(out);
  },

  async "/observer-order"() {
    const log = [];
    const make = (name, types) => {
      const observer = new PerformanceObserver((list) => log.push(`${name}:${list.getEntries().map((e) => e.name).join(",")}`));
      observer.observe({ entryTypes: types });
      return observer;
    };
    const a = make("a", ["mark"]);
    const b = make("b", ["mark", "measure"]);
    const c = make("c", ["measure"]);
    performance.mark("one");
    Promise.resolve().then(() => log.push("microtask"));
    setTimeout(() => log.push("timer"), 0);
    performance.mark("two");
    await turn();
    await turn();
    performance.measure("m", "one", "two");
    await turn();
    await turn();
    a.disconnect();
    b.disconnect();
    c.disconnect();
    performance.clearMarks();
    performance.clearMeasures();
    return report({ log });
  },

  async "/mark"() {
    const out = {};
    performance.clearMarks();
    performance.clearMeasures();
    out.plain = attempt(() => shape(performance.mark("a")));
    out.isMark = attempt(() => performance.mark("b") instanceof PerformanceMark);
    out.detail = attempt(() => shape(performance.mark("c", { detail: { n: 1, list: [1, 2] } })));
    out.detailIsClone = attempt(() => {
      const detail = { n: 1 };
      const mark = performance.mark("d", { detail });
      return mark.detail !== detail && mark.detail.n === 1;
    });
    out.detailNull = attempt(() => shape(performance.mark("e", { detail: null })));
    out.detailUncloneable = attempt(() => shape(performance.mark("f", { detail: () => {} })));
    out.startTime = attempt(() => shape(performance.mark("g", { startTime: 42 })));
    out.startTimeNegative = attempt(() => performance.mark("h", { startTime: -1 }));
    out.startTimeNaN = attempt(() => shape(performance.mark("i", { startTime: NaN })));
    out.noName = attempt(() => performance.mark());
    out.nameCoerced = attempt(() => performance.mark(123).name);
    out.badOptions = attempt(() => performance.mark("j", 5));
    out.nullOptions = attempt(() => shape(performance.mark("k", null)));
    out.nowMatches = attempt(() => performance.mark("l").startTime === performance.now());
    out.constructed = attempt(() => shape(new PerformanceMark("n", { startTime: 7, detail: "x" })));
    out.constructedNoName = attempt(() => new PerformanceMark());
    out.constructedNotRecorded = attempt(() => {
      const before = performance.getEntriesByName("o").length;
      new PerformanceMark("o");
      return performance.getEntriesByName("o").length - before;
    });
    out.entries = performance.getEntriesByType("mark").map((entry) => entry.name);
    return report(out);
  },

  async "/measure"() {
    const out = {};
    performance.clearMarks();
    performance.clearMeasures();
    performance.mark("start", { startTime: 10 });
    performance.mark("end", { startTime: 25 });
    out.marks = attempt(() => shape(performance.measure("m1", "start", "end")));
    out.startOnly = attempt(() => shape(performance.measure("m2", "start")));
    out.noMarks = attempt(() => shape(performance.measure("m3")));
    out.options = attempt(() => shape(performance.measure("m4", { start: 1, end: 9 })));
    out.optionsDuration = attempt(() => shape(performance.measure("m5", { start: 2, duration: 5 })));
    out.optionsEndDuration = attempt(() => shape(performance.measure("m6", { end: 20, duration: 5 })));
    out.optionsDetail = attempt(() => shape(performance.measure("m7", { start: 1, end: 2, detail: { k: "v" } })));
    out.optionsMarkNames = attempt(() => shape(performance.measure("m8", { start: "start", end: "end" })));
    out.detailOnly = attempt(() => shape(performance.measure("m9", { detail: 1 })));
    out.allThree = attempt(() => performance.measure("m10", { start: 1, end: 2, duration: 3 }));
    out.optionsAndEnd = attempt(() => performance.measure("m11", { start: 1 }, "end"));
    out.missingMark = attempt(() => performance.measure("m12", "nope"));
    out.missingEnd = attempt(() => performance.measure("m13", "start", "nope"));
    out.negative = attempt(() => performance.measure("m14", { start: -1, end: 2 }));
    out.negativeDuration = attempt(() => performance.measure("m15", { start: 1, duration: -2 }));
    out.timingName = attempt(() => performance.measure("m16", "navigationStart"));
    out.reversed = attempt(() => shape(performance.measure("m17", "end", "start")));
    out.isMeasure = attempt(() => performance.measure("m18", "start", "end") instanceof PerformanceMeasure);
    out.constructor = attempt(() => new PerformanceMeasure());
    performance.mark("dup", { startTime: 1 });
    performance.mark("dup", { startTime: 2 });
    out.dupMark = attempt(() => shape(performance.measure("m19", "dup", "end")));
    out.noName = attempt(() => performance.measure());
    out.entries = performance.getEntriesByType("measure").map((entry) => entry.name);
    return report(out);
  },

  // The static list of entry types an observer accepts.
  async "/supported-entry-types"() {
    return report({ supported: attempt(() => PerformanceObserver.supportedEntryTypes) });
  },
};

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__ready") return new Response("ready");
    const route = routes[pathname];
    if (!route) return new Response("not found", { status: 404 });
    try {
      return await route();
    } catch (error) {
      return report({ uncaught: info(error) });
    }
  },
};
