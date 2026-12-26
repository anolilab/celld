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
