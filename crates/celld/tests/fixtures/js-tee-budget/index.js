// ReadableStream.tee() bounds the skew between its branches: the bytes the
// branches hold between them may not run more than 32 MiB past what the
// slower one has read. Each check runs in the isolate and reports "ok" or why
// not.
const MIB = 1 << 20;
const MESSAGE =
  "tee branch fell more than 32 MiB behind its sibling; read both branches concurrently";

function equal(actual, expected, what) {
  if (actual !== expected)
    throw new Error(`${what}: got ${JSON.stringify(actual)}, want ${JSON.stringify(expected)}`);
}

// A source of `count` chunks of one MiB each, made one per pull.
function source(count, make = () => new Uint8Array(MIB), extra = {}) {
  let produced = 0;
  return new ReadableStream({
    pull(controller) {
      if (produced++ >= count) controller.close();
      else controller.enqueue(make());
    },
    ...extra,
  });
}

function size(chunk) {
  return typeof chunk === "string" ? chunk.length * 2 : chunk.byteLength;
}

async function drain(reader) {
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return total;
    total += size(value);
  }
}

async function failure(promise) {
  try {
    await promise;
    return "resolved";
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }
}

// Reads one branch to the end while the other is not touched, then reads the
// other: it must fail with the budget message, and the drained one must have
// seen every byte.
async function lagging(stream, mebibytes) {
  const [first, second] = stream.tee();
  equal(await drain(first.getReader()), mebibytes * MIB, "bytes the read branch saw");
  equal(await failure(second.getReader().read()), MESSAGE, "the lagging branch's read");
}

const checks = {
  async the_lagging_branch_fails_loudly() {
    await lagging(source(48), 48);
  },
  async a_lagging_string_branch_fails_too() {
    // Two bytes per UTF-16 code unit: 24 chunks of 1 Mi code units are 48 MiB.
    const text = "a".repeat(MIB);
    const [first, second] = source(24, () => text).tee();
    equal(await drain(first.getReader()), 24 * MIB * 2, "bytes the read branch saw");
    equal(await failure(second.getReader().read()), MESSAGE, "the lagging branch's read");
  },
  async a_lagging_byte_stream_branch_fails_too() {
    let produced = 0;
    const bytes = new ReadableStream({
      type: "bytes",
      pull(controller) {
        if (produced++ >= 48) controller.close();
        else controller.enqueue(new Uint8Array(MIB));
      },
    });
    await lagging(bytes, 48);
  },
  async skew_inside_the_budget_is_buffered() {
    const [first, second] = source(24).tee();
    equal(await drain(first.getReader()), 24 * MIB, "first branch");
    equal(await drain(second.getReader()), 24 * MIB, "second branch");
  },
  async branches_read_together_never_fail() {
    const [first, second] = source(64).tee();
    const [a, b] = await Promise.all([drain(first.getReader()), drain(second.getReader())]);
    equal(a, 64 * MIB, "first branch");
    equal(b, 64 * MIB, "second branch");
  },
  async branches_read_in_turn_never_fail() {
    const [first, second] = source(64).tee();
    const ra = first.getReader();
    const rb = second.getReader();
    let seen = 0;
    for (;;) {
      const a = await ra.read();
      const b = await rb.read();
      equal(a.done, b.done, "both branches end together");
      if (a.done) break;
      seen += size(a.value);
    }
    equal(seen, 64 * MIB, "bytes");
  },
  // With the sibling cancelled there is nobody to be behind.
  async a_lone_branch_keeps_everything() {
    const [first, second] = source(64).tee();
    await second.cancel("done");
    equal(await drain(first.getReader()), 64 * MIB, "bytes");
  },
  // The source is cancelled once both branches are gone.
  async the_source_is_cancelled_when_both_branches_are() {
    let cancelled = false;
    const [first, second] = source(4, undefined, {
      cancel() {
        cancelled = true;
      },
    }).tee();
    await first.cancel("a");
    equal(cancelled, false, "cancelled after one branch");
    await second.cancel("b");
    equal(cancelled, true, "cancelled after both branches");
  },
  // The source is cancelled with the reason of the last branch to cancel, as
  // workerd does; the spec's joined array is not used.
  async the_source_is_cancelled_with_the_last_reason() {
    let seen;
    const stream = new ReadableStream({
      cancel(reason) {
        seen = reason;
      },
    });
    const [first, second] = stream.tee();
    await first.cancel("a");
    await second.cancel("b");
    equal(JSON.stringify(seen), '"b"', "the source's cancel reason");
  },
  // Worker code may replace Number.isFinite; a tee must not depend on it.
  async a_replaced_number_is_finite_does_not_break_a_tee() {
    const original = Number.isFinite;
    Number.isFinite = () => false;
    try {
      const [first, second] = source(3).tee();
      const [a, b] = await Promise.all([drain(first.getReader()), drain(second.getReader())]);
      equal(a, 3 * MIB, "first branch");
      equal(b, 3 * MIB, "second branch");
    } finally {
      Number.isFinite = original;
    }
  },
  // One chunk over the budget is queued for both branches. Reading one to the
  // end leaves the other holding it alone, so when the source then ends the
  // other branch must fail, not close with the chunk still readable.
  async the_last_chunk_cannot_escape_the_budget() {
    const [first, second] = source(1, () => new Uint8Array(40 * MIB)).tee();
    // Let both branches queue the chunk before either is read.
    await new Promise((resolve) => setTimeout(resolve, 50));
    equal(await drain(first.getReader()), 40 * MIB, "bytes the read branch saw");
    equal(await failure(second.getReader().read()), MESSAGE, "the lagging branch's read");
  },
  // One-byte chunks are not free: each queued chunk costs the floor, so a
  // branch nobody reads fails at about 32 MiB / 64 chunks, not at 33 million.
  async tiny_byte_chunks_are_charged_the_floor() {
    let produced = 0;
    const bytes = new ReadableStream({
      type: "bytes",
      pull(controller) {
        if (produced++ >= 700000) controller.close();
        else controller.enqueue(new Uint8Array(1));
      },
    });
    const [first, second] = bytes.tee();
    equal(await drain(first.getReader()), 700000, "bytes the read branch saw");
    equal(await failure(second.getReader().read()), MESSAGE, "the lagging branch's read");
  },
  // Bytes already copied into a pending BYOB read are held too: a branch whose
  // read waits for far more than it has still fails when its sibling runs
  // past the budget.
  async bytes_in_a_pending_byob_read_are_held() {
    let produced = 0;
    const bytes = new ReadableStream({
      type: "bytes",
      pull(controller) {
        if (produced++ >= 48) controller.close();
        else controller.enqueue(new Uint8Array(MIB));
      },
    });
    const [first, second] = bytes.tee();
    const lagging = second.getReader({ mode: "byob" });
    const pending = failure(lagging.read(new Uint8Array(48 * MIB), { min: 48 * MIB }));
    equal(await drain(first.getReader()), 48 * MIB, "bytes the read branch saw");
    equal(await pending, MESSAGE, "the pending byob read");
  },
  async a_source_error_reaches_both_branches() {
    const failing = new ReadableStream({
      pull(controller) {
        controller.error(new Error("source broke"));
      },
    });
    const [first, second] = failing.tee();
    equal(await failure(first.getReader().read()), "source broke", "first branch");
    equal(await failure(second.getReader().read()), "source broke", "second branch");
  },
};

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__ready") return new Response("ready");
    const results = {};
    for (const [name, check] of Object.entries(checks)) {
      try {
        await check();
        results[name] = "ok";
      } catch (error) {
        results[name] = `fail: ${error?.message ?? error}`;
      }
    }
    return Response.json(results);
  },
};
