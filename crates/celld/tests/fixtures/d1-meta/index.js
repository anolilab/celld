// The `meta` of the results of statements that read, write, or change nothing.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    const db = env.DB;
    const run = async (sql, ...binds) => {
      const { meta } = await db.prepare(sql).bind(...binds).run();
      return {
        changes: meta.changes,
        rows_written: meta.rows_written,
        changed_db: meta.changed_db,
        timings: meta.timings,
        duration: meta.duration,
      };
    };
    return Response.json({
      create: await run("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"),
      insertTwo: await run("INSERT INTO t (v) VALUES ('a'), ('b')"),
      updateNone: await run("UPDATE t SET v = 'z' WHERE id = 99"),
      updateOne: await run("UPDATE t SET v = 'z' WHERE id = 1"),
      createAgain: await run("CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v TEXT)"),
      deleteAll: await run("DELETE FROM t"),
      select: await run("SELECT * FROM t"),
    });
  },
};
