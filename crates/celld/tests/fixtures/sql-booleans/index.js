// A boolean bound in Durable Object SQL, and what each way of asking for it finds.
export class Flags {
  constructor(ctx) {
    this.sql = ctx.storage.sql;
  }

  async fetch() {
    const sql = this.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS flags (id INTEGER PRIMARY KEY, flag)");
    sql.exec("DELETE FROM flags");
    sql.exec("INSERT INTO flags (id, flag) VALUES (1, ?), (2, ?)", true, false);
    const rows = (query, ...binds) => [...sql.exec(query, ...binds)];
    return Response.json({
      types: rows("SELECT id, typeof(flag) AS type, flag FROM flags ORDER BY id"),
      whereText: rows("SELECT id FROM flags WHERE flag = 'true'"),
      whereOne: rows("SELECT id FROM flags WHERE flag = 1"),
      whereBind: rows("SELECT id FROM flags WHERE flag = ?", true),
      selectBound: rows("SELECT ? AS t, ? AS f, typeof(?) AS ty", true, false, true),
    });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    return env.FLAGS.get(env.FLAGS.idFromName("one")).fetch(request);
  },
};
