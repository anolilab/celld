// A boolean bound in Durable Object SQL, and what each way of asking for it finds.
export class Flags {
  constructor(ctx) {
    this.sql = ctx.storage.sql;
  }

  async fetch(request) {
    const sql = this.sql;
    if (new URL(request.url).pathname === "/migrate") return this.migrate();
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

Flags.prototype.migrate = function () {
  const sql = this.sql;
  const rows = (query, ...binds) => [...sql.exec(query, ...binds)];
  // Rows that an application wrote when a boolean was bound as 1 and 0.
  sql.exec("CREATE TABLE IF NOT EXISTS old (id INTEGER PRIMARY KEY, flag)");
  sql.exec("DELETE FROM old");
  sql.exec("INSERT INTO old (id, flag) VALUES (1, 1), (2, 0)");
  const byBoolean = rows("SELECT id FROM old WHERE flag = ?", true);
  const byNumber = rows("SELECT id FROM old WHERE flag = ?", Number(true));
  // The rewrite: one statement, once.
  sql.exec("UPDATE old SET flag = CASE flag WHEN 1 THEN 'true' WHEN 0 THEN 'false' ELSE flag END WHERE typeof(flag) = 'integer'");
  return Response.json({
    byBoolean,
    byNumber,
    rewritten: rows("SELECT id, typeof(flag) AS type, flag FROM old ORDER BY id"),
    byBooleanAfter: rows("SELECT id FROM old WHERE flag = ?", true),
  });
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    return env.FLAGS.get(env.FLAGS.idFromName("one")).fetch(request);
  },
};
