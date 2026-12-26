// A boolean bound in Durable Object SQL, and what each way of asking for it finds.
export class Flags {
  constructor(ctx) {
    this.sql = ctx.storage.sql;
  }

  async fetch(request) {
    const sql = this.sql;
    const { pathname } = new URL(request.url);
    if (pathname === "/migrate") return this.migrate();
    if (pathname === "/refused") return this.refused();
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

// Statements that bound a boolean as 1 or 0 and worked, and are refused or answer
// otherwise now that it is text.
Flags.prototype.refused = function () {
  const sql = this.sql;
  const tried = (...statements) => {
    try {
      for (const [query, ...binds] of statements) sql.exec(query, ...binds).toArray();
      return "stored";
    } catch (error) {
      return "refused";
    }
  };
  return Response.json({
    strictInt: tried(["CREATE TABLE s1 (c INT) STRICT"], ["INSERT INTO s1 VALUES (?)", true]),
    strictInteger: tried(["CREATE TABLE s2 (c INTEGER) STRICT"], ["INSERT INTO s2 VALUES (?)", true]),
    strictReal: tried(["CREATE TABLE s3 (c REAL) STRICT"], ["INSERT INTO s3 VALUES (?)", true]),
    strictBlob: tried(["CREATE TABLE s4 (c BLOB) STRICT"], ["INSERT INTO s4 VALUES (?)", true]),
    strictText: tried(["CREATE TABLE s5 (c TEXT) STRICT"], ["INSERT INTO s5 VALUES (?)", true]),
    strictAny: tried(["CREATE TABLE s6 (c ANY) STRICT"], ["INSERT INTO s6 VALUES (?)", true]),
    primaryKey: tried(["CREATE TABLE p1 (id INTEGER PRIMARY KEY)"], ["INSERT INTO p1 VALUES (?)", true]),
    checkInList: tried(["CREATE TABLE c1 (c CHECK (c IN (0, 1)))"], ["INSERT INTO c1 VALUES (?)", true]),
    caseWhen: [...sql.exec("SELECT CASE WHEN ? THEN 'yes' ELSE 'no' END AS t, CASE WHEN ? THEN 'yes' ELSE 'no' END AS f", true, false)],
  });
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    return env.FLAGS.get(env.FLAGS.idFromName("one")).fetch(request);
  },
};
