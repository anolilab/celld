// What a call did, as data: its result, or the error's name and message.
const attempt = (run) => {
  try {
    return { ok: true, value: run() };
  } catch (error) {
    return { ok: false, name: error?.name, message: String(error?.message) };
  }
};

export class Sql {
  constructor(ctx) {
    this.ctx = ctx;
    this.sql = ctx.storage.sql;
  }

  async fetch(request) {
    const { pathname } = new URL(request.url);
    const sql = this.sql;
    const out = {};
    if (pathname === "/empty") {
      for (const [label, text] of [
        ["empty", ""],
        ["spaces", "   "],
        ["newline", "\n\t"],
        ["semicolon", ";"],
        ["semicolons", ";;  ;"],
        ["lineComment", "-- nothing here"],
        ["blockComment", "/* nothing */"],
        ["commentsAndSemicolons", "/* a */ ; -- b\n ;"],
      ]) {
        out[label] = attempt(() => [...sql.exec(text)]);
      }
      out.afterEmpty = attempt(() => [...sql.exec("SELECT 1 AS one")]);
      out.statementThenEmpty = attempt(() => [...sql.exec("SELECT 2 AS two; ")]);
      return Response.json(out);
    }
    if (pathname === "/booleans") {
      sql.exec("CREATE TABLE IF NOT EXISTS flags (id INTEGER PRIMARY KEY, flag)");
      sql.exec("DELETE FROM flags");
      sql.exec("INSERT INTO flags (id, flag) VALUES (1, ?), (2, ?)", true, false);
      out.types = [...sql.exec("SELECT id, typeof(flag) AS type, flag FROM flags ORDER BY id")];
      out.whereTrueText = [...sql.exec("SELECT id FROM flags WHERE flag = 'true'")];
      out.whereOne = [...sql.exec("SELECT id FROM flags WHERE flag = 1")];
      out.whereBind = [...sql.exec("SELECT id FROM flags WHERE flag = ?", true)];
      out.whereBindFalse = [...sql.exec("SELECT id FROM flags WHERE flag = ?", false)];
      out.truthy = [...sql.exec("SELECT id FROM flags WHERE flag ORDER BY id")];
      out.inList = [...sql.exec("SELECT id FROM flags WHERE flag IN (?, ?) ORDER BY id", true, false)];
      out.selectBound = [...sql.exec("SELECT ? AS t, ? AS f, typeof(?) AS ty", true, false, true)];
      out.update = attempt(() => {
        sql.exec("UPDATE flags SET flag = ? WHERE id = 2", true);
        return [...sql.exec("SELECT id, typeof(flag) AS type FROM flags ORDER BY id")];
      });
      out.insertInteger = attempt(() => {
        sql.exec("INSERT INTO flags (id, flag) VALUES (3, 1), (4, 0)");
        return [...sql.exec("SELECT id, typeof(flag) AS type FROM flags WHERE id > 2 ORDER BY id")];
      });
      return Response.json(out);
    }
    return new Response("not found", { status: 404 });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    return env.SQL.get(env.SQL.idFromName("one")).fetch(request);
  },
};
