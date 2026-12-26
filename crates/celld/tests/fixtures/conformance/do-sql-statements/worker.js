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
      out.whereBindOne = [...sql.exec("SELECT id FROM flags WHERE flag = ?", 1)];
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
      // A rows written as integers are not found by a boolean, and are found by the integer.
      out.integerRowsByBoolean = [...sql.exec("SELECT id FROM flags WHERE id > 2 AND flag = ?", true)];
      out.integerRowsByNumber = [...sql.exec("SELECT id FROM flags WHERE id > 2 AND flag = ?", Number(true))];
      return Response.json(out);
    }
    if (pathname === "/affinities") {
      for (const [label, type] of [
        ["integer", "INTEGER"], ["text", "TEXT"], ["numeric", "NUMERIC"], ["real", "REAL"],
        ["none", ""], ["blob", "BLOB"],
      ]) {
        out[label] = attempt(() => {
          sql.exec(`DROP TABLE IF EXISTS a_${label}`);
          sql.exec(`CREATE TABLE a_${label} (id INTEGER PRIMARY KEY, flag ${type})`);
          sql.exec(`INSERT INTO a_${label} (id, flag) VALUES (1, ?), (2, ?)`, true, false);
          return {
            rows: [...sql.exec(`SELECT id, typeof(flag) AS type, flag FROM a_${label} ORDER BY id`)],
            whereTrue: [...sql.exec(`SELECT id FROM a_${label} WHERE flag = ?`, true)],
            whereText: [...sql.exec(`SELECT id FROM a_${label} WHERE flag = 'true'`)],
            whereOne: [...sql.exec(`SELECT id FROM a_${label} WHERE flag = 1`)],
          };
        });
      }
      // A statement that worked when a boolean was an integer and is refused now.
      const refusal = (result) => result.ok ? result : {
        ok: false,
        refused: result.message
          .replace(/^SQL error: (?:step|prepare) SQL cursor: /, "")
          .replace(/: SQLITE_\w+.*$/, ""),
      };
      out.primaryKey = refusal(attempt(() => {
        sql.exec("DROP TABLE IF EXISTS pk");
        sql.exec("CREATE TABLE pk (id INTEGER PRIMARY KEY, v)");
        sql.exec("INSERT INTO pk (id, v) VALUES (?, 1)", true);
        return [...sql.exec("SELECT id, v FROM pk")];
      }));
      out.checkInList = refusal(attempt(() => {
        sql.exec("DROP TABLE IF EXISTS ck");
        sql.exec("CREATE TABLE ck (c CHECK (c IN (0, 1)))");
        sql.exec("INSERT INTO ck (c) VALUES (?)", true);
        return [...sql.exec("SELECT c FROM ck")];
      }));
      out.checkBoolean = refusal(attempt(() => {
        sql.exec("DROP TABLE IF EXISTS ckb");
        sql.exec("CREATE TABLE ckb (c CHECK (c IN ('true', 'false')))");
        sql.exec("INSERT INTO ckb (c) VALUES (?), (?)", true, false);
        return [...sql.exec("SELECT c FROM ckb ORDER BY c")];
      }));
      out.caseWhen = attempt(() => [
        ...sql.exec("SELECT CASE WHEN ? THEN 'yes' ELSE 'no' END AS t, CASE WHEN ? THEN 'yes' ELSE 'no' END AS f", true, false),
      ]);
      out.arithmetic = refusal(attempt(() => [...sql.exec("SELECT ? + 1 AS plusOne, ? * 2 AS twice", true, false)]));
      for (const [label, type] of [["integer", "INTEGER"], ["text", "TEXT"], ["real", "REAL"], ["blob", "BLOB"], ["int", "INT"], ["any", "ANY"]]) {
        // The two runtimes word a failing statement around the same SQLite message, so
        // what is compared of a refusal is that message.
        const result = attempt(() => {
          sql.exec(`DROP TABLE IF EXISTS s_${label}`);
          sql.exec(`CREATE TABLE s_${label} (id INTEGER PRIMARY KEY, flag ${type}) STRICT`);
          sql.exec(`INSERT INTO s_${label} (id, flag) VALUES (1, ?)`, true);
          return [...sql.exec(`SELECT id, typeof(flag) AS type, flag FROM s_${label}`)];
        });
        out[`strict ${label}`] = result.ok
          ? result
          : { ok: false, refused: /cannot store \w+ value in \w+ column [\w.]+/.exec(result.message)?.[0] ?? result.message };
      }
      out.defaultValue = attempt(() => {
        sql.exec("DROP TABLE IF EXISTS defaults");
        sql.exec("CREATE TABLE defaults (id INTEGER PRIMARY KEY, flag DEFAULT 'true')");
        sql.exec("INSERT INTO defaults (id) VALUES (1)");
        sql.exec("INSERT INTO defaults (id, flag) VALUES (2, ?)", false);
        return [...sql.exec("SELECT id, typeof(flag) AS type, flag FROM defaults ORDER BY id")];
      });
      out.insertSelect = attempt(() => {
        sql.exec("DROP TABLE IF EXISTS copy");
        sql.exec("CREATE TABLE copy (id INTEGER PRIMARY KEY, flag)");
        sql.exec("INSERT INTO copy (id, flag) SELECT 1, ?", true);
        return [...sql.exec("SELECT id, typeof(flag) AS type, flag FROM copy")];
      });
      out.casesAndFunctions = attempt(() => [
        ...sql.exec("SELECT CASE WHEN ? THEN 'yes' ELSE 'no' END AS c, json(?) AS j, coalesce(?, 1) AS k, ? = 'true' AS eq", true, false, true, true),
      ]);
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
