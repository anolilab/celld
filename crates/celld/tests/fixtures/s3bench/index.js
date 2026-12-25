// The Worker the `s3bench` target runs on every runtime it compares: one
// SQLite-backed Durable Object per agent, and a single shared one for the hot
// workload. A write appends a row and answers with the row's number, so the
// driver can tell a lost or repeated write from a slow one. A sustained write
// upserts one 64-byte value and answers with how many upserts the object took.
export class Agent {
  constructor(state) {
    this.sql = state.storage.sql;
    this.sql.exec(
      "CREATE TABLE IF NOT EXISTS turns (id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, event TEXT NOT NULL)",
    );
    this.sql.exec(
      "CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, payload TEXT NOT NULL)",
    );
  }

  fetch(request) {
    if (new URL(request.url).pathname.startsWith("/sustained/")) {
      const payload = (crypto.randomUUID() + crypto.randomUUID()).replaceAll("-", "").slice(0, 64);
      const row = this.sql
        .exec(
          "INSERT INTO state (id, n, payload) VALUES (1, 1, ?) ON CONFLICT(id) DO UPDATE SET n = n + 1, payload = excluded.payload RETURNING n",
          payload,
        )
        .one();
      return Response.json({ n: row.n });
    }
    const row = this.sql
      .exec(
        "INSERT INTO turns (at, event) VALUES (?, ?) RETURNING id",
        new Date().toISOString(),
        crypto.randomUUID(),
      )
      .one();
    return Response.json({ n: row.id });
  }
}

export default {
  fetch(request, env) {
    const { pathname } = new URL(request.url);
    // Touches no storage, so waiting for readiness adds no bucket request.
    if (pathname === "/__ready") {
      return new Response("ready");
    }
    if (request.method !== "POST") {
      return new Response("not found", { status: 404 });
    }
    const agent = pathname.match(/^\/agent\/([^/]+)\/write$/);
    const sustained = pathname.match(/^\/sustained\/([^/]+)$/);
    const name = agent
      ? agent[1]
      : sustained
        ? `sustained-${sustained[1]}`
        : pathname === "/hot/write"
          ? "hot"
          : null;
    if (name === null) {
      return new Response("not found", { status: 404 });
    }
    return env.AGENT.get(env.AGENT.idFromName(name)).fetch(request);
  },
};
