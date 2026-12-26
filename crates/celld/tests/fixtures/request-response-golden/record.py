#!/usr/bin/env python3
"""Records what the pinned workerd answers to every request of the conformance
fixture `request-response`, on both sides of each compatibility date the
answers depend on, and writes the files next to this one.

    python3 -I record.py <path to the pinned workerd binary>

The binary is the one `cargo bench -p celld --bench conformance` unpacks under
`target/conformance-workerd/`. A date or a flag is added by adding its entry to
`SIDES` below and recording again.
"""
import json, os, random, re, shutil, subprocess, sys, tempfile, time, urllib.error, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURE = os.path.join(HERE, "..", "conformance", "request-response")
WORKERD_VERSION = "1.20261211.1"
CONFIG = """using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    (name = "main", worker = .worker),
    (name = "net", network = (allow = ["public", "private", "local"])),
  ],
  sockets = [(name = "http", address = "127.0.0.1:PORT", http = (), service = "main")],
);
const worker :Workerd.Worker = (
  modules = [(name = "worker.js", esModule = embed "worker.js")],
  compatibilityDate = "DATE",
  globalOutbound = "net",
  compatibilityFlags = FLAGS,
);
"""

# The answers that depend on a date, by the flag that moves them: the day
# before, the day of, and the day of with the flag turned off.
SIDES = {
    "fetch-standard-url": {
        "flag": "fetch_standard_url",
        "opt_out": "fetch_legacy_url",
        "names": ["fetch-relative", "fetch-bad-url", "request-relative-url", "request-bad-url",
                  "request-url-normalised", "request-url-of-a-copy"],
        "before": ("2024-06-02", []),
        "after": ("2024-06-03", []),
        "opted_out": ("2026-12-20", ["fetch_legacy_url"]),
    },
    "enhanced-error-serialization": {
        "flag": "enhanced_error_serialization",
        "names": ["abort-reasons"],
        "before": ("2026-04-20", []),
        "after": ("2026-04-21", []),
    },
}
BASE = ("2026-01-01", [])


def normalise(text):
    return re.sub(r"reference = \w+", "reference = X",
                  re.sub(r"(127\.0\.0\.1|localhost):\d+", r"\1:PORT", text))


def record(workerd, date, flags, requests):
    for _ in range(8):
        port = random.randint(39200, 39990)
        work = tempfile.mkdtemp(prefix="record-")
        shutil.copy(os.path.join(FIXTURE, "worker.js"), work)
        config = CONFIG.replace("PORT", str(port)).replace("DATE", date).replace("FLAGS", json.dumps(flags))
        open(os.path.join(work, "config.capnp"), "w").write(config)
        process = subprocess.Popen([workerd, "serve", "--experimental", "config.capnp"], cwd=work,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        answers = None
        for _ in range(300):
            if process.poll() is not None:
                break
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/__ready", timeout=1).read()
                answers = {}
                break
            except Exception:
                time.sleep(0.1)
        if answers is not None:
            for request in requests:
                try:
                    reply = urllib.request.urlopen(f"http://127.0.0.1:{port}{request['path']}", timeout=20)
                    status, text = reply.status, reply.read().decode("utf8")
                except urllib.error.HTTPError as error:
                    status, text = error.code, error.read().decode("utf8")
                text = normalise(text)
                try:
                    answers[request["name"]] = [status, json.loads(text)]
                except ValueError:
                    answers[request["name"]] = [status, text]
        process.kill()
        process.wait()
        shutil.rmtree(work, ignore_errors=True)
        if answers is not None:
            return answers
    raise SystemExit(f"workerd did not start for {date} {flags}")


def write(name, value):
    with open(os.path.join(HERE, name), "w") as out:
        json.dump(value, out, indent=1, sort_keys=True)
        out.write("\n")


def main():
    workerd = sys.argv[1]
    requests = json.load(open(os.path.join(FIXTURE, "script.json")))["requests"]
    meta = {"workerd": WORKERD_VERSION, "fixture": "conformance/request-response"}
    date, flags = BASE
    write("base.json", {**meta, "date": date, "flags": flags, "answers": record(workerd, date, flags, requests)})
    for file, entry in SIDES.items():
        out = {**meta, "flag": entry["flag"]}
        if "opt_out" in entry:
            out["opt_out"] = entry["opt_out"]
        chosen = [request for request in requests if request["name"] in entry["names"]]
        for side in ("before", "after", "opted_out"):
            if side in entry:
                date, flags = entry[side]
                out[side] = {"date": date, "flags": flags, "answers": record(workerd, date, flags, chosen)}
        write(file + ".json", out)


main()
