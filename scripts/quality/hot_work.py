"""Run the signed Work correlation workload on disposable loopback services."""
import argparse
from contextlib import ExitStack
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

import hot_audit

GIB = 1024**3
FLOOR = 8 * GIB
BASE = {k: os.environ[k] for k in ("PATH", "USER") if k in os.environ}
BASE["LC_ALL"] = "C"
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def save(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, indent=2)


def run(*cmd, env=BASE, timeout=45, **kw):
    return subprocess.run(cmd, check=True, stdout=subprocess.PIPE, env=env,
                          timeout=timeout, text=True, **kw).stdout.strip()


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)


def wait_ready(proc, probe):
    end = time.monotonic() + 30
    while proc.poll() is None and time.monotonic() < end:
        try:
            if probe():
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise RuntimeError("service not ready, check the process log")


def get(url):
    with HTTP.open(url, timeout=4) as response:
        return response.read().decode()


def swap_bytes():
    if sys.platform == "darwin":
        usage = run("sysctl", "-n", "vm.swapusage", timeout=4)
        return int(float(re.search(r"used\s*=\s*([0-9.]+)M", usage)[1]) * 1024**2)
    info = dict(re.findall(r"^(SwapTotal|SwapFree):\s*(\d+)", Path("/proc/meminfo").read_text(), re.M))
    return (int(info["SwapTotal"]) - int(info["SwapFree"])) * 1024


def config(workers, compress_payloads=False):
    if not 1 <= workers <= 32:
        raise ValueError("each replica requires 1..32 event workers")
    work = {
        "event_inbox": {"async": True, "async_sources": ["probe"], "workers": workers},
        "event_sources": {"probe": {"tenants": ["load"], "require_signed": True, "secret_env": "INTAKE_SECRET"}},
        "correlation_rules": [{"name": "hot-signal", "match": {"event_types": ["signal.observed"]},
                               "key": "subject", "action": "create", "window": "30m",
                               "work_kind": "incident", "template": "review"}],
        "templates": [{"id": "review", "version": 1, "kind": "incident",
                       "stages": [{"id": "ack", "type": "confirm", "confirm": {"prompt": "Review signal"}}]}],
    }
    if compress_payloads:
        work["event_inbox"]["compress_payloads"] = True
    return {"settings": {"default_tenant": "load"}, "work": work}


class Lab:
    def __init__(self, root, out, binaries, cleanup):
        self.root, self.out, self.binaries, self.cleanup = root, out, binaries, cleanup
        self.port = str(free_port())
        self.psql = ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", root,
                     "-p", self.port, "-U", "dbadmin", "-d", "postgres"]
        self.env = dict(BASE, HOME=str(root), TMPDIR=str(root))
        self.swap = swap_bytes()
        self.monitor = cleanup.enter_context((out / "monitor.jsonl").open("x"))
        self.servers = []

    def pg(self, sql):
        return run(*self.psql, "-c", sql, env=dict(self.env, PGOPTIONS="-c statement_timeout=30000"))

    def start_db(self, wal_gib, vacuum_ms):
        data = self.root / "pg"
        run("initdb", "--no-locale", "-E", "UTF8", "-D", data, "-U", "dbadmin",
            "--auth-local=trust", "--auth-host=reject", env=self.env)
        opts = (f"-p {self.port} -k {self.root} -c listen_addresses='' -c shared_preload_libraries=pg_stat_statements "
                f"-c shared_buffers=1GB -c max_wal_size={wal_gib}GB -c autovacuum_naptime=2s "
                f"-c autovacuum_vacuum_cost_delay={vacuum_ms}ms -c log_autovacuum_min_duration=250ms "
                "-c autovacuum_vacuum_scale_factor=0.05 -c wal_compression=lz4")
        self.cleanup.callback(self.stop_db, data)
        run("pg_ctl", "-D", data, "-l", self.out / "postgres.log", "-o", opts, "-w", "-t", "30", "start", env=self.env)
        if self.pg("SHOW data_directory") != str(data):
            raise RuntimeError("unexpected database")
        self.pg("CREATE ROLE receiver LOGIN NOSUPERUSER NOBYPASSRLS; GRANT CREATE ON SCHEMA public TO receiver; "
                "CREATE EXTENSION pg_stat_statements")
        return f"postgres://receiver@/postgres?host={self.root}&port={self.port}&sslmode=disable"

    def stop_db(self, data):
        if (data / "postmaster.pid").exists():
            run("pg_ctl", "-D", data, "-m", "fast", "-w", "-t", "30", "stop", env=self.env)

    def launch(self, name, env, *cmd):
        with (self.out / (name + ".log")).open("x") as log:
            proc = subprocess.Popen(cmd, env=env, cwd=self.root, stdout=log, stderr=subprocess.STDOUT)
        self.cleanup.callback(stop, proc)
        return proc

    def start(self, settings, wal_gib, vacuum_ms):
        url = self.start_db(wal_gib, vacuum_ms)
        port, secret, key, token = free_port(), secrets.token_hex(32), secrets.token_hex(32), secrets.token_hex(32)
        nats_config = self.root / "nats.conf"
        nats_config.write_text(f'authorization {{ token: "{secret}" }}')
        broker = self.launch("nats", self.env, "nats-server", "-a", "127.0.0.1", "-p", str(port),
                             "-js", "-sd", self.root / "jetstream", "-c", nats_config)

        def nats_ready():
            with socket.create_connection(("127.0.0.1", port), timeout=2) as sock:
                return sock.recv(100).startswith(b"INFO ")

        wait_ready(broker, nats_ready)
        self.servers.append(broker)
        tokens = self.root / "tokens.json"
        save(tokens, [{"tenant": "load", "subject": "trial", "sha256": hashlib.sha256(token.encode()).hexdigest(),
                       "roles": ["service", "viewer"]}])
        save(self.out / "config.json", settings)
        env = dict(self.env, HARNESS_AUTH_MODE="token", HARNESS_AUTH_TOKENS_FILE=str(tokens),
                   HARNESS_DATABASE_URL=url, HARNESS_CONFIG=str(self.out / "config.json"), INTAKE_SECRET=key,
                   HARNESS_NATS_URL=f"nats://{secret}@127.0.0.1:{port}", HARNESS_AUTO_MIGRATE="false",
                   HARNESS_ACTIONS_ENABLED="false", HARNESS_ARTIFACT_DIR=str(self.root / "artifacts"))
        harness = self.binaries / "harness"
        run(harness, "migrate", env=env, cwd=self.root)
        hosts = []
        for index in range(2):
            addr = f"127.0.0.1:{free_port()}"
            api = self.launch(f"api{index}", dict(env, HARNESS_HTTP_ADDR=addr,
                              HARNESS_METRICS_ADDR=f"127.0.0.1:{free_port()}"), harness, "all")
            self.servers.append(api)
            hosts.append("http://" + addr)
            wait_ready(api, lambda: get(hosts[-1] + "/readyz"))
        return hosts, dict(self.env, HARNESS_LOAD_TOKEN=token, HARNESS_LOAD_SOURCE_KEY=key)

    def guard(self, clients=()):
        if any(p.poll() is not None for p in self.servers):
            raise RuntimeError("service exited during load")
        pids = [str(p.pid) for p in [*self.servers, *clients] if p.poll() is None]
        rss = [int(k)*1024 for k in run("ps", "-o", "rss=", "-p", ",".join(pids), timeout=4).split()]
        free = min(shutil.disk_usage(path).free for path in (self.root, self.out))
        swap = swap_bytes() - self.swap
        print(json.dumps(dict(at_ns=time.time_ns(), free=free, swap_change=swap, rss=sum(rss),
                              max_rss=max(rss), load=os.getloadavg())), file=self.monitor, flush=True)
        if free < FLOOR or swap > 2*GIB or sum(rss) > 2*GIB or max(rss) > GIB:
            raise RuntimeError("resource safety stop, see monitor.jsonl")

    def measure(self, hosts, env, plan):
        started = time.monotonic()
        clients = []
        for name, host in zip(("a", "b"), hosts):
            settings = plan["clients"][name]
            command = [self.binaries / "harness-loadgen", "-target", host, "-run", name, "-async",
                       "-expect-work", "-gzip-samples", "-samples", self.out / (name + ".jsonl.gz"),
                       "-duration", f"{plan['seconds']}s", "-queue-delay", "3s", "-timeout", "12s"]
            for field, value in settings.items():
                command.extend(["-" + field.replace("_", "-"), str(value)])
            with (self.out / (name + ".json")).open("x") as log, (self.out / (name + ".log")).open("x") as err:
                proc = subprocess.Popen(command, cwd=self.root, env=env, stdout=log, stderr=err)
            self.cleanup.callback(stop, proc)
            clients.append(proc)
        while any(p.poll() is None for p in clients):
            self.guard(clients)
            if time.monotonic() - started > plan["seconds"] + plan.get("recovery_seconds", 0) + 45:
                raise TimeoutError("client deadline exceeded")
            time.sleep(0.5)
        drain = []
        while True:
            self.guard()
            elapsed = time.monotonic() - started - plan["seconds"]
            done = self.pg("""SELECT NOT EXISTS(SELECT FROM event_inbox WHERE processing_state IN ('NEW','FAILED'))
                AND NOT EXISTS(SELECT FROM work_outbox_messages WHERE published_at IS NULL)
                AND NOT EXISTS(SELECT FROM agent_works WHERE status <> 'WAITING')""") == "t"
            drain.append({"after_window": elapsed, "drained": done})
            if done or elapsed >= 300:
                break
            time.sleep(0.5)
        save(self.out / "drain.json", drain)
        for index, host in enumerate(hosts):
            try:
                (self.out / f"metrics{index}.txt").write_text(get(host + "/metrics"))
            except OSError as exc:
                (self.out / f"metrics{index}.error").write_text(type(exc).__name__)
        return [p.returncode for p in clients]

    def export(self):
        (self.out / "profile.psv").write_text(self.pg("""
            SELECT calls, rows, round(total_exec_time::numeric,2), round(mean_exec_time::numeric,3),
                shared_blks_hit, left(regexp_replace(query,'[[:space:]]+',' ','g'),180),
                round(max_exec_time::numeric,3), shared_blks_read, shared_blks_dirtied, wal_bytes
            FROM pg_stat_statements WHERE userid='receiver'::regrole ORDER BY total_exec_time DESC LIMIT 50"""))
        for p in self.servers[1:]:
            stop(p)
        self.servers = self.servers[:1]
        save(self.out / "storage.json", json.loads(self.pg("""
            SELECT json_build_object('rows_sampled', count(*), 'packed', count(payload_snappy),
                'packed_bytes', sum(octet_length(payload_snappy)), 'inbox_bytes', pg_total_relation_size('event_inbox'),
                'wal', (SELECT row_to_json(w) FROM pg_stat_wal w),
                'inbox', (SELECT row_to_json(t) FROM pg_stat_user_tables t WHERE relid='event_inbox'::regclass))
            FROM (SELECT payload_snappy FROM event_inbox ORDER BY id LIMIT 10000) sample""")))
        save(self.out / "controls.json", json.loads(self.pg(hot_audit.CONTROLS)))
        (self.out / "controls.sql").write_text(hot_audit.CONTROLS)
        sql = hot_audit.EVENTS
        (self.out / "export.sql").write_text(sql)
        with (self.out / "events.tsv.gz").open("xb") as dest:
            source = subprocess.Popen([*self.psql, "-c", f"COPY ({sql}) TO STDOUT WITH (NULL '')"],
                                      env=dict(self.env, PGOPTIONS="-c statement_timeout=180000"), stdout=subprocess.PIPE)
            self.cleanup.callback(stop, source)
            compress = subprocess.Popen(["gzip", "-1"], stdin=source.stdout, stdout=dest, env=self.env)
            source.stdout.close()
            self.cleanup.callback(stop, compress)
            deadline = time.monotonic() + 190
            while compress.poll() is None:
                self.guard()
                if time.monotonic() >= deadline:
                    raise TimeoutError("database export deadline exceeded")
                time.sleep(0.5)
            if source.wait(timeout=5) or compress.returncode:
                raise RuntimeError("incomplete database export")


def disk_budget(plan, binaries, settings, pilot, wal_gib=2, vacuum_ms=0):
    if type(vacuum_ms) is not int or not 0 <= vacuum_ms <= 100:
        raise ValueError("vacuum-delay-ms must be an integer in 0..100")
    if type(wal_gib) is not int or not 1 <= wal_gib <= 32:
        raise ValueError("wal-gib must be an integer in 1..32")
    per_key = 6144 if plan["scenario"] == "hot" else 12288
    measured = None
    if pilot is not None:
        report = hot_audit.audit(pilot)
        source = hot_audit.read(pilot / "plan.json")
        env = hot_audit.read(pilot / "conditions.json")
        if env.get("postgres_settings", [])[:1] != [f"{wal_gib}GB"]:
            raise ValueError("pilot requires matching PostgreSQL max_wal_size")
        if env.get("vacuum_ms", 0) != vacuum_ms:
            raise ValueError("pilot requires matching vacuum delay")
        rows = report["unique"]["persisted"]
        if (not report["ok"] or rows < 50000 or env["binaries"] != binaries or hot_audit.read(pilot / "config.json") != settings
                or source.get("batch_rate") != plan.get("batch_rate")
                or source["scenario"] != plan["scenario"] or source["redeliver_every"] != plan["redeliver_every"]):
            raise ValueError("pilot requires 50000+ reconciled keys and matching binaries, settings, scenario and redelivery")
        growth = hot_audit.read(pilot / "execution.json")["final_bytes"] - env["initial_bytes"]
        evidence = sum(path.stat().st_size for path in pilot.iterdir() if path.is_file())
        measured = math.ceil((growth + evidence) / rows)
        per_key = max(4096, math.ceil(measured * 1.35))
    wal_and_temp = (wal_gib + 1) * GIB
    required = FLOOR + wal_and_temp + hot_audit.planned_keys(plan) * per_key
    return dict(required=required, reserve=FLOOR, wal_and_temp=wal_and_temp, bytes_per_key=per_key,
                measured_per_key=measured, pilot_sha256=hot_audit.digest(pilot / "hashes.json") if pilot else None)


def execute(args):
    plan = hot_audit.workload(args.scenario, args.rate, args.seconds, args.redeliver_every, args.batch_rate,
                              args.recovery_seconds)
    settings = config(args.workers, args.compress_payloads)
    out = args.out.resolve()
    out.mkdir(mode=0o700)
    binaries = args.bin_dir.resolve()
    tmp = "/private/tmp" if sys.platform == "darwin" else "/tmp"
    hashes = {name: hot_audit.digest(binaries / name) for name in ("harness", "harness-loadgen")}
    budget = disk_budget(plan, hashes, settings, args.pilot, args.wal_gib, args.vacuum_delay_ms)
    save(out / "disk.json", budget)
    if min(shutil.disk_usage(path).free for path in (out, tmp)) < budget["required"]:
        raise RuntimeError(f"insufficient free space, projected requirement {budget['required']} bytes including reserve")
    plan["source_sha256"] = hot_audit.source_digest(plan)
    save(out / "plan.json", plan)
    with tempfile.TemporaryDirectory(dir=tmp, prefix="hot-work-") as root, ExitStack() as cleanup:
        lab = Lab(Path(root), out, binaries, cleanup)
        hosts, env = lab.start(settings, args.wal_gib, args.vacuum_delay_ms)
        safety = lab.pg("SHOW fsync; SHOW synchronous_commit; SHOW full_page_writes; "
                        "SELECT rolsuper,rolbypassrls FROM pg_roles WHERE rolname='receiver'").splitlines()
        if safety != ["on", "on", "on", "f|f"]:
            raise RuntimeError("unexpected durability or application role privileges")
        db_size = "SELECT pg_database_size('postgres')"
        conditions = dict(platform=platform.platform(), cpus=os.cpu_count(), postgres=lab.pg("select version()"),
                          nats=run("nats-server", "-v"), safety=safety, initial_bytes=int(lab.pg(db_size)),
                          binaries=hashes, vacuum_ms=args.vacuum_delay_ms,
                          postgres_settings=lab.pg("SHOW max_wal_size; SHOW wal_compression; SHOW shared_buffers; "
                                                   "SHOW autovacuum_naptime; SHOW autovacuum_vacuum_cost_delay; "
                                                   "SHOW autovacuum_vacuum_scale_factor").splitlines())
        if conditions["postgres_settings"][:1] != [f"{args.wal_gib}GB"]:
            raise RuntimeError("unexpected PostgreSQL max_wal_size")
        if conditions["postgres_settings"][4] != (f"{args.vacuum_delay_ms}ms" if args.vacuum_delay_ms else "0"):
            raise RuntimeError("unexpected PostgreSQL vacuum delay")
        save(out / "conditions.json", conditions)
        lab.guard()
        lab.pg("SELECT pg_stat_statements_reset()")
        exits = lab.measure(hosts, env, plan)
        save(out / "execution.json", dict(exit_codes=exits, final_bytes=int(lab.pg(db_size))))
        lab.export()
    save(out / "hashes.json", {p.name: hot_audit.digest(p) for p in sorted(out.iterdir()) if p.is_file()})
    result = hot_audit.audit(out)
    save(out / "result.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    load = commands.add_parser("run")
    load.add_argument("--bin-dir", required=True, type=Path)
    load.add_argument("--workers", type=int, default=3, help="inbox workers per service replica (1..32)")
    load.add_argument("--wal-gib", type=int, default=2, help="isolated PostgreSQL max_wal_size in GiB (1..32)")
    load.add_argument("--vacuum-delay-ms", type=int, default=0, help="isolated PostgreSQL vacuum cost delay (0..100 ms)")
    load.add_argument("--pilot", type=Path, help="calibrate disk projections from a reconciled run")
    load.add_argument("--scenario", choices=["hot", "mixed"], default="hot")
    load.add_argument("--rate", type=int, default=1000, help="unique events/s, excluding redeliveries")
    load.add_argument("--seconds", type=int, default=3)
    load.add_argument("--redeliver-every", type=int, default=0, help="extra copy per N unique events")
    load.add_argument("--batch-rate", type=int, default=0, help="batch arrivals/s per client (default individual arrivals)")
    load.add_argument("--recovery-seconds", type=int, default=0, help="continue at 5k/s after the 20k/s burst")
    load.add_argument("--compress-payloads", action="store_true", help="enable PostgreSQL inbox compression on both replicas")
    for cmd in (load, commands.add_parser("audit")):
        cmd.add_argument("--out", type=Path, required=True)
        gate = cmd.add_mutually_exclusive_group()
        gate.add_argument("--require-sustained-window", action="store_true", help="also enforce the normal-load window thresholds")
        gate.add_argument("--require-burst-window", action="store_true", help="also enforce 20k/s for 60s and drain within 300s")
    args = parser.parse_args()
    os.umask(0o077)
    def interrupt(signum, frame):
        raise InterruptedError("load trial terminated")

    signal.signal(signal.SIGTERM, interrupt)
    result = execute(args) if args.command == "run" else hot_audit.audit(args.out)
    print(json.dumps(result, indent=2))
    passed = (result["ok"] and (not args.require_sustained_window or result["sustained_window"]["passed"])
              and (not args.require_burst_window or result["burst_window"]["passed"]))
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
