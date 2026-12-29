"""Local, isolated physical replication drill for the migrated control plane."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

ENV = {k: v for k, v in os.environ.items() if not k.startswith(("PG", "HARNESS_"))}
PORT = "55490"


def run(*cmd, timeout=60, **env):
    return subprocess.run(cmd, env={**ENV, **env}, check=True, text=True, stdout=subprocess.PIPE,
                          timeout=timeout).stdout.strip()


def wait_for(probe, timeout=30):
    deadline = time.monotonic() + timeout
    while not probe():
        if time.monotonic() >= deadline:
            raise TimeoutError("replication readiness deadline exceeded")
        time.sleep(0.1)


class Node:
    def __init__(self, root, name):
        self.name = name
        self.socket = root / name
        self.socket.mkdir()
        self.data = self.socket / "data"
        self.dsn = f"host={self.socket} port={PORT} user=postgres dbname=postgres connect_timeout=3"

    def start(self):
        run("pg_ctl", "-D", self.data, "-l", self.socket / "server.log", "-w", "-t", "30",
            "-o", f"-k {self.socket} -p {PORT} -c listen_addresses='' -c shared_buffers=32MB", "start")

    def stop(self, crash=False):
        if (self.data / "postmaster.pid").exists():
            run("pg_ctl", "-D", self.data, "-m", "immediate" if crash else "fast", "-w", "-t", "30", "stop")

    def promote_after(self, old, *, crash, checkpoint=None):
        old.stop(crash=crash)
        if (old.data / "postmaster.pid").exists():
            raise RuntimeError("old writer still running")
        if not checkpoint or self.sql(f"SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn()>='{checkpoint}'::pg_lsn") != "t":
            raise RuntimeError("unconfirmed standby checkpoint")
        run("pg_ctl", "-D", self.data, "-t", "30", "-w", "promote")
        wait_for(lambda: self.sql("SELECT NOT pg_is_in_recovery()") == "t")

    def sql(self, query):
        return run("psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-d", self.dsn, "-c", query,
                   PGOPTIONS="-c statement_timeout=15000 -c lock_timeout=3000", timeout=20)

    def follow(self, primary):
        run("pg_basebackup", "-d", primary.dsn, "-D", self.data, "-X", "stream", "-c", "fast", "-w")
        (self.data / "standby.signal").touch()
        with (self.data / "postgresql.auto.conf").open("a", encoding="utf-8") as stream:
            stream.write(f"\nprimary_conninfo = '{primary.dsn} application_name={self.name}'\n")
        self.start()
        wait_for(lambda: self.sql("SELECT pg_is_in_recovery()") == "t")

    def require_sync(self, replica):
        self.sql(f"ALTER SYSTEM SET synchronous_standby_names='ANY 1 ({replica.name})'")
        self.sql("SELECT pg_reload_conf()")
        wait_for(lambda: self.sql("SELECT count(*) FROM pg_stat_replication WHERE state='streaming' "
                                  f"AND application_name='{replica.name}' AND sync_state='quorum'") == "1")
        if self.sql("SHOW synchronous_commit") != "on":
            raise RuntimeError("synchronous commit is required")


def drill(harness, root, *, crash=False, failback=False):
    primary, secondary, replacement = [Node(root, name) for name in ("original", "replica", "rebuilt")]
    with ExitStack() as cleanup:
        for node in (primary, secondary, replacement):
            cleanup.callback(node.stop)
        run("initdb", "-D", primary.data, "-U", "postgres", "-A", "trust", "--auth-host=reject",
            "--no-locale", "-E", "UTF8")
        primary.start()
        run(harness, "migrate", HARNESS_DATABASE_URL=primary.dsn)
        secondary.follow(primary)
        primary.require_sync(secondary)
        primary.sql("""
            BEGIN;
            INSERT INTO agent_works(id,tenant_id,kind,status,title,goal,goal_hash,template,template_id,
                template_version,create_idempotency_key,create_request_hash,created_at,updated_at)
            VALUES(gen_random_uuid(),'local-drill','incident','ACTIVE','checkpoint','{}','digest','{}',
                'drill',1,'original-request','bound',now(),now());
            INSERT INTO work_outbox_messages(id,tenant_id,work_id,subject,payload,next_retry_at,created_at)
              SELECT gen_random_uuid(),tenant_id,id,'harness.work.wake','{}',now(),now() FROM agent_works;
            UPDATE dispatch_epochs SET epoch=2,frozen=true;
            COMMIT;
        """)
        receipt = """SELECT w.id,m.id,e.epoch,e.frozen FROM agent_works w JOIN work_outbox_messages m
            ON m.work_id=w.id AND m.tenant_id=w.tenant_id CROSS JOIN dispatch_epochs e
            WHERE w.create_idempotency_key='original-request' AND m.published_at IS NULL"""
        expected = primary.sql(receipt)
        if not expected.endswith("|2|t") or "\n" in expected:
            raise RuntimeError("unbound initial receipt")
        lsn = primary.sql("SELECT pg_current_wal_flush_lsn()")
        wait_for(lambda: secondary.sql(f"SELECT pg_last_wal_replay_lsn()>='{lsn}'::pg_lsn") == "t")
        started = time.monotonic()
        secondary.promote_after(primary, crash=crash, checkpoint=lsn)
        if secondary.sql(receipt) != expected:
            raise RuntimeError("work, wake or dispatch barrier changed")
        read_ms = round((time.monotonic() - started) * 1000)
        replacement.follow(secondary)
        secondary.require_sync(replacement)
        secondary.sql("UPDATE dispatch_epochs SET epoch=3 WHERE frozen AND epoch=2")
        updated = secondary.sql(receipt)
        if updated != expected.removesuffix("|2|t") + "|3|t":
            raise RuntimeError("lost barrier after promotion")
        wait_for(lambda: replacement.sql(receipt) == updated)
        scope = "single_host_immediate_stop" if crash else "single_host_planned_switchover"
        result = {"scope": scope, "primary_stopped": True, "wal": lsn,
                  "receipt_matched": True, "frozen": True, "read_ms": read_ms,
                  "resynchronized_ms": round((time.monotonic() - started) * 1000)}
        if failback:
            next_lsn = secondary.sql("SELECT pg_current_wal_flush_lsn()")
            wait_for(lambda: replacement.sql(f"SELECT pg_last_wal_replay_lsn()>='{next_lsn}'::pg_lsn") == "t")
            started = time.monotonic()
            replacement.promote_after(secondary, crash=False, checkpoint=next_lsn)
            if replacement.sql(receipt) != updated:
                raise RuntimeError("new primary lacks second checkpoint")
            # The replacement inherited the former primary's synchronous peer list.
            replacement.sql("ALTER SYSTEM RESET synchronous_standby_names")
            replacement.sql("SELECT pg_reload_conf()")
            wait_for(lambda: not replacement.sql("SHOW synchronous_standby_names"))
            replacement.sql("UPDATE dispatch_epochs SET epoch=4 WHERE frozen AND epoch=3")
            restored = updated.removesuffix("|3|t") + "|4|t"
            if replacement.sql(receipt) != restored:
                raise RuntimeError("lost receipt after failback")
            result.update(failback_wal=next_lsn, failback_matched=True,
                          failback_ms=round((time.monotonic() - started) * 1000))
        return result


def local_drill(harness, **options):
    scratch = Path(tempfile.mkdtemp(prefix="harness-pg-", dir="/tmp"))
    try:
        report = drill(harness, scratch, **options)
    except BaseException:
        print(f"Drill interrupted, verify all nodes are stopped before removing {scratch}", file=sys.stderr)
        raise
    shutil.rmtree(scratch)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("harness", type=Path)
    parser.add_argument("--crash", action="store_true", help="immediate stop of the isolated original primary")
    parser.add_argument("--failback", action="store_true", help="rebuild and promote the replacement while frozen")
    args = parser.parse_args()
    report = local_drill(args.harness.resolve(strict=True), crash=args.crash, failback=args.failback)
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
