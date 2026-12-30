import hashlib
import ipaddress
import json
import secrets
import subprocess
import time

from distributed import Client, until
from release_lab import IMAGES, NS
from run import require
from . import receipts


def fenced(machines, node):
    rows = [m for m in machines if m["name"] == node]
    return len(rows) == 1 and rows[0]["status"] == "Stopped"


def replica_sql(release, sql):
    return release.k("exec", "-i", "replica", "--", "psql", "-XqAt", "-U", "postgres",
                     "-v", "ON_ERROR_STOP=1", data=sql)


def standby(release, report):
    primary = json.loads(release.k("get", "pod", "postgres", "-o", "json"))
    node = primary["spec"]["nodeName"]
    nodes = release.c.lab.nodes
    target = nodes[(nodes.index(node) + 1) % 3]
    host = str(ipaddress.IPv4Address(primary["status"]["podIP"]))
    report.update(primary=node, standby=target, original_uid=primary["metadata"]["uid"])
    password = secrets.token_hex(24)
    release.sql(f"CREATE ROLE replicator LOGIN REPLICATION PASSWORD '{password}';")
    release.create("Secret", "replication", stringData={"PGPASSWORD": password})
    command = """set -eu
        umask 077
        i=0
        until pg_basebackup -c fast -h "$PRIMARY" -U replicator -R -D "$PGDATA" -X stream -w; do
            i=$(($i+1)); test "$i" -lt 20 || exit 1
            sleep 2
        done
        exec postgres -D "$PGDATA"
        """
    pg = dict(name="standby", image=IMAGES[0], imagePullPolicy="Never", command=["sh", "-c", command],
              envFrom=[dict(secretRef=dict(name="replication"))],
              env=[dict(name="PRIMARY", value=host), dict(name="PGDATA", value="/db/data")],
              volumeMounts=[dict(name="db", mountPath="/db")],
              readinessProbe={"exec": {"command": ["pg_isready", "-h", "127.0.0.1", "-U", "postgres"]},
                              "periodSeconds": 2})
    release.create("Pod", "replica", spec=dict(nodeName=target, automountServiceAccountToken=False,
                   securityContext=dict(runAsUser=70, runAsGroup=70, fsGroup=70, runAsNonRoot=True),
                   volumes=[dict(name="db", emptyDir={})], restartPolicy="Never", containers=[pg]))
    release.k("label", "pod", "replica", "app=promoted")
    replica_ip = until("standby network", lambda: release.k("get", "pod", "replica",
                       "-o", "jsonpath={.status.podIP}"), 25)
    address = str(ipaddress.IPv4Address(replica_ip))
    release.k("exec", "-i", "postgres", "--", "sh", "-c", 'cat >> "$PGDATA/pg_hba.conf"',
              data=f"\nhost replication replicator {address}/32 scram-sha-256\n")
    release.sql("SELECT pg_reload_conf();")
    enable_sync(release, report)


def enable_sync(release, report):
    def ready():
        pod = json.loads(release.k("get", "pod", "replica", "-o", "json"))
        require(pod["spec"]["nodeName"] == report["standby"] and pod["status"]["phase"] != "Failed",
                "standby bootstrap failed")
        return any(c["type"] == "Ready" and c["status"] == "True" for c in pod["status"].get("conditions", []))

    until("standby readiness", ready, 240)
    require(replica_sql(release, "SELECT pg_is_in_recovery();") == "t", "expected standby")
    release.sql("ALTER SYSTEM SET synchronous_standby_names='*'; SELECT pg_reload_conf();")
    until("synchronous replication", lambda: release.sql(
          "SELECT sync_state FROM pg_stat_replication WHERE usename='replicator' AND state='streaming';") == "sync", 30)
    report["synchronous"] = True


def inventory(sql):
    rows = sql("""SELECT json_build_object('kind', 'work', 'id', id, 'status', status, 'goal', goal_hash)
                    FROM agent_works WHERE tenant_id='blind'
                  UNION ALL
                  SELECT json_build_object('kind', 'action', 'id', id, 'work', work_id,
                                           'effect', effect_key, 'state', state)
                    FROM work_actions WHERE tenant_id='blind'
                  UNION ALL
                  SELECT json_build_object('kind', 'receipt', 'id', id) FROM vm_receipts;""")
    items = list(map(json.loads, rows.splitlines()))
    works = {item["id"]: item["status"] for item in items if item["kind"] == "work"}
    effects = [item["effect"] for item in items if item["kind"] == "action"]
    require(len(works) >= 4 and len(effects) == len(set(effects)) == 4, "missing work or duplicate effects")
    return dict(works=works, actions=len(effects),
                digest=hashlib.sha256("\n".join(sorted(rows.splitlines())).encode()).hexdigest())


def block_clients(release, report):
    cluster = release.c
    release.sql("""CREATE TABLE vm_receipts (id text PRIMARY KEY);
                   GRANT INSERT ON vm_receipts TO runtime;""")
    session = ["kubectl", "--context", cluster.context, "-n", NS, "exec", "postgres", "--", "env",
               "PGAPPNAME=retained", "psql", "-XqAt", "-U", "runtime", "-d", "postgres", "-v", "ON_ERROR_STOP=1"]
    stale = ["-c", "INSERT INTO vm_receipts VALUES ('stale');"]
    args = session + ["-c", "INSERT INTO vm_receipts VALUES ('confirmed');", "-c", "SELECT pg_sleep(90);"] + stale
    with subprocess.Popen(args, env=cluster.env, cwd=cluster.root, text=True, stderr=subprocess.PIPE) as client:
        try:
            until("retained session", lambda: release.sql("""SELECT pid FROM pg_stat_activity
                  WHERE application_name='retained' AND wait_event='PgSleep';"""), 20)
            report["started"] = time.time()
            release.sql("ALTER ROLE runtime NOLOGIN;")
            release.sql("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename='runtime';")
            _, error = client.communicate(timeout=12)
            require(client.returncode and "terminating connection due to administrator command" in error,
                    "retained database session not fenced")
        finally:
            if client.poll() is None:
                client.kill()
    denied = subprocess.run(session + stale, env=cluster.env, cwd=cluster.root, text=True,
                            stderr=subprocess.PIPE, timeout=12)
    require(denied.returncode and 'role "runtime" is not permitted to log in' in denied.stderr,
            "unexpected old client admission")
    require(release.sql("SELECT id FROM vm_receipts;") == "confirmed", "stale commit")
    report["old_session_terminated"] = report["old_credentials_denied"] = True


def failover(release, report):
    cluster = release.c
    lab = cluster.lab
    old = report["primary"]
    new = report["standby"]
    require(old != new and lab.identity(old) == cluster.guests[old], "unexpected primary")
    cluster.use_node(new)
    block_clients(release, report)
    target = release.sql("SELECT pg_current_wal_flush_lsn();")
    report.update(wal=target, before=inventory(release.sql))

    def replica(sql):
        return replica_sql(release, sql)

    until("confirmed WAL not replayed", lambda: replica(
          f"SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn() >= '{target}'::pg_lsn;") == "t", 30)
    report["replayed"] = replica("SELECT pg_last_wal_replay_lsn();")
    require(inventory(replica) == report["before"], "primary and standby differ")
    report["power_cut"] = time.time()
    lab.lima("stop", "--force", old, timeout=90)
    states = list(map(json.loads, lab.lima("list", "--json").stdout.splitlines()))
    require(fenced(states, old), "missing independent primary power fence")
    report["power_fenced"] = time.time()
    require(replica("SELECT pg_is_in_recovery();") == "t", "unexpected early promotion")
    require(replica("SELECT pg_promote(true, 30);") == "t", "promotion failure")
    release.k("patch", "service", "postgres", "--type=merge", "-p", '{"spec":{"selector":{"app":"promoted"}}}')
    replica("ALTER ROLE runtime LOGIN;")
    report["after"] = inventory(replica)
    require(report["before"] == report["after"], "changed confirmed data")
    replica("SET ROLE runtime; INSERT INTO vm_receipts VALUES ('promoted');")
    require(replica("SELECT count(*) FROM vm_receipts;") == "2", "new primary unavailable")
    report["writable"] = time.time()

    def survivors():
        nodes = json.loads(release.k("get", "nodes", "-o", "json"))["items"]
        ready = {node["metadata"]["name"] for node in nodes if any(
            x["type"] == "Ready" and x["status"] == "True" for x in node["status"]["conditions"])}
        return sorted(ready) if ready == set(lab.nodes) - {old} else None

    report["survivors"] = until("node loss", survivors, 100)
    require(release.k("get", "--raw", "/readyz") == "ok", "surviving control plane unhealthy")
    report["api"], client = verify_api(release, report["after"]["works"], report["survivors"])
    key = secrets.token_hex(16)
    report["new"] = receipts.submit(client, replica, key)
    report["wake"] = until("post-failover scheduling", lambda: receipts.completed(replica, key), 100)
    require(client.get(report["new"]["work"])["status"] == "WAITING", "missing post-failover work")
    report["verified"] = time.time()
    require(report["verified"] - report["power_cut"] <= 300, "failover exceeded five minutes")


def verify_api(release, works, nodes):
    def healthy_api():
        pods = json.loads(release.k("get", "pods", "-o", "json"))["items"]
        for item in pods:
            pod = item["metadata"]["name"]
            if (pod.startswith("live-api-") and item["spec"].get("nodeName") in nodes
                    and not item["metadata"].get("deletionTimestamp")
                    and any(c["type"] == "Ready" and c["status"] == "True"
                            for c in item["status"].get("conditions", []))):
                return pod

    api = until("healthy API", healthy_api, 60)
    client = Client(release.c.forward(api, NS, 8080, "pod", "http"), release.token)
    for work, state in works.items():
        row = client.get(work)
        require(row["id"] == work and row["status"] == state, "incorrect work on surviving API")
    return api, client
