"""Crash only a live reasoning attempt on a worker in this disposable release."""

import hashlib
import json
import re
import time

from run import require


def placement(pods):
    result = {}
    for role in ("api", "scheduler", "worker"):
        replicas = {}
        for pod in pods:
            meta = pod["metadata"]
            if not meta["name"].startswith("live-" + role + "-") or meta.get("deletionTimestamp"):
                continue
            statuses = pod.get("status", {}).get("containerStatuses", [])
            if len(statuses) != 1 or not statuses[0]["ready"]:
                return None
            replicas[meta["name"]] = dict(uid=meta["uid"], node=pod["spec"]["nodeName"],
                                          container=statuses[0]["containerID"])
        if len(replicas) != 2 or len({p["node"] for p in replicas.values()}) != 2:
            return None
        result[role] = replicas
    return result


def replicas(release):
    return placement(json.loads(release.k("get", "pods", "-o", "json"))["items"])


def stall_first_send(release):
    release.sql("""CREATE SEQUENCE blind_cut;
        GRANT USAGE ON SEQUENCE blind_cut TO runtime;
        CREATE FUNCTION blind_interrupt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF nextval('blind_cut')=1 THEN
                PERFORM pg_advisory_xact_lock(87119, hashtext(NEW.attempt_id::text) & 2147483647);
                PERFORM pg_sleep(30);
                RAISE EXCEPTION 'first send was not interrupted';
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER blind_interrupt BEFORE UPDATE ON model_budget_hold
        FOR EACH ROW WHEN (OLD.state='HELD' AND NEW.state='SENDING') EXECUTE FUNCTION blind_interrupt();""")


def matches_cut(attempt, cut):
    if attempt["status"] != "RUNNING" or attempt["request"] != "INFLIGHT":
        return False
    return cut == "inflight" or (cut == "held" and attempt.get("claim") == "HELD" and attempt.get("gate") is True)


def attempts(release):
    output = release.sql("""SELECT json_build_object('run', a.run_id, 'attempt', a.id, 'step', a.step_id,
        'worker', a.worker_id, 'fence', a.fence_token, 'status', a.status, 'error', a.error_code,
        'request', m.status, 'started', a.started_at, 'ended', a.ended_at, 'claim', h.state,
        'gate', EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND granted AND classid=87119
            AND objid=(hashtext(h.attempt_id::text) & 2147483647)::oid AND objsubid=2))
        FROM step_attempts a JOIN model_requests m ON m.tenant_id=a.tenant_id AND m.step_attempt_id=a.id
        LEFT JOIN model_request_attempts p ON p.tenant_id=m.tenant_id AND p.model_request_id=m.id
        LEFT JOIN model_budget_hold h ON h.tenant_id=p.tenant_id AND h.attempt_id=p.id
        WHERE a.tenant_id='blind' AND m.model_alias='sre-reasoning' ORDER BY a.started_at""")
    return [json.loads(line) for line in output.splitlines()]


def crash(release, initial, futures, cut):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        for f in futures:
            if f.done():
                f.result()
                raise RuntimeError("missed worker crash window")
        active = [a for a in attempts(release) if matches_cut(a, cut)]
        if active:
            victim = active[0]
            break
        time.sleep(0.2)
    else:
        raise TimeoutError("no in-flight inference")
    pod = victim["worker"].rsplit("-", 1)[0]
    info = initial["worker"][pod]
    node = info["node"]
    match = re.fullmatch("containerd://([0-9a-f]{64})", info["container"])
    require(match and node in (release.c.name + "-worker", release.c.name + "-worker2"),
            "worker not on a disposable node")
    release.c.run("docker", "exec", node, "ctr", "-n", "k8s.io", "tasks", "kill",
                  "--signal", "SIGKILL", match[1], timeout=10)
    release.k("delete", "pod", pod, "--wait=false")
    print("killed in-flight worker", pod, victim["run"], flush=True)
    return victim


def takeover(records, victim):
    step = [r for r in records if r["run"] == victim["run"] and r["step"] == victim["step"]]
    require(len(step) == 2, "unexpected number of attempts")
    lost, new = step
    if victim.get("gate"):
        require(lost["claim"] == "RELEASED" and lost.get("request") == "FAILED",
                "interrupted unsent claim was not released")
    require(lost["attempt"] == victim["attempt"] and lost["status"] == "LOST"
            and lost["error"] == "LEASE_EXPIRED" and new["status"] == "SUCCEEDED"
            and new["worker"].rsplit("-", 1)[0] != lost["worker"].rsplit("-", 1)[0]
            and new["fence"] > lost["fence"], "missing fenced takeover")
    return new


def deliveries(lines, run):
    digest = hashlib.sha256(run.encode()).hexdigest()
    result = []
    for line in lines.splitlines():
        if "JetStream redelivery" not in line:
            continue
        event = json.loads(line) if line.startswith("{") else dict(re.findall(r'(\w+)=([^\s]+)', line))
        if (event.get("stream") == "HARNESS_RUNS" and event.get("consumer") == "harness-workers"
                and event.get("wake_digest") == digest and int(event["deliveries"]) > 1
                and int(event["stream_seq"]) > 0):
            result.append(event)
    return result


def redelivery(release, workers, run):
    for pod in workers:
        logs = release.k("logs", pod, "--limit-bytes=1048576")
        matches = deliveries(logs, run)
        if matches:
            return dict(pod=pod, entries=matches)
