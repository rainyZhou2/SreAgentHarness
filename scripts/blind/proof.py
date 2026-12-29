"""Cross-check independent observations from the API, cluster, model and durable runtime."""

import json

from run import require


def check_trials(pairs):
    require(len(pairs) == 2 and pairs[0]["Context"] and pairs[0]["Context"] == pairs[1]["Context"],
            "unmatched trials")
    units = set()
    for i, pair in enumerate(pairs):
        trial = pair["Trial"]
        require(trial["ControlFirst"] is bool(i), "wrong order")
        for arm, failures in (("Candidate", 20), ("Control", 0)):
            sample = trial[arm]
            require(sample["Unit"] and sample["Samples"] == 20 and sample["Failures"] == failures,
                    "fault not reproduced")
            units.add(sample["Unit"])
    require(len(units) == 4, "reused trial pod")
    return units


def progressed(before, after):
    return all(after[name][key] >= before[name][key] + 4
               for name in ("HARNESS_WORKS", "HARNESS_RUNS") for key in ("seq", "ack"))


def streams(monitors):
    result = {}
    for name, durable in (("HARNESS_RUNS", "harness-workers"), ("HARNESS_WORKS", "harness-work-orchestrators")):
        streams = {}
        consumers = {}
        for peer, js in monitors.items():
            for account in js.get("account_details", []):
                for stream in account.get("stream_detail", []):
                    if stream["name"] != name:
                        continue
                    streams[peer] = stream
                    for info in stream.get("consumer_detail", []):
                        if info["name"] == durable:
                            consumers[peer] = info
        if not synced(streams, monitors) or not synced(consumers, monitors):
            return None
        stream = next(s for node, s in streams.items() if node == s["cluster"]["leader"])
        consumer = next(c for node, c in consumers.items() if node == c["cluster"]["leader"])
        require(stream["config"]["num_replicas"] == 3 and consumer["config"]["ack_wait"] == 50_000_000_000,
                "unexpected durable configuration")
        result[name] = dict(seq=stream["state"]["last_seq"], consumer=durable,
                            replicas=stream["cluster"], group=consumer["cluster"],
                            deliveries=consumer["delivered"]["consumer_seq"],
                            delivered=consumer["delivered"]["stream_seq"],
                            ack=consumer["ack_floor"]["stream_seq"],
                            pending=consumer["num_ack_pending"])
    return result


def synced(states, monitors):
    if len(monitors) != 3 or states.keys() != monitors.keys():
        return False
    leaders = {state.get("cluster", {}).get("leader") for state in states.values()}
    if len(leaders) != 1 or not leaders <= monitors.keys():
        return False
    leader = leaders.pop()
    followers = states[leader]["cluster"].get("replicas", [])
    return ({f["name"] for f in followers} == monitors.keys() - {leader}
            and all(f["current"] and not f.get("lag") for f in followers))


def check_runs(rows, expected, pods):
    require({(r["work"], r["run"]) for r in rows} == set(expected.items()),
            "PostgreSQL work/run mismatch")
    observed = {row["worker"].rsplit("-", 1)[0] for row in rows}
    require(len(observed) >= 2 and observed == pods, "expected both worker pods")


def executions(release):
    output = release.sql("""SELECT json_build_object(
        'work', r.work_owner->>'work_id', 'run', r.id, 'request', m.id,
        'worker', s.worker_id, 'alias', m.model_alias, 'step', s.step_id, 'seq', st.seq)
        FROM agent_runs r JOIN step_attempts s ON s.tenant_id=r.tenant_id AND s.run_id=r.id
        JOIN agent_steps st ON st.tenant_id=s.tenant_id AND st.id=s.step_id
        JOIN model_requests m ON m.tenant_id=r.tenant_id AND m.run_id=r.id AND m.step_attempt_id=s.id
        WHERE r.tenant_id='blind' AND r.status='COMPLETED' AND s.status='SUCCEEDED'
        AND m.status='SUCCEEDED' AND m.model_alias='sre-reasoning';""")
    return [json.loads(line) for line in output.splitlines()]


def instrumented_runs(release, rows, expected):
    result = release.sql("""SELECT json_build_object('run',s.run_id,'step',s.id,'tool',e.payload->>'tool',
        'output', s.output_hash,'seq',s.seq) FROM agent_steps s JOIN run_events e
        ON s.tenant_id=e.tenant_id AND s.run_id=e.run_id AND s.id=e.step_id AND e.event_type='step.succeeded'
        WHERE s.tenant_id='blind' AND s.kind='tool' AND s.status='SUCCEEDED' ORDER BY s.run_id,s.seq""")
    calls = [json.loads(line) for line in result.splitlines()]
    for run in expected.values():
        queries = [c for c in calls if c["run"] == run]
        reasons = [r for r in rows if r["run"] == run]
        require(len(queries) == 1 and queries[0]["tool"] == "prometheus.query" and queries[0]["output"]
                and len(reasons) == len({r["step"] for r in reasons}) == 2
                and sorted(r["seq"] for r in reasons) == [queries[0]["seq"]-1, queries[0]["seq"]+1],
                "missing successful query between inferences")
    return calls


def check_replay(observation, action, outcome):
    sample = observation["sample"]
    require(observation["verdict"] == "passed" and observation["fact_id"]
            and "fact:" + observation["fact_id"] in outcome["evidence_refs"]
            and sample["action_id"] == action["id"] and sample["intent_hash"] == action["intent_hash"]
            and sample["target_uid"] == action["target_uid"] and sample["target"] == action["target_ref"]
            and sample["version"] == action["inspect"]["observed_version"]
            and sample["diff"]["field"] == "data." + action["args"]["key"], "unbound replay")
    for name, success in (("baseline", "PrimaryOK"), ("replay", "FallbackOK"), ("return", "PrimaryOK")):
        arm = sample[name]
        require(arm["Failures"] == 0 and arm["Requests"] == arm[success] == 20, "failed " + name)


def action_evidence(client, work, target, uid, version, change):
    run, = client.get(work, "/runs")["items"]
    action, = client.get(work, "/actions")["items"]
    approval, = action["approvals"]
    require(run["status"] == "COMPLETED" and run["run_id"] == action["run_id"]
            and run["work_id"] == action["work_id"] == work, "unexpected worker execution")
    require(action["state"] == "VERIFIED" and action["action_name"] == "config.transition"
            and not action.get("dry_run") and action["args"] == change and action["effect_key"]
            and action["target_uid"] == uid and action["target_ref"] == target
            and action["target_version"] == version and action["dispatched_at"]
            and action["inspect"]["applied"] and action["inspect"]["ready"]
            and action["inspect"]["observed_version"] != version, "unverified transition")
    require(approval["approver_id"] == "reviewer" and approval["decision"] == "approve"
            and approval["review_digest"] and approval["intent_hash"] == action["intent_hash"],
            "missing bound approval")
    outcome = client.get(work, "/outcomes")["items"][0]
    require(outcome["work_id"] == work and outcome["verdict"] == "SATISFIED"
            and any(o["id"] == "errors" and o["verdict"] == "SATISFIED" and o["samples"] >= 5
                    for o in outcome["objectives"]), "missing stable outcome")
    fields = ("id", "run_id", "work_id", "target_ref", "target_uid", "target_version", "inspect",
              "args", "intent_hash", "state", "effect_key", "dispatched_at", "approvals")
    return dict(action={k: action[k] for k in fields}, outcome=outcome, run=run)


def check_inspection(view, cut, run, owner, tool_step):
    require(view["run_id"] == run and view["work_owner"] == owner and view["partial"] is False,
            "incomplete or mismatched run inspection")
    models = [s["seq"] for s in view["steps"] for m in s.get("models", [])
              if m.get("selected") and m["status"] == "SUCCEEDED" and m.get("context", {}).get("estimate", 0) > 0]
    tools = [s["seq"] for s in view["steps"] for _ in s.get("calls", [])]
    require(models == [tool_step - 1, tool_step + 1] and tools == [tool_step],
            "expected two model contexts around the independently committed observation")
    require(cut["schema_version"] == 3 and cut["through_step"] == tool_step + 1
            and cut["through_status"] == "SUCCEEDED" and len(cut["calls"]) == 1
            and cut["calls"][0]["step_seq"] == tool_step and cut["calls"][0]["status"] == "SUCCEEDED",
            "recording does not match committed prefix")


def check_models(votes, reports, interrupted=0):
    from bridge import PROPOSER, REVIEWER, explains
    require(len(reports) * 6 <= len(votes) <= len(reports) * 6 + interrupted
            and len({v["request"] for v in votes if v["request"]}) == len(votes), "missing or duplicate inference")
    for lane, report in reports.items():
        key = report["key"]
        cause = report["fault_kind"]
        for phase, before, after, probe in (("relief", "primary", "reserve", cause),
                                            ("repair", "reserve", "adaptive", "healthy")):
            tools = [v for v in votes if v["kind"] == "tool" and v["lane"] == lane and v["phase"] == phase]
            require(tools and all(t["query"] == lane[:-1] + "_checkout" and t["model"] == PROPOSER for t in tools),
                    "missing scoped model query")
            proposal, = [v for v in votes if v["kind"] == phase and v["lane"] == lane]
            action = report[phase]["action"]
            review, = [v for v in votes if v["kind"] == "review" and v["action"] == action["id"]]
            diagnosis = proposal["proposed"]["cause"]
            require(proposal["model"] == PROPOSER and proposal["proposed"] ==
                    dict(key=key, before=before, after=after, cause=diagnosis)
                    and (diagnosis == "healthy" if phase == "repair" else explains(diagnosis, probe))
                    and review["model"] == REVIEWER and review["choice"] == "approve"
                    and review["target"] == lane + "observer-" + key, "missing model decision")


def check_overlap(reports):
    require(max(r["fault"][-1]["at"] for r in reports.values())
            < min(r["recovery"][0]["at"] for r in reports.values()), "non-overlapping faults")
    runs = [r["relief"]["run"] for r in reports.values()]
    require(max(r["created_at"] for r in runs) < min(r["finished_at"] for r in runs),
            "incident runs did not overlap")
