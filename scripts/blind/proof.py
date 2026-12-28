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


def streams(js):
    result = {}
    consumers = {"HARNESS_RUNS": "harness-workers", "HARNESS_WORKS": "harness-work-orchestrators"}
    for account in js["account_details"]:
        for s in account["stream_detail"]:
            name = s["name"]
            if name not in consumers:
                continue
            consumer, = [c for c in s["consumer_detail"] if c["name"] == consumers[name]]
            result[name] = dict(seq=s["state"]["last_seq"], consumer=consumer["name"],
                                delivered=consumer["delivered"]["stream_seq"],
                                ack=consumer["ack_floor"]["stream_seq"],
                                pending=consumer["num_ack_pending"])
    require(result.keys() == consumers.keys(), "missing JetStream consumer")
    return result


def check_runs(rows, expected, pods):
    require(len(rows) == len(expected) and {r["work"]: r["run"] for r in rows} == expected,
            "PostgreSQL work/run mismatch")
    observed = {row["worker"].rsplit("-", 1)[0] for row in rows}
    require(len(observed) >= 2 and observed == pods, "expected both worker pods")


def executions(release):
    output = release.sql("""SELECT json_build_object(
        'work', r.work_owner->>'work_id', 'run', r.id, 'request', m.id,
        'worker', s.worker_id, 'alias', m.model_alias, 'step', s.id)
        FROM agent_runs r JOIN step_attempts s ON s.tenant_id=r.tenant_id AND s.run_id=r.id
        JOIN model_requests m ON m.tenant_id=r.tenant_id AND m.run_id=r.id AND m.step_attempt_id=s.id
        WHERE r.tenant_id='blind' AND r.status='COMPLETED' AND s.status='SUCCEEDED'
        AND m.status='SUCCEEDED' AND m.model_alias='sre-reasoning';""")
    return [json.loads(line) for line in output.splitlines()]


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


def check_models(votes, reports):
    from bridge import PROPOSER, REVIEWER
    require(len(votes) == len(reports) * 4 and len({v["request"] for v in votes if v["request"]}) == len(votes),
            "missing or duplicate inference")
    for lane, report in reports.items():
        for phase, choice in (("relief", report["key"]), ("repair", "adaptive")):
            proposal, = [v for v in votes if v["kind"] == phase and v["lane"] == lane]
            action = report[phase]["action"]
            review, = [v for v in votes if v["kind"] == "review" and v["action"] == action["id"]]
            require(proposal["model"] == PROPOSER and proposal["choice"] == choice and proposal["eligible"]
                    and review["model"] == REVIEWER and review["choice"] == "approve"
                    and review["target"] == lane + "observer-" + report["key"], "missing model decision")


def check_overlap(reports):
    require(max(r["fault"][-1]["at"] for r in reports.values())
            < min(r["recovery"][0]["at"] for r in reports.values()), "non-overlapping faults")
    runs = [r["relief"]["run"] for r in reports.values()]
    require(max(r["created_at"] for r in runs) < min(r["finished_at"] for r in runs),
            "incident runs did not overlap")
