"""Read-only fixed Kubernetes policy for the public coverage protocol."""

import json
import sys
import time


def classify(facts):
    exits = [row for row in facts if row["kind"] == "last_exit"]
    if len({row["value"] for row in exits}) == 1 and exits[0]["value"] == "OOMKilled":
        hits = next((row for row in facts
                     if row["kind"] == "memory_limit_hits" and row["value"] == "increasing"), None)
        if hits:
            return "memory_limit", [exits[0]["id"], hits["id"]]
    return "", []


def evaluate(batch):
    if batch["protocol"]["mode"] != "synthetic_read_only" or batch["protocol"]["model"] != "none":
        raise ValueError("unsupported coverage protocol")
    for task in batch["tasks"]:
        if task["class"] != "kubernetes":
            continue
        start = time.perf_counter_ns()
        cause, citations = classify(task["evidence"])
        elapsed = (time.perf_counter_ns() - start) // 1000
        yield {"task_id": task["id"], "task_digest": task["task_digest"],
               "adapter_digest": batch["adapter_digest"],
               "status": "diagnose" if cause else "abstain",
               "target_uid": task["uid"] if cause else "", "cause": cause,
               "evidence_ids": citations, "elapsed_us": elapsed,
               "tool_calls": 1, "tokens": 0, "cost_usd_micros": None}


if __name__ == "__main__":
    json.dump(list(evaluate(json.load(sys.stdin))), sys.stdout, sort_keys=True)
    print()
