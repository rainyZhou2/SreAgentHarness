import json
import re
import time
from urllib.parse import urlsplit

from distributed import call, exchange, sending, until
from release_lab import LANES, subject
from run import require


def submit(client, sql, key):
    if not re.fullmatch("[a-f0-9]{32}", key):
        raise ValueError("invalid probe identity")
    body = dict(kind="request", template="receipt", title="Confirm checkout recovery",
                goal=dict(intent="Await manual review", subject_refs=[subject(LANES[0])]))
    path = "/api/works"

    def receipt():
        return sql(f"""SELECT id, create_request_hash FROM agent_works
                       WHERE tenant_id='blind' AND create_idempotency_key='{key}';""")

    with sending(urlsplit(client.ingress), path, client.token, body, key):
        original = until("commit before disconnect", receipt, 12)
    dropped = time.time()
    replay = call(client.api, path, client.token, body, (200,), key)
    recovered = time.time()
    work, _, digest = original.partition("|")
    require(replay["id"] == work and re.fullmatch("sha256:[0-9a-f]{64}", digest), "receipt mismatch")
    status, raw = exchange(urlsplit(client.api), path, client.token, dict(body, title="Changed"), key)
    require(status == 422 and json.loads(raw).get("error") == "idempotency_conflict", "conflicting replay accepted")
    require(receipt() == original, "accepted work or digest changed")
    return dict(work=work, digest=digest, disconnected=dropped, replayed=recovered, conflict=status)


def backlog(sql):
    return json.loads(sql("""
        SELECT json_object_agg(queue, json_build_object('pending', pending, 'oldest', age))
        FROM (
            SELECT 'work' AS queue, count(*) AS pending,
                   extract(epoch FROM now()-min(created_at)) AS age
            FROM work_outbox_messages WHERE published_at IS NULL
            UNION ALL
            SELECT 'run', count(*), extract(epoch FROM now()-min(created_at))
            FROM outbox_messages WHERE published_at IS NULL
        ) q;
    """))


def wake(sql, key):
    if not re.fullmatch("[a-f0-9]{32}", key):
        raise ValueError("invalid probe identity")
    return json.loads(sql(f"""SELECT json_build_object('id', m.id, 'attempts', m.publish_attempt,
                          'published', m.published_at IS NOT NULL, 'status', w.status)
                          FROM work_outbox_messages m JOIN agent_works w ON m.work_id=w.id
                          WHERE m.tenant_id='blind' AND w.tenant_id='blind' AND w.create_idempotency_key='{key}'
                          ORDER BY m.created_at, m.id LIMIT 1;"""))


def completed(sql, key):
    row = wake(sql, key)
    return row if row["published"] and row["status"] == "WAITING" else None
