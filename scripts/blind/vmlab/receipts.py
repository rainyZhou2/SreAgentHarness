import json
import re
import time
from urllib.parse import urlsplit

from distributed import call, exchange, sending, until
from release_lab import LANES, subject
from run import require


def validate(key):
    if not re.fullmatch("[a-f0-9]{32}", key):
        raise ValueError("invalid probe identity")


def submit(client, sql, key):
    validate(key)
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
    require(0 <= recovered - dropped <= 30, "API replay exceeded thirty seconds")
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
    validate(key)
    return json.loads(sql(f"""SELECT json_build_object('id', m.id, 'attempts', m.publish_attempt,
                          'published', m.published_at IS NOT NULL, 'status', w.status,
                          'timeline', (SELECT string_agg(event_id::text, ',' ORDER BY event_seq)
                                       FROM work_events WHERE tenant_id=w.tenant_id AND work_id=w.id),
                          'actions', (SELECT count(*) FROM work_actions WHERE tenant_id=w.tenant_id AND work_id=w.id))
                          FROM work_outbox_messages m JOIN agent_works w ON m.work_id=w.id
                          WHERE m.tenant_id='blind' AND w.tenant_id='blind' AND w.create_idempotency_key='{key}'
                          ORDER BY m.created_at, m.id LIMIT 1;"""))


def completed(sql, key):
    row = wake(sql, key)
    return row if row["published"] and row["status"] == "WAITING" else None


def interrupt_mark(release, client, key):
    validate(key)
    release.sql(f"""CREATE SEQUENCE mark_cut;
        GRANT SELECT, USAGE ON SEQUENCE mark_cut TO runtime;
        CREATE FUNCTION lose_first_mark() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF EXISTS (SELECT 1 FROM agent_works WHERE tenant_id='blind' AND id=NEW.work_id
                       AND create_idempotency_key='{key}')
               AND NEW.id=(SELECT id FROM work_outbox_messages WHERE tenant_id='blind'
                           AND work_id=NEW.work_id ORDER BY created_at, id LIMIT 1) THEN
                PERFORM nextval('mark_cut');
                RAISE EXCEPTION 'lost first publication marker';
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER lose_first_mark BEFORE UPDATE OF published_at ON work_outbox_messages
            FOR EACH ROW WHEN (NEW.published_at IS NOT NULL AND OLD.publish_attempt=1)
            EXECUTE FUNCTION lose_first_mark();""")
    result = submit(client, release.sql, key)

    def marked():
        if release.sql("SELECT is_called AND last_value=1 FROM mark_cut;") != "t":
            return None
        row = wake(release.sql, key)
        return row if row["status"] == "WAITING" and not row["published"] else None

    result["first"] = until("publication marker cut", marked, 15)
    result["observed"] = time.time()
    return result


def verify_replay(first, second, elapsed):
    require(elapsed > 120 and first["attempts"] == 1 and second["attempts"] > 1
            and not first["published"] and second["published"] and first["id"] == second["id"],
            "missing replay outside broker deduplication window")
    require(first["status"] == second["status"] == "WAITING" and first["timeline"]
            and first["timeline"] == second["timeline"] and first["actions"] == second["actions"] == 0,
            "duplicate work effect")
