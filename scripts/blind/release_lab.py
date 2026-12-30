"""Install the repository chart on the disposable cluster with scoped runtime grants."""

import hashlib
import json
import secrets

from bridge import LANES, PROPOSER, REVIEWER
from cluster import HERE, KEYS
import telemetry


ORIGIN = "https://bridge.blind:8443"
NS = "runtime"
CHART = HERE.parents[1] / "deploy/helm/sre-agent-harness"
IMAGES = ("postgres:17-alpine", "nats:2.11-alpine")


def target(lane):
    return f"configmap://blind/{lane}routes"


def subject(lane):
    return f"service://blind/{lane}checkout"


def template(name, kind):
    return dict(id=name, kind=kind, version=1, require_machine_success=True, require_failback=kind == "request",
                stages=[
                    dict(id="diagnose", type="run", phase="investigate",
                         run=dict(goal="Checkout " + name + " for ${subjects}. Investigate both dependencies and propose one safe route transition.")),
                    dict(id="apply", type="action", phase="mitigate",
                         action=dict(from_proposal="diagnose", allowed=["config.transition"])),
                    dict(id="verify", type="verify", phase="verify",
                         verify=dict(recheck_every="5s", timeout="105s"))])


def incident(lane):
    objective = dict(id="errors", kind="metric", target_ref=subject(lane), window="12s", freshness="3s",
                     min_samples=5, metric=dict(source="prometheus", query="checkout_errors",
                                               operator="lte", threshold=0.01, aggregate="all"))
    return dict(kind="incident", title="Checkout order errors", template="relief",
                goal=dict(intent="Restore checkout", subject_refs=[subject(lane), target(lane)],
                          labels={"environment": "staging"},
                          constraints=dict(production_writes="approval_required", allowed_tools=["prometheus.query"]),
                          success=dict(stable_for="20s", all_of=[objective])))


def endpoint(name, model):
    return dict(id=name, provider_id="openai", model_id=model, model_version=model,
                capabilities=dict(tools=True, streaming=True), context_window=128000,
                max_output=8192, pricing=dict(version="self-hosted"), chat_template_version="openai-chat-v1")


def runtime_config(token):
    grants, reviews, transitions = [], [], []
    for lane in LANES:
        for key in KEYS:
            grants.append(dict(environment="staging", subject=subject(lane), target=target(lane),
                               incident_template="relief", incident_version=1, correction_template="repair",
                               correction_version=1, action="config.transition", action_version="1",
                               field="data." + key, incident_before="primary", incident_after="reserve",
                               correction_after="adaptive", objective="errors", owner="oncall",
                               stable_for="20s", due_after="1h"))
            for stage, old, new in (("relief", "primary", "reserve"), ("repair", "reserve", "adaptive")):
                transitions.append({"target": target(lane), "key": key, "from": old, "to": new})
                reviews.append(dict(tenant="blind", template=stage, stage="apply", action="config.transition",
                                    target=target(lane), template_version=1, action_version="1",
                                    diff=dict(field="data." + key, before=old, after=new)))
    models = dict(base_url=ORIGIN + "/v1", api_key=token, model=PROPOSER,
                  endpoints=[endpoint("investigator", PROPOSER), endpoint("critic", REVIEWER)],
                  aliases={"sre-reasoning": ["investigator"], "sre-fast": ["investigator"], "review": ["critic"]})
    sre = dict(tenant="blind", kubernetes=dict(in_cluster=True, namespaces=["blind"], dry_run=False,
                                             config_transitions=transitions, collect_every="5s"),
               prometheus=dict(url=telemetry.ORIGIN, ca_file="/auth/ca.crt", scrape_interval_seconds=1,
                               queries={"checkout_errors": telemetry.error_query("${service}")}, collect_every="-1s"))
    return dict(settings=dict(default_tenant="blind"),
                plugins=dict(broker=dict(name="nats", config=dict(url="nats://nats:4222", replicas=3,
                                                                     ack_wait="50s", max_batch=1)),
                             model_provider=[dict(name="openai", config=models)],
                             work_extension=[dict(name="sre", config=sre)],
                             policy=dict(name="default", config=dict(environment="staging"))),
                work=dict(templates=[template("relief", "incident"), template("repair", "request"),
                                     dict(id="receipt", kind="request", version=1,
                                          stages=[dict(id="review", type="confirm")])]),
                lifecycle=[dict(tenant="blind", actor="verifier", concurrency=4,
                                endpoint=dict(url=ORIGIN, ca_file="/auth/ca.crt", token_file="/auth/token"),
                                grants=grants, review=dict(actor="reviewer", alias="review", grants=reviews))])


class Release:
    def __init__(self, cluster):
        self.c = cluster
        self.token = secrets.token_hex(32)

    def k(self, *args, data=None):
        return self.c.run("kubectl", "--context", self.c.context, "-n", NS,
                          "--request-timeout=40s", *args, data=data)

    def create(self, kind, name, **fields):
        self.k("create", "-f", "-", data=json.dumps(dict(apiVersion="v1", kind=kind,
                                                         metadata={"name": name}, **fields)))

    def adapter(self):
        self.c.kube("create", "configmap", "adapter", "--from-file=" + str(HERE / "bridge.py"),
                    "--from-file=" + str(HERE / "workload_server.py"))
        self.c.service("bridge", "bridge")
        env = []
        if self.c.model_relay:
            env.append(dict(name="LAB_MODEL_RELAY", value=self.c.model_relay.start(self.c)))
        self.c.pod("bridge", "bridge", dict(src={"configMap": {"name": "adapter"}},
                                          tls={"secret": {"secretName": "tls"}},
                                          auth={"secret": {"secretName": "auth"}}), env)
        self.c.wait_ready()

    def setup(self):
        self.k("create", "namespace", NS)
        self.k("create", "serviceaccount", "control")
        self.c.bind_writer(NS + ":control")
        self.c.kube("create", "role", "inventory", "--verb=list", "--resource=pods,deployments.apps,replicasets.apps")
        self.c.kube("create", "rolebinding", "inventory", "--role=inventory", "--serviceaccount=runtime:control")
        self.k("create", "clusterrole", "node-observer", "--verb=list", "--resource=nodes")
        self.k("create", "clusterrolebinding", "node-observer", "--clusterrole=node-observer", "--serviceaccount=runtime:control")
        password, runtime = secrets.token_hex(20), secrets.token_hex(20)
        self.create("Secret", "db", stringData={"POSTGRES_PASSWORD": password})
        pg = dict(name="postgres", image=IMAGES[0], imagePullPolicy="Never",
                  envFrom=[dict(secretRef=dict(name="db"))],
                  readinessProbe={"exec": {"command": ["pg_isready", "-h", "127.0.0.1", "-U", "postgres"]},
                                  "periodSeconds": 2})
        self.create("Pod", "postgres", spec=dict(automountServiceAccountToken=False, containers=[pg]))
        self.k("label", "pod", "postgres", "app=postgres")
        self.k("expose", "pod", "postgres", "--port=5432")
        self.nats()
        self.k("wait", "--for=condition=Ready", "--timeout=35s", "pods", "--all")
        self.sql(f"""CREATE ROLE runtime LOGIN PASSWORD '{runtime}';
            ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO runtime;
            ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO runtime;""")
        self.create("Secret", "harness-migration", stringData={
            "database-url": f"postgres://postgres:{password}@postgres/postgres?sslmode=disable"})
        self.create("Secret", "environment", stringData={"SSL_CERT_FILE": "/auth/ca.crt",
                    "HARNESS_WORKER_MAX_INFLIGHT": "1", "HARNESS_LEASE_TTL": "12s",
                    "HARNESS_STEP_TIMEOUT": "40s"})
        key = (self.c.root / "token").read_text()
        tokens = [dict(sha256=hashlib.sha256(self.token.encode()).hexdigest(), tenant="blind",
                       subject="oncall", roles=["operator", "viewer"])]
        self.create("Secret", "harness-runtime", stringData={
            "database-url": f"postgres://runtime:{runtime}@postgres/postgres?sslmode=disable",
            "nats-url": "nats://nats:4222", "tools.json": "{}", "tokens.json": json.dumps(tokens),
            "harness.json": json.dumps(runtime_config(key)), "token": key, "ca.crt": (self.c.root / "tls.crt").read_text()})
        self.create("PersistentVolume", "shared", spec=dict(storageClassName="", accessModes=["ReadWriteMany"],
                    capacity={"storage": "1Gi"}, hostPath=dict(path="/srv/blind-artifacts", type="Directory")))
        self.create("PersistentVolumeClaim", "harness-artifacts", spec=dict(storageClassName="", volumeName="shared",
                    accessModes=["ReadWriteMany"], resources={"requests": {"storage": "1Gi"}}))

    def nats(self):
        nodes = [node["metadata"]["name"] for node in json.loads(self.k("get", "nodes", "-o", "json"))["items"]]
        if len(nodes) != 3:
            raise RuntimeError("three distinct nodes required")
        peers = ["jet-" + str(i) for i in range(len(nodes))]
        self.create("Service", "nats", spec=dict(selector={"app": "nats"}, ports=[dict(port=4222)]))
        for name in peers:
            self.create("Service", name, spec=dict(publishNotReadyAddresses=True, selector={"peer": name},
                                                   ports=[dict(port=6222)]))
        for name, node in zip(peers, nodes):
            routes = ",".join("nats://" + host + ":6222" for host in peers if name != host)
            container = dict(name="nats", image=IMAGES[1], imagePullPolicy="Never",
                             args=["-js", "-m", "8222", "--name", name, "--cluster_name", "blind",
                                   "--cluster", "nats://0.0.0.0:6222", "--routes", routes],
                             readinessProbe={"httpGet": {"path": "/healthz", "port": 8222}, "periodSeconds": 2})
            self.create("Pod", name, spec=dict(nodeName=node, automountServiceAccountToken=False, containers=[container]))
            self.k("label", "pod", name, "app=nats", "peer=" + name)

    def sql(self, statement):
        return self.k("exec", "-i", "postgres", "--", "psql", "-XqAt", "-U", "postgres", "-v", "ON_ERROR_STOP=1",
                      data=statement)

    def install(self):
        repo, tag = self.c.image.rsplit(":", 1)
        values = dict(image=dict(repository=repo, tag=tag, pullPolicy="Never"), jetstreamReplicas=3, strictSpread=True,
                      databaseBudget=dict(maxConnections=100, reserved=10, api=8, scheduler=8, worker=8,
                                          criticalReserved=1),
                      replicas=dict(api=2, scheduler=2, worker=2), runtimeConfigKey="harness.json",
                      runtimeFileKeys=["token", "ca.crt"], runtimeEnvSecret="environment",
                      actions=dict(enabled=True, dryRun=False, allowlist=["config.transition"],
                                   scope=[target(lane) for lane in LANES]),
                      serviceAccountName="control", serviceAccountToken=True)
        self.c.run("helm", "install", "live", str(CHART), "--namespace", NS, "--kube-context", self.c.context,
                   "-f", "-", "--timeout", "120s", data=json.dumps(values), timeout=160)
        for role in ("api", "scheduler", "worker"):
            self.k("rollout", "status", "deployment/live-" + role, "--timeout=36s")
