"""Render deployment variants and assert production startup requirements."""
import re
import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
CHART = ROOT / "charts" / "cronos-db"


def check(ephemeral=False, separate_backup=False):
    args = ["helm", "template", "cronos", str(CHART), "--namespace", "cronos-ci",
            "-f", str(CHART / "values-production.yaml"),
            "--set", "headlessService.gossipPort=17946",
            "--set", "nodeSelector.pool=database",
            "--set", "tolerations[0].key=database",
            "--set", "tolerations[0].operator=Exists"]
    if ephemeral:
        args += ["--set", "persistence.enabled=false"]
    if separate_backup:
        args += ["--set", "backupPersistence.enabled=true",
                 "--set", "backupPersistence.storageClass=backup-storage"]
    docs = list(yaml.safe_load_all(subprocess.check_output(args, text=True)))
    sts = next(d for d in docs if d and d["kind"] == "StatefulSet")
    config = next(d["data"] for d in docs if d and d["kind"] == "ConfigMap")
    pod = sts["spec"]["template"]["spec"]
    app = pod["containers"][0]
    env = {e["name"]: e.get("value") for e in app["env"]}
    volumes = {v["name"]: v for v in pod["volumes"]}
    assert config["CRONOS_DEV"] == "false"
    assert config["CRONOS_EXACTLY_ONCE_COMMITS"] == "false"
    assert config["CRONOS_RAFT_DIR"] == "/data/raft"
    assert all(s.endswith(":17946") for s in config["CRONOS_CLUSTER_SEEDS"].split(","))
    assert env["CRONOS_AUTH_POLICY_FILE"] == "/etc/cronos/auth/policy.json"
    for name in ["GOSSIP", "GRPC", "RAFT"]:
        assert "$(POD_NAME)." in env[f"CRONOS_CLUSTER_{name}_ADDR"]
    assert sts["spec"]["podManagementPolicy"] == "Parallel"
    assert "--cluster-bootstrap" in app["args"][0]
    assert "--cluster-seeds" not in app["args"][0]
    assert pod["terminationGracePeriodSeconds"] > 60
    rules = next(d for d in docs if d and d["kind"] == "PrometheusRule")
    alerts = {r["alert"]: r["expr"] for g in rules["spec"]["groups"] for r in g["rules"]}
    # Every replica exports the metrics of a log, only the leader those of its
    # followers. Matching the two by partition alone finds several series for
    # each, which Prometheus refuses to evaluate, so the alert never fired.
    assert alerts["CronosDBReplicationLagHigh"].endswith(" > 10000"), alerts["CronosDBReplicationLagHigh"]
    assert app["startupProbe"]["httpGet"]["path"] == "/health"
    # The HTTP port carries the admin API: in production it is served over
    # TLS, and the probes have to speak it.
    assert env["CRONOS_HTTP_TLS_ENABLED"] == "true"
    for probe in ["startupProbe", "livenessProbe", "readinessProbe"]:
        assert app[probe]["httpGet"]["scheme"] == "HTTPS"
    assert pod["nodeSelector"]["pool"] == "database"
    assert pod["tolerations"][0]["key"] == "database"
    assert volumes["encryption"]["emptyDir"]["medium"] == "Memory"
    assert volumes["encryption-source"]["secret"]["defaultMode"] == 0o440
    assert "chmod 600" in pod["initContainers"][0]["args"][0]
    assert ("data" in volumes) == ephemeral
    claims = {claim["metadata"]["name"]: claim for claim in sts["spec"].get("volumeClaimTemplates", [])}
    assert ("data" in claims) != ephemeral
    assert ("backups" in claims) == separate_backup
    if separate_backup:
        assert env["CRONOS_BACKUP_DIR"] == "/backups"
        assert any(v["name"] == "backups" and v["mountPath"] == "/backups" for v in app["volumeMounts"])
        assert claims["backups"]["spec"]["storageClassName"] == "backup-storage"


def check_disruption():
    """Voluntary disruptions keep a Raft majority and a replica of every partition.

    Every pod is a Raft voter and holds partition replicas. The budget used to
    keep floor(RF/2)+1 pods, which let a drain take 3 of 5 production pods at
    once, and pods were not kept on separate nodes.
    """
    args = ["helm", "template", "cronos", str(CHART), "--namespace", "cronos-ci",
            "-f", str(CHART / "values-production.yaml")]
    docs = [d for d in yaml.safe_load_all(subprocess.check_output(args, text=True)) if d]
    sts = next(d for d in docs if d["kind"] == "StatefulSet")
    pdb = next(d for d in docs if d["kind"] == "PodDisruptionBudget")
    config = next(d["data"] for d in docs if d["kind"] == "ConfigMap")
    pods = sts["spec"]["replicas"]
    rf = int(config["CRONOS_REPLICATION_FACTOR"])
    min_isr = int(config["CRONOS_MIN_IN_SYNC_REPLICAS"])
    assert "minAvailable" not in pdb["spec"]
    unavailable = pdb["spec"]["maxUnavailable"]
    assert unavailable <= pods - (pods // 2 + 1), "a drain could take a majority of the Raft voters"
    assert unavailable <= rf - min_isr, "a drain could take a partition below its in-sync replicas"
    assert pdb["spec"]["selector"]["matchLabels"] == sts["spec"]["selector"]["matchLabels"]
    terms = sts["spec"]["template"]["spec"]["affinity"]["podAntiAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]
    assert any(t["topologyKey"] == "kubernetes.io/hostname" and
               t["labelSelector"]["matchLabels"] == sts["spec"]["selector"]["matchLabels"] for t in terms)


def check_extra_env():
    """Settings the chart has no value for are passed with extraEnv."""
    args = ["helm", "template", "cronos", str(CHART), "--namespace", "cronos-ci",
            "-f", str(CHART / "values-production.yaml"),
            "--set", "extraEnv[0].name=CRONOS_EVENT_LIFECYCLE",
            "--set-string", "extraEnv[0].value=true",
            "--set", "extraEnv[1].name=CRONOS_BACKUP_INTERVAL",
            "--set-string", "extraEnv[1].value=6h",
            "--set", "extraEnv[2].name=CRONOS_TRACING_OTLP_ENDPOINT",
            "--set", "extraEnv[2].valueFrom.secretKeyRef.name=cronos-telemetry",
            "--set", "extraEnv[2].valueFrom.secretKeyRef.key=endpoint"]
    docs = list(yaml.safe_load_all(subprocess.check_output(args, text=True)))
    sts = next(d for d in docs if d and d["kind"] == "StatefulSet")
    env = sts["spec"]["template"]["spec"]["containers"][0]["env"]
    assert {"name": "CRONOS_EVENT_LIFECYCLE", "value": "true"} in env
    assert {"name": "CRONOS_BACKUP_INTERVAL", "value": "6h"} in env
    assert {"name": "CRONOS_TRACING_OTLP_ENDPOINT", "valueFrom": {
        "secretKeyRef": {"name": "cronos-telemetry", "key": "endpoint"}}} in env


def check_tenant_limits():
    args = ["helm", "template", "cronos", str(CHART),
            "-f", str(CHART / "values-production.yaml"),
            "--set", "auth.tenantLimitsKey=tenant-limits.json"]
    docs = list(yaml.safe_load_all(subprocess.check_output(args, text=True)))
    sts = next(d for d in docs if d and d["kind"] == "StatefulSet")
    pod = sts["spec"]["template"]["spec"]
    assert {"name": "CRONOS_TENANT_LIMITS_FILE", "value": "/etc/cronos/auth/tenant-limits.json"} in pod["containers"][0]["env"]
    assert any(v["name"] == "auth" and v["secret"]["secretName"] == "cronos-db-auth" for v in pod["volumes"])


def render(*settings):
    args = ["helm", "template", "cronos", str(CHART), "--namespace", "cronos-ci",
            "-f", str(CHART / "values-production.yaml")]
    for setting in settings:
        args += ["--set", setting]
    return [d for d in yaml.safe_load_all(subprocess.check_output(args, text=True)) if d]


def check_config_rollout():
    """A changed setting restarts the pods, which read the ConfigMap at start.

    Scaling changes the seeds and the expected nodes in the ConfigMap, which
    running pods have no use for, so it restarts nothing.
    """
    def pod_annotations(*settings):
        sts = next(d for d in render(*settings) if d["kind"] == "StatefulSet")
        return sts["spec"]["template"]["metadata"].get("annotations", {})

    checksum = pod_annotations()["checksum/config"]
    assert pod_annotations("config.dedupTTLHours=3")["checksum/config"] != checksum
    assert pod_annotations("replicaCount=7")["checksum/config"] == checksum
    assert pod_annotations("podAnnotations.team=storage") == {"checksum/config": checksum, "team": "storage"}


def check_alert_jobs():
    """The alerts select the pods whatever the release and the chart are called.

    Prometheus names the job of a ServiceMonitor after the Service.
    """
    for override in [None, "nameOverride=events", "fullnameOverride=events"]:
        docs = render("alerts.enabled=true", *([override] if override else []))
        service = next(d["metadata"]["name"] for d in docs if d["kind"] == "Service" and
                       any(p["name"] == "http" for p in d["spec"]["ports"]))
        rules = next(d for d in docs if d["kind"] == "PrometheusRule")["spec"]["groups"][0]["rules"]
        for rule in rules:
            if rule["alert"] == "CronosDBReplicationLagHigh":
                continue
            jobs = re.findall(r'job=~"([^"]*)"', rule["expr"])
            assert jobs, f"{rule['alert']} selects no job"
            for job in jobs:
                for name in [service, "cronos-db"]:
                    assert re.fullmatch(job, name), f"{rule['alert']} does not select the job {name}"


if __name__ == "__main__":
    subprocess.run(["helm", "lint", str(CHART), "-f", str(CHART / "values-production.yaml")], check=True)
    check()
    check(ephemeral=True)
    check(separate_backup=True)
    check(ephemeral=True, separate_backup=True)
    check_extra_env()
    check_disruption()
    check_tenant_limits()
    check_config_rollout()
    check_alert_jobs()
    print("Production chart assertions passed (persistent/ephemeral data, separate backup volumes, disruption budget and pod spread, restart on configuration changes, alert selectors).")
