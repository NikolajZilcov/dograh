"""Run from the repo root with Helm 3 and Docker Compose >= 2.24.4. No cluster."""

import json
import os
import subprocess
import unittest

CHART = "deploy/helm/dograh"
HELM = ["helm", "template", "sip-test", CHART, "--kube-version", "1.32.0"]
EXAMPLE = ["-f", CHART + "/examples/values-sip-isolated.yaml"]
COMPOSE = ["docker", "compose", "--env-file", "/dev/null", "-f", "docker-compose.yaml"]
OVERLAY = ["-f", "docker-compose.sip.yaml", "--profile", "sip"]


def render(command, *, valid=True, env=None):
    result = subprocess.run(
        command, capture_output=True, text=True, env=env, check=False
    )
    if (result.returncode == 0) != valid:
        raise AssertionError(result.stderr or "Unexpected render success")
    return result.stdout


class TestDeployment(unittest.TestCase):
    def test_chart(self):
        default = render(HELM)
        self.assertNotIn("DOGRAH_SIP_", default)
        self.assertNotIn("component: sip", default)
        # Simulate --reuse-values with no sip map in the previous release.
        legacy = render(HELM + ["--is-upgrade", "--set", "sip=null"])
        self.assertNotIn("DOGRAH_SIP_", legacy)
        self.assertNotIn("component: sip", legacy)
        custom = render(
            HELM + EXAMPLE + ["--set", "sip.rtpStart=30000,sip.rtpEnd=30019"]
        )
        self.assertIn('"30000"', custom)
        self.assertIn('"30019"', custom)
        enabled = render(HELM + EXAMPLE)
        self.assertIn("DOGRAH_SIP_ENABLED:", enabled)
        self.assertIn('DOGRAH_DIDWW_OUTBOUND_READY: "0"', enabled)
        self.assertIn('DOGRAH_DIDWW_RECEIVER_READY: "0"', enabled)
        worker = render(HELM + EXAMPLE + ["-s", "templates/sip-daemonset.yaml"])
        for field in (
            "kind: DaemonSet",
            "hostNetwork: true",
            "ClusterFirstWithHostNet",
            "test-east",
            "test-west",
            "maxSurge: 0",
            "maxUnavailable: 1",
            "secretRef:",
            "fieldPath: spec.nodeName",
            "fieldPath: status.hostIP",
            "readinessProbe:",
            "livenessProbe:",
        ):
            self.assertIn(field, worker)
        self.assertNotIn("hostPort:", worker)
        render(HELM + ["--set", "sip.enabled=true"], valid=False)
        for override in (
            "rtpStart=20001",
            "rtpStart=5060,sip.rtpEnd=5079",
            "rtpEnd=20003",
            "capacity=33",
            "signalSources[0]=0.0.0.0/0",
            "endpoints[1].node=test-east",
            "endpoints[0].address=invalid",
            "terminationGracePeriodSeconds=1200",
            "endpoints[0].password=bad",
        ):
            render(HELM + EXAMPLE + ["--set", "sip." + override], valid=False)

    def test_compose(self):
        env = {
            "PATH": os.environ["PATH"],
            "HOME": os.environ["HOME"],
            "OSS_JWT_SECRET": "offline",
        }
        config = ["config", "--format", "json"]
        default = json.loads(render(COMPOSE + config, env=env))["services"]
        self.assertNotIn("sip-worker", default)
        self.assertNotIn("DOGRAH_SIP_ENABLED", default["api"]["environment"])
        local = json.loads(render(COMPOSE + ["--profile", "sip"] + config, env=env))[
            "services"
        ]["sip-worker"]
        self.assertEqual(local["network_mode"], "none")
        self.assertNotIn("ports", local)
        render(COMPOSE + OVERLAY + config, env=env, valid=False)
        env.update(
            DOGRAH_SIP_MODE="isolated",
            DOGRAH_SIP_ENDPOINTS=json.dumps(
                [
                    {
                        "id": "a",
                        "node": "a",
                        "address": "10.0.0.1",
                        "media": "10.0.0.1",
                        "egress": "10.0.0.1",
                        "port": 5060,
                    }
                ]
            ),
            DOGRAH_SIP_PEER_PORT="5060",
            DOGRAH_SIP_PEER="10.0.0.2",
            DOGRAH_SIP_NODE="a",
            DOGRAH_SIP_BIND="10.0.0.1",
            DOGRAH_SIP_SIGNAL_SOURCES="10.0.0.2/32",
            DOGRAH_SIP_MEDIA_SOURCES="10.0.0.2/32",
            ENABLE_AWS_S3="true",
            AWS_ACCESS_KEY_ID="offline",
            AWS_SECRET_ACCESS_KEY="fake",
            AWS_SESSION_TOKEN="session",
            S3_REGION="test",
            S3_BUCKET="offline",
            S3_ENDPOINT_URL="http://s3.invalid",
            S3_PUBLIC_ENDPOINT_URL="https://public.invalid",
            S3_ADDRESSING_STYLE="path",
            S3_SIGNATURE_VERSION="s3v4",
            BACKEND_API_ENDPOINT="https://api.invalid",
            REDIS_PASSWORD="offline",
            POSTGRES_PASSWORD="offline",
            MINIO_ROOT_PASSWORD="offline",
        )
        services = json.loads(render(COMPOSE + OVERLAY + config, env=env))["services"]
        worker = services["sip-worker"]
        self.assertEqual(worker["network_mode"], "host")
        self.assertEqual(
            worker["environment"]["DOGRAH_SIP_ENDPOINTS"],
            services["api"]["environment"]["DOGRAH_SIP_ENDPOINTS"],
        )
        for name, value in services["api"]["environment"].items():
            if name.startswith(("AWS_", "S3_")) or name in (
                "ENABLE_AWS_S3",
                "BACKEND_API_ENDPOINT",
                "LOG_LEVEL",
            ):
                self.assertEqual(worker["environment"][name], value, name)
        for name in ("postgres", "redis"):
            self.assertEqual(
                [p["host_ip"] for p in services[name]["ports"]], ["127.0.0.1"]
            )


if __name__ == "__main__":
    unittest.main()
