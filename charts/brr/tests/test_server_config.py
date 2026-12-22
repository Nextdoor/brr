"""Run from the repository root: direnv exec . python3 charts/brr/tests/test_server_config.py."""

import json
import subprocess
import tempfile
import textwrap
import tomllib
import unittest


def render_server(values):
    command = [
        "helm", "template", "config-test", "charts/brr",
        "--show-only", "templates/configmap.yaml",
        "--set", "shards=1",
        "--set", "config.storage.manifestPath=s3://example/manifests/",
        "--set", "aws.region=us-west-2",
    ]
    for key, value in values.items():
        command.extend(["--set", f"config.{key}={str(value).lower()}"])
    rendered = subprocess.check_output(command, text=True)
    config = tomllib.loads(textwrap.dedent(rendered.split("  config.toml: |\n", 1)[1]))
    assert "redis" not in config and "valkey" not in config
    return config.get("server", {})


def render_config(values, template="templates/configmap.yaml"):
    with tempfile.NamedTemporaryFile("w", suffix=".yaml") as values_file:
        json.dump({"config": values}, values_file)
        values_file.flush()
        result = subprocess.run(
            [
                "helm", "template", "config-test", "charts/brr",
                "--show-only", template,
                "--set", "shards=1",
                "--set", "config.storage.manifestPath=s3://example/manifests/",
                "--set", "aws.region=us-west-2",
                "-f", values_file.name,
            ],
            capture_output=True,
            text=True,
        )
    if result.returncode != 0:
        return None, result.stderr
    if template != "templates/configmap.yaml":
        return result.stdout, ""
    rendered = result.stdout.split("  config.toml: |\n", 1)[1]
    return tomllib.loads(textwrap.dedent(rendered)), ""


class ReconcilerConfigTest(unittest.TestCase):
    def test_named_values_render_the_reconciler_table(self):
        config, error = render_config({"reconciler": {"removalGraceSecs": 60}})
        self.assertEqual(error, "")
        self.assertEqual(config["reconciler"], {"removal_grace_secs": 60})

    def test_malformed_values_fail_instead_of_rendering_zero(self):
        for value in ("1d", "300", -1, 1.5, True):
            with self.subTest(value=value):
                config, error = render_config({"reconciler": {"removalBulkGraceSecs": value}})
                self.assertIsNone(config)
                self.assertIn("config.reconciler.removalBulkGraceSecs must be a whole number", error)

    def test_set_and_values_file_numbers_both_render(self):
        rendered = subprocess.check_output([
            "helm", "template", "config-test", "charts/brr",
            "--show-only", "templates/configmap.yaml",
            "--set", "shards=1",
            "--set", "config.storage.manifestPath=s3://example/manifests/",
            "--set", "aws.region=us-west-2",
            "--set", "config.reconciler.removalGraceSecs=60",
        ], text=True)
        config = tomllib.loads(textwrap.dedent(rendered.split("  config.toml: |\n", 1)[1]))
        self.assertEqual(config["reconciler"], {"removal_grace_secs": 60})
        config, error = render_config({"reconciler": {"removalGraceSecs": 60}})
        self.assertEqual(error, "")
        self.assertEqual(config["reconciler"], {"removal_grace_secs": 60})

    def test_explicit_zero_and_large_values_render(self):
        config, error = render_config({"reconciler": {
            "removalGraceSecs": 0,
            "removalBulkGraceSecs": 86400 * 365,
        }})
        self.assertEqual(error, "")
        self.assertEqual(config["reconciler"], {
            "removal_grace_secs": 0,
            "removal_bulk_grace_secs": 86400 * 365,
        })

    def test_named_values_reject_a_reconciler_table_in_extra_toml(self):
        for header in (
            "[reconciler]",
            "[ reconciler ]",
            "\t[reconciler]",
            '["reconciler"]',
            "[ 'reconciler' ]",
        ):
            with self.subTest(header=header):
                config, error = render_config({
                    "reconciler": {"removalGraceSecs": 60},
                    "extraToml": f"{header}\nremoval_bulk_grace_secs = 60\n",
                })
                self.assertIsNone(config)
                self.assertIn("set reconciler options under config.reconciler", error)

    def test_other_tables_in_extra_toml_are_allowed(self):
        config, error = render_config({
            "reconciler": {"removalGraceSecs": 60},
            "extraToml": "[reconciler_extra]\nx = 1\n# [reconciler]\n",
        })
        self.assertEqual(error, "")
        self.assertEqual(config["reconciler"], {"removal_grace_secs": 60})


def config_checksum(values):
    rendered, error = render_config(values, template="templates/statefulset.yaml")
    assert error == "", error
    (line,) = [line for line in rendered.splitlines() if "checksum/config:" in line]
    return line.split(":", 1)[1].strip()


class StartupConfigTest(unittest.TestCase):
    def test_override_reaches_the_config_without_changing_the_pod_checksum(self):
        base = {"reconciler": {"removalGraceSecs": 60}}
        override = {"reconciler": {"removalGraceSecs": 60, "startupIgnoreMissingLimit": True}}

        config, error = render_config(override)
        self.assertEqual(error, "")
        self.assertIs(config["reconciler"]["startup_ignore_missing_limit"], True)
        config, _ = render_config(base)
        self.assertNotIn("startup_ignore_missing_limit", config["reconciler"])

        self.assertEqual(config_checksum(base), config_checksum(override))
        self.assertEqual(config_checksum({}), config_checksum({
            "reconciler": {"startupIgnoreMissingLimit": True},
        }))

    def test_other_reconciler_settings_change_the_pod_checksum(self):
        for key in ("removalGraceSecs", "startupFailedLoadWaitSecs"):
            with self.subTest(key=key):
                self.assertNotEqual(
                    config_checksum({"reconciler": {key: 60}}),
                    config_checksum({"reconciler": {key: 61}}),
                )

    def test_startup_thresholds_render_alongside_the_override(self):
        config, error = render_config({"reconciler": {
            "startupMaxMissingKeyspaces": 10,
            "startupMaxMissingPercent": 20,
            "startupFailedLoadWaitSecs": 300,
            "startupIgnoreMissingLimit": True,
        }})
        self.assertEqual(error, "")
        self.assertEqual(config["reconciler"], {
            "startup_max_missing_keyspaces": 10,
            "startup_max_missing_percent": 20,
            "startup_failed_load_wait_secs": 300,
            "startup_ignore_missing_limit": True,
        })


class ServerConfigTest(unittest.TestCase):
    def test_zero_timeout_alone_is_emitted_for_every_alias(self):
        for section in ("redis", "valkey", "server"):
            for key, emitted in (
                ("propagationDelaySecs", "propagation_delay_secs"),
                ("drainTimeoutSecs", "drain_timeout_secs"),
            ):
                with self.subTest(section=section, key=key):
                    self.assertEqual(render_server({f"{section}.{key}": 0}), {emitted: 0})

    def test_false_alone_is_emitted_for_every_alias(self):
        for section in ("redis", "valkey", "server"):
            with self.subTest(section=section):
                self.assertEqual(
                    render_server({f"{section}.chunkYield": False}),
                    {"chunk_yield": False},
                )

    def test_zero_and_false_override_legacy_values(self):
        for higher in ("valkey", "server"):
            with self.subTest(higher=higher):
                values = {
                    "redis.chunkYield": True,
                    "redis.propagationDelaySecs": 30,
                    "redis.drainTimeoutSecs": 30,
                    "redis.maxConnections": 123,
                }
                if higher == "server":
                    values.update({
                        "valkey.chunkYield": True,
                        "valkey.propagationDelaySecs": 20,
                        "valkey.drainTimeoutSecs": 20,
                        "valkey.maxConnections": 456,
                    })
                values.update({
                    f"{higher}.chunkYield": False,
                    f"{higher}.propagationDelaySecs": 0,
                    f"{higher}.drainTimeoutSecs": 0,
                })
                self.assertEqual(render_server(values), {
                    "chunk_yield": False,
                    "propagation_delay_secs": 0,
                    "drain_timeout_secs": 0,
                    "max_connections": 456 if higher == "server" else 123,
                })


class EnableMmapConfigTest(unittest.TestCase):
    def test_unset_or_null_leaves_the_server_default(self):
        for storage in ({}, {"enableMmap": None}):
            with self.subTest(storage=storage):
                config, error = render_config({"storage": storage})
                self.assertEqual(error, "")
                self.assertNotIn("enable_mmap", config["storage"])

    def test_booleans_render_including_false(self):
        for value in (True, False):
            with self.subTest(value=value):
                config, error = render_config({"storage": {"enableMmap": value}})
                self.assertEqual(error, "")
                self.assertIs(config["storage"]["enable_mmap"], value)

    def test_non_boolean_fails(self):
        for value in ("false", "yes", 0):
            with self.subTest(value=value):
                config, error = render_config({"storage": {"enableMmap": value}})
                self.assertIsNone(config)
                self.assertIn("enableMmap must be a YAML boolean", error)


class AdvertisedEndpointConfigTest(unittest.TestCase):
    def test_unset_leaves_the_server_defaults(self):
        config, error = render_config({})
        self.assertEqual(error, "")
        kubernetes = config["topology"]["kubernetes"]
        self.assertNotIn("preferred_endpoint_type", kubernetes)
        self.assertNotIn("ip_family", kubernetes)

    def test_valid_values_render(self):
        for endpoint_type in ("ip", "hostname"):
            for family in ("ipv4", "ipv6"):
                with self.subTest(endpoint_type=endpoint_type, family=family):
                    config, error = render_config(
                        {
                            "preferredEndpointType": endpoint_type,
                            "ipFamily": family,
                            "server": {"bind": "[::]:6379"},
                        }
                    )
                    self.assertEqual(error, "")
                    kubernetes = config["topology"]["kubernetes"]
                    self.assertEqual(kubernetes["preferred_endpoint_type"], endpoint_type)
                    self.assertEqual(kubernetes["ip_family"], family)

    def test_invalid_values_fail(self):
        for values, message in (
            ({"preferredEndpointType": "dns"}, "config.preferredEndpointType must be"),
            ({"ipFamily": "v4"}, "config.ipFamily must be"),
        ):
            with self.subTest(values=values):
                config, error = render_config(values)
                self.assertIsNone(config)
                self.assertIn(message, error)

    def test_advertising_ipv6_requires_an_ipv6_listener(self):
        for server in (
            {},
            {"bind": "0.0.0.0:6379"},
            {"bind": "[::1]:6379"},
            {"bind": "[0:0:0:0:0:0:0:1]:6379"},
            {"bind": "[::ffff:0.0.0.0]:6379"},
        ):
            with self.subTest(server=server):
                config, error = render_config({"ipFamily": "ipv6", "server": server})
                self.assertIsNone(config)
                self.assertIn("config.server.bind must listen on IPv6", error)
        # Hostname mode too: the dual-stack Services give pod names AAAA records.
        config, error = render_config(
            {"ipFamily": "ipv6", "preferredEndpointType": "hostname"}
        )
        self.assertIsNone(config)
        self.assertIn("config.server.bind must listen on IPv6", error)

    def test_ipv6_makes_the_headless_services_dual_stack(self):
        template = "templates/service-headless.yaml"
        for values, expected in (
            ({}, False),
            ({"ipFamily": "ipv4"}, False),
            ({"ipFamily": "ipv6", "server": {"bind": "[::]:6379"}}, True),
        ):
            with self.subTest(values=values):
                rendered, error = render_config(values, template=template)
                self.assertEqual(error, "")
                self.assertIn("  clusterIP: None\n", rendered)
                self.assertEqual("\n  ipFamilyPolicy: PreferDualStack\n" in rendered, expected)

    def test_pods_receive_their_own_ip(self):
        rendered, error = render_config({}, template="templates/statefulset.yaml")
        self.assertEqual(error, "")
        self.assertIn("- name: BRR_POD_IPS", rendered)
        self.assertIn("fieldPath: status.podIPs", rendered)


if __name__ == "__main__":
    unittest.main()
