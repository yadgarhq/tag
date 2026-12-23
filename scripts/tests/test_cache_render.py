"""THE READ CACHE'S CHART SURFACE (S10, ADR-1799): what `cache.*` and `valkey.*` render.

The four `TAG_CACHE_*` variables render ALWAYS: the binary requires them with no
compiled-in default (ADR-0569), also when the cache is off. The Valkey hop renders
only when `cache.enabled` is true, and then `valkey.tls.enabled` must be a bare
boolean (ADR-0845) or the render refuses naming it.

Run: python3 -m pytest scripts/tests/ -q
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
CHART = REPO / "chart"
CI_VALUES = CHART / "ci" / "values.yaml"

TLS_ON = [
    "--set", "cache.enabled=true",
    "--set", "valkey.tls.enabled=true",
    "--set", "valkey.tls.caSecret=valkey-tls",
    "--set", "valkey.tls.caSecretKey=ca.crt",
    "--set", "valkey.tls.clientCertSecret=tag-client-tls",
    "--set", "valkey.tls.clientCertSecretKey=tls.crt",
    "--set", "valkey.tls.clientKeySecretKey=tls.key",
]


def helm(*arguments: str) -> subprocess.CompletedProcess[str]:
    binary = shutil.which("helm")
    # NOT A SKIP (ADR-0650): a pass reported without helm is a pass nobody earned.
    assert binary, "helm is not on PATH; install it rather than skipping"
    return subprocess.run(
        [binary, "template", "x", str(CHART), "-f", str(CI_VALUES), *arguments],
        capture_output=True,
        text=True,
    )


def deployment(*arguments: str) -> dict:
    done = helm(*arguments)
    assert done.returncode == 0, done.stderr
    (found,) = [o for o in yaml.safe_load_all(done.stdout) if o and o["kind"] == "Deployment"]
    return found


def env(found: dict) -> dict:
    container = found["spec"]["template"]["spec"]["containers"][0]
    return {e["name"]: e.get("value") for e in container["env"]}


def volumes(found: dict) -> set:
    return {v["name"] for v in found["spec"]["template"]["spec"].get("volumes", [])}


def test_the_defaults_render_the_four_settings_with_the_cache_off():
    rendered = env(deployment())
    assert rendered["TAG_CACHE_ENABLED"] == "0"
    assert rendered["TAG_CACHE_TTL_SECONDS"] == "300"
    assert rendered["TAG_CACHE_MAX_ENTRY_BYTES"] == "16384"
    assert rendered["TAG_CACHE_TIMEOUT_MS"] == "25"


def test_the_cache_off_renders_no_valkey_variable_or_mount():
    found = deployment()
    assert not [name for name in env(found) if "VALKEY" in name]
    assert not [name for name in volumes(found) if name.startswith("valkey")]


def test_the_cache_on_without_the_tls_switch_refuses_naming_it():
    done = helm("--set", "cache.enabled=true")
    assert done.returncode != 0
    assert "valkey.tls.enabled" in done.stderr


@pytest.mark.parametrize("value", ['"false"', '"true"', "1"])
def test_the_cache_on_with_a_non_boolean_tls_switch_refuses(value, tmp_path):
    path = tmp_path / "v.yaml"
    path.write_text(f"cache:\n  enabled: true\nvalkey:\n  tls:\n    enabled: {value}\n")
    done = helm("-f", str(path))
    assert done.returncode != 0
    # The schema refuses it first (`type: boolean`). Helm's wording differs by
    # version (`valkey.tls.enabled: Invalid type` on 3.18.4, `at
    # '/valkey/tls/enabled'` on 3.20 and 4.3), so the key's parts are asserted.
    assert "valkey" in done.stderr and "enabled" in done.stderr, done.stderr


def test_the_cache_on_in_cleartext_renders_the_hop_and_the_password():
    rendered = env(deployment("--set", "cache.enabled=true", "--set", "valkey.tls.enabled=false"))
    assert rendered["TAG_CACHE_ENABLED"] == "1"
    assert rendered["YADGAR_VALKEY_ADDR"] == "valkey:6379"
    assert rendered["VALKEY_TLS_ENABLED"] == "0"
    assert rendered["YADGAR_VALKEY_PASSWORD_FILE"] == "/var/run/secrets/valkey/password"
    assert "VALKEY_TLS_CA_FILE" not in rendered


def test_the_cache_on_over_tls_renders_the_ca_and_the_client_leaf():
    found = deployment(*TLS_ON)
    rendered = env(found)
    assert rendered["VALKEY_TLS_ENABLED"] == "1"
    assert rendered["VALKEY_TLS_CA_FILE"] == "/var/run/config/valkey-ca/ca.pem"
    assert rendered["VALKEY_TLS_CLIENT_CERT_FILE"] == "/var/run/secrets/valkey-client-cert/client.crt"
    assert rendered["VALKEY_TLS_CLIENT_KEY_FILE"] == "/var/run/secrets/valkey-client-cert/client.key"
    assert {"valkey-password", "valkey-ca", "valkey-client-cert"} <= volumes(found)


def test_the_cache_on_over_tls_without_a_ca_secret_refuses_naming_it():
    done = helm("--set", "cache.enabled=true", "--set", "valkey.tls.enabled=true")
    assert done.returncode != 0
    assert "valkey.tls.caSecret" in done.stderr


def test_the_cache_on_over_tls_without_a_client_leaf_refuses_naming_it():
    # The estate Valkey requires a client certificate, so the chart refuses
    # a TLS hop that would present none rather than rendering one Valkey
    # would refuse at the handshake.
    done = helm(*[a for a in TLS_ON if "clientCertSecret=" not in a])
    assert done.returncode != 0
    assert "valkey.tls.clientCertSecret" in done.stderr


@pytest.mark.parametrize(
    "key,low,high",
    [
        ("cache.ttlSeconds", 1, 2592000),
        ("cache.maxEntryBytes", 64, 1048576),
        ("cache.timeoutMs", 1, 1000),
    ],
)
def test_each_cache_number_renders_both_ends_and_refuses_one_past_each(key, low, high):
    var = {
        "cache.ttlSeconds": "TAG_CACHE_TTL_SECONDS",
        "cache.maxEntryBytes": "TAG_CACHE_MAX_ENTRY_BYTES",
        "cache.timeoutMs": "TAG_CACHE_TIMEOUT_MS",
    }[key]
    for good in (low, high):
        assert env(deployment("--set", f"{key}={good}"))[var] == str(good)
    for bad in (low - 1, high + 1):
        done = helm("--set", f"{key}={bad}")
        assert done.returncode != 0, bad
        assert key.split(".")[1] in done.stderr, done.stderr


def test_a_string_cache_switch_is_refused_by_the_schema():
    done = helm("--set-string", "cache.enabled=true")
    assert done.returncode != 0
    assert "enabled" in done.stderr
