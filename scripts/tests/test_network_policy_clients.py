"""THE CALLERS `tag`'s ingress policy admits by default.

`tag` is called by every writer (`ResolveTags` on the write path) and by the
gateway (reads and the `/admin` curation routes): plans/the-tag-module.md,
"Packages and services", and the `tagapi.proto` header. `recall` dials `tag`
too (ADR-1799). The default list must name each of them, or a caller times out
on its tag hop once the policy is on.
"""

from __future__ import annotations

import yaml

from test_render_checks import CHART, objects, render

EXPECTED_CLIENTS = ["gateway", "task", "memory", "wiki", "agent-prompt", "recall"]


def test_values_yaml_lists_the_gateway_and_every_writer():
    values = yaml.safe_load((CHART / "values.yaml").read_text())
    assert values["networkPolicy"]["clients"] == EXPECTED_CLIENTS
    assert values["networkPolicy"]["enabled"] is False


def test_the_rendered_policy_admits_exactly_the_default_clients_on_50052():
    result = render(CHART, "--set", "networkPolicy.enabled=true")
    assert result.returncode == 0, result.stderr
    policies = [o for o in objects(result.stdout) if o["kind"] == "NetworkPolicy"]
    assert len(policies) == 1
    grpc = [
        rule
        for rule in policies[0]["spec"]["ingress"]
        if rule["ports"] == [{"protocol": "TCP", "port": 50052}]
    ]
    assert len(grpc) == 1
    admitted = [peer["podSelector"]["matchLabels"]["app"] for peer in grpc[0]["from"]]
    assert admitted == EXPECTED_CLIENTS
