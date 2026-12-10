from types import SimpleNamespace

from views.controllers import build_graph


def _definition(name: str, trigger: dict, steps: list[str], status: str | None = None) -> dict:
    return {
        "name": name,
        "trigger": trigger["type"],
        "trigger_config": trigger,
        "steps": steps,
        "latest": SimpleNamespace(status=status) if status else None,
    }


def test_graph_links_triggers_bundle_change_and_success_chains() -> None:
    graph = build_graph(
        [
            _definition("refresh", {"type": "interval", "interval_s": 30}, ["refresh_bundle"], "skipped"),
            _definition("evaluate", {"type": "bundle_change"}, ["evaluate_policy"], "success"),
            _definition("notify", {"type": "workflow_success", "workflow": "evaluate"}, ["ingest"]),
        ]
    )
    edges = {(e.source.id, e.target.id, e.label) for e in graph.edges}
    assert edges == {
        ("trigger:refresh", "refresh", ""),
        ("refresh", "event:bundle_change", "new bundle"),
        ("event:bundle_change", "evaluate", ""),
        ("evaluate", "notify", "success"),
    }
    layers = {n.id: n.layer for n in graph.nodes}
    assert [layers[i] for i in ["trigger:refresh", "refresh", "event:bundle_change", "evaluate", "notify"]] == [
        0,
        1,
        2,
        3,
        4,
    ]
    assert {n.id: n.status for n in graph.nodes}["refresh"] == "skipped"


def test_graph_terminates_and_compacts_layers_on_a_bundle_change_loop() -> None:
    # a refresh triggered by bundle_change loops; layering must terminate and compact to start at column 0
    graph = build_graph([_definition("loop", {"type": "bundle_change"}, ["refresh_bundle"])])
    assert len(graph.nodes) == 2
    assert sorted(node.layer for node in graph.nodes) == [0, 1]
    assert min(node.x for node in graph.nodes) == 20
    assert graph.width > 0 and graph.height > 0


def test_graph_handles_missing_trigger_type_and_conditional_refresh_bundle() -> None:
    graph = build_graph(
        [
            {
                "name": "conditional_refresh",
                "trigger": "unknown",
                "trigger_config": {},
                "actions": ["refresh_bundle"],
                "steps": ["refresh_bundle if bundle_change"],
                "latest": None,
            },
            _definition("evaluate", {"type": "bundle_change"}, ["evaluate_policy"]),
        ]
    )
    edges = {(e.source.id, e.target.id, e.label) for e in graph.edges}
    assert ("conditional_refresh", "event:bundle_change", "new bundle") in edges
    assert ("trigger:conditional_refresh", "conditional_refresh", "") in edges
