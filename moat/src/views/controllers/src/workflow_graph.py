from dataclasses import dataclass, field

COLUMN_WIDTH: int = 300
ROW_HEIGHT: int = 90
MARGIN: int = 20
TRIGGER_SIZE: tuple[int, int] = (170, 34)
WORKFLOW_SIZE: tuple[int, int] = (200, 58)
BUNDLE_CHANGE: str = "event:bundle_change"


@dataclass
class GraphNode:
    id: str
    kind: str  # trigger, event, workflow
    label: str
    detail: str = ""
    status: str | None = None
    layer: int = 0
    x: int = 0
    y: int = 0

    @property
    def width(self) -> int:
        return (WORKFLOW_SIZE if self.kind == "workflow" else TRIGGER_SIZE)[0]

    @property
    def height(self) -> int:
        return (WORKFLOW_SIZE if self.kind == "workflow" else TRIGGER_SIZE)[1]


@dataclass
class GraphEdge:
    source: GraphNode
    target: GraphNode
    label: str = ""

    @property
    def path(self) -> str:
        """A curve from the source's right edge to the target's left edge."""
        x1, y1 = self.source.x + self.source.width, self.source.y + self.source.height // 2
        x2, y2 = self.target.x, self.target.y + self.target.height // 2
        bend: int = max(40, abs(x2 - x1) // 2)
        return f"M{x1},{y1} C{x1 + bend},{y1} {x2 - bend},{y2} {x2},{y2}"

    @property
    def label_x(self) -> int:
        return (self.source.x + self.source.width + self.target.x) // 2

    @property
    def label_y(self) -> int:
        return (self.source.y + self.source.height // 2 + self.target.y + self.target.height // 2) // 2 - 6


@dataclass
class WorkflowGraph:
    nodes: list[GraphNode] = field(default_factory=list)
    edges: list[GraphEdge] = field(default_factory=list)
    width: int = 0
    height: int = 0


def build_graph(definitions: list[dict]) -> WorkflowGraph:
    """
    How workflows start each other: trigger -> workflow, workflow -> workflow on success, and
    workflows with a refresh_bundle step -> bundle_change -> workflows it triggers. Laid out
    left to right, each node one column right of the furthest node pointing at it.
    """
    graph = WorkflowGraph()
    nodes: dict[str, GraphNode] = {}
    for definition in definitions:
        latest = definition["latest"]
        nodes[definition["name"]] = GraphNode(
            id=definition["name"],
            kind="workflow",
            label=definition["name"],
            detail=" → ".join(definition["steps"]),
            status=latest.status if latest else None,
        )

    def add_edge(source: GraphNode, target: GraphNode, label: str = "") -> None:
        graph.edges.append(GraphEdge(source=source, target=target, label=label))

    for definition in definitions:
        workflow: GraphNode = nodes[definition["name"]]
        trigger: dict = definition.get("trigger_config") or {}
        trigger_type: str | None = trigger.get("type")
        if trigger_type == "workflow_success" and trigger.get("workflow") in nodes:
            add_edge(nodes[trigger["workflow"]], workflow, "success")
        elif trigger_type == "bundle_change":
            event = nodes.setdefault(BUNDLE_CHANGE, GraphNode(id=BUNDLE_CHANGE, kind="event", label="bundle_change"))
            add_edge(event, workflow)
        else:
            source = GraphNode(id=f"trigger:{definition['name']}", kind="trigger", label=definition["trigger"])
            nodes[source.id] = source
            add_edge(source, workflow)

    if BUNDLE_CHANGE in nodes:
        for definition in definitions:
            step_actions = definition.get("actions")
            if step_actions is None:
                step_actions = [
                    step.split(" if ", 1)[0] for step in definition.get("steps", [])
                ]
            if "refresh_bundle" in step_actions:
                add_edge(nodes[definition["name"]], nodes[BUNDLE_CHANGE], "new bundle")

    # longest path layering; bounded so a bundle_change loop (a refresh triggered by bundle_change) still ends
    for _ in range(len(nodes)):
        changed: bool = False
        for edge in graph.edges:
            if edge.target.layer < edge.source.layer + 1 and edge.target.layer < len(nodes):
                edge.target.layer = edge.source.layer + 1
                changed = True
        if not changed:
            break

    layer_map: dict[int, int] = {
        layer: idx for idx, layer in enumerate(sorted({n.layer for n in nodes.values()}))
    }
    rows_per_layer: dict[int, int] = {}
    for node in nodes.values():
        node.layer = layer_map[node.layer]
        row: int = rows_per_layer.get(node.layer, 0)
        rows_per_layer[node.layer] = row + 1
        node.x = MARGIN + node.layer * COLUMN_WIDTH
        node.y = MARGIN + row * ROW_HEIGHT + (WORKFLOW_SIZE[1] - node.height) // 2

    graph.nodes = list(nodes.values())
    graph.width = max((n.x + n.width for n in graph.nodes), default=0) + MARGIN
    graph.height = max((n.y + n.height for n in graph.nodes), default=0) + MARGIN
    return graph
