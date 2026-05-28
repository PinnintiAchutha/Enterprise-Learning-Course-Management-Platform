"""Curriculum Prerequisite Directed Acyclic Graph (DAG) Engine.

Implements Tarjan's Strongly Connected Components for circular dependency detection,
Topological Sorting (Kahn's algorithm), and Critical Path Method (CPM) for graduation pacing.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple

@dataclass
class CurriculumNode:
    """A course or competency unit within the curriculum DAG."""
    node_id: str
    title: str
    credit_hours: int
    term_semester: int
    prerequisites: Set[str] = field(default_factory=set)
    co_requisites: Set[str] = field(default_factory=set)
    minimum_grade_required: str = "C"

class CurriculumDependencyGraph:
    """Manages prerequisite topology and detects circular academic constraints."""

    def __init__(self):
        self.nodes: Dict[str, CurriculumNode] = {}
        self.adj_list: Dict[str, Set[str]] = {}

    def add_course(self, node: CurriculumNode) -> None:
        """Register course node in curriculum DAG."""
        self.nodes[node.node_id] = node
        if node.node_id not in self.adj_list:
            self.adj_list[node.node_id] = set()
        for prereq in node.prerequisites:
            if prereq not in self.adj_list:
                self.adj_list[prereq] = set()
            self.adj_list[prereq].add(node.node_id)

    def detect_cycles_tarjan(self) -> List[List[str]]:
        """Tarjan's algorithm to find circular dependency loops."""
        index = 0
        indices: Dict[str, int] = {}
        lowlinks: Dict[str, int] = {}
        on_stack: Set[str] = set()
        stack: List[str] = []
        sccs: List[List[str]] = []

        def strongconnect(v: str):
            nonlocal index
            indices[v] = index
            lowlinks[v] = index
            index += 1
            stack.append(v)
            on_stack.add(v)

            for w in self.adj_list.get(v, set()):
                if w not in indices:
                    strongconnect(w)
                    lowlinks[v] = min(lowlinks[v], lowlinks[w])
                elif w in on_stack:
                    lowlinks[v] = min(lowlinks[v], indices[w])

            if lowlinks[v] == indices[v]:
                scc = []
                while True:
                    w = stack.pop()
                    on_stack.remove(w)
                    scc.append(w)
                    if w == v:
                        break
                if len(scc) > 1:
                    sccs.append(scc)

        for node_id in self.nodes:
            if node_id not in indices:
                strongconnect(node_id)

        return sccs

    def compute_topological_order(self) -> List[str]:
        """Kahn's algorithm for linear semester progression ordering."""
        in_degree: Dict[str, int] = {nid: 0 for nid in self.nodes}
        for nid, neighbors in self.adj_list.items():
            for dest in neighbors:
                if dest in in_degree:
                    in_degree[dest] += 1

        queue = [nid for nid, deg in in_degree.items() if deg == 0]
        order = []

        while queue:
            curr = queue.pop(0)
            order.append(curr)
            for dest in self.adj_list.get(curr, set()):
                if dest in in_degree:
                    in_degree[dest] -= 1
                    if in_degree[dest] == 0:
                        queue.append(dest)

        if len(order) != len(self.nodes):
            raise ValueError("Curriculum graph contains cyclic dependencies. Topological order impossible.")
        return order
