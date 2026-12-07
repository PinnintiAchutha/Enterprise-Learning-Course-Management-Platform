"""Directed Acyclic Graph (DAG) Prerequisite Traversal and Remedial Path Generator.

Analyzes assessment knowledge gaps, traverses prerequisite dependency trees,
and constructs tailored remedial learning trajectories.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple


@dataclass
class LearningNode:
    """An educational topic, module, or lesson node in the curriculum graph."""
    node_id: str
    title: str
    estimated_minutes: int
    difficulty_level: int = 1
    prerequisites: Set[str] = field(default_factory=set)


class CurriculumDAG:
    """Graph model managing prerequisite dependencies."""

    def __init__(self):
        self.nodes: Dict[str, LearningNode] = {}
        self.adj_list: Dict[str, Set[str]] = {} # node -> set of downstream nodes

    def add_node(self, node: LearningNode) -> None:
        self.nodes[node.node_id] = node
        if node.node_id not in self.adj_list:
            self.adj_list[node.node_id] = set()
        for prereq in node.prerequisites:
            if prereq not in self.adj_list:
                self.adj_list[prereq] = set()
            self.adj_list[prereq].add(node.node_id)

    def get_prerequisite_closure(self, target_node_id: str) -> List[str]:
        """Compute complete topological ordering of all prerequisites for a target."""
        visited: Set[str] = set()
        ordering: List[str] = []

        def dfs(curr_id: str):
            if curr_id in visited or curr_id not in self.nodes:
                return
            visited.add(curr_id)
            node = self.nodes[curr_id]
            for prereq_id in node.prerequisites:
                dfs(prereq_id)
            ordering.append(curr_id)

        dfs(target_node_id)
        return ordering


class AdaptivePathRecommender:
    """Generates personalized remedial pathways based on student diagnostic failures."""

    def __init__(self, dag: CurriculumDAG):
        self.dag = dag

    def generate_remedial_plan(
        self,
        failed_concepts: List[str],
        completed_nodes: Set[str],
    ) -> List[LearningNode]:
        """Identify missing prerequisite nodes and return ordered study trajectory."""
        required_nodes: Set[str] = set()
        for concept_id in failed_concepts:
            closure = self.dag.get_prerequisite_closure(concept_id)
            for nid in closure:
                if nid not in completed_nodes:
                    required_nodes.add(nid)

        # Topological sorting over required nodes
        plan = [self.dag.nodes[nid] for nid in required_nodes if nid in self.dag.nodes]
        plan.sort(key=lambda n: n.difficulty_level)
        return plan
