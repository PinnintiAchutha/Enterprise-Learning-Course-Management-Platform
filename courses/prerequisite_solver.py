"""Directed Acyclic Graph (DAG) Prerequisite Chain Solver."""

from collections import deque
from dataclasses import dataclass
from typing import Dict, List, Set, Tuple


@dataclass
class PrerequisiteResolution:
    """Outcome of prerequisite verification for a student enrolling in a course."""
    can_enroll: bool
    missing_prerequisites: List[str]
    topological_order: List[str]
    has_cyclic_dependency: bool


class CoursePrerequisiteGraph:
    """Validates course graph dependencies and evaluates enrollment eligibility."""

    def __init__(self):
        self.adj_list: Dict[str, Set[str]] = {}
        self.prereq_map: Dict[str, Set[str]] = {}

    def add_course(self, course_code: str):
        if course_code not in self.adj_list:
            self.adj_list[course_code] = set()
        if course_code not in self.prereq_map:
            self.prereq_map[course_code] = set()

    def add_prerequisite(self, course_code: str, required_prereq: str):
        """Add directed edge: required_prereq -> course_code."""
        self.add_course(course_code)
        self.add_course(required_prereq)
        self.adj_list[required_prereq].add(course_code)
        self.prereq_map[course_code].add(required_prereq)

    def detect_cycles_and_sort(self) -> Tuple[bool, List[str]]:
        """Perform Kahn's algorithm for topological sorting and cycle detection."""
        in_degree = {k: len(self.prereq_map[k]) for k in self.prereq_map}
        queue = deque([k for k, d in in_degree.items() if d == 0])
        topo_order = []

        while queue:
            node = queue.popleft()
            topo_order.append(node)
            for neighbor in self.adj_list.get(node, set()):
                in_degree[neighbor] -= 1
                if in_degree[neighbor] == 0:
                    queue.append(neighbor)

        has_cycle = len(topo_order) != len(self.adj_list)
        return has_cycle, topo_order

    def evaluate_eligibility(
        self, course_code: str, completed_courses: Set[str]
    ) -> PrerequisiteResolution:
        """Check if student has completed all required prerequisite courses."""
        has_cycle, topo_order = self.detect_cycles_and_sort()
        reqs = self.prereq_map.get(course_code, set())
        missing = [c for c in reqs if c not in completed_courses]

        return PrerequisiteResolution(
            can_enroll=len(missing) == 0 and not has_cycle,
            missing_prerequisites=missing,
            topological_order=topo_order,
            has_cyclic_dependency=has_cycle
        )
