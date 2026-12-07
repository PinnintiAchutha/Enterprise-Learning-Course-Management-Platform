"""Generator for Feature Branch 4: Competencies, Rubrics & Learning Paths."""

import os
import py_compile

def save(path, code):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(code.strip() + "\n")
    if path.endswith(".py"):
        py_compile.compile(path, doraise=True)
    print(f"Generated {path} ({len(code.splitlines())} lines)")

def build_all():
    # 1. competencies/framework_manager.py
    save("competencies/framework_manager.py", '''"""Hierarchical Competency Framework Management Engine.

Models institutional competency trees: Domain -> Competency -> Performance Indicator -> Mastery Level.
Calculates student competency mastery scores and evaluates learning outcome alignments.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple


class MasteryLevel(str, Enum):
    NOVICE = "novice"
    DEVELOPING = "developing"
    PROFICIENT = "proficient"
    ADVANCED = "advanced"
    EXPERT = "expert"


@dataclass
class PerformanceIndicator:
    """Measurable behavioral indicator for an individual competency."""
    indicator_id: str
    code: str
    description: str
    weight: float = 1.0
    rubric_criteria_id: Optional[str] = None


@dataclass
class CompetencyNode:
    """An individual competency unit within a domain."""
    competency_id: str
    title: str
    code: str
    description: str
    indicators: List[PerformanceIndicator] = field(default_factory=list)
    passing_threshold_percent: float = 75.0


@dataclass
class CompetencyDomain:
    """A broad educational or professional domain containing multiple competencies."""
    domain_id: str
    title: str
    description: str
    competencies: List[CompetencyNode] = field(default_factory=list)


class CompetencyFrameworkManager:
    """Manages institutional framework hierarchies and student evaluations."""

    def __init__(self):
        self.domains: Dict[str, CompetencyDomain] = {}

    def add_domain(self, domain: CompetencyDomain) -> None:
        self.domains[domain.domain_id] = domain

    def calculate_student_mastery(
        self,
        student_indicator_scores: Dict[str, float], # indicator_id -> score [0.0, 100.0]
    ) -> Dict[str, Dict[str, Any]]:
        """Calculate weighted mastery scores for all competencies in the framework."""
        results = {}
        for d_id, domain in self.domains.items():
            for comp in domain.competencies:
                if not comp.indicators:
                    continue
                total_weight = sum(ind.weight for ind in comp.indicators)
                earned = 0.0
                scored_indicators = 0

                for ind in comp.indicators:
                    score = student_indicator_scores.get(ind.indicator_id)
                    if score is not None:
                        earned += score * ind.weight
                        scored_indicators += 1

                pct = (earned / total_weight) if total_weight > 0 else 0.0
                is_mastered = pct >= comp.passing_threshold_percent

                level = MasteryLevel.NOVICE
                if pct >= 90.0:
                    level = MasteryLevel.EXPERT
                elif pct >= 80.0:
                    level = MasteryLevel.ADVANCED
                elif pct >= 70.0:
                    level = MasteryLevel.PROFICIENT
                elif pct >= 50.0:
                    level = MasteryLevel.DEVELOPING

                results[comp.competency_id] = {
                    "competency_title": comp.title,
                    "domain_title": domain.title,
                    "mastery_percent": round(pct, 2),
                    "is_mastered": is_mastered,
                    "mastery_level": level.value,
                    "coverage_percent": round((scored_indicators / len(comp.indicators)) * 100.0, 1),
                }
        return results
''')

    # 2. rubrics/rubric_evaluator.py
    save("rubrics/rubric_evaluator.py", '''"""Analytic and Holistic Rubric Evaluation Engine.

Computes weighted multi-criteria scores, generates automated feedback suggestions,
and records qualitative evaluation matrix cells.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


class RubricType(str, Enum):
    ANALYTIC = "analytic"
    HOLISTIC = "holistic"
    CHECKLIST = "checklist"


@dataclass
class RubricCriterionLevel:
    """A descriptor and score level for a criterion (e.g. Excellent, Good, Poor)."""
    level_id: str
    title: str
    points: float
    description: str
    feedback_snippet: str = ""


@dataclass
class RubricCriterion:
    """An evaluation dimension with multiple grading levels."""
    criterion_id: str
    title: str
    weight: float = 1.0
    levels: List[RubricCriterionLevel] = field(default_factory=list)


@dataclass
class RubricDefinition:
    """Complete rubric structure for an assignment or assessment."""
    rubric_id: str
    title: str
    rubric_type: RubricType = RubricType.ANALYTIC
    criteria: List[RubricCriterion] = field(default_factory=list)
    max_total_points: float = 100.0


class RubricEvaluator:
    """Evaluates student submissions against defined rubrics."""

    @staticmethod
    def evaluate_analytic_rubric(
        rubric: RubricDefinition,
        selected_levels: Dict[str, str], # criterion_id -> level_id
        custom_comments: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Compute weighted score and aggregate qualitative comments."""
        total_weight = sum(c.weight for c in rubric.criteria)
        earned_points = 0.0
        feedback_list: List[str] = []
        breakdown: List[Dict[str, Any]] = []

        for criterion in rubric.criteria:
            chosen_level_id = selected_levels.get(criterion.criterion_id)
            chosen_level = next((lvl for lvl in criterion.levels if lvl.level_id == chosen_level_id), None)

            if chosen_level:
                pts = chosen_level.points * criterion.weight
                earned_points += pts
                if chosen_level.feedback_snippet:
                    feedback_list.append(f"{criterion.title}: {chosen_level.feedback_snippet}")

                breakdown.append({
                    "criterion_id": criterion.criterion_id,
                    "criterion_title": criterion.title,
                    "level_title": chosen_level.title,
                    "points": chosen_level.points,
                    "weight": criterion.weight,
                })

        normalized_score = (earned_points / total_weight) if total_weight > 0 else 0.0
        return {
            "total_score": round(normalized_score, 2),
            "max_score": rubric.max_total_points,
            "percentage": round((normalized_score / rubric.max_total_points) * 100.0, 2),
            "feedback": feedback_list,
            "criteria_breakdown": breakdown,
        }
''')

    # 3. learning_paths/adaptive_recommender.py
    save("learning_paths/adaptive_recommender.py", '''"""Directed Acyclic Graph (DAG) Prerequisite Traversal and Remedial Path Generator.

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
''')

if __name__ == "__main__":
    build_all()
    print("Feature 4: Competencies, Rubrics & Learning Paths build complete!")
