"""K-Means Clustering Engine for Student Learning Persona Discovery."""

from dataclasses import dataclass
from typing import Any, Dict, List, Tuple
import math
import random


@dataclass
class PersonaCluster:
    """Student learning persona cluster."""
    cluster_id: int
    persona_name: str
    centroid: List[float]
    member_student_ids: List[int]
    description: str


class KMeansCohortClusterer:
    """Segments class cohorts into actionable behavioral personas."""

    PERSONA_NAMES = [
        "Self-Directed Explorers",
        "Consistent Achievers",
        "Last-Minute Crammers",
        "At-Risk Disengaged"
    ]

    def __init__(self, k: int = 4, max_iters: int = 100, seed: int = 42):
        self.k = k
        self.max_iters = max_iters
        self.seed = seed

    @staticmethod
    def _euclidean_dist(a: List[float], b: List[float]) -> float:
        return math.sqrt(sum((x - y) ** 2 for x, y in zip(a, b)))

    def cluster_cohort(
        self, student_ids: List[int], features: List[List[float]]
    ) -> List[PersonaCluster]:
        """Group students into K clusters."""
        if not features or len(features) < self.k:
            return []

        random.seed(self.seed)
        centroids = random.sample(features, self.k)

        assignments = [0] * len(features)

        for _ in range(self.max_iters):
            # Assign points to nearest centroid
            changed = False
            for idx, pt in enumerate(features):
                dists = [self._euclidean_dist(pt, c) for c in centroids]
                nearest = dists.index(min(dists))
                if assignments[idx] != nearest:
                    assignments[idx] = nearest
                    changed = True

            if not changed:
                break

            # Update centroids
            for c_idx in range(self.k):
                pts = [features[i] for i in range(len(features)) if assignments[i] == c_idx]
                if pts:
                    dim = len(pts[0])
                    centroids[c_idx] = [sum(p[d] for p in pts) / len(pts) for d in range(dim)]

        results = []
        for c_idx in range(self.k):
            members = [student_ids[i] for i in range(len(student_ids)) if assignments[i] == c_idx]
            name = self.PERSONA_NAMES[c_idx % len(self.PERSONA_NAMES)]
            results.append(PersonaCluster(
                cluster_id=c_idx,
                persona_name=name,
                centroid=[round(v, 2) for v in centroids[c_idx]],
                member_student_ids=members,
                description=f"Cohort subgroup characterized by cluster centroid profile {centroids[c_idx]}"
            ))

        return results
