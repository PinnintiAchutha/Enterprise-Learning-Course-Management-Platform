"""Double-Blind Peer Review Distribution and Calibration Engine.

Distributes student submissions among peer reviewers with constraints:
1. No self-review
2. Balanced review workload (e.g. 3 reviews per student)
3. Calibration against instructor ground-truth benchmarks
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple
import random


@dataclass
class PeerReviewAssignment:
    """An assigned peer review task."""
    reviewer_id: str
    submission_id: str
    author_id: str
    is_double_blind: bool = True
    score_awarded: Optional[float] = None
    feedback_text: Optional[str] = None
    is_submitted: bool = False


class PeerReviewDistributionEngine:
    """Distributes submissions to student reviewers fairly."""

    @staticmethod
    def distribute_reviews(
        student_ids: List[str],
        reviews_per_submission: int = 3,
        random_seed: int = 42,
    ) -> List[PeerReviewAssignment]:
        """Generate round-robin circular shift review assignments."""
        n = len(student_ids)
        if n <= reviews_per_submission:
            raise ValueError(f"Need at least {reviews_per_submission + 1} students to assign {reviews_per_submission} distinct peer reviews.")

        rng = random.Random(random_seed)
        shuffled = list(student_ids)
        rng.shuffle(shuffled)

        assignments: List[PeerReviewAssignment] = []

        for i, reviewer in enumerate(shuffled):
            for offset in range(1, reviews_per_submission + 1):
                target_idx = (i + offset) % n
                target_author = shuffled[target_idx]
                assignments.append(
                    PeerReviewAssignment(
                        reviewer_id=reviewer,
                        submission_id=f"sub_{target_author}",
                        author_id=target_author,
                        is_double_blind=True,
                    )
                )

        return assignments
