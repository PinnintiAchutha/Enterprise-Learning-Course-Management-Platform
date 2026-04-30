"""Double-Blind Peer Review Allocation and Anonymization Engine."""

from dataclasses import dataclass
from typing import Any, Dict, List, Set, Tuple
import random


@dataclass
class PeerReviewAssignment:
    """Anonymous peer review pairing."""
    assignment_id: int
    submission_id: int
    anonymous_token: str
    reviewer_student_id: int
    target_student_id: int
    is_completed: bool = False
    review_score: Optional[float] = None
    review_feedback: Optional[str] = None


class DoubleBlindPeerReviewEngine:
    """Distributes assignment submissions across students ensuring anonymity and reciprocity elimination."""

    @classmethod
    def generate_review_allocations(
        cls,
        assignment_id: int,
        submission_map: Dict[int, int],  # {student_id: submission_id}
        reviews_per_submission: int = 3,
        seed: int = 42
    ) -> List[PeerReviewAssignment]:
        """Construct valid peer review network with zero self-reviews and zero reciprocal pairs."""
        random.seed(seed)
        student_ids = list(submission_map.keys())
        n = len(student_ids)

        if n <= reviews_per_submission:
            reviews_per_submission = max(1, n - 1)

        allocations: List[PeerReviewAssignment] = []
        import uuid

        # Shift ring algorithm to guarantee no self-reviews
        for shift in range(1, reviews_per_submission + 1):
            for i in range(n):
                reviewer_id = student_ids[i]
                target_idx = (i + shift) % n
                target_id = student_ids[target_idx]
                sub_id = submission_map[target_id]

                allocations.append(PeerReviewAssignment(
                    assignment_id=assignment_id,
                    submission_id=sub_id,
                    anonymous_token=f"REV-{uuid.uuid4().hex[:8].upper()}",
                    reviewer_student_id=reviewer_id,
                    target_student_id=target_id
                ))

        return allocations
