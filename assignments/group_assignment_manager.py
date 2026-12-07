"""Group Formation, Milestone Collaboration, and Intra-Team Weighting Engine."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple
import random


@dataclass
class StudentGroup:
    group_id: str
    assignment_id: str
    group_name: str
    member_student_ids: List[str]
    leader_student_id: str
    submission_id: Optional[str] = None


class GroupAssignmentManager:
    """Manages student team formation, peer reviews, and contribution weighting."""

    def __init__(self):
        self.groups: Dict[str, StudentGroup] = {}

    def auto_form_groups(
        self,
        assignment_id: str,
        student_ids: List[str],
        group_size: int = 4,
    ) -> List[StudentGroup]:
        """Evenly divide students into balanced teams."""
        candidates = list(student_ids)
        random.shuffle(candidates)

        created_groups = []
        for idx in range(0, len(candidates), group_size):
            chunk = candidates[idx:idx + group_size]
            g_id = f"grp_{assignment_id}_{len(created_groups) + 1}"
            group = StudentGroup(
                group_id=g_id,
                assignment_id=assignment_id,
                group_name=f"Team {len(created_groups) + 1}",
                member_student_ids=chunk,
                leader_student_id=chunk[0],
            )
            self.groups[g_id] = group
            created_groups.append(group)

        return created_groups
