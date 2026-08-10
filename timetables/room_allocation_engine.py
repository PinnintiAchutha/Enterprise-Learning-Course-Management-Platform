"""Classroom Allocation Optimization and Equipment Matching Engine."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple


@dataclass
class ClassroomSpecification:
    room_id: str
    capacity: int
    features: Set[str]  # e.g. {"projector", "smartboard", "microphones", "wheelchair_accessible"}


@dataclass
class EventRequirement:
    event_id: str
    enrolled_students_count: int
    required_features: Set[str]


class ClassroomAllocationEngine:
    """Matches events to smallest sufficient venue containing required equipment."""

    @classmethod
    def find_optimal_room(
        cls,
        rooms: List[ClassroomSpecification],
        event: EventRequirement,
    ) -> Optional[ClassroomSpecification]:
        eligible = [
            r for r in rooms
            if r.capacity >= event.enrolled_students_count
            and event.required_features.issubset(r.features)
        ]
        if not eligible:
            return None
        # Return room with smallest excess capacity (highest utilization)
        return min(eligible, key=lambda r: r.capacity)
