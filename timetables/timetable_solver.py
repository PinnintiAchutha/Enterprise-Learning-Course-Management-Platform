"""Genetic Algorithm & Constraint University Classroom Timetable Solver."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple
import random


@dataclass
class CourseClassEvent:
    event_id: str
    course_code: str
    instructor_id: str
    enrolled_count: int
    duration_slots: int = 1


@dataclass
class TimetableVenue:
    venue_id: str
    capacity: int


@dataclass
class ClassScheduleSlot:
    event_id: str
    day_of_week: int  # 0=Monday .. 4=Friday
    time_period: int  # 0=9AM .. 7=5PM
    venue_id: str


class GeneticTimetableOptimizer:
    """Genetic algorithm optimizing classroom assignments without double-booking."""

    def __init__(
        self,
        events: List[CourseClassEvent],
        venues: List[TimetableVenue],
        days: int = 5,
        periods_per_day: int = 8,
    ):
        self.events = events
        self.venues = venues
        self.days = days
        self.periods = periods_per_day

    def generate_random_chromosome(self) -> List[ClassScheduleSlot]:
        chromosome = []
        for ev in self.events:
            d = random.randint(0, self.days - 1)
            p = random.randint(0, self.periods - 1)
            v = random.choice(self.venues).venue_id
            chromosome.append(ClassScheduleSlot(ev.event_id, d, p, v))
        return chromosome

    def compute_fitness(self, chromosome: List[ClassScheduleSlot]) -> float:
        """Fitness = 1.0 / (1 + total_conflicts). Maximum fitness is 1.0 (0 conflicts)."""
        conflicts = 0
        venue_slots = set()
        instructor_slots = set()

        ev_map = {e.event_id: e for e in self.events}

        for slot in chromosome:
            ev = ev_map.get(slot.event_id)
            if not ev:
                continue

            # Venue collision
            v_key = (slot.day_of_week, slot.time_period, slot.venue_id)
            if v_key in venue_slots:
                conflicts += 1
            else:
                venue_slots.add(v_key)

            # Instructor collision
            i_key = (slot.day_of_week, slot.time_period, ev.instructor_id)
            if i_key in instructor_slots:
                conflicts += 1
            else:
                instructor_slots.add(i_key)

        return 1.0 / (1.0 + conflicts)
