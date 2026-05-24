"""Course Analytics, Enrollment Velocity, and Topic Heatmap Engine."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class LessonEngagementHeatmap:
    lesson_id: str
    lesson_title: str
    total_views: int
    average_watch_duration_seconds: float
    completion_rate_percent: float
    dropoff_point_percent: float


@dataclass
class CourseAnalyticsDashboardData:
    course_id: str
    course_title: str
    active_students_count: int
    completion_rate_percent: float
    average_quiz_score_percent: float
    average_assignment_score_percent: float
    lesson_heatmaps: List[LessonEngagementHeatmap] = field(default_factory=list)


class CourseAnalyticsService:
    """Aggregates student interactions into instructor course dashboards."""

    @classmethod
    def compile_course_dashboard(
        cls,
        course_id: str,
        title: str,
        enrollment_count: int,
        completions_count: int,
        quiz_scores: List[float],
        assignment_scores: List[float],
        heatmaps: List[LessonEngagementHeatmap],
    ) -> CourseAnalyticsDashboardData:
        comp_pct = (completions_count / enrollment_count * 100.0) if enrollment_count > 0 else 0.0
        avg_q = (sum(quiz_scores) / len(quiz_scores)) if quiz_scores else 0.0
        avg_a = (sum(assignment_scores) / len(assignment_scores)) if assignment_scores else 0.0

        return CourseAnalyticsDashboardData(
            course_id=course_id,
            course_title=title,
            active_students_count=enrollment_count,
            completion_rate_percent=round(comp_pct, 2),
            average_quiz_score_percent=round(avg_q, 2),
            average_assignment_score_percent=round(avg_a, 2),
            lesson_heatmaps=heatmaps,
        )
