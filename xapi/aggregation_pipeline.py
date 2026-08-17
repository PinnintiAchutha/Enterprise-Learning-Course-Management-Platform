"""xAPI Learning Analytics Aggregation and Pipeline Processor.

Aggregates xAPI statements into high-level student mastery profiles, time-on-task distributions,
and learning pathway progression trajectories.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple
from xapi.statement_builder import XAPIStatement, StandardVerbs


@dataclass
class ActivityEngagementMetric:
    activity_id: str
    launch_count: int = 0
    completion_count: int = 0
    pass_count: int = 0
    fail_count: int = 0
    total_time_seconds: float = 0.0
    average_score: float = 0.0
    _scores: List[float] = field(default_factory=list)

    def record_attempt(self, verb_id: str, score: Optional[float] = None, duration_seconds: float = 0.0) -> None:
        self.total_time_seconds += duration_seconds
        if verb_id == StandardVerbs.LAUNCHED.value:
            self.launch_count += 1
        elif verb_id == StandardVerbs.COMPLETED.value:
            self.completion_count += 1
        elif verb_id == StandardVerbs.PASSED.value:
            self.pass_count += 1
        elif verb_id == StandardVerbs.FAILED.value:
            self.fail_count += 1
        if score is not None:
            self._scores.append(score)
            self.average_score = sum(self._scores) / len(self._scores)


class XAPIAggregationPipeline:
    """Processes stream of xAPI statements into aggregated student profiles."""

    def __init__(self):
        self._user_activity_metrics: Dict[str, Dict[str, ActivityEngagementMetric]] = {}
        self._verb_distribution: Dict[str, int] = {}

    def process_statement(self, statement: XAPIStatement) -> None:
        """Ingest individual statement into analytical indexes."""
        user_key = statement.actor.mbox or statement.actor.name
        verb_id = statement.verb.id
        self._verb_distribution[verb_id] = self._verb_distribution.get(verb_id, 0) + 1

        activity_id = statement.target_object.id if hasattr(statement.target_object, "id") else "unknown"
        if user_key not in self._user_activity_metrics:
            self._user_activity_metrics[user_key] = {}

        if activity_id not in self._user_activity_metrics[user_key]:
            self._user_activity_metrics[user_key][activity_id] = ActivityEngagementMetric(activity_id=activity_id)

        metric = self._user_activity_metrics[user_key][activity_id]
        score_val = statement.result.score_raw if statement.result and statement.result.score_raw is not None else None
        metric.record_attempt(verb_id, score=score_val)

    def process_batch(self, statements: List[XAPIStatement]) -> None:
        """Batch ingest statements."""
        for s in statements:
            self.process_statement(s)

    def get_user_summary(self, user_key: str) -> Dict[str, Any]:
        """Compile summary report for an individual learner."""
        activities = self._user_activity_metrics.get(user_key, {})
        total_time = sum(m.total_time_seconds for m in activities.values())
        completed_activities = sum(1 for m in activities.values() if m.completion_count > 0 or m.pass_count > 0)
        
        return {
            "user_key": user_key,
            "total_activities_interacted": len(activities),
            "completed_activities": completed_activities,
            "total_time_seconds": total_time,
            "activities": {aid: {
                "launches": m.launch_count,
                "completions": m.completion_count,
                "passed": m.pass_count,
                "avg_score": round(m.average_score, 2),
            } for aid, m in activities.items()},
        }

    def get_overall_verb_distribution(self) -> Dict[str, int]:
        """Return counts of each verb type across all users."""
        return dict(self._verb_distribution)
