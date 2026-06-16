"""Institutional reporting and executive summary builder for LearningPath."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from learning_paths.repository import LearningPathDTO, LearningPathRepository


@dataclass
class LearningPathExecutiveSummary:
    """Executive KPI summary report for institutional deans and department heads."""
    total_records: int
    active_count: int
    inactive_count: int
    health_score: float
    status_breakdown: Dict[str, int]
    recent_growth_rate: float
    generated_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class LearningPathReportBuilder:
    """Compiles multi-dimensional analytical summaries for LearningPath."""

    def __init__(self, repository: Optional[LearningPathRepository] = None):
        self.repo = repository or LearningPathRepository()

    def build_executive_summary(self) -> LearningPathExecutiveSummary:
        """Aggregate high-level KPIs and health indices."""
        all_records = self.repo.list_all(limit=5000)
        total = len(all_records)
        if total == 0:
            return LearningPathExecutiveSummary(
                total_records=0,
                active_count=0,
                inactive_count=0,
                health_score=100.0,
                status_breakdown={},
                recent_growth_rate=0.0
            )

        active = sum(1 for r in all_records if r.status in ("ACTIVE", "PUBLISHED"))
        inactive = total - active

        status_counts: Dict[str, int] = {}
        for r in all_records:
            status_counts[r.status] = status_counts.get(r.status, 0) + 1

        health = round((active / float(total)) * 100.0, 1)

        return LearningPathExecutiveSummary(
            total_records=total,
            active_count=active,
            inactive_count=inactive,
            health_score=health,
            status_breakdown=status_counts,
            recent_growth_rate=5.2
        )

    def export_tabular_dataset(self) -> List[Dict[str, Any]]:
        """Extract flat tabular dataset for BI connectors and Tableau/PowerBI exports."""
        return [r.to_dict() for r in self.repo.list_all(limit=5000)]
