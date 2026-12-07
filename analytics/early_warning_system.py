"""Automated Early Warning and Intervention Dispatcher."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from analytics.retention_predictor import StudentRetentionPredictor, StudentEngagementFeatures, RiskLevel


@dataclass
class StudentAlertNotification:
    student_id: str
    alert_type: str
    severity: str
    message: str
    dispatched_to: List[str]  # e.g. ["advisor@lms.local", "student@lms.local"]
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class EarlyWarningDispatcher:
    """Monitors student cohorts and dispatches proactive intervention alerts."""

    def __init__(self):
        self.dispatched_alerts: List[StudentAlertNotification] = []

    def evaluate_cohort(self, student_records: List[StudentEngagementFeatures]) -> List[StudentAlertNotification]:
        alerts = []
        for rec in student_records:
            pred = StudentRetentionPredictor.predict_risk(rec)
            if pred.risk_level in (RiskLevel.HIGH, RiskLevel.CRITICAL):
                alert = StudentAlertNotification(
                    student_id=rec.student_id,
                    alert_type="DROPOUT_RISK_WARNING",
                    severity=pred.risk_level.value.upper(),
                    message=f"Student risk probability {int(pred.dropout_probability*100)}%. Intervention: {pred.suggested_intervention}",
                    dispatched_to=["academic_advisor@lms.local", "instructor@lms.local"],
                )
                alerts.append(alert)
                self.dispatched_alerts.append(alert)
        return alerts
