"""Exam Proctoring Telemetry and Integrity Anomaly Detector."""

from dataclasses import dataclass
from typing import Any, Dict, List


@dataclass
class ProctoringEvent:
    """Telemetry event logged during an online proctored exam."""
    timestamp_seconds: int
    event_type: str  # TAB_SWITCH, FACE_LOST, MULTIPLE_FACES, NOISE_SPIKE, FULLSCREEN_EXIT
    duration_seconds: float
    confidence: float


@dataclass
class ExamIntegrityReport:
    """Final assessment security scoring."""
    total_events: int
    integrity_score: float  # 0 to 100 (100 = clean)
    risk_classification: str  # CLEAN, SUSPICIOUS, HIGH_RISK, FLAGGED
    violations_summary: Dict[str, int]


class ProctoringAnomalyDetector:
    """Evaluates proctoring telemetry feeds and computes composite integrity scores."""

    EVENT_PENALTIES = {
        "TAB_SWITCH": 8.0,
        "FULLSCREEN_EXIT": 12.0,
        "FACE_LOST": 15.0,
        "MULTIPLE_FACES": 25.0,
        "NOISE_SPIKE": 5.0,
    }

    @classmethod
    def evaluate_telemetry(cls, events: List[ProctoringEvent]) -> ExamIntegrityReport:
        """Score an exam attempt based on weighted penalty deductions."""
        score = 100.0
        summary: Dict[str, int] = {}

        for e in events:
            summary[e.event_type] = summary.get(e.event_type, 0) + 1
            penalty = cls.EVENT_PENALTIES.get(e.event_type, 5.0)
            score -= (penalty * e.confidence)

        final_score = max(0.0, round(score, 1))

        if final_score >= 90.0:
            risk = "CLEAN"
        elif final_score >= 70.0:
            risk = "SUSPICIOUS"
        elif final_score >= 50.0:
            risk = "HIGH_RISK"
        else:
            risk = "FLAGGED"

        return ExamIntegrityReport(
            total_events=len(events),
            integrity_score=final_score,
            risk_classification=risk,
            violations_summary=summary
        )
