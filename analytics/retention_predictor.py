"""Predictive Student Dropout Risk Classifier & Early Warning System.

Uses multivariate behavioral telemetry (login cadence, assignment delays, quiz score trends,
video watch completion rates) with logistic regression and decision boundary classification.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple
import math


class RiskLevel(str, Enum):
    LOW = "low"
    MODERATE = "moderate"
    HIGH = "high"
    CRITICAL = "critical"


@dataclass
class StudentEngagementFeatures:
    """Normalized input vector for dropout probability estimation."""
    student_id: str
    days_since_last_login: int
    completed_modules_ratio: float      # [0.0, 1.0]
    average_quiz_score: float           # [0.0, 100.0]
    assignment_submission_latency_days: float # Negative = early, Positive = late
    discussion_forum_posts: int
    video_watch_ratio: float            # [0.0, 1.0]


@dataclass
class RiskPredictionResult:
    """Predicted risk classification and key driving factors."""
    student_id: str
    dropout_probability: float
    risk_level: RiskLevel
    primary_risk_factors: List[str]
    suggested_intervention: str


class StudentRetentionPredictor:
    """Multivariate Logistic Regression Student Retention Predictor."""

    # Empirically calibrated institutional weights
    W_INTERCEPT = 1.25
    W_DAYS_INACTIVE = 0.18
    W_MODULE_COMPLETION = -3.20
    W_AVG_QUIZ = -0.045
    W_LATENCY = 0.35
    W_FORUM_POSTS = -0.12
    W_VIDEO_RATIO = -1.80

    @classmethod
    def predict_risk(cls, features: StudentEngagementFeatures) -> RiskPredictionResult:
        """Calculate dropout probability: p = 1 / (1 + exp(-z))."""
        z = (
            cls.W_INTERCEPT +
            cls.W_DAYS_INACTIVE * features.days_since_last_login +
            cls.W_MODULE_COMPLETION * features.completed_modules_ratio +
            cls.W_AVG_QUIZ * features.average_quiz_score +
            cls.W_LATENCY * features.assignment_submission_latency_days +
            cls.W_FORUM_POSTS * min(10, features.discussion_forum_posts) +
            cls.W_VIDEO_RATIO * features.video_watch_ratio
        )

        prob = 1.0 / (1.0 + math.exp(-max(-20.0, min(20.0, z))))
        prob = round(prob, 4)

        factors = []
        if features.days_since_last_login >= 7:
            factors.append(f"Inactivity: {features.days_since_last_login} days without platform login.")
        if features.average_quiz_score < 60.0:
            factors.append(f"Academic Struggle: Average quiz score is {features.average_quiz_score}%.")
        if features.completed_modules_ratio < 0.40:
            factors.append(f"Curriculum Pacing: Module completion is at {int(features.completed_modules_ratio*100)}%.")
        if features.assignment_submission_latency_days > 2.0:
            factors.append("Chronic Assignment Delays.")

        if prob >= 0.75:
            level = RiskLevel.CRITICAL
            intervention = "Trigger immediate academic advisor meeting and automated outreach email."
        elif prob >= 0.50:
            level = RiskLevel.HIGH
            intervention = "Assign remedial practice exercises and alert course instructor."
        elif prob >= 0.25:
            level = RiskLevel.MODERATE
            intervention = "Send automated progress encouragement nudge."
        else:
            level = RiskLevel.LOW
            intervention = "Student on track. No intervention required."

        return RiskPredictionResult(
            student_id=features.student_id,
            dropout_probability=prob,
            risk_level=level,
            primary_risk_factors=factors,
            suggested_intervention=intervention,
        )
