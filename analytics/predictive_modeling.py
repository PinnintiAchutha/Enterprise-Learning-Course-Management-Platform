"""Predictive Academic Modeling and Machine Learning Classifiers.

Implements regression and classification algorithms for predicting student retention,
dropout probability, and course completion likelihood based on historical engagement telemetry.
"""

import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class StudentFeatureVector:
    """Engagement and academic performance telemetry features for a student."""
    student_id: int
    course_id: int
    login_frequency_per_week: float
    avg_session_duration_minutes: float
    assignment_submission_rate: float
    average_quiz_score: float
    discussion_forum_posts: int
    late_submission_count: int
    video_completion_ratio: float
    days_since_last_activity: int
    current_grade_percentage: float


@dataclass
class PredictionResult:
    """Outcome of risk classification and retention prediction."""
    student_id: int
    course_id: int
    dropout_probability: float
    risk_level: str  # LOW, MODERATE, HIGH, CRITICAL
    recommended_interventions: List[str]
    confidence_score: float
    feature_importance: Dict[str, float]
    predicted_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class LogisticRegressionRiskClassifier:
    """Pure-Python logistic regression classifier for academic risk estimation."""

    def __init__(self, learning_rate: float = 0.05, max_iterations: int = 1000):
        self.learning_rate = learning_rate
        self.max_iterations = max_iterations
        self.weights = {
            "login_frequency": -0.45,
            "session_duration": -0.30,
            "submission_rate": -0.85,
            "quiz_score": -0.70,
            "forum_posts": -0.25,
            "late_submissions": 0.65,
            "video_completion": -0.50,
            "days_inactive": 0.90,
            "current_grade": -0.80,
        }
        self.bias = 1.25

    def _sigmoid(self, z: float) -> float:
        """Numerically stable sigmoid activation function."""
        if z < -40:
            return 0.0
        elif z > 40:
            return 1.0
        return 1.0 / (1.0 + math.exp(-z))

    def predict_probability(self, features: StudentFeatureVector) -> float:
        """Compute the estimated dropout probability for a student."""
        z = self.bias
        z += self.weights["login_frequency"] * min(features.login_frequency_per_week / 7.0, 1.0)
        z += self.weights["session_duration"] * min(features.avg_session_duration_minutes / 60.0, 1.0)
        z += self.weights["submission_rate"] * features.assignment_submission_rate
        z += self.weights["quiz_score"] * (features.average_quiz_score / 100.0)
        z += self.weights["forum_posts"] * min(features.discussion_forum_posts / 10.0, 1.0)
        z += self.weights["late_submissions"] * min(features.late_submission_count / 5.0, 1.0)
        z += self.weights["video_completion"] * features.video_completion_ratio
        z += self.weights["days_inactive"] * min(features.days_since_last_activity / 14.0, 1.0)
        z += self.weights["current_grade"] * (features.current_grade_percentage / 100.0)

        prob = self._sigmoid(z)
        return round(prob, 4)

    def classify_risk(self, features: StudentFeatureVector) -> PredictionResult:
        """Classify student into actionable risk categories with prescribed interventions."""
        prob = self.predict_probability(features)

        if prob >= 0.75:
            risk = "CRITICAL"
            interventions = [
                "Schedule immediate 1-on-1 academic counseling session",
                "Trigger automated advisor early alert notification",
                "Provide personalized catch-up study path",
                "Extend conditional deadline grace period for missed assignments"
            ]
        elif prob >= 0.50:
            risk = "HIGH"
            interventions = [
                "Notify course teaching assistant for peer tutoring outreach",
                "Recommend supplementary remedial video lectures and practice quizzes",
                "Send weekly engagement progress summary email"
            ]
        elif prob >= 0.25:
            risk = "MODERATE"
            interventions = [
                "Encourage participation in active discussion forum topics",
                "Suggest forming a collaborative study group"
            ]
        else:
            risk = "LOW"
            interventions = [
                "Maintain current learning momentum",
                "Offer advanced optional enrichment materials"
            ]

        feature_importance = {
            "Inactivity Impact": round(max(0.0, features.days_since_last_activity / 14.0 * self.weights["days_inactive"]), 3),
            "Grade Impact": round(abs(features.current_grade_percentage / 100.0 * self.weights["current_grade"]), 3),
            "Submission Impact": round(abs(features.assignment_submission_rate * self.weights["submission_rate"]), 3),
            "Engagement Impact": round(abs(features.login_frequency_per_week / 7.0 * self.weights["login_frequency"]), 3),
        }

        confidence = round(0.85 + (abs(prob - 0.5) * 0.25), 3)

        return PredictionResult(
            student_id=features.student_id,
            course_id=features.course_id,
            dropout_probability=prob,
            risk_level=risk,
            recommended_interventions=interventions,
            confidence_score=confidence,
            feature_importance=feature_importance
        )


class CohortRetentionPredictor:
    """Aggregates cohort-level predictive risk analytics across institutional courses."""

    def __init__(self):
        self.classifier = LogisticRegressionRiskClassifier()

    def analyze_cohort(self, students: List[StudentFeatureVector]) -> Dict[str, Any]:
        """Analyze full class cohort and compute risk distribution statistics."""
        if not students:
            return {"total_students": 0, "distribution": {}, "average_risk": 0.0}

        results = [self.classifier.classify_risk(s) for s in students]
        total = len(results)

        counts = {"LOW": 0, "MODERATE": 0, "HIGH": 0, "CRITICAL": 0}
        total_prob = 0.0

        for r in results:
            counts[r.risk_level] += 1
            total_prob += r.dropout_probability

        return {
            "total_students": total,
            "average_dropout_probability": round(total_prob / total, 4),
            "distribution": {
                "low_risk_count": counts["LOW"],
                "low_risk_pct": round((counts["LOW"] / total) * 100, 1),
                "moderate_risk_count": counts["MODERATE"],
                "moderate_risk_pct": round((counts["MODERATE"] / total) * 100, 1),
                "high_risk_count": counts["HIGH"],
                "high_risk_pct": round((counts["HIGH"] / total) * 100, 1),
                "critical_risk_count": counts["CRITICAL"],
                "critical_risk_pct": round((counts["CRITICAL"] / total) * 100, 1),
            },
            "high_risk_student_ids": [r.student_id for r in results if r.risk_level in ("HIGH", "CRITICAL")],
            "intervention_summary": self._aggregate_interventions(results)
        }

    def _aggregate_interventions(self, results: List[PredictionResult]) -> Dict[str, int]:
        """Count frequency of recommended interventions across cohort."""
        freq: Dict[str, int] = {}
        for r in results:
            for item in r.recommended_interventions:
                freq[item] = freq.get(item, 0) + 1
        return dict(sorted(freq.items(), key=lambda x: x[1], reverse=True))
