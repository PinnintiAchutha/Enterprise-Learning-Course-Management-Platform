"""Automated Multi-Format Quiz Evaluation Engine."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class StudentAnswerSubmission:
    question_id: str
    question_type: str  # "mcq", "multi_select", "numeric", "short_answer"
    student_response: Any


@dataclass
class QuestionEvaluationResult:
    question_id: str
    is_correct: bool
    points_earned: float
    max_points: float
    feedback: str = ""


class QuizEvaluationEngine:
    """Evaluates student quiz submissions against answer keys with partial credit."""

    @classmethod
    def grade_submission(
        cls,
        submissions: List[StudentAnswerSubmission],
        answer_keys: Dict[str, Dict[str, Any]],
    ) -> Tuple[float, float, List[QuestionEvaluationResult]]:
        total_earned = 0.0
        total_max = 0.0
        results = []

        for sub in submissions:
            key_data = answer_keys.get(sub.question_id)
            if not key_data:
                continue

            max_pts = float(key_data.get("points", 1.0))
            total_max += max_pts
            correct_val = key_data.get("correct_answer")
            earned = 0.0
            is_corr = False

            qtype = sub.question_type.lower()
            if qtype == "mcq":
                if str(sub.student_response).strip() == str(correct_val).strip():
                    earned = max_pts
                    is_corr = True

            elif qtype == "multi_select":
                student_set = set(sub.student_response if isinstance(sub.student_response, list) else [])
                correct_set = set(correct_val if isinstance(correct_val, list) else [])
                if student_set == correct_set:
                    earned = max_pts
                    is_corr = True
                elif student_set.issubset(correct_set) and student_set:
                    earned = max_pts * (len(student_set) / len(correct_set))

            elif qtype == "numeric":
                try:
                    s_num = float(sub.student_response)
                    c_num = float(correct_val)
                    tol = float(key_data.get("tolerance", 0.01))
                    if abs(s_num - c_num) <= tol:
                        earned = max_pts
                        is_corr = True
                except (ValueError, TypeError):
                    pass

            total_earned += earned
            results.append(QuestionEvaluationResult(
                question_id=sub.question_id,
                is_correct=is_corr,
                points_earned=round(earned, 2),
                max_points=max_pts,
            ))

        return round(total_earned, 2), round(total_max, 2), results
