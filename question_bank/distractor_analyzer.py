"""Distractor Efficiency and Misconception Categorization Engine."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class DistractorOptionAnalysis:
    option_id: str
    option_text: str
    is_correct: bool
    selection_count: int
    selection_percentage: float
    is_functioning_distractor: bool
    identified_misconception: Optional[str] = None


class DistractorEfficiencyAnalyzer:
    """Analyzes option effectiveness (distractors chosen by at least 5% of students)."""

    @classmethod
    def analyze_distractors(
        cls,
        total_students: int,
        option_counts: Dict[str, int], # option_id -> count
        option_texts: Dict[str, str],
        correct_option_id: str,
        misconception_map: Optional[Dict[str, str]] = None,
    ) -> List[DistractorOptionAnalysis]:
        if total_students <= 0:
            return []

        results = []
        misconceptions = misconception_map or {}

        for opt_id, count in option_counts.items():
            pct = round((count / total_students) * 100.0, 2)
            is_corr = (opt_id == correct_option_id)
            is_func = (not is_corr) and (pct >= 5.0)

            results.append(DistractorOptionAnalysis(
                option_id=opt_id,
                option_text=option_texts.get(opt_id, opt_id),
                is_correct=is_corr,
                selection_count=count,
                selection_percentage=pct,
                is_functioning_distractor=is_func,
                identified_misconception=misconceptions.get(opt_id),
            ))

        return results
