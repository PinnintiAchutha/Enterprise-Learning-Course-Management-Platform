"""Statistical Grade Curving and Bell Curve Transformation Engine."""

from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple
import math


class CurveMethod(str, Enum):
    LINEAR_OFFSET = "linear_offset"
    SQUARE_ROOT = "square_root"
    STANDARD_NORMAL_BELL = "standard_normal_bell"
    TARGET_MEAN_SCALING = "target_mean_scaling"


class GradeCurveAdjuster:
    """Adjusts raw cohort scores using standard statistical curving methods."""

    @classmethod
    def apply_square_root_curve(cls, raw_scores: List[float]) -> List[float]:
        """Square root curve: curved = 10 * sqrt(raw). Boosts lower scores proportionally."""
        return [round(min(100.0, 10.0 * math.sqrt(max(0.0, s))), 2) for s in raw_scores]

    @classmethod
    def apply_linear_offset_curve(cls, raw_scores: List[float], max_possible: float = 100.0) -> List[float]:
        """Linear curve: Adds difference between top score and max possible."""
        if not raw_scores:
            return []
        top_score = max(raw_scores)
        offset = max(0.0, max_possible - top_score)
        return [round(min(100.0, s + offset), 2) for s in raw_scores]

    @classmethod
    def apply_bell_curve(cls, raw_scores: List[float], target_mean: float = 75.0, target_sd: float = 12.0) -> List[float]:
        """Standardizes scores to a target Gaussian mean and standard deviation."""
        n = len(raw_scores)
        if n < 2:
            return raw_scores

        mean_raw = sum(raw_scores) / n
        var_raw = sum((s - mean_raw) ** 2 for s in raw_scores) / (n - 1)
        sd_raw = math.sqrt(var_raw)
        if sd_raw == 0.0:
            return raw_scores

        curved = []
        for s in raw_scores:
            z = (s - mean_raw) / sd_raw
            scaled = target_mean + z * target_sd
            curved.append(round(max(0.0, min(100.0, scaled)), 2))
        return curved
