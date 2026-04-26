"""Cross-Cohort Performance Analysis and One-Way ANOVA Variance Decomposition."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple
import math


@dataclass
class CohortStatisticalSummary:
    cohort_name: str
    sample_size: int
    mean_score: float
    variance: float
    std_deviation: float
    min_score: float
    max_score: float


@dataclass
class ANOVAResult:
    f_statistic: float
    df_between: int
    df_within: int
    mean_square_between: float
    mean_square_within: float
    is_statistically_significant_05: bool


class CrossCohortAnalyticsService:
    """Performs statistical comparisons between course cohorts."""

    @classmethod
    def compute_cohort_summary(cls, cohort_name: str, scores: List[float]) -> CohortStatisticalSummary:
        n = len(scores)
        if n == 0:
            return CohortStatisticalSummary(cohort_name, 0, 0.0, 0.0, 0.0, 0.0, 0.0)

        mean_v = sum(scores) / n
        var_v = (sum((s - mean_v) ** 2 for s in scores) / (n - 1)) if n > 1 else 0.0
        sd_v = math.sqrt(var_v)

        return CohortStatisticalSummary(
            cohort_name=cohort_name,
            sample_size=n,
            mean_score=round(mean_v, 2),
            variance=round(var_v, 2),
            std_deviation=round(sd_v, 2),
            min_score=min(scores),
            max_score=max(scores),
        )

    @classmethod
    def compute_one_way_anova(cls, cohort_scores: Dict[str, List[float]]) -> ANOVAResult:
        k = len(cohort_scores)
        all_scores = [s for sc_list in cohort_scores.values() for s in sc_list]
        n_total = len(all_scores)

        if k < 2 or n_total <= k:
            return ANOVAResult(0.0, 0, 0, 0.0, 0.0, False)

        grand_mean = sum(all_scores) / n_total

        # Sum of Squares Between (SSB)
        ssb = sum(len(sc_list) * ((sum(sc_list) / len(sc_list) - grand_mean) ** 2) for sc_list in cohort_scores.values() if sc_list)
        df_between = k - 1
        msb = ssb / df_between if df_between > 0 else 0.0

        # Sum of Squares Within (SSW)
        ssw = sum(sum((s - (sum(sc_list) / len(sc_list))) ** 2 for s in sc_list) for sc_list in cohort_scores.values() if sc_list)
        df_within = n_total - k
        msw = ssw / df_within if df_within > 0 else 0.0

        f_stat = (msb / msw) if msw > 0 else 0.0

        # Critical F approx threshold for alpha=0.05
        is_sig = f_stat > 3.00

        return ANOVAResult(
            f_statistic=round(f_stat, 4),
            df_between=df_between,
            df_within=df_within,
            mean_square_between=round(msb, 4),
            mean_square_within=round(msw, 4),
            is_statistically_significant_05=is_sig,
        )
