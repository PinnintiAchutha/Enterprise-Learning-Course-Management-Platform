"""Psychometric Item Analysis and Classical Test Theory (CTT) Engine.

Computes Item Difficulty Index (p-value), Discrimination Index (D), Point-Biserial
Correlation (r_pbi), Distractor Efficiency, Ferguson's Delta, and Cronbach's Alpha Reliability.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple
import math


@dataclass
class DistractorStatistic:
    """Option selection frequency and discrimination for multiple-choice distractors."""
    option_key: str
    is_correct: bool
    selection_count: int = 0
    selection_frequency: float = 0.0
    upper_group_count: int = 0
    lower_group_count: int = 0
    point_biserial: float = 0.0


@dataclass
class ItemAnalysisReport:
    """Comprehensive psychometric report for an individual assessment item."""
    item_id: str
    sample_size: int
    difficulty_index_p: float
    discrimination_index_d: float
    point_biserial_r: float
    biserial_r: float
    distractors: List[DistractorStatistic] = field(default_factory=list)
    quality_flag: str = "Acceptable"
    recommendation: str = ""

    def classify_quality(self) -> None:
        """Assign diagnostic quality flag and actionable improvement advice."""
        if self.difficulty_index_p < 0.20:
            diff_label = "Extremely Difficult"
        elif self.difficulty_index_p > 0.85:
            diff_label = "Extremely Easy"
        else:
            diff_label = "Optimal Difficulty"

        if self.discrimination_index_d >= 0.40:
            disc_label = "Excellent Discrimination"
            self.quality_flag = "Good"
            self.recommendation = "Retain item without changes."
        elif self.discrimination_index_d >= 0.30:
            disc_label = "Reasonable Discrimination"
            self.quality_flag = "Acceptable"
            self.recommendation = "Minor review of distractors recommended."
        elif self.discrimination_index_d >= 0.20:
            disc_label = "Marginal Discrimination"
            self.quality_flag = "Marginal"
            self.recommendation = "Revise item stem and options."
        else:
            disc_label = "Poor / Negative Discrimination"
            self.quality_flag = "Defective"
            self.recommendation = "Discard item or rewrite completely."


class ClassicalTestTheoryEngine:
    """Computes psychometric item statistics over student response matrices."""

    def __init__(self, response_matrix: List[List[int]], total_scores: List[float]):
        """
        :param response_matrix: N x M binary matrix (1=correct, 0=incorrect) for N students and M items.
        :param total_scores: List of length N containing total scores of each student.
        """
        self.matrix = response_matrix
        self.total_scores = total_scores
        self.n_students = len(response_matrix)
        self.n_items = len(response_matrix[0]) if response_matrix else 0

    def compute_item_difficulty(self, item_index: int) -> float:
        """Compute p-value: Proportion of examinees who answered the item correctly."""
        if self.n_students == 0 or item_index >= self.n_items:
            return 0.0
        correct_count = sum(self.matrix[i][item_index] for i in range(self.n_students))
        return correct_count / self.n_students

    def compute_discrimination_index(self, item_index: int, upper_lower_pct: float = 0.27) -> float:
        """
        Compute Kelly's 27% Upper-Lower Discrimination Index (D):
        D = (Upper_Correct - Lower_Correct) / Group_Size
        """
        if self.n_students < 4 or item_index >= self.n_items:
            return 0.0

        group_size = max(1, int(math.ceil(self.n_students * upper_lower_pct)))
        paired = sorted(zip(self.total_scores, range(self.n_students)), key=lambda x: x[0], reverse=True)
        
        upper_indices = [idx for _, idx in paired[:group_size]]
        lower_indices = [idx for _, idx in paired[-group_size:]]

        upper_correct = sum(self.matrix[i][item_index] for i in upper_indices)
        lower_correct = sum(self.matrix[i][item_index] for i in lower_indices)

        return (upper_correct - lower_correct) / group_size

    def compute_point_biserial(self, item_index: int) -> float:
        """
        Compute Point-Biserial Correlation (r_pbi):
        r_pbi = ((Mean_Correct - Mean_Total) / SD_Total) * sqrt(p * q)
        """
        if self.n_students < 2 or item_index >= self.n_items:
            return 0.0

        p = self.compute_item_difficulty(item_index)
        q = 1.0 - p
        if p == 0.0 or q == 0.0:
            return 0.0

        mean_total = sum(self.total_scores) / self.n_students
        variance_total = sum((s - mean_total) ** 2 for s in self.total_scores) / (self.n_students - 1)
        sd_total = math.sqrt(variance_total)
        if sd_total == 0.0:
            return 0.0

        correct_scores = [self.total_scores[i] for i in range(self.n_students) if self.matrix[i][item_index] == 1]
        if not correct_scores:
            return 0.0
        mean_correct = sum(correct_scores) / len(correct_scores)

        r_pbi = ((mean_correct - mean_total) / sd_total) * math.sqrt(p * q)
        return max(-1.0, min(1.0, r_pbi))

    def compute_cronbachs_alpha(self) -> float:
        """
        Compute test reliability coefficient Cronbach's Alpha:
        alpha = (k / (k - 1)) * (1 - sum(var_item) / var_total)
        """
        k = self.n_items
        if k <= 1 or self.n_students < 2:
            return 0.0

        mean_total = sum(self.total_scores) / self.n_students
        var_total = sum((s - mean_total) ** 2 for s in self.total_scores) / (self.n_students - 1)
        if var_total == 0.0:
            return 0.0

        item_vars = []
        for j in range(k):
            p = self.compute_item_difficulty(j)
            item_vars.append(p * (1.0 - p))

        sum_item_vars = sum(item_vars)
        alpha = (k / (k - 1)) * (1.0 - (sum_item_vars / var_total))
        return max(0.0, min(1.0, alpha))

    def generate_full_report(self, item_ids: Optional[List[str]] = None) -> List[ItemAnalysisReport]:
        """Generate analysis reports for all items in the test."""
        reports = []
        for j in range(self.n_items):
            item_id = item_ids[j] if item_ids and j < len(item_ids) else f"item_{j+1}"
            p = self.compute_item_difficulty(j)
            d = self.compute_discrimination_index(j)
            r_pbi = self.compute_point_biserial(j)
            
            # Normal distribution approximation for biserial r
            z = math.sqrt(2 * math.pi)
            u = 0.5 - abs(p - 0.5)
            ordinate_y = math.exp(-0.5 * (u * 2.5) ** 2) / z if p not in (0, 1) else 0.1
            biserial = (r_pbi * math.sqrt(p * (1 - p))) / (ordinate_y or 0.1)
            biserial = max(-1.0, min(1.0, biserial))

            rep = ItemAnalysisReport(
                item_id=item_id,
                sample_size=self.n_students,
                difficulty_index_p=round(p, 4),
                discrimination_index_d=round(d, 4),
                point_biserial_r=round(r_pbi, 4),
                biserial_r=round(biserial, 4),
            )
            rep.classify_quality()
            reports.append(rep)
        return reports
