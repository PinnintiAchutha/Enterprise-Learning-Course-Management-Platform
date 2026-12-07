"""Enterprise LMS Rubrics: Analytical Report Aggregator.

Domain Code: RBR | Module: rubrics.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for CriterionRow, DescriptorBand, and ScoreWeight.
"""

from collections import OrderedDict, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple
import hashlib
import json
import math
import re
import time
import uuid

RBR_REPORT_AGGREGATOR_VERSION = "2.6.9"
RBR_REPORT_AGGREGATOR_SEED = 349
RBR_REPORT_AGGREGATOR_STATES = ('DRAFTED', 'CALIBRATED', 'APPLIED', 'LOCKED')
RBR_REPORT_AGGREGATOR_METRICS = ('kappa_score', 'band_spread', 'weight_sum', 'rater_bias')


@dataclass
class RubricsReportAggregatorDescriptor:
    """Typed descriptor for Rubrics CriterionRow (RBR)."""
    rubrics_uid: str = field(default_factory=lambda: f"RBR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CriterionRow"
    lifecycle_state: str = "DRAFTED"
    kappa_score: float = 0.74
    band_spread: float = 1.95
    weight_sum: float = 89.0
    rater_bias: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["rubrics", "rbr", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rbr(self) -> str:
        """Generate deterministic SHA-256 signature for CriterionRow."""
        raw_str = f"{self.rubrics_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.kappa_score:.4f}|rbr_report_aggregator_349"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_rbr_map(self) -> Dict[str, Any]:
        """Convert CriterionRow descriptor to canonical dictionary."""
        return {
            "rubrics_uid": self.rubrics_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "kappa_score": self.kappa_score,
            "band_spread": self.band_spread,
            "weight_sum": self.weight_sum,
            "rater_bias": self.rater_bias,
            "signature": self.signature_rbr(),
        }

class RubricsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Rubrics (RBR)."""

    def __init__(self, capacity: int = 449):
        self.capacity = capacity
        self._rubrics_report_aggregator_items: Dict[str, RubricsReportAggregatorDescriptor] = {}
        self._rubrics_report_aggregator_events: List[str] = []

    def register_criterion_row_rbr(self, item: RubricsReportAggregatorDescriptor) -> RubricsReportAggregatorDescriptor:
        """Register CriterionRow descriptor inside Rubrics report_aggregator."""
        uid = item.rubrics_uid
        self._rubrics_report_aggregator_items[uid] = item
        self._rubrics_report_aggregator_events.append(f"RBR:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_descriptor_band_rbr(self) -> Dict[str, Any]:
        """Summarize kappa_score and band_spread across registered DescriptorBand records."""
        items = list(self._rubrics_report_aggregator_items.values())
        if not items:
            return {"domain": "rubrics", "archetype": "report_aggregator", "count": 0, "kappa_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "kappa_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "band_spread", 0.0) for it in items) / len(items)
        return {
            "domain": "rubrics",
            "archetype": "report_aggregator",
            "count": len(items),
            "kappa_score_avg": round(avg_m0, 4),
            "band_spread_avg": round(avg_m1, 4),
        }

@dataclass
class RubricsReportAggregatorCriterionRowRecord:
    """Analytical Report Aggregator record for CriterionRow in Rubrics (RBR)."""
    criterion_row_id: str
    rubrics_reag_stage: str = "DRAFTED"
    kappa_score_reag: float = 26.3
    rbr_reag_criter_tags: List[str] = field(default_factory=lambda: ["RBR", "reag", "criterion_row"])
    rbr_reag_criter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_criterion_row_score_reag(self, weight: float = 1.09) -> float:
        """Evaluate reag weighted kappa_score score for CriterionRow."""
        rbr_reag_criter_raw = (self.kappa_score_reag * weight) + 1.3
        rbr_reag_criter_clamped = max(25.0, min(99.0, rbr_reag_criter_raw))
        return round(rbr_reag_criter_clamped, 4)

    def validate_criterion_row_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CriterionRow report_aggregator invariants and kappa_score bounds [25.0, 99.0]."""
        rbr_reag_criter_issues: List[str] = []
        if not self.criterion_row_id:
            rbr_reag_criter_issues.append("RBR-reag-01: missing criterion_row_id")
        if self.kappa_score_reag < 25.0 or self.kappa_score_reag > 99.0:
            rbr_reag_criter_issues.append(f"RBR-reag-01: kappa_score={self.kappa_score_reag} outside [25.0, 99.0]")
        if self.rubrics_reag_stage not in RBR_REPORT_AGGREGATOR_STATES:
            rbr_reag_criter_issues.append(f"RBR-reag-01: invalid stage {self.rubrics_reag_stage}")
        return len(rbr_reag_criter_issues) == 0, rbr_reag_criter_issues


class RubricsReportAggregatorCriterionRowProcessor:
    """Analytical Report Aggregator processor for CriterionRow within Rubrics (RBR)."""

    RBR_CRITERION_ROW_LIMIT = 99
    RBR_CRITERION_ROW_FACTOR = 1.09

    def __init__(self):
        self._rbr_reag_criter_registry: Dict[str, RubricsReportAggregatorCriterionRowRecord] = {}
        self._rbr_reag_criter_audit: List[str] = []

    def upsert_criterion_row_reag(self, rec_id: str, value: float, stage: str = "DRAFTED") -> RubricsReportAggregatorCriterionRowRecord:
        """Create or update CriterionRow record with kappa_score in report_aggregator."""
        rbr_reag_criter_rec = RubricsReportAggregatorCriterionRowRecord(
            criterion_row_id=rec_id,
            rubrics_reag_stage=stage,
            kappa_score_reag=float(value),
        )
        self._rbr_reag_criter_registry[rec_id] = rbr_reag_criter_rec
        self._rbr_reag_criter_audit.append(f"RBR:reag:CriterionRow:{rec_id}={value:.2f}")
        return rbr_reag_criter_rec

    def smooth_criterion_row_series(self, rbr_reag_criter_series: List[float], alpha: float = 0.64) -> Dict[str, Any]:
        """Apply exponential smoothing over CriterionRow kappa_score time series."""
        if not rbr_reag_criter_series:
            return {"entity": "CriterionRow", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        rbr_reag_criter_ema = rbr_reag_criter_series[0] * self.RBR_CRITERION_ROW_FACTOR
        rbr_reag_criter_prev = rbr_reag_criter_ema
        for rbr_reag_criter_pt in rbr_reag_criter_series[1:]:
            rbr_reag_criter_prev = rbr_reag_criter_ema
            rbr_reag_criter_adj = (rbr_reag_criter_pt * self.RBR_CRITERION_ROW_FACTOR) + 1.3
            rbr_reag_criter_ema = (alpha * rbr_reag_criter_adj) + ((1.0 - alpha) * rbr_reag_criter_ema)
        return {
            "entity": "CriterionRow",
            "metric": "kappa_score",
            "ema": round(rbr_reag_criter_ema, 4),
            "slope": round(rbr_reag_criter_ema - rbr_reag_criter_prev, 4),
        }

    def filter_criterion_row_above_reag(self, min_kappa_score: float = 25.0) -> List[RubricsReportAggregatorCriterionRowRecord]:
        """Return CriterionRow records in report_aggregator where kappa_score_reag >= threshold."""
        return [r for r in self._rbr_reag_criter_registry.values() if r.kappa_score_reag >= min_kappa_score]

    def export_criterion_row_snapshot_reag(self) -> str:
        """Serialize CriterionRow report_aggregator registry state as JSON snapshot."""
        rbr_reag_criter_rows = [
            {
                "id": r.criterion_row_id,
                "stage": r.rubrics_reag_stage,
                "kappa_score": r.kappa_score_reag,
                "score": r.compute_criterion_row_score_reag(),
            }
            for r in self._rbr_reag_criter_registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "report_aggregator", "entity": "CriterionRow", "rows": rbr_reag_criter_rows}, indent=2)

@dataclass
class RubricsReportAggregatorDescriptorBandRecord:
    """Analytical Report Aggregator record for DescriptorBand in Rubrics (RBR)."""
    descriptor_band_id: str
    rubrics_reag_stage: str = "CALIBRATED"
    band_spread_reag: float = 14.3
    rbr_reag_descri_tags: List[str] = field(default_factory=lambda: ["RBR", "reag", "descriptor_band"])
    rbr_reag_descri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_descriptor_band_score_reag(self, weight: float = 1.26) -> float:
        """Evaluate reag weighted band_spread score for DescriptorBand."""
        rbr_reag_descri_raw = (self.band_spread_reag * weight) + 3.3
        rbr_reag_descri_clamped = max(11.0, min(128.0, rbr_reag_descri_raw))
        return round(rbr_reag_descri_clamped, 4)

    def validate_descriptor_band_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DescriptorBand report_aggregator invariants and band_spread bounds [11.0, 128.0]."""
        rbr_reag_descri_issues: List[str] = []
        if not self.descriptor_band_id:
            rbr_reag_descri_issues.append("RBR-reag-02: missing descriptor_band_id")
        if self.band_spread_reag < 11.0 or self.band_spread_reag > 128.0:
            rbr_reag_descri_issues.append(f"RBR-reag-02: band_spread={self.band_spread_reag} outside [11.0, 128.0]")
        if self.rubrics_reag_stage not in RBR_REPORT_AGGREGATOR_STATES:
            rbr_reag_descri_issues.append(f"RBR-reag-02: invalid stage {self.rubrics_reag_stage}")
        return len(rbr_reag_descri_issues) == 0, rbr_reag_descri_issues


class RubricsReportAggregatorDescriptorBandProcessor:
    """Analytical Report Aggregator processor for DescriptorBand within Rubrics (RBR)."""

    RBR_DESCRIPTOR_BAND_LIMIT = 128
    RBR_DESCRIPTOR_BAND_FACTOR = 1.26

    def __init__(self):
        self._rbr_reag_descri_registry: Dict[str, RubricsReportAggregatorDescriptorBandRecord] = {}
        self._rbr_reag_descri_audit: List[str] = []

    def upsert_descriptor_band_reag(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> RubricsReportAggregatorDescriptorBandRecord:
        """Create or update DescriptorBand record with band_spread in report_aggregator."""
        rbr_reag_descri_rec = RubricsReportAggregatorDescriptorBandRecord(
            descriptor_band_id=rec_id,
            rubrics_reag_stage=stage,
            band_spread_reag=float(value),
        )
        self._rbr_reag_descri_registry[rec_id] = rbr_reag_descri_rec
        self._rbr_reag_descri_audit.append(f"RBR:reag:DescriptorBand:{rec_id}={value:.2f}")
        return rbr_reag_descri_rec

    def quantiles_descriptor_band_band(self, rbr_reag_descri_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DescriptorBand band_spread."""
        if not rbr_reag_descri_values:
            return {"entity": "DescriptorBand", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rbr_reag_descri_sorted = sorted(round(v * self.RBR_DESCRIPTOR_BAND_FACTOR + 3.3, 4) for v in rbr_reag_descri_values)
        rbr_reag_descri_k = len(rbr_reag_descri_sorted) - 1
        rbr_reag_descri_p25 = rbr_reag_descri_sorted[int(0.25 * rbr_reag_descri_k)]
        rbr_reag_descri_p50 = rbr_reag_descri_sorted[int(0.50 * rbr_reag_descri_k)]
        rbr_reag_descri_p90 = rbr_reag_descri_sorted[int(0.90 * rbr_reag_descri_k)]
        return {
            "entity": "DescriptorBand",
            "metric": "band_spread",
            "p25": rbr_reag_descri_p25,
            "p50": rbr_reag_descri_p50,
            "p90": rbr_reag_descri_p90,
        }

    def filter_descriptor_band_above_reag(self, min_band_spread: float = 14.5) -> List[RubricsReportAggregatorDescriptorBandRecord]:
        """Return DescriptorBand records in report_aggregator where band_spread_reag >= threshold."""
        return [r for r in self._rbr_reag_descri_registry.values() if r.band_spread_reag >= min_band_spread]

    def export_descriptor_band_snapshot_reag(self) -> str:
        """Serialize DescriptorBand report_aggregator registry state as JSON snapshot."""
        rbr_reag_descri_rows = [
            {
                "id": r.descriptor_band_id,
                "stage": r.rubrics_reag_stage,
                "band_spread": r.band_spread_reag,
                "score": r.compute_descriptor_band_score_reag(),
            }
            for r in self._rbr_reag_descri_registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "report_aggregator", "entity": "DescriptorBand", "rows": rbr_reag_descri_rows}, indent=2)

@dataclass
class RubricsReportAggregatorScoreWeightRecord:
    """Analytical Report Aggregator record for ScoreWeight in Rubrics (RBR)."""
    score_weight_id: str
    rubrics_reag_stage: str = "APPLIED"
    weight_sum_reag: float = 22.6
    rbr_reag_score__tags: List[str] = field(default_factory=lambda: ["RBR", "reag", "score_weight"])
    rbr_reag_score__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_score_weight_score_reag(self, weight: float = 1.43) -> float:
        """Evaluate reag weighted weight_sum score for ScoreWeight."""
        rbr_reag_score__raw = (self.weight_sum_reag * weight) + 0.6
        rbr_reag_score__clamped = max(22.0, min(157.0, rbr_reag_score__raw))
        return round(rbr_reag_score__clamped, 4)

    def validate_score_weight_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ScoreWeight report_aggregator invariants and weight_sum bounds [22.0, 157.0]."""
        rbr_reag_score__issues: List[str] = []
        if not self.score_weight_id:
            rbr_reag_score__issues.append("RBR-reag-03: missing score_weight_id")
        if self.weight_sum_reag < 22.0 or self.weight_sum_reag > 157.0:
            rbr_reag_score__issues.append(f"RBR-reag-03: weight_sum={self.weight_sum_reag} outside [22.0, 157.0]")
        if self.rubrics_reag_stage not in RBR_REPORT_AGGREGATOR_STATES:
            rbr_reag_score__issues.append(f"RBR-reag-03: invalid stage {self.rubrics_reag_stage}")
        return len(rbr_reag_score__issues) == 0, rbr_reag_score__issues


class RubricsReportAggregatorScoreWeightProcessor:
    """Analytical Report Aggregator processor for ScoreWeight within Rubrics (RBR)."""

    RBR_SCORE_WEIGHT_LIMIT = 157
    RBR_SCORE_WEIGHT_FACTOR = 1.43

    def __init__(self):
        self._rbr_reag_score__registry: Dict[str, RubricsReportAggregatorScoreWeightRecord] = {}
        self._rbr_reag_score__audit: List[str] = []

    def upsert_score_weight_reag(self, rec_id: str, value: float, stage: str = "APPLIED") -> RubricsReportAggregatorScoreWeightRecord:
        """Create or update ScoreWeight record with weight_sum in report_aggregator."""
        rbr_reag_score__rec = RubricsReportAggregatorScoreWeightRecord(
            score_weight_id=rec_id,
            rubrics_reag_stage=stage,
            weight_sum_reag=float(value),
        )
        self._rbr_reag_score__registry[rec_id] = rbr_reag_score__rec
        self._rbr_reag_score__audit.append(f"RBR:reag:ScoreWeight:{rec_id}={value:.2f}")
        return rbr_reag_score__rec

    def audit_score_weight_drift(self, rbr_reag_score__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ScoreWeight threshold drift and integrity digest."""
        rbr_reag_score__breaches = [x for x in rbr_reag_score__obs if x < 22.0 or x > 157.0]
        rbr_reag_score__digest_src = f"RBR:reag:ScoreWeight:{len(rbr_reag_score__obs)}:{len(rbr_reag_score__breaches)}"
        rbr_reag_score__digest = hashlib.sha256(rbr_reag_score__digest_src.encode("utf-8")).hexdigest()[:16]
        rbr_reag_score__ratio = round(len(rbr_reag_score__breaches) / float(len(rbr_reag_score__obs)), 4) if rbr_reag_score__obs else 0.0
        return {
            "entity": "ScoreWeight",
            "total": len(rbr_reag_score__obs),
            "breaches": len(rbr_reag_score__breaches),
            "breach_ratio": rbr_reag_score__ratio,
            "digest": rbr_reag_score__digest,
        }

    def filter_score_weight_above_reag(self, min_weight_sum: float = 29.0) -> List[RubricsReportAggregatorScoreWeightRecord]:
        """Return ScoreWeight records in report_aggregator where weight_sum_reag >= threshold."""
        return [r for r in self._rbr_reag_score__registry.values() if r.weight_sum_reag >= min_weight_sum]

    def export_score_weight_snapshot_reag(self) -> str:
        """Serialize ScoreWeight report_aggregator registry state as JSON snapshot."""
        rbr_reag_score__rows = [
            {
                "id": r.score_weight_id,
                "stage": r.rubrics_reag_stage,
                "weight_sum": r.weight_sum_reag,
                "score": r.compute_score_weight_score_reag(),
            }
            for r in self._rbr_reag_score__registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "report_aggregator", "entity": "ScoreWeight", "rows": rbr_reag_score__rows}, indent=2)

@dataclass
class RubricsReportAggregatorInterRaterCheckRecord:
    """Analytical Report Aggregator record for InterRaterCheck in Rubrics (RBR)."""
    inter_rater_check_id: str
    rubrics_reag_stage: str = "LOCKED"
    rater_bias_reag: float = 10.6
    rbr_reag_inter__tags: List[str] = field(default_factory=lambda: ["RBR", "reag", "inter_rater_check"])
    rbr_reag_inter__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inter_rater_check_score_reag(self, weight: float = 1.6) -> float:
        """Evaluate reag weighted rater_bias score for InterRaterCheck."""
        rbr_reag_inter__raw = (self.rater_bias_reag * weight) + 2.6
        rbr_reag_inter__clamped = max(8.0, min(186.0, rbr_reag_inter__raw))
        return round(rbr_reag_inter__clamped, 4)

    def validate_inter_rater_check_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify InterRaterCheck report_aggregator invariants and rater_bias bounds [8.0, 186.0]."""
        rbr_reag_inter__issues: List[str] = []
        if not self.inter_rater_check_id:
            rbr_reag_inter__issues.append("RBR-reag-04: missing inter_rater_check_id")
        if self.rater_bias_reag < 8.0 or self.rater_bias_reag > 186.0:
            rbr_reag_inter__issues.append(f"RBR-reag-04: rater_bias={self.rater_bias_reag} outside [8.0, 186.0]")
        if self.rubrics_reag_stage not in RBR_REPORT_AGGREGATOR_STATES:
            rbr_reag_inter__issues.append(f"RBR-reag-04: invalid stage {self.rubrics_reag_stage}")
        return len(rbr_reag_inter__issues) == 0, rbr_reag_inter__issues


class RubricsReportAggregatorInterRaterCheckProcessor:
    """Analytical Report Aggregator processor for InterRaterCheck within Rubrics (RBR)."""

    RBR_INTER_RATER_CHECK_LIMIT = 186
    RBR_INTER_RATER_CHECK_FACTOR = 1.6

    def __init__(self):
        self._rbr_reag_inter__registry: Dict[str, RubricsReportAggregatorInterRaterCheckRecord] = {}
        self._rbr_reag_inter__audit: List[str] = []

    def upsert_inter_rater_check_reag(self, rec_id: str, value: float, stage: str = "LOCKED") -> RubricsReportAggregatorInterRaterCheckRecord:
        """Create or update InterRaterCheck record with rater_bias in report_aggregator."""
        rbr_reag_inter__rec = RubricsReportAggregatorInterRaterCheckRecord(
            inter_rater_check_id=rec_id,
            rubrics_reag_stage=stage,
            rater_bias_reag=float(value),
        )
        self._rbr_reag_inter__registry[rec_id] = rbr_reag_inter__rec
        self._rbr_reag_inter__audit.append(f"RBR:reag:InterRaterCheck:{rec_id}={value:.2f}")
        return rbr_reag_inter__rec

    def entropy_inter_rater_check_buckets(self, rbr_reag_inter__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for InterRaterCheck."""
        if not rbr_reag_inter__points:
            return {"entity": "InterRaterCheck", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        rbr_reag_inter__lo, rbr_reag_inter__hi = min(rbr_reag_inter__points), max(rbr_reag_inter__points)
        rbr_reag_inter__span = (rbr_reag_inter__hi - rbr_reag_inter__lo) or 1.0
        rbr_reag_inter__hist = [0] * bins
        for rbr_reag_inter__p in rbr_reag_inter__points:
            rbr_reag_inter__bi = min(bins - 1, int(((rbr_reag_inter__p - rbr_reag_inter__lo) / rbr_reag_inter__span) * bins))
            rbr_reag_inter__hist[rbr_reag_inter__bi] += 1
        rbr_reag_inter__tot = float(len(rbr_reag_inter__points))
        rbr_reag_inter__ent = -sum((c / rbr_reag_inter__tot) * math.log2(c / rbr_reag_inter__tot) for c in rbr_reag_inter__hist if c > 0)
        return {
            "entity": "InterRaterCheck",
            "bins": rbr_reag_inter__hist,
            "entropy": round(rbr_reag_inter__ent, 4),
        }

    def filter_inter_rater_check_above_reag(self, min_rater_bias: float = 18.5) -> List[RubricsReportAggregatorInterRaterCheckRecord]:
        """Return InterRaterCheck records in report_aggregator where rater_bias_reag >= threshold."""
        return [r for r in self._rbr_reag_inter__registry.values() if r.rater_bias_reag >= min_rater_bias]

    def export_inter_rater_check_snapshot_reag(self) -> str:
        """Serialize InterRaterCheck report_aggregator registry state as JSON snapshot."""
        rbr_reag_inter__rows = [
            {
                "id": r.inter_rater_check_id,
                "stage": r.rubrics_reag_stage,
                "rater_bias": r.rater_bias_reag,
                "score": r.compute_inter_rater_check_score_reag(),
            }
            for r in self._rbr_reag_inter__registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "report_aggregator", "entity": "InterRaterCheck", "rows": rbr_reag_inter__rows}, indent=2)

@dataclass
class RubricsReportAggregatorFeedbackPromptRecord:
    """Analytical Report Aggregator record for FeedbackPrompt in Rubrics (RBR)."""
    feedback_prompt_id: str
    rubrics_reag_stage: str = "DRAFTED"
    kappa_score_reag: float = 23.6
    rbr_reag_feedba_tags: List[str] = field(default_factory=lambda: ["RBR", "reag", "feedback_prompt"])
    rbr_reag_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_prompt_score_reag(self, weight: float = 1.77) -> float:
        """Evaluate reag weighted kappa_score score for FeedbackPrompt."""
        rbr_reag_feedba_raw = (self.kappa_score_reag * weight) + 4.6
        rbr_reag_feedba_clamped = max(19.0, min(65.0, rbr_reag_feedba_raw))
        return round(rbr_reag_feedba_clamped, 4)

    def validate_feedback_prompt_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackPrompt report_aggregator invariants and kappa_score bounds [19.0, 65.0]."""
        rbr_reag_feedba_issues: List[str] = []
        if not self.feedback_prompt_id:
            rbr_reag_feedba_issues.append("RBR-reag-05: missing feedback_prompt_id")
        if self.kappa_score_reag < 19.0 or self.kappa_score_reag > 65.0:
            rbr_reag_feedba_issues.append(f"RBR-reag-05: kappa_score={self.kappa_score_reag} outside [19.0, 65.0]")
        if self.rubrics_reag_stage not in RBR_REPORT_AGGREGATOR_STATES:
            rbr_reag_feedba_issues.append(f"RBR-reag-05: invalid stage {self.rubrics_reag_stage}")
        return len(rbr_reag_feedba_issues) == 0, rbr_reag_feedba_issues


class RubricsReportAggregatorFeedbackPromptProcessor:
    """Analytical Report Aggregator processor for FeedbackPrompt within Rubrics (RBR)."""

    RBR_FEEDBACK_PROMPT_LIMIT = 65
    RBR_FEEDBACK_PROMPT_FACTOR = 1.77

    def __init__(self):
        self._rbr_reag_feedba_registry: Dict[str, RubricsReportAggregatorFeedbackPromptRecord] = {}
        self._rbr_reag_feedba_audit: List[str] = []

    def upsert_feedback_prompt_reag(self, rec_id: str, value: float, stage: str = "DRAFTED") -> RubricsReportAggregatorFeedbackPromptRecord:
        """Create or update FeedbackPrompt record with kappa_score in report_aggregator."""
        rbr_reag_feedba_rec = RubricsReportAggregatorFeedbackPromptRecord(
            feedback_prompt_id=rec_id,
            rubrics_reag_stage=stage,
            kappa_score_reag=float(value),
        )
        self._rbr_reag_feedba_registry[rec_id] = rbr_reag_feedba_rec
        self._rbr_reag_feedba_audit.append(f"RBR:reag:FeedbackPrompt:{rec_id}={value:.2f}")
        return rbr_reag_feedba_rec

    def evaluate_feedback_prompt_cohort(self, rbr_reag_feedba_samples: List[float]) -> Dict[str, Any]:
        """Compute FeedbackPrompt cohort dispersion and z-score outlier count."""
        if not rbr_reag_feedba_samples:
            return {"entity": "FeedbackPrompt", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        rbr_reag_feedba_scaled = [round((v * self.RBR_FEEDBACK_PROMPT_FACTOR) + 4.6, 4) for v in rbr_reag_feedba_samples]
        rbr_reag_feedba_n = len(rbr_reag_feedba_scaled)
        rbr_reag_feedba_mean = sum(rbr_reag_feedba_scaled) / float(rbr_reag_feedba_n)
        rbr_reag_feedba_var = sum((x - rbr_reag_feedba_mean) ** 2 for x in rbr_reag_feedba_scaled) / float(rbr_reag_feedba_n)
        rbr_reag_feedba_std = math.sqrt(rbr_reag_feedba_var) or 1e-6
        rbr_reag_feedba_outliers = sum(1 for x in rbr_reag_feedba_scaled if abs(x - rbr_reag_feedba_mean) > 2.0 * rbr_reag_feedba_std)
        return {
            "entity": "FeedbackPrompt",
            "metric": "kappa_score",
            "count": rbr_reag_feedba_n,
            "mean": round(rbr_reag_feedba_mean, 4),
            "std_dev": round(rbr_reag_feedba_std, 4),
            "outliers": rbr_reag_feedba_outliers,
        }

    def filter_feedback_prompt_above_reag(self, min_kappa_score: float = 33.0) -> List[RubricsReportAggregatorFeedbackPromptRecord]:
        """Return FeedbackPrompt records in report_aggregator where kappa_score_reag >= threshold."""
        return [r for r in self._rbr_reag_feedba_registry.values() if r.kappa_score_reag >= min_kappa_score]

    def export_feedback_prompt_snapshot_reag(self) -> str:
        """Serialize FeedbackPrompt report_aggregator registry state as JSON snapshot."""
        rbr_reag_feedba_rows = [
            {
                "id": r.feedback_prompt_id,
                "stage": r.rubrics_reag_stage,
                "kappa_score": r.kappa_score_reag,
                "score": r.compute_feedback_prompt_score_reag(),
            }
            for r in self._rbr_reag_feedba_registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "report_aggregator", "entity": "FeedbackPrompt", "rows": rbr_reag_feedba_rows}, indent=2)

@dataclass
class RubricsReportAggregatorTotalScaleRecord:
    """Analytical Report Aggregator record for TotalScale in Rubrics (RBR)."""
    total_scale_id: str
    rubrics_reag_stage: str = "CALIBRATED"
    band_spread_reag: float = 6.9
    rbr_reag_total__tags: List[str] = field(default_factory=lambda: ["RBR", "reag", "total_scale"])
    rbr_reag_total__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_total_scale_score_reag(self, weight: float = 1.09) -> float:
        """Evaluate reag weighted band_spread score for TotalScale."""
        rbr_reag_total__raw = (self.band_spread_reag * weight) + 1.9
        rbr_reag_total__clamped = max(5.0, min(94.0, rbr_reag_total__raw))
        return round(rbr_reag_total__clamped, 4)

    def validate_total_scale_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TotalScale report_aggregator invariants and band_spread bounds [5.0, 94.0]."""
        rbr_reag_total__issues: List[str] = []
        if not self.total_scale_id:
            rbr_reag_total__issues.append("RBR-reag-06: missing total_scale_id")
        if self.band_spread_reag < 5.0 or self.band_spread_reag > 94.0:
            rbr_reag_total__issues.append(f"RBR-reag-06: band_spread={self.band_spread_reag} outside [5.0, 94.0]")
        if self.rubrics_reag_stage not in RBR_REPORT_AGGREGATOR_STATES:
            rbr_reag_total__issues.append(f"RBR-reag-06: invalid stage {self.rubrics_reag_stage}")
        return len(rbr_reag_total__issues) == 0, rbr_reag_total__issues


class RubricsReportAggregatorTotalScaleProcessor:
    """Analytical Report Aggregator processor for TotalScale within Rubrics (RBR)."""

    RBR_TOTAL_SCALE_LIMIT = 94
    RBR_TOTAL_SCALE_FACTOR = 1.09

    def __init__(self):
        self._rbr_reag_total__registry: Dict[str, RubricsReportAggregatorTotalScaleRecord] = {}
        self._rbr_reag_total__audit: List[str] = []

    def upsert_total_scale_reag(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> RubricsReportAggregatorTotalScaleRecord:
        """Create or update TotalScale record with band_spread in report_aggregator."""
        rbr_reag_total__rec = RubricsReportAggregatorTotalScaleRecord(
            total_scale_id=rec_id,
            rubrics_reag_stage=stage,
            band_spread_reag=float(value),
        )
        self._rbr_reag_total__registry[rec_id] = rbr_reag_total__rec
        self._rbr_reag_total__audit.append(f"RBR:reag:TotalScale:{rec_id}={value:.2f}")
        return rbr_reag_total__rec

    def smooth_total_scale_series(self, rbr_reag_total__series: List[float], alpha: float = 0.69) -> Dict[str, Any]:
        """Apply exponential smoothing over TotalScale band_spread time series."""
        if not rbr_reag_total__series:
            return {"entity": "TotalScale", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        rbr_reag_total__ema = rbr_reag_total__series[0] * self.RBR_TOTAL_SCALE_FACTOR
        rbr_reag_total__prev = rbr_reag_total__ema
        for rbr_reag_total__pt in rbr_reag_total__series[1:]:
            rbr_reag_total__prev = rbr_reag_total__ema
            rbr_reag_total__adj = (rbr_reag_total__pt * self.RBR_TOTAL_SCALE_FACTOR) + 1.9
            rbr_reag_total__ema = (alpha * rbr_reag_total__adj) + ((1.0 - alpha) * rbr_reag_total__ema)
        return {
            "entity": "TotalScale",
            "metric": "band_spread",
            "ema": round(rbr_reag_total__ema, 4),
            "slope": round(rbr_reag_total__ema - rbr_reag_total__prev, 4),
        }

    def filter_total_scale_above_reag(self, min_band_spread: float = 22.5) -> List[RubricsReportAggregatorTotalScaleRecord]:
        """Return TotalScale records in report_aggregator where band_spread_reag >= threshold."""
        return [r for r in self._rbr_reag_total__registry.values() if r.band_spread_reag >= min_band_spread]

    def export_total_scale_snapshot_reag(self) -> str:
        """Serialize TotalScale report_aggregator registry state as JSON snapshot."""
        rbr_reag_total__rows = [
            {
                "id": r.total_scale_id,
                "stage": r.rubrics_reag_stage,
                "band_spread": r.band_spread_reag,
                "score": r.compute_total_scale_score_reag(),
            }
            for r in self._rbr_reag_total__registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "report_aggregator", "entity": "TotalScale", "rows": rbr_reag_total__rows}, indent=2)
