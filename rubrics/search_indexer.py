"""Enterprise LMS Rubrics: Full-Text Search Indexer.

Domain Code: RBR | Module: rubrics.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for CriterionRow, DescriptorBand, and ScoreWeight.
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

RBR_SEARCH_INDEXER_VERSION = "2.6.2"
RBR_SEARCH_INDEXER_SEED = 412
RBR_SEARCH_INDEXER_STATES = ('DRAFTED', 'CALIBRATED', 'APPLIED', 'LOCKED')
RBR_SEARCH_INDEXER_METRICS = ('kappa_score', 'band_spread', 'weight_sum', 'rater_bias')


@dataclass
class RubricsSearchIndexerDescriptor:
    """Typed descriptor for Rubrics CriterionRow (RBR)."""
    rubrics_uid: str = field(default_factory=lambda: f"RBR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CriterionRow"
    lifecycle_state: str = "DRAFTED"
    kappa_score: float = 0.37
    band_spread: float = 2.1
    weight_sum: float = 62.0
    rater_bias: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["rubrics", "rbr", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rbr(self) -> str:
        """Generate deterministic SHA-256 signature for CriterionRow."""
        raw_str = f"{self.rubrics_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.kappa_score:.4f}|rbr_search_indexer_412"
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

class RubricsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Rubrics (RBR)."""

    def __init__(self):
        self._rubrics_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_rbr(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_criterion_row(self, doc_id: str, text: str) -> int:
        """Index CriterionRow document text into inverted postings."""
        tokens = self._tokenize_rbr(text)
        self._rubrics_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_descriptor_band(self, query: str, limit: int = 17) -> List[Tuple[str, float]]:
        """Rank matching DescriptorBand documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_rbr(query)
        n_docs = len(self._rubrics_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class RubricsSearchIndexerCriterionRowRecord:
    """Full-Text Search Indexer record for CriterionRow in Rubrics (RBR)."""
    criterion_row_id: str
    rubrics_sein_stage: str = "DRAFTED"
    kappa_score_sein: float = 14.4
    rbr_sein_criter_tags: List[str] = field(default_factory=lambda: ["RBR", "sein", "criterion_row"])
    rbr_sein_criter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_criterion_row_score_sein(self, weight: float = 1.72) -> float:
        """Evaluate sein weighted kappa_score score for CriterionRow."""
        rbr_sein_criter_raw = (self.kappa_score_sein * weight) + 1.4
        rbr_sein_criter_clamped = max(13.0, min(162.0, rbr_sein_criter_raw))
        return round(rbr_sein_criter_clamped, 4)

    def validate_criterion_row_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CriterionRow search_indexer invariants and kappa_score bounds [13.0, 162.0]."""
        rbr_sein_criter_issues: List[str] = []
        if not self.criterion_row_id:
            rbr_sein_criter_issues.append("RBR-sein-01: missing criterion_row_id")
        if self.kappa_score_sein < 13.0 or self.kappa_score_sein > 162.0:
            rbr_sein_criter_issues.append(f"RBR-sein-01: kappa_score={self.kappa_score_sein} outside [13.0, 162.0]")
        if self.rubrics_sein_stage not in RBR_SEARCH_INDEXER_STATES:
            rbr_sein_criter_issues.append(f"RBR-sein-01: invalid stage {self.rubrics_sein_stage}")
        return len(rbr_sein_criter_issues) == 0, rbr_sein_criter_issues


class RubricsSearchIndexerCriterionRowProcessor:
    """Full-Text Search Indexer processor for CriterionRow within Rubrics (RBR)."""

    RBR_CRITERION_ROW_LIMIT = 162
    RBR_CRITERION_ROW_FACTOR = 1.72

    def __init__(self):
        self._rbr_sein_criter_registry: Dict[str, RubricsSearchIndexerCriterionRowRecord] = {}
        self._rbr_sein_criter_audit: List[str] = []

    def upsert_criterion_row_sein(self, rec_id: str, value: float, stage: str = "DRAFTED") -> RubricsSearchIndexerCriterionRowRecord:
        """Create or update CriterionRow record with kappa_score in search_indexer."""
        rbr_sein_criter_rec = RubricsSearchIndexerCriterionRowRecord(
            criterion_row_id=rec_id,
            rubrics_sein_stage=stage,
            kappa_score_sein=float(value),
        )
        self._rbr_sein_criter_registry[rec_id] = rbr_sein_criter_rec
        self._rbr_sein_criter_audit.append(f"RBR:sein:CriterionRow:{rec_id}={value:.2f}")
        return rbr_sein_criter_rec

    def evaluate_criterion_row_cohort(self, rbr_sein_criter_samples: List[float]) -> Dict[str, Any]:
        """Compute CriterionRow cohort dispersion and z-score outlier count."""
        if not rbr_sein_criter_samples:
            return {"entity": "CriterionRow", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        rbr_sein_criter_scaled = [round((v * self.RBR_CRITERION_ROW_FACTOR) + 1.4, 4) for v in rbr_sein_criter_samples]
        rbr_sein_criter_n = len(rbr_sein_criter_scaled)
        rbr_sein_criter_mean = sum(rbr_sein_criter_scaled) / float(rbr_sein_criter_n)
        rbr_sein_criter_var = sum((x - rbr_sein_criter_mean) ** 2 for x in rbr_sein_criter_scaled) / float(rbr_sein_criter_n)
        rbr_sein_criter_std = math.sqrt(rbr_sein_criter_var) or 1e-6
        rbr_sein_criter_outliers = sum(1 for x in rbr_sein_criter_scaled if abs(x - rbr_sein_criter_mean) > 2.0 * rbr_sein_criter_std)
        return {
            "entity": "CriterionRow",
            "metric": "kappa_score",
            "count": rbr_sein_criter_n,
            "mean": round(rbr_sein_criter_mean, 4),
            "std_dev": round(rbr_sein_criter_std, 4),
            "outliers": rbr_sein_criter_outliers,
        }

    def filter_criterion_row_above_sein(self, min_kappa_score: float = 13.0) -> List[RubricsSearchIndexerCriterionRowRecord]:
        """Return CriterionRow records in search_indexer where kappa_score_sein >= threshold."""
        return [r for r in self._rbr_sein_criter_registry.values() if r.kappa_score_sein >= min_kappa_score]

    def export_criterion_row_snapshot_sein(self) -> str:
        """Serialize CriterionRow search_indexer registry state as JSON snapshot."""
        rbr_sein_criter_rows = [
            {
                "id": r.criterion_row_id,
                "stage": r.rubrics_sein_stage,
                "kappa_score": r.kappa_score_sein,
                "score": r.compute_criterion_row_score_sein(),
            }
            for r in self._rbr_sein_criter_registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "search_indexer", "entity": "CriterionRow", "rows": rbr_sein_criter_rows}, indent=2)

@dataclass
class RubricsSearchIndexerDescriptorBandRecord:
    """Full-Text Search Indexer record for DescriptorBand in Rubrics (RBR)."""
    descriptor_band_id: str
    rubrics_sein_stage: str = "CALIBRATED"
    band_spread_sein: float = 24.3
    rbr_sein_descri_tags: List[str] = field(default_factory=lambda: ["RBR", "sein", "descriptor_band"])
    rbr_sein_descri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_descriptor_band_score_sein(self, weight: float = 1.04) -> float:
        """Evaluate sein weighted band_spread score for DescriptorBand."""
        rbr_sein_descri_raw = (self.band_spread_sein * weight) + 0.3
        rbr_sein_descri_clamped = max(24.0, min(191.0, rbr_sein_descri_raw))
        return round(rbr_sein_descri_clamped, 4)

    def validate_descriptor_band_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DescriptorBand search_indexer invariants and band_spread bounds [24.0, 191.0]."""
        rbr_sein_descri_issues: List[str] = []
        if not self.descriptor_band_id:
            rbr_sein_descri_issues.append("RBR-sein-02: missing descriptor_band_id")
        if self.band_spread_sein < 24.0 or self.band_spread_sein > 191.0:
            rbr_sein_descri_issues.append(f"RBR-sein-02: band_spread={self.band_spread_sein} outside [24.0, 191.0]")
        if self.rubrics_sein_stage not in RBR_SEARCH_INDEXER_STATES:
            rbr_sein_descri_issues.append(f"RBR-sein-02: invalid stage {self.rubrics_sein_stage}")
        return len(rbr_sein_descri_issues) == 0, rbr_sein_descri_issues


class RubricsSearchIndexerDescriptorBandProcessor:
    """Full-Text Search Indexer processor for DescriptorBand within Rubrics (RBR)."""

    RBR_DESCRIPTOR_BAND_LIMIT = 191
    RBR_DESCRIPTOR_BAND_FACTOR = 1.04

    def __init__(self):
        self._rbr_sein_descri_registry: Dict[str, RubricsSearchIndexerDescriptorBandRecord] = {}
        self._rbr_sein_descri_audit: List[str] = []

    def upsert_descriptor_band_sein(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> RubricsSearchIndexerDescriptorBandRecord:
        """Create or update DescriptorBand record with band_spread in search_indexer."""
        rbr_sein_descri_rec = RubricsSearchIndexerDescriptorBandRecord(
            descriptor_band_id=rec_id,
            rubrics_sein_stage=stage,
            band_spread_sein=float(value),
        )
        self._rbr_sein_descri_registry[rec_id] = rbr_sein_descri_rec
        self._rbr_sein_descri_audit.append(f"RBR:sein:DescriptorBand:{rec_id}={value:.2f}")
        return rbr_sein_descri_rec

    def smooth_descriptor_band_series(self, rbr_sein_descri_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over DescriptorBand band_spread time series."""
        if not rbr_sein_descri_series:
            return {"entity": "DescriptorBand", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        rbr_sein_descri_ema = rbr_sein_descri_series[0] * self.RBR_DESCRIPTOR_BAND_FACTOR
        rbr_sein_descri_prev = rbr_sein_descri_ema
        for rbr_sein_descri_pt in rbr_sein_descri_series[1:]:
            rbr_sein_descri_prev = rbr_sein_descri_ema
            rbr_sein_descri_adj = (rbr_sein_descri_pt * self.RBR_DESCRIPTOR_BAND_FACTOR) + 0.3
            rbr_sein_descri_ema = (alpha * rbr_sein_descri_adj) + ((1.0 - alpha) * rbr_sein_descri_ema)
        return {
            "entity": "DescriptorBand",
            "metric": "band_spread",
            "ema": round(rbr_sein_descri_ema, 4),
            "slope": round(rbr_sein_descri_ema - rbr_sein_descri_prev, 4),
        }

    def filter_descriptor_band_above_sein(self, min_band_spread: float = 27.5) -> List[RubricsSearchIndexerDescriptorBandRecord]:
        """Return DescriptorBand records in search_indexer where band_spread_sein >= threshold."""
        return [r for r in self._rbr_sein_descri_registry.values() if r.band_spread_sein >= min_band_spread]

    def export_descriptor_band_snapshot_sein(self) -> str:
        """Serialize DescriptorBand search_indexer registry state as JSON snapshot."""
        rbr_sein_descri_rows = [
            {
                "id": r.descriptor_band_id,
                "stage": r.rubrics_sein_stage,
                "band_spread": r.band_spread_sein,
                "score": r.compute_descriptor_band_score_sein(),
            }
            for r in self._rbr_sein_descri_registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "search_indexer", "entity": "DescriptorBand", "rows": rbr_sein_descri_rows}, indent=2)

@dataclass
class RubricsSearchIndexerScoreWeightRecord:
    """Full-Text Search Indexer record for ScoreWeight in Rubrics (RBR)."""
    score_weight_id: str
    rubrics_sein_stage: str = "APPLIED"
    weight_sum_sein: float = 13.9
    rbr_sein_score__tags: List[str] = field(default_factory=lambda: ["RBR", "sein", "score_weight"])
    rbr_sein_score__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_score_weight_score_sein(self, weight: float = 1.21) -> float:
        """Evaluate sein weighted weight_sum score for ScoreWeight."""
        rbr_sein_score__raw = (self.weight_sum_sein * weight) + 3.9
        rbr_sein_score__clamped = max(10.0, min(70.0, rbr_sein_score__raw))
        return round(rbr_sein_score__clamped, 4)

    def validate_score_weight_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ScoreWeight search_indexer invariants and weight_sum bounds [10.0, 70.0]."""
        rbr_sein_score__issues: List[str] = []
        if not self.score_weight_id:
            rbr_sein_score__issues.append("RBR-sein-03: missing score_weight_id")
        if self.weight_sum_sein < 10.0 or self.weight_sum_sein > 70.0:
            rbr_sein_score__issues.append(f"RBR-sein-03: weight_sum={self.weight_sum_sein} outside [10.0, 70.0]")
        if self.rubrics_sein_stage not in RBR_SEARCH_INDEXER_STATES:
            rbr_sein_score__issues.append(f"RBR-sein-03: invalid stage {self.rubrics_sein_stage}")
        return len(rbr_sein_score__issues) == 0, rbr_sein_score__issues


class RubricsSearchIndexerScoreWeightProcessor:
    """Full-Text Search Indexer processor for ScoreWeight within Rubrics (RBR)."""

    RBR_SCORE_WEIGHT_LIMIT = 70
    RBR_SCORE_WEIGHT_FACTOR = 1.21

    def __init__(self):
        self._rbr_sein_score__registry: Dict[str, RubricsSearchIndexerScoreWeightRecord] = {}
        self._rbr_sein_score__audit: List[str] = []

    def upsert_score_weight_sein(self, rec_id: str, value: float, stage: str = "APPLIED") -> RubricsSearchIndexerScoreWeightRecord:
        """Create or update ScoreWeight record with weight_sum in search_indexer."""
        rbr_sein_score__rec = RubricsSearchIndexerScoreWeightRecord(
            score_weight_id=rec_id,
            rubrics_sein_stage=stage,
            weight_sum_sein=float(value),
        )
        self._rbr_sein_score__registry[rec_id] = rbr_sein_score__rec
        self._rbr_sein_score__audit.append(f"RBR:sein:ScoreWeight:{rec_id}={value:.2f}")
        return rbr_sein_score__rec

    def quantiles_score_weight_band(self, rbr_sein_score__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ScoreWeight weight_sum."""
        if not rbr_sein_score__values:
            return {"entity": "ScoreWeight", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rbr_sein_score__sorted = sorted(round(v * self.RBR_SCORE_WEIGHT_FACTOR + 3.9, 4) for v in rbr_sein_score__values)
        rbr_sein_score__k = len(rbr_sein_score__sorted) - 1
        rbr_sein_score__p25 = rbr_sein_score__sorted[int(0.25 * rbr_sein_score__k)]
        rbr_sein_score__p50 = rbr_sein_score__sorted[int(0.50 * rbr_sein_score__k)]
        rbr_sein_score__p90 = rbr_sein_score__sorted[int(0.90 * rbr_sein_score__k)]
        return {
            "entity": "ScoreWeight",
            "metric": "weight_sum",
            "p25": rbr_sein_score__p25,
            "p50": rbr_sein_score__p50,
            "p90": rbr_sein_score__p90,
        }

    def filter_score_weight_above_sein(self, min_weight_sum: float = 17.0) -> List[RubricsSearchIndexerScoreWeightRecord]:
        """Return ScoreWeight records in search_indexer where weight_sum_sein >= threshold."""
        return [r for r in self._rbr_sein_score__registry.values() if r.weight_sum_sein >= min_weight_sum]

    def export_score_weight_snapshot_sein(self) -> str:
        """Serialize ScoreWeight search_indexer registry state as JSON snapshot."""
        rbr_sein_score__rows = [
            {
                "id": r.score_weight_id,
                "stage": r.rubrics_sein_stage,
                "weight_sum": r.weight_sum_sein,
                "score": r.compute_score_weight_score_sein(),
            }
            for r in self._rbr_sein_score__registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "search_indexer", "entity": "ScoreWeight", "rows": rbr_sein_score__rows}, indent=2)

@dataclass
class RubricsSearchIndexerInterRaterCheckRecord:
    """Full-Text Search Indexer record for InterRaterCheck in Rubrics (RBR)."""
    inter_rater_check_id: str
    rubrics_sein_stage: str = "LOCKED"
    rater_bias_sein: float = 23.8
    rbr_sein_inter__tags: List[str] = field(default_factory=lambda: ["RBR", "sein", "inter_rater_check"])
    rbr_sein_inter__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inter_rater_check_score_sein(self, weight: float = 1.38) -> float:
        """Evaluate sein weighted rater_bias score for InterRaterCheck."""
        rbr_sein_inter__raw = (self.rater_bias_sein * weight) + 2.8
        rbr_sein_inter__clamped = max(21.0, min(99.0, rbr_sein_inter__raw))
        return round(rbr_sein_inter__clamped, 4)

    def validate_inter_rater_check_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify InterRaterCheck search_indexer invariants and rater_bias bounds [21.0, 99.0]."""
        rbr_sein_inter__issues: List[str] = []
        if not self.inter_rater_check_id:
            rbr_sein_inter__issues.append("RBR-sein-04: missing inter_rater_check_id")
        if self.rater_bias_sein < 21.0 or self.rater_bias_sein > 99.0:
            rbr_sein_inter__issues.append(f"RBR-sein-04: rater_bias={self.rater_bias_sein} outside [21.0, 99.0]")
        if self.rubrics_sein_stage not in RBR_SEARCH_INDEXER_STATES:
            rbr_sein_inter__issues.append(f"RBR-sein-04: invalid stage {self.rubrics_sein_stage}")
        return len(rbr_sein_inter__issues) == 0, rbr_sein_inter__issues


class RubricsSearchIndexerInterRaterCheckProcessor:
    """Full-Text Search Indexer processor for InterRaterCheck within Rubrics (RBR)."""

    RBR_INTER_RATER_CHECK_LIMIT = 99
    RBR_INTER_RATER_CHECK_FACTOR = 1.38

    def __init__(self):
        self._rbr_sein_inter__registry: Dict[str, RubricsSearchIndexerInterRaterCheckRecord] = {}
        self._rbr_sein_inter__audit: List[str] = []

    def upsert_inter_rater_check_sein(self, rec_id: str, value: float, stage: str = "LOCKED") -> RubricsSearchIndexerInterRaterCheckRecord:
        """Create or update InterRaterCheck record with rater_bias in search_indexer."""
        rbr_sein_inter__rec = RubricsSearchIndexerInterRaterCheckRecord(
            inter_rater_check_id=rec_id,
            rubrics_sein_stage=stage,
            rater_bias_sein=float(value),
        )
        self._rbr_sein_inter__registry[rec_id] = rbr_sein_inter__rec
        self._rbr_sein_inter__audit.append(f"RBR:sein:InterRaterCheck:{rec_id}={value:.2f}")
        return rbr_sein_inter__rec

    def audit_inter_rater_check_drift(self, rbr_sein_inter__obs: List[float]) -> Dict[str, Any]:
        """Evaluate InterRaterCheck threshold drift and integrity digest."""
        rbr_sein_inter__breaches = [x for x in rbr_sein_inter__obs if x < 21.0 or x > 99.0]
        rbr_sein_inter__digest_src = f"RBR:sein:InterRaterCheck:{len(rbr_sein_inter__obs)}:{len(rbr_sein_inter__breaches)}"
        rbr_sein_inter__digest = hashlib.sha256(rbr_sein_inter__digest_src.encode("utf-8")).hexdigest()[:16]
        rbr_sein_inter__ratio = round(len(rbr_sein_inter__breaches) / float(len(rbr_sein_inter__obs)), 4) if rbr_sein_inter__obs else 0.0
        return {
            "entity": "InterRaterCheck",
            "total": len(rbr_sein_inter__obs),
            "breaches": len(rbr_sein_inter__breaches),
            "breach_ratio": rbr_sein_inter__ratio,
            "digest": rbr_sein_inter__digest,
        }

    def filter_inter_rater_check_above_sein(self, min_rater_bias: float = 31.5) -> List[RubricsSearchIndexerInterRaterCheckRecord]:
        """Return InterRaterCheck records in search_indexer where rater_bias_sein >= threshold."""
        return [r for r in self._rbr_sein_inter__registry.values() if r.rater_bias_sein >= min_rater_bias]

    def export_inter_rater_check_snapshot_sein(self) -> str:
        """Serialize InterRaterCheck search_indexer registry state as JSON snapshot."""
        rbr_sein_inter__rows = [
            {
                "id": r.inter_rater_check_id,
                "stage": r.rubrics_sein_stage,
                "rater_bias": r.rater_bias_sein,
                "score": r.compute_inter_rater_check_score_sein(),
            }
            for r in self._rbr_sein_inter__registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "search_indexer", "entity": "InterRaterCheck", "rows": rbr_sein_inter__rows}, indent=2)

@dataclass
class RubricsSearchIndexerFeedbackPromptRecord:
    """Full-Text Search Indexer record for FeedbackPrompt in Rubrics (RBR)."""
    feedback_prompt_id: str
    rubrics_sein_stage: str = "DRAFTED"
    kappa_score_sein: float = 8.7
    rbr_sein_feedba_tags: List[str] = field(default_factory=lambda: ["RBR", "sein", "feedback_prompt"])
    rbr_sein_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_prompt_score_sein(self, weight: float = 1.55) -> float:
        """Evaluate sein weighted kappa_score score for FeedbackPrompt."""
        rbr_sein_feedba_raw = (self.kappa_score_sein * weight) + 1.7
        rbr_sein_feedba_clamped = max(7.0, min(128.0, rbr_sein_feedba_raw))
        return round(rbr_sein_feedba_clamped, 4)

    def validate_feedback_prompt_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackPrompt search_indexer invariants and kappa_score bounds [7.0, 128.0]."""
        rbr_sein_feedba_issues: List[str] = []
        if not self.feedback_prompt_id:
            rbr_sein_feedba_issues.append("RBR-sein-05: missing feedback_prompt_id")
        if self.kappa_score_sein < 7.0 or self.kappa_score_sein > 128.0:
            rbr_sein_feedba_issues.append(f"RBR-sein-05: kappa_score={self.kappa_score_sein} outside [7.0, 128.0]")
        if self.rubrics_sein_stage not in RBR_SEARCH_INDEXER_STATES:
            rbr_sein_feedba_issues.append(f"RBR-sein-05: invalid stage {self.rubrics_sein_stage}")
        return len(rbr_sein_feedba_issues) == 0, rbr_sein_feedba_issues


class RubricsSearchIndexerFeedbackPromptProcessor:
    """Full-Text Search Indexer processor for FeedbackPrompt within Rubrics (RBR)."""

    RBR_FEEDBACK_PROMPT_LIMIT = 128
    RBR_FEEDBACK_PROMPT_FACTOR = 1.55

    def __init__(self):
        self._rbr_sein_feedba_registry: Dict[str, RubricsSearchIndexerFeedbackPromptRecord] = {}
        self._rbr_sein_feedba_audit: List[str] = []

    def upsert_feedback_prompt_sein(self, rec_id: str, value: float, stage: str = "DRAFTED") -> RubricsSearchIndexerFeedbackPromptRecord:
        """Create or update FeedbackPrompt record with kappa_score in search_indexer."""
        rbr_sein_feedba_rec = RubricsSearchIndexerFeedbackPromptRecord(
            feedback_prompt_id=rec_id,
            rubrics_sein_stage=stage,
            kappa_score_sein=float(value),
        )
        self._rbr_sein_feedba_registry[rec_id] = rbr_sein_feedba_rec
        self._rbr_sein_feedba_audit.append(f"RBR:sein:FeedbackPrompt:{rec_id}={value:.2f}")
        return rbr_sein_feedba_rec

    def entropy_feedback_prompt_buckets(self, rbr_sein_feedba_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for FeedbackPrompt."""
        if not rbr_sein_feedba_points:
            return {"entity": "FeedbackPrompt", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        rbr_sein_feedba_lo, rbr_sein_feedba_hi = min(rbr_sein_feedba_points), max(rbr_sein_feedba_points)
        rbr_sein_feedba_span = (rbr_sein_feedba_hi - rbr_sein_feedba_lo) or 1.0
        rbr_sein_feedba_hist = [0] * bins
        for rbr_sein_feedba_p in rbr_sein_feedba_points:
            rbr_sein_feedba_bi = min(bins - 1, int(((rbr_sein_feedba_p - rbr_sein_feedba_lo) / rbr_sein_feedba_span) * bins))
            rbr_sein_feedba_hist[rbr_sein_feedba_bi] += 1
        rbr_sein_feedba_tot = float(len(rbr_sein_feedba_points))
        rbr_sein_feedba_ent = -sum((c / rbr_sein_feedba_tot) * math.log2(c / rbr_sein_feedba_tot) for c in rbr_sein_feedba_hist if c > 0)
        return {
            "entity": "FeedbackPrompt",
            "bins": rbr_sein_feedba_hist,
            "entropy": round(rbr_sein_feedba_ent, 4),
        }

    def filter_feedback_prompt_above_sein(self, min_kappa_score: float = 21.0) -> List[RubricsSearchIndexerFeedbackPromptRecord]:
        """Return FeedbackPrompt records in search_indexer where kappa_score_sein >= threshold."""
        return [r for r in self._rbr_sein_feedba_registry.values() if r.kappa_score_sein >= min_kappa_score]

    def export_feedback_prompt_snapshot_sein(self) -> str:
        """Serialize FeedbackPrompt search_indexer registry state as JSON snapshot."""
        rbr_sein_feedba_rows = [
            {
                "id": r.feedback_prompt_id,
                "stage": r.rubrics_sein_stage,
                "kappa_score": r.kappa_score_sein,
                "score": r.compute_feedback_prompt_score_sein(),
            }
            for r in self._rbr_sein_feedba_registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "search_indexer", "entity": "FeedbackPrompt", "rows": rbr_sein_feedba_rows}, indent=2)

@dataclass
class RubricsSearchIndexerTotalScaleRecord:
    """Full-Text Search Indexer record for TotalScale in Rubrics (RBR)."""
    total_scale_id: str
    rubrics_sein_stage: str = "CALIBRATED"
    band_spread_sein: float = 18.6
    rbr_sein_total__tags: List[str] = field(default_factory=lambda: ["RBR", "sein", "total_scale"])
    rbr_sein_total__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_total_scale_score_sein(self, weight: float = 1.72) -> float:
        """Evaluate sein weighted band_spread score for TotalScale."""
        rbr_sein_total__raw = (self.band_spread_sein * weight) + 0.6
        rbr_sein_total__clamped = max(18.0, min(157.0, rbr_sein_total__raw))
        return round(rbr_sein_total__clamped, 4)

    def validate_total_scale_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TotalScale search_indexer invariants and band_spread bounds [18.0, 157.0]."""
        rbr_sein_total__issues: List[str] = []
        if not self.total_scale_id:
            rbr_sein_total__issues.append("RBR-sein-06: missing total_scale_id")
        if self.band_spread_sein < 18.0 or self.band_spread_sein > 157.0:
            rbr_sein_total__issues.append(f"RBR-sein-06: band_spread={self.band_spread_sein} outside [18.0, 157.0]")
        if self.rubrics_sein_stage not in RBR_SEARCH_INDEXER_STATES:
            rbr_sein_total__issues.append(f"RBR-sein-06: invalid stage {self.rubrics_sein_stage}")
        return len(rbr_sein_total__issues) == 0, rbr_sein_total__issues


class RubricsSearchIndexerTotalScaleProcessor:
    """Full-Text Search Indexer processor for TotalScale within Rubrics (RBR)."""

    RBR_TOTAL_SCALE_LIMIT = 157
    RBR_TOTAL_SCALE_FACTOR = 1.72

    def __init__(self):
        self._rbr_sein_total__registry: Dict[str, RubricsSearchIndexerTotalScaleRecord] = {}
        self._rbr_sein_total__audit: List[str] = []

    def upsert_total_scale_sein(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> RubricsSearchIndexerTotalScaleRecord:
        """Create or update TotalScale record with band_spread in search_indexer."""
        rbr_sein_total__rec = RubricsSearchIndexerTotalScaleRecord(
            total_scale_id=rec_id,
            rubrics_sein_stage=stage,
            band_spread_sein=float(value),
        )
        self._rbr_sein_total__registry[rec_id] = rbr_sein_total__rec
        self._rbr_sein_total__audit.append(f"RBR:sein:TotalScale:{rec_id}={value:.2f}")
        return rbr_sein_total__rec

    def evaluate_total_scale_cohort(self, rbr_sein_total__samples: List[float]) -> Dict[str, Any]:
        """Compute TotalScale cohort dispersion and z-score outlier count."""
        if not rbr_sein_total__samples:
            return {"entity": "TotalScale", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        rbr_sein_total__scaled = [round((v * self.RBR_TOTAL_SCALE_FACTOR) + 0.6, 4) for v in rbr_sein_total__samples]
        rbr_sein_total__n = len(rbr_sein_total__scaled)
        rbr_sein_total__mean = sum(rbr_sein_total__scaled) / float(rbr_sein_total__n)
        rbr_sein_total__var = sum((x - rbr_sein_total__mean) ** 2 for x in rbr_sein_total__scaled) / float(rbr_sein_total__n)
        rbr_sein_total__std = math.sqrt(rbr_sein_total__var) or 1e-6
        rbr_sein_total__outliers = sum(1 for x in rbr_sein_total__scaled if abs(x - rbr_sein_total__mean) > 2.0 * rbr_sein_total__std)
        return {
            "entity": "TotalScale",
            "metric": "band_spread",
            "count": rbr_sein_total__n,
            "mean": round(rbr_sein_total__mean, 4),
            "std_dev": round(rbr_sein_total__std, 4),
            "outliers": rbr_sein_total__outliers,
        }

    def filter_total_scale_above_sein(self, min_band_spread: float = 35.5) -> List[RubricsSearchIndexerTotalScaleRecord]:
        """Return TotalScale records in search_indexer where band_spread_sein >= threshold."""
        return [r for r in self._rbr_sein_total__registry.values() if r.band_spread_sein >= min_band_spread]

    def export_total_scale_snapshot_sein(self) -> str:
        """Serialize TotalScale search_indexer registry state as JSON snapshot."""
        rbr_sein_total__rows = [
            {
                "id": r.total_scale_id,
                "stage": r.rubrics_sein_stage,
                "band_spread": r.band_spread_sein,
                "score": r.compute_total_scale_score_sein(),
            }
            for r in self._rbr_sein_total__registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "search_indexer", "entity": "TotalScale", "rows": rbr_sein_total__rows}, indent=2)
