"""Enterprise LMS Question Bank: REST API Endpoint Controller.

Domain Code: QBK | Module: question_bank.rest_controller
Implements request validation, route dispatch, and structured response envelopes for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_REST_CONTROLLER_VERSION = "2.6.4"
QBK_REST_CONTROLLER_SEED = 334
QBK_REST_CONTROLLER_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_REST_CONTROLLER_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankRestControllerDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.59
    discrimination: float = 1.2
    guess_param: float = 74.0
    exposure_cnt: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_rest_controller_334"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_qbk_map(self) -> Dict[str, Any]:
        """Convert ItemStem descriptor to canonical dictionary."""
        return {
            "question_bank_uid": self.question_bank_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "p_value": self.p_value,
            "discrimination": self.discrimination,
            "guess_param": self.guess_param,
            "exposure_cnt": self.exposure_cnt,
            "signature": self.signature_qbk(),
        }

class QuestionBankRestControllerService:
    """Specialized REST API Endpoint Controller controller for Question Bank (QBK)."""

    def __init__(self, capacity: int = 434):
        self.capacity = capacity
        self._question_bank_rest_controller_items: Dict[str, QuestionBankRestControllerDescriptor] = {}
        self._question_bank_rest_controller_events: List[str] = []

    def register_item_stem_qbk(self, item: QuestionBankRestControllerDescriptor) -> QuestionBankRestControllerDescriptor:
        """Register ItemStem descriptor inside Question Bank rest_controller."""
        uid = item.question_bank_uid
        self._question_bank_rest_controller_items[uid] = item
        self._question_bank_rest_controller_events.append(f"QBK:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_qti_envelope_qbk(self) -> Dict[str, Any]:
        """Summarize p_value and discrimination across registered QtiEnvelope records."""
        items = list(self._question_bank_rest_controller_items.values())
        if not items:
            return {"domain": "question_bank", "archetype": "rest_controller", "count": 0, "p_value_avg": 0.0}
        avg_m0 = sum(getattr(it, "p_value", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "discrimination", 0.0) for it in items) / len(items)
        return {
            "domain": "question_bank",
            "archetype": "rest_controller",
            "count": len(items),
            "p_value_avg": round(avg_m0, 4),
            "discrimination_avg": round(avg_m1, 4),
        }

@dataclass
class QuestionBankRestControllerItemStemRecord:
    """REST API Endpoint Controller record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_reco_stage: str = "AUTHORED"
    p_value_reco: float = 11.5
    qbk_reco_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "reco", "item_stem"])
    qbk_reco_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_reco(self, weight: float = 1.79) -> float:
        """Evaluate reco weighted p_value score for ItemStem."""
        qbk_reco_item_s_raw = (self.p_value_reco * weight) + 1.5
        qbk_reco_item_s_clamped = max(10.0, min(84.0, qbk_reco_item_s_raw))
        return round(qbk_reco_item_s_clamped, 4)

    def validate_item_stem_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem rest_controller invariants and p_value bounds [10.0, 84.0]."""
        qbk_reco_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_reco_item_s_issues.append("QBK-reco-01: missing item_stem_id")
        if self.p_value_reco < 10.0 or self.p_value_reco > 84.0:
            qbk_reco_item_s_issues.append(f"QBK-reco-01: p_value={self.p_value_reco} outside [10.0, 84.0]")
        if self.question_bank_reco_stage not in QBK_REST_CONTROLLER_STATES:
            qbk_reco_item_s_issues.append(f"QBK-reco-01: invalid stage {self.question_bank_reco_stage}")
        return len(qbk_reco_item_s_issues) == 0, qbk_reco_item_s_issues


class QuestionBankRestControllerItemStemProcessor:
    """REST API Endpoint Controller processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 84
    QBK_ITEM_STEM_FACTOR = 1.79

    def __init__(self):
        self._qbk_reco_item_s_registry: Dict[str, QuestionBankRestControllerItemStemRecord] = {}
        self._qbk_reco_item_s_audit: List[str] = []

    def upsert_item_stem_reco(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankRestControllerItemStemRecord:
        """Create or update ItemStem record with p_value in rest_controller."""
        qbk_reco_item_s_rec = QuestionBankRestControllerItemStemRecord(
            item_stem_id=rec_id,
            question_bank_reco_stage=stage,
            p_value_reco=float(value),
        )
        self._qbk_reco_item_s_registry[rec_id] = qbk_reco_item_s_rec
        self._qbk_reco_item_s_audit.append(f"QBK:reco:ItemStem:{rec_id}={value:.2f}")
        return qbk_reco_item_s_rec

    def entropy_item_stem_buckets(self, qbk_reco_item_s_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ItemStem."""
        if not qbk_reco_item_s_points:
            return {"entity": "ItemStem", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        qbk_reco_item_s_lo, qbk_reco_item_s_hi = min(qbk_reco_item_s_points), max(qbk_reco_item_s_points)
        qbk_reco_item_s_span = (qbk_reco_item_s_hi - qbk_reco_item_s_lo) or 1.0
        qbk_reco_item_s_hist = [0] * bins
        for qbk_reco_item_s_p in qbk_reco_item_s_points:
            qbk_reco_item_s_bi = min(bins - 1, int(((qbk_reco_item_s_p - qbk_reco_item_s_lo) / qbk_reco_item_s_span) * bins))
            qbk_reco_item_s_hist[qbk_reco_item_s_bi] += 1
        qbk_reco_item_s_tot = float(len(qbk_reco_item_s_points))
        qbk_reco_item_s_ent = -sum((c / qbk_reco_item_s_tot) * math.log2(c / qbk_reco_item_s_tot) for c in qbk_reco_item_s_hist if c > 0)
        return {
            "entity": "ItemStem",
            "bins": qbk_reco_item_s_hist,
            "entropy": round(qbk_reco_item_s_ent, 4),
        }

    def filter_item_stem_above_reco(self, min_p_value: float = 10.0) -> List[QuestionBankRestControllerItemStemRecord]:
        """Return ItemStem records in rest_controller where p_value_reco >= threshold."""
        return [r for r in self._qbk_reco_item_s_registry.values() if r.p_value_reco >= min_p_value]

    def export_item_stem_snapshot_reco(self) -> str:
        """Serialize ItemStem rest_controller registry state as JSON snapshot."""
        qbk_reco_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_reco_stage,
                "p_value": r.p_value_reco,
                "score": r.compute_item_stem_score_reco(),
            }
            for r in self._qbk_reco_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "rest_controller", "entity": "ItemStem", "rows": qbk_reco_item_s_rows}, indent=2)

@dataclass
class QuestionBankRestControllerQtiEnvelopeRecord:
    """REST API Endpoint Controller record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_reco_stage: str = "CALIBRATED"
    discrimination_reco: float = 23.0
    qbk_reco_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "reco", "qti_envelope"])
    qbk_reco_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_reco(self, weight: float = 1.11) -> float:
        """Evaluate reco weighted discrimination score for QtiEnvelope."""
        qbk_reco_qti_en_raw = (self.discrimination_reco * weight) + 2.0
        qbk_reco_qti_en_clamped = max(21.0, min(113.0, qbk_reco_qti_en_raw))
        return round(qbk_reco_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope rest_controller invariants and discrimination bounds [21.0, 113.0]."""
        qbk_reco_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_reco_qti_en_issues.append("QBK-reco-02: missing qti_envelope_id")
        if self.discrimination_reco < 21.0 or self.discrimination_reco > 113.0:
            qbk_reco_qti_en_issues.append(f"QBK-reco-02: discrimination={self.discrimination_reco} outside [21.0, 113.0]")
        if self.question_bank_reco_stage not in QBK_REST_CONTROLLER_STATES:
            qbk_reco_qti_en_issues.append(f"QBK-reco-02: invalid stage {self.question_bank_reco_stage}")
        return len(qbk_reco_qti_en_issues) == 0, qbk_reco_qti_en_issues


class QuestionBankRestControllerQtiEnvelopeProcessor:
    """REST API Endpoint Controller processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 113
    QBK_QTI_ENVELOPE_FACTOR = 1.11

    def __init__(self):
        self._qbk_reco_qti_en_registry: Dict[str, QuestionBankRestControllerQtiEnvelopeRecord] = {}
        self._qbk_reco_qti_en_audit: List[str] = []

    def upsert_qti_envelope_reco(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankRestControllerQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in rest_controller."""
        qbk_reco_qti_en_rec = QuestionBankRestControllerQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_reco_stage=stage,
            discrimination_reco=float(value),
        )
        self._qbk_reco_qti_en_registry[rec_id] = qbk_reco_qti_en_rec
        self._qbk_reco_qti_en_audit.append(f"QBK:reco:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_reco_qti_en_rec

    def evaluate_qti_envelope_cohort(self, qbk_reco_qti_en_samples: List[float]) -> Dict[str, Any]:
        """Compute QtiEnvelope cohort dispersion and z-score outlier count."""
        if not qbk_reco_qti_en_samples:
            return {"entity": "QtiEnvelope", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_reco_qti_en_scaled = [round((v * self.QBK_QTI_ENVELOPE_FACTOR) + 2.0, 4) for v in qbk_reco_qti_en_samples]
        qbk_reco_qti_en_n = len(qbk_reco_qti_en_scaled)
        qbk_reco_qti_en_mean = sum(qbk_reco_qti_en_scaled) / float(qbk_reco_qti_en_n)
        qbk_reco_qti_en_var = sum((x - qbk_reco_qti_en_mean) ** 2 for x in qbk_reco_qti_en_scaled) / float(qbk_reco_qti_en_n)
        qbk_reco_qti_en_std = math.sqrt(qbk_reco_qti_en_var) or 1e-6
        qbk_reco_qti_en_outliers = sum(1 for x in qbk_reco_qti_en_scaled if abs(x - qbk_reco_qti_en_mean) > 2.0 * qbk_reco_qti_en_std)
        return {
            "entity": "QtiEnvelope",
            "metric": "discrimination",
            "count": qbk_reco_qti_en_n,
            "mean": round(qbk_reco_qti_en_mean, 4),
            "std_dev": round(qbk_reco_qti_en_std, 4),
            "outliers": qbk_reco_qti_en_outliers,
        }

    def filter_qti_envelope_above_reco(self, min_discrimination: float = 24.5) -> List[QuestionBankRestControllerQtiEnvelopeRecord]:
        """Return QtiEnvelope records in rest_controller where discrimination_reco >= threshold."""
        return [r for r in self._qbk_reco_qti_en_registry.values() if r.discrimination_reco >= min_discrimination]

    def export_qti_envelope_snapshot_reco(self) -> str:
        """Serialize QtiEnvelope rest_controller registry state as JSON snapshot."""
        qbk_reco_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_reco_stage,
                "discrimination": r.discrimination_reco,
                "score": r.compute_qti_envelope_score_reco(),
            }
            for r in self._qbk_reco_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "rest_controller", "entity": "QtiEnvelope", "rows": qbk_reco_qti_en_rows}, indent=2)

@dataclass
class QuestionBankRestControllerAikenBlockRecord:
    """REST API Endpoint Controller record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_reco_stage: str = "ACTIVE"
    guess_param_reco: float = 9.5
    qbk_reco_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "reco", "aiken_block"])
    qbk_reco_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_reco(self, weight: float = 1.28) -> float:
        """Evaluate reco weighted guess_param score for AikenBlock."""
        qbk_reco_aiken__raw = (self.guess_param_reco * weight) + 2.5
        qbk_reco_aiken__clamped = max(7.0, min(142.0, qbk_reco_aiken__raw))
        return round(qbk_reco_aiken__clamped, 4)

    def validate_aiken_block_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock rest_controller invariants and guess_param bounds [7.0, 142.0]."""
        qbk_reco_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_reco_aiken__issues.append("QBK-reco-03: missing aiken_block_id")
        if self.guess_param_reco < 7.0 or self.guess_param_reco > 142.0:
            qbk_reco_aiken__issues.append(f"QBK-reco-03: guess_param={self.guess_param_reco} outside [7.0, 142.0]")
        if self.question_bank_reco_stage not in QBK_REST_CONTROLLER_STATES:
            qbk_reco_aiken__issues.append(f"QBK-reco-03: invalid stage {self.question_bank_reco_stage}")
        return len(qbk_reco_aiken__issues) == 0, qbk_reco_aiken__issues


class QuestionBankRestControllerAikenBlockProcessor:
    """REST API Endpoint Controller processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 142
    QBK_AIKEN_BLOCK_FACTOR = 1.28

    def __init__(self):
        self._qbk_reco_aiken__registry: Dict[str, QuestionBankRestControllerAikenBlockRecord] = {}
        self._qbk_reco_aiken__audit: List[str] = []

    def upsert_aiken_block_reco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankRestControllerAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in rest_controller."""
        qbk_reco_aiken__rec = QuestionBankRestControllerAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_reco_stage=stage,
            guess_param_reco=float(value),
        )
        self._qbk_reco_aiken__registry[rec_id] = qbk_reco_aiken__rec
        self._qbk_reco_aiken__audit.append(f"QBK:reco:AikenBlock:{rec_id}={value:.2f}")
        return qbk_reco_aiken__rec

    def smooth_aiken_block_series(self, qbk_reco_aiken__series: List[float], alpha: float = 0.51) -> Dict[str, Any]:
        """Apply exponential smoothing over AikenBlock guess_param time series."""
        if not qbk_reco_aiken__series:
            return {"entity": "AikenBlock", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        qbk_reco_aiken__ema = qbk_reco_aiken__series[0] * self.QBK_AIKEN_BLOCK_FACTOR
        qbk_reco_aiken__prev = qbk_reco_aiken__ema
        for qbk_reco_aiken__pt in qbk_reco_aiken__series[1:]:
            qbk_reco_aiken__prev = qbk_reco_aiken__ema
            qbk_reco_aiken__adj = (qbk_reco_aiken__pt * self.QBK_AIKEN_BLOCK_FACTOR) + 2.5
            qbk_reco_aiken__ema = (alpha * qbk_reco_aiken__adj) + ((1.0 - alpha) * qbk_reco_aiken__ema)
        return {
            "entity": "AikenBlock",
            "metric": "guess_param",
            "ema": round(qbk_reco_aiken__ema, 4),
            "slope": round(qbk_reco_aiken__ema - qbk_reco_aiken__prev, 4),
        }

    def filter_aiken_block_above_reco(self, min_guess_param: float = 14.0) -> List[QuestionBankRestControllerAikenBlockRecord]:
        """Return AikenBlock records in rest_controller where guess_param_reco >= threshold."""
        return [r for r in self._qbk_reco_aiken__registry.values() if r.guess_param_reco >= min_guess_param]

    def export_aiken_block_snapshot_reco(self) -> str:
        """Serialize AikenBlock rest_controller registry state as JSON snapshot."""
        qbk_reco_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_reco_stage,
                "guess_param": r.guess_param_reco,
                "score": r.compute_aiken_block_score_reco(),
            }
            for r in self._qbk_reco_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "rest_controller", "entity": "AikenBlock", "rows": qbk_reco_aiken__rows}, indent=2)

@dataclass
class QuestionBankRestControllerBloomTagRecord:
    """REST API Endpoint Controller record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_reco_stage: str = "RETIRED"
    exposure_cnt_reco: float = 21.0
    qbk_reco_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "reco", "bloom_tag"])
    qbk_reco_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_reco(self, weight: float = 1.45) -> float:
        """Evaluate reco weighted exposure_cnt score for BloomTag."""
        qbk_reco_bloom__raw = (self.exposure_cnt_reco * weight) + 3.0
        qbk_reco_bloom__clamped = max(18.0, min(171.0, qbk_reco_bloom__raw))
        return round(qbk_reco_bloom__clamped, 4)

    def validate_bloom_tag_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag rest_controller invariants and exposure_cnt bounds [18.0, 171.0]."""
        qbk_reco_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_reco_bloom__issues.append("QBK-reco-04: missing bloom_tag_id")
        if self.exposure_cnt_reco < 18.0 or self.exposure_cnt_reco > 171.0:
            qbk_reco_bloom__issues.append(f"QBK-reco-04: exposure_cnt={self.exposure_cnt_reco} outside [18.0, 171.0]")
        if self.question_bank_reco_stage not in QBK_REST_CONTROLLER_STATES:
            qbk_reco_bloom__issues.append(f"QBK-reco-04: invalid stage {self.question_bank_reco_stage}")
        return len(qbk_reco_bloom__issues) == 0, qbk_reco_bloom__issues


class QuestionBankRestControllerBloomTagProcessor:
    """REST API Endpoint Controller processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 171
    QBK_BLOOM_TAG_FACTOR = 1.45

    def __init__(self):
        self._qbk_reco_bloom__registry: Dict[str, QuestionBankRestControllerBloomTagRecord] = {}
        self._qbk_reco_bloom__audit: List[str] = []

    def upsert_bloom_tag_reco(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankRestControllerBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in rest_controller."""
        qbk_reco_bloom__rec = QuestionBankRestControllerBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_reco_stage=stage,
            exposure_cnt_reco=float(value),
        )
        self._qbk_reco_bloom__registry[rec_id] = qbk_reco_bloom__rec
        self._qbk_reco_bloom__audit.append(f"QBK:reco:BloomTag:{rec_id}={value:.2f}")
        return qbk_reco_bloom__rec

    def quantiles_bloom_tag_band(self, qbk_reco_bloom__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BloomTag exposure_cnt."""
        if not qbk_reco_bloom__values:
            return {"entity": "BloomTag", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_reco_bloom__sorted = sorted(round(v * self.QBK_BLOOM_TAG_FACTOR + 3.0, 4) for v in qbk_reco_bloom__values)
        qbk_reco_bloom__k = len(qbk_reco_bloom__sorted) - 1
        qbk_reco_bloom__p25 = qbk_reco_bloom__sorted[int(0.25 * qbk_reco_bloom__k)]
        qbk_reco_bloom__p50 = qbk_reco_bloom__sorted[int(0.50 * qbk_reco_bloom__k)]
        qbk_reco_bloom__p90 = qbk_reco_bloom__sorted[int(0.90 * qbk_reco_bloom__k)]
        return {
            "entity": "BloomTag",
            "metric": "exposure_cnt",
            "p25": qbk_reco_bloom__p25,
            "p50": qbk_reco_bloom__p50,
            "p90": qbk_reco_bloom__p90,
        }

    def filter_bloom_tag_above_reco(self, min_exposure_cnt: float = 28.5) -> List[QuestionBankRestControllerBloomTagRecord]:
        """Return BloomTag records in rest_controller where exposure_cnt_reco >= threshold."""
        return [r for r in self._qbk_reco_bloom__registry.values() if r.exposure_cnt_reco >= min_exposure_cnt]

    def export_bloom_tag_snapshot_reco(self) -> str:
        """Serialize BloomTag rest_controller registry state as JSON snapshot."""
        qbk_reco_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_reco_stage,
                "exposure_cnt": r.exposure_cnt_reco,
                "score": r.compute_bloom_tag_score_reco(),
            }
            for r in self._qbk_reco_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "rest_controller", "entity": "BloomTag", "rows": qbk_reco_bloom__rows}, indent=2)

@dataclass
class QuestionBankRestControllerDistractorStatRecord:
    """REST API Endpoint Controller record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_reco_stage: str = "AUTHORED"
    p_value_reco: float = 7.5
    qbk_reco_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "reco", "distractor_stat"])
    qbk_reco_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_reco(self, weight: float = 1.62) -> float:
        """Evaluate reco weighted p_value score for DistractorStat."""
        qbk_reco_distra_raw = (self.p_value_reco * weight) + 3.5
        qbk_reco_distra_clamped = max(4.0, min(50.0, qbk_reco_distra_raw))
        return round(qbk_reco_distra_clamped, 4)

    def validate_distractor_stat_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat rest_controller invariants and p_value bounds [4.0, 50.0]."""
        qbk_reco_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_reco_distra_issues.append("QBK-reco-05: missing distractor_stat_id")
        if self.p_value_reco < 4.0 or self.p_value_reco > 50.0:
            qbk_reco_distra_issues.append(f"QBK-reco-05: p_value={self.p_value_reco} outside [4.0, 50.0]")
        if self.question_bank_reco_stage not in QBK_REST_CONTROLLER_STATES:
            qbk_reco_distra_issues.append(f"QBK-reco-05: invalid stage {self.question_bank_reco_stage}")
        return len(qbk_reco_distra_issues) == 0, qbk_reco_distra_issues


class QuestionBankRestControllerDistractorStatProcessor:
    """REST API Endpoint Controller processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 50
    QBK_DISTRACTOR_STAT_FACTOR = 1.62

    def __init__(self):
        self._qbk_reco_distra_registry: Dict[str, QuestionBankRestControllerDistractorStatRecord] = {}
        self._qbk_reco_distra_audit: List[str] = []

    def upsert_distractor_stat_reco(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankRestControllerDistractorStatRecord:
        """Create or update DistractorStat record with p_value in rest_controller."""
        qbk_reco_distra_rec = QuestionBankRestControllerDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_reco_stage=stage,
            p_value_reco=float(value),
        )
        self._qbk_reco_distra_registry[rec_id] = qbk_reco_distra_rec
        self._qbk_reco_distra_audit.append(f"QBK:reco:DistractorStat:{rec_id}={value:.2f}")
        return qbk_reco_distra_rec

    def audit_distractor_stat_drift(self, qbk_reco_distra_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DistractorStat threshold drift and integrity digest."""
        qbk_reco_distra_breaches = [x for x in qbk_reco_distra_obs if x < 4.0 or x > 50.0]
        qbk_reco_distra_digest_src = f"QBK:reco:DistractorStat:{len(qbk_reco_distra_obs)}:{len(qbk_reco_distra_breaches)}"
        qbk_reco_distra_digest = hashlib.sha256(qbk_reco_distra_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_reco_distra_ratio = round(len(qbk_reco_distra_breaches) / float(len(qbk_reco_distra_obs)), 4) if qbk_reco_distra_obs else 0.0
        return {
            "entity": "DistractorStat",
            "total": len(qbk_reco_distra_obs),
            "breaches": len(qbk_reco_distra_breaches),
            "breach_ratio": qbk_reco_distra_ratio,
            "digest": qbk_reco_distra_digest,
        }

    def filter_distractor_stat_above_reco(self, min_p_value: float = 18.0) -> List[QuestionBankRestControllerDistractorStatRecord]:
        """Return DistractorStat records in rest_controller where p_value_reco >= threshold."""
        return [r for r in self._qbk_reco_distra_registry.values() if r.p_value_reco >= min_p_value]

    def export_distractor_stat_snapshot_reco(self) -> str:
        """Serialize DistractorStat rest_controller registry state as JSON snapshot."""
        qbk_reco_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_reco_stage,
                "p_value": r.p_value_reco,
                "score": r.compute_distractor_stat_score_reco(),
            }
            for r in self._qbk_reco_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "rest_controller", "entity": "DistractorStat", "rows": qbk_reco_distra_rows}, indent=2)

@dataclass
class QuestionBankRestControllerDifficultyParamRecord:
    """REST API Endpoint Controller record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_reco_stage: str = "CALIBRATED"
    discrimination_reco: float = 19.0
    qbk_reco_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "reco", "difficulty_param"])
    qbk_reco_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_reco(self, weight: float = 1.79) -> float:
        """Evaluate reco weighted discrimination score for DifficultyParam."""
        qbk_reco_diffic_raw = (self.discrimination_reco * weight) + 4.0
        qbk_reco_diffic_clamped = max(15.0, min(79.0, qbk_reco_diffic_raw))
        return round(qbk_reco_diffic_clamped, 4)

    def validate_difficulty_param_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam rest_controller invariants and discrimination bounds [15.0, 79.0]."""
        qbk_reco_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_reco_diffic_issues.append("QBK-reco-06: missing difficulty_param_id")
        if self.discrimination_reco < 15.0 or self.discrimination_reco > 79.0:
            qbk_reco_diffic_issues.append(f"QBK-reco-06: discrimination={self.discrimination_reco} outside [15.0, 79.0]")
        if self.question_bank_reco_stage not in QBK_REST_CONTROLLER_STATES:
            qbk_reco_diffic_issues.append(f"QBK-reco-06: invalid stage {self.question_bank_reco_stage}")
        return len(qbk_reco_diffic_issues) == 0, qbk_reco_diffic_issues


class QuestionBankRestControllerDifficultyParamProcessor:
    """REST API Endpoint Controller processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 79
    QBK_DIFFICULTY_PARAM_FACTOR = 1.79

    def __init__(self):
        self._qbk_reco_diffic_registry: Dict[str, QuestionBankRestControllerDifficultyParamRecord] = {}
        self._qbk_reco_diffic_audit: List[str] = []

    def upsert_difficulty_param_reco(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankRestControllerDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in rest_controller."""
        qbk_reco_diffic_rec = QuestionBankRestControllerDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_reco_stage=stage,
            discrimination_reco=float(value),
        )
        self._qbk_reco_diffic_registry[rec_id] = qbk_reco_diffic_rec
        self._qbk_reco_diffic_audit.append(f"QBK:reco:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_reco_diffic_rec

    def entropy_difficulty_param_buckets(self, qbk_reco_diffic_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for DifficultyParam."""
        if not qbk_reco_diffic_points:
            return {"entity": "DifficultyParam", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        qbk_reco_diffic_lo, qbk_reco_diffic_hi = min(qbk_reco_diffic_points), max(qbk_reco_diffic_points)
        qbk_reco_diffic_span = (qbk_reco_diffic_hi - qbk_reco_diffic_lo) or 1.0
        qbk_reco_diffic_hist = [0] * bins
        for qbk_reco_diffic_p in qbk_reco_diffic_points:
            qbk_reco_diffic_bi = min(bins - 1, int(((qbk_reco_diffic_p - qbk_reco_diffic_lo) / qbk_reco_diffic_span) * bins))
            qbk_reco_diffic_hist[qbk_reco_diffic_bi] += 1
        qbk_reco_diffic_tot = float(len(qbk_reco_diffic_points))
        qbk_reco_diffic_ent = -sum((c / qbk_reco_diffic_tot) * math.log2(c / qbk_reco_diffic_tot) for c in qbk_reco_diffic_hist if c > 0)
        return {
            "entity": "DifficultyParam",
            "bins": qbk_reco_diffic_hist,
            "entropy": round(qbk_reco_diffic_ent, 4),
        }

    def filter_difficulty_param_above_reco(self, min_discrimination: float = 32.5) -> List[QuestionBankRestControllerDifficultyParamRecord]:
        """Return DifficultyParam records in rest_controller where discrimination_reco >= threshold."""
        return [r for r in self._qbk_reco_diffic_registry.values() if r.discrimination_reco >= min_discrimination]

    def export_difficulty_param_snapshot_reco(self) -> str:
        """Serialize DifficultyParam rest_controller registry state as JSON snapshot."""
        qbk_reco_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_reco_stage,
                "discrimination": r.discrimination_reco,
                "score": r.compute_difficulty_param_score_reco(),
            }
            for r in self._qbk_reco_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "rest_controller", "entity": "DifficultyParam", "rows": qbk_reco_diffic_rows}, indent=2)
