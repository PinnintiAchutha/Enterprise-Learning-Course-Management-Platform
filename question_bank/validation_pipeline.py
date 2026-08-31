"""Enterprise LMS Question Bank: Business Invariant Validator.

Domain Code: QBK | Module: question_bank.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_VALIDATION_PIPELINE_VERSION = "2.6.9"
QBK_VALIDATION_PIPELINE_SEED = 299
QBK_VALIDATION_PIPELINE_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_VALIDATION_PIPELINE_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankValidationPipelineDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.74
    discrimination: float = 2.45
    guess_param: float = 39.0
    exposure_cnt: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_validation_pipeline_299"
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

class QuestionBankValidationPipelineService:
    """Specialized Business Invariant Validator controller for Question Bank (QBK)."""

    def __init__(self, capacity: int = 399):
        self.capacity = capacity
        self._question_bank_validation_pipeline_items: Dict[str, QuestionBankValidationPipelineDescriptor] = {}
        self._question_bank_validation_pipeline_events: List[str] = []

    def register_item_stem_qbk(self, item: QuestionBankValidationPipelineDescriptor) -> QuestionBankValidationPipelineDescriptor:
        """Register ItemStem descriptor inside Question Bank validation_pipeline."""
        uid = item.question_bank_uid
        self._question_bank_validation_pipeline_items[uid] = item
        self._question_bank_validation_pipeline_events.append(f"QBK:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_qti_envelope_qbk(self) -> Dict[str, Any]:
        """Summarize p_value and discrimination across registered QtiEnvelope records."""
        items = list(self._question_bank_validation_pipeline_items.values())
        if not items:
            return {"domain": "question_bank", "archetype": "validation_pipeline", "count": 0, "p_value_avg": 0.0}
        avg_m0 = sum(getattr(it, "p_value", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "discrimination", 0.0) for it in items) / len(items)
        return {
            "domain": "question_bank",
            "archetype": "validation_pipeline",
            "count": len(items),
            "p_value_avg": round(avg_m0, 4),
            "discrimination_avg": round(avg_m1, 4),
        }

@dataclass
class QuestionBankValidationPipelineItemStemRecord:
    """Business Invariant Validator record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_vapi_stage: str = "AUTHORED"
    p_value_vapi: float = 25.4
    qbk_vapi_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "vapi", "item_stem"])
    qbk_vapi_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_vapi(self, weight: float = 1.44) -> float:
        """Evaluate vapi weighted p_value score for ItemStem."""
        qbk_vapi_item_s_raw = (self.p_value_vapi * weight) + 0.4
        qbk_vapi_item_s_clamped = max(25.0, min(199.0, qbk_vapi_item_s_raw))
        return round(qbk_vapi_item_s_clamped, 4)

    def validate_item_stem_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem validation_pipeline invariants and p_value bounds [25.0, 199.0]."""
        qbk_vapi_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_vapi_item_s_issues.append("QBK-vapi-01: missing item_stem_id")
        if self.p_value_vapi < 25.0 or self.p_value_vapi > 199.0:
            qbk_vapi_item_s_issues.append(f"QBK-vapi-01: p_value={self.p_value_vapi} outside [25.0, 199.0]")
        if self.question_bank_vapi_stage not in QBK_VALIDATION_PIPELINE_STATES:
            qbk_vapi_item_s_issues.append(f"QBK-vapi-01: invalid stage {self.question_bank_vapi_stage}")
        return len(qbk_vapi_item_s_issues) == 0, qbk_vapi_item_s_issues


class QuestionBankValidationPipelineItemStemProcessor:
    """Business Invariant Validator processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 199
    QBK_ITEM_STEM_FACTOR = 1.44

    def __init__(self):
        self._qbk_vapi_item_s_registry: Dict[str, QuestionBankValidationPipelineItemStemRecord] = {}
        self._qbk_vapi_item_s_audit: List[str] = []

    def upsert_item_stem_vapi(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankValidationPipelineItemStemRecord:
        """Create or update ItemStem record with p_value in validation_pipeline."""
        qbk_vapi_item_s_rec = QuestionBankValidationPipelineItemStemRecord(
            item_stem_id=rec_id,
            question_bank_vapi_stage=stage,
            p_value_vapi=float(value),
        )
        self._qbk_vapi_item_s_registry[rec_id] = qbk_vapi_item_s_rec
        self._qbk_vapi_item_s_audit.append(f"QBK:vapi:ItemStem:{rec_id}={value:.2f}")
        return qbk_vapi_item_s_rec

    def entropy_item_stem_buckets(self, qbk_vapi_item_s_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ItemStem."""
        if not qbk_vapi_item_s_points:
            return {"entity": "ItemStem", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        qbk_vapi_item_s_lo, qbk_vapi_item_s_hi = min(qbk_vapi_item_s_points), max(qbk_vapi_item_s_points)
        qbk_vapi_item_s_span = (qbk_vapi_item_s_hi - qbk_vapi_item_s_lo) or 1.0
        qbk_vapi_item_s_hist = [0] * bins
        for qbk_vapi_item_s_p in qbk_vapi_item_s_points:
            qbk_vapi_item_s_bi = min(bins - 1, int(((qbk_vapi_item_s_p - qbk_vapi_item_s_lo) / qbk_vapi_item_s_span) * bins))
            qbk_vapi_item_s_hist[qbk_vapi_item_s_bi] += 1
        qbk_vapi_item_s_tot = float(len(qbk_vapi_item_s_points))
        qbk_vapi_item_s_ent = -sum((c / qbk_vapi_item_s_tot) * math.log2(c / qbk_vapi_item_s_tot) for c in qbk_vapi_item_s_hist if c > 0)
        return {
            "entity": "ItemStem",
            "bins": qbk_vapi_item_s_hist,
            "entropy": round(qbk_vapi_item_s_ent, 4),
        }

    def filter_item_stem_above_vapi(self, min_p_value: float = 25.0) -> List[QuestionBankValidationPipelineItemStemRecord]:
        """Return ItemStem records in validation_pipeline where p_value_vapi >= threshold."""
        return [r for r in self._qbk_vapi_item_s_registry.values() if r.p_value_vapi >= min_p_value]

    def export_item_stem_snapshot_vapi(self) -> str:
        """Serialize ItemStem validation_pipeline registry state as JSON snapshot."""
        qbk_vapi_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_vapi_stage,
                "p_value": r.p_value_vapi,
                "score": r.compute_item_stem_score_vapi(),
            }
            for r in self._qbk_vapi_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "validation_pipeline", "entity": "ItemStem", "rows": qbk_vapi_item_s_rows}, indent=2)

@dataclass
class QuestionBankValidationPipelineQtiEnvelopeRecord:
    """Business Invariant Validator record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_vapi_stage: str = "CALIBRATED"
    discrimination_vapi: float = 13.1
    qbk_vapi_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "vapi", "qti_envelope"])
    qbk_vapi_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_vapi(self, weight: float = 1.61) -> float:
        """Evaluate vapi weighted discrimination score for QtiEnvelope."""
        qbk_vapi_qti_en_raw = (self.discrimination_vapi * weight) + 2.1
        qbk_vapi_qti_en_clamped = max(11.0, min(78.0, qbk_vapi_qti_en_raw))
        return round(qbk_vapi_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope validation_pipeline invariants and discrimination bounds [11.0, 78.0]."""
        qbk_vapi_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_vapi_qti_en_issues.append("QBK-vapi-02: missing qti_envelope_id")
        if self.discrimination_vapi < 11.0 or self.discrimination_vapi > 78.0:
            qbk_vapi_qti_en_issues.append(f"QBK-vapi-02: discrimination={self.discrimination_vapi} outside [11.0, 78.0]")
        if self.question_bank_vapi_stage not in QBK_VALIDATION_PIPELINE_STATES:
            qbk_vapi_qti_en_issues.append(f"QBK-vapi-02: invalid stage {self.question_bank_vapi_stage}")
        return len(qbk_vapi_qti_en_issues) == 0, qbk_vapi_qti_en_issues


class QuestionBankValidationPipelineQtiEnvelopeProcessor:
    """Business Invariant Validator processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 78
    QBK_QTI_ENVELOPE_FACTOR = 1.61

    def __init__(self):
        self._qbk_vapi_qti_en_registry: Dict[str, QuestionBankValidationPipelineQtiEnvelopeRecord] = {}
        self._qbk_vapi_qti_en_audit: List[str] = []

    def upsert_qti_envelope_vapi(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankValidationPipelineQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in validation_pipeline."""
        qbk_vapi_qti_en_rec = QuestionBankValidationPipelineQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_vapi_stage=stage,
            discrimination_vapi=float(value),
        )
        self._qbk_vapi_qti_en_registry[rec_id] = qbk_vapi_qti_en_rec
        self._qbk_vapi_qti_en_audit.append(f"QBK:vapi:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_vapi_qti_en_rec

    def evaluate_qti_envelope_cohort(self, qbk_vapi_qti_en_samples: List[float]) -> Dict[str, Any]:
        """Compute QtiEnvelope cohort dispersion and z-score outlier count."""
        if not qbk_vapi_qti_en_samples:
            return {"entity": "QtiEnvelope", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_vapi_qti_en_scaled = [round((v * self.QBK_QTI_ENVELOPE_FACTOR) + 2.1, 4) for v in qbk_vapi_qti_en_samples]
        qbk_vapi_qti_en_n = len(qbk_vapi_qti_en_scaled)
        qbk_vapi_qti_en_mean = sum(qbk_vapi_qti_en_scaled) / float(qbk_vapi_qti_en_n)
        qbk_vapi_qti_en_var = sum((x - qbk_vapi_qti_en_mean) ** 2 for x in qbk_vapi_qti_en_scaled) / float(qbk_vapi_qti_en_n)
        qbk_vapi_qti_en_std = math.sqrt(qbk_vapi_qti_en_var) or 1e-6
        qbk_vapi_qti_en_outliers = sum(1 for x in qbk_vapi_qti_en_scaled if abs(x - qbk_vapi_qti_en_mean) > 2.0 * qbk_vapi_qti_en_std)
        return {
            "entity": "QtiEnvelope",
            "metric": "discrimination",
            "count": qbk_vapi_qti_en_n,
            "mean": round(qbk_vapi_qti_en_mean, 4),
            "std_dev": round(qbk_vapi_qti_en_std, 4),
            "outliers": qbk_vapi_qti_en_outliers,
        }

    def filter_qti_envelope_above_vapi(self, min_discrimination: float = 14.5) -> List[QuestionBankValidationPipelineQtiEnvelopeRecord]:
        """Return QtiEnvelope records in validation_pipeline where discrimination_vapi >= threshold."""
        return [r for r in self._qbk_vapi_qti_en_registry.values() if r.discrimination_vapi >= min_discrimination]

    def export_qti_envelope_snapshot_vapi(self) -> str:
        """Serialize QtiEnvelope validation_pipeline registry state as JSON snapshot."""
        qbk_vapi_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_vapi_stage,
                "discrimination": r.discrimination_vapi,
                "score": r.compute_qti_envelope_score_vapi(),
            }
            for r in self._qbk_vapi_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "validation_pipeline", "entity": "QtiEnvelope", "rows": qbk_vapi_qti_en_rows}, indent=2)

@dataclass
class QuestionBankValidationPipelineAikenBlockRecord:
    """Business Invariant Validator record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_vapi_stage: str = "ACTIVE"
    guess_param_vapi: float = 25.8
    qbk_vapi_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "vapi", "aiken_block"])
    qbk_vapi_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_vapi(self, weight: float = 1.78) -> float:
        """Evaluate vapi weighted guess_param score for AikenBlock."""
        qbk_vapi_aiken__raw = (self.guess_param_vapi * weight) + 3.8
        qbk_vapi_aiken__clamped = max(22.0, min(107.0, qbk_vapi_aiken__raw))
        return round(qbk_vapi_aiken__clamped, 4)

    def validate_aiken_block_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock validation_pipeline invariants and guess_param bounds [22.0, 107.0]."""
        qbk_vapi_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_vapi_aiken__issues.append("QBK-vapi-03: missing aiken_block_id")
        if self.guess_param_vapi < 22.0 or self.guess_param_vapi > 107.0:
            qbk_vapi_aiken__issues.append(f"QBK-vapi-03: guess_param={self.guess_param_vapi} outside [22.0, 107.0]")
        if self.question_bank_vapi_stage not in QBK_VALIDATION_PIPELINE_STATES:
            qbk_vapi_aiken__issues.append(f"QBK-vapi-03: invalid stage {self.question_bank_vapi_stage}")
        return len(qbk_vapi_aiken__issues) == 0, qbk_vapi_aiken__issues


class QuestionBankValidationPipelineAikenBlockProcessor:
    """Business Invariant Validator processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 107
    QBK_AIKEN_BLOCK_FACTOR = 1.78

    def __init__(self):
        self._qbk_vapi_aiken__registry: Dict[str, QuestionBankValidationPipelineAikenBlockRecord] = {}
        self._qbk_vapi_aiken__audit: List[str] = []

    def upsert_aiken_block_vapi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankValidationPipelineAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in validation_pipeline."""
        qbk_vapi_aiken__rec = QuestionBankValidationPipelineAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_vapi_stage=stage,
            guess_param_vapi=float(value),
        )
        self._qbk_vapi_aiken__registry[rec_id] = qbk_vapi_aiken__rec
        self._qbk_vapi_aiken__audit.append(f"QBK:vapi:AikenBlock:{rec_id}={value:.2f}")
        return qbk_vapi_aiken__rec

    def smooth_aiken_block_series(self, qbk_vapi_aiken__series: List[float], alpha: float = 0.16) -> Dict[str, Any]:
        """Apply exponential smoothing over AikenBlock guess_param time series."""
        if not qbk_vapi_aiken__series:
            return {"entity": "AikenBlock", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        qbk_vapi_aiken__ema = qbk_vapi_aiken__series[0] * self.QBK_AIKEN_BLOCK_FACTOR
        qbk_vapi_aiken__prev = qbk_vapi_aiken__ema
        for qbk_vapi_aiken__pt in qbk_vapi_aiken__series[1:]:
            qbk_vapi_aiken__prev = qbk_vapi_aiken__ema
            qbk_vapi_aiken__adj = (qbk_vapi_aiken__pt * self.QBK_AIKEN_BLOCK_FACTOR) + 3.8
            qbk_vapi_aiken__ema = (alpha * qbk_vapi_aiken__adj) + ((1.0 - alpha) * qbk_vapi_aiken__ema)
        return {
            "entity": "AikenBlock",
            "metric": "guess_param",
            "ema": round(qbk_vapi_aiken__ema, 4),
            "slope": round(qbk_vapi_aiken__ema - qbk_vapi_aiken__prev, 4),
        }

    def filter_aiken_block_above_vapi(self, min_guess_param: float = 29.0) -> List[QuestionBankValidationPipelineAikenBlockRecord]:
        """Return AikenBlock records in validation_pipeline where guess_param_vapi >= threshold."""
        return [r for r in self._qbk_vapi_aiken__registry.values() if r.guess_param_vapi >= min_guess_param]

    def export_aiken_block_snapshot_vapi(self) -> str:
        """Serialize AikenBlock validation_pipeline registry state as JSON snapshot."""
        qbk_vapi_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_vapi_stage,
                "guess_param": r.guess_param_vapi,
                "score": r.compute_aiken_block_score_vapi(),
            }
            for r in self._qbk_vapi_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "validation_pipeline", "entity": "AikenBlock", "rows": qbk_vapi_aiken__rows}, indent=2)

@dataclass
class QuestionBankValidationPipelineBloomTagRecord:
    """Business Invariant Validator record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_vapi_stage: str = "RETIRED"
    exposure_cnt_vapi: float = 8.8
    qbk_vapi_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "vapi", "bloom_tag"])
    qbk_vapi_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_vapi(self, weight: float = 1.1) -> float:
        """Evaluate vapi weighted exposure_cnt score for BloomTag."""
        qbk_vapi_bloom__raw = (self.exposure_cnt_vapi * weight) + 0.8
        qbk_vapi_bloom__clamped = max(8.0, min(136.0, qbk_vapi_bloom__raw))
        return round(qbk_vapi_bloom__clamped, 4)

    def validate_bloom_tag_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag validation_pipeline invariants and exposure_cnt bounds [8.0, 136.0]."""
        qbk_vapi_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_vapi_bloom__issues.append("QBK-vapi-04: missing bloom_tag_id")
        if self.exposure_cnt_vapi < 8.0 or self.exposure_cnt_vapi > 136.0:
            qbk_vapi_bloom__issues.append(f"QBK-vapi-04: exposure_cnt={self.exposure_cnt_vapi} outside [8.0, 136.0]")
        if self.question_bank_vapi_stage not in QBK_VALIDATION_PIPELINE_STATES:
            qbk_vapi_bloom__issues.append(f"QBK-vapi-04: invalid stage {self.question_bank_vapi_stage}")
        return len(qbk_vapi_bloom__issues) == 0, qbk_vapi_bloom__issues


class QuestionBankValidationPipelineBloomTagProcessor:
    """Business Invariant Validator processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 136
    QBK_BLOOM_TAG_FACTOR = 1.1

    def __init__(self):
        self._qbk_vapi_bloom__registry: Dict[str, QuestionBankValidationPipelineBloomTagRecord] = {}
        self._qbk_vapi_bloom__audit: List[str] = []

    def upsert_bloom_tag_vapi(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankValidationPipelineBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in validation_pipeline."""
        qbk_vapi_bloom__rec = QuestionBankValidationPipelineBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_vapi_stage=stage,
            exposure_cnt_vapi=float(value),
        )
        self._qbk_vapi_bloom__registry[rec_id] = qbk_vapi_bloom__rec
        self._qbk_vapi_bloom__audit.append(f"QBK:vapi:BloomTag:{rec_id}={value:.2f}")
        return qbk_vapi_bloom__rec

    def quantiles_bloom_tag_band(self, qbk_vapi_bloom__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BloomTag exposure_cnt."""
        if not qbk_vapi_bloom__values:
            return {"entity": "BloomTag", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_vapi_bloom__sorted = sorted(round(v * self.QBK_BLOOM_TAG_FACTOR + 0.8, 4) for v in qbk_vapi_bloom__values)
        qbk_vapi_bloom__k = len(qbk_vapi_bloom__sorted) - 1
        qbk_vapi_bloom__p25 = qbk_vapi_bloom__sorted[int(0.25 * qbk_vapi_bloom__k)]
        qbk_vapi_bloom__p50 = qbk_vapi_bloom__sorted[int(0.50 * qbk_vapi_bloom__k)]
        qbk_vapi_bloom__p90 = qbk_vapi_bloom__sorted[int(0.90 * qbk_vapi_bloom__k)]
        return {
            "entity": "BloomTag",
            "metric": "exposure_cnt",
            "p25": qbk_vapi_bloom__p25,
            "p50": qbk_vapi_bloom__p50,
            "p90": qbk_vapi_bloom__p90,
        }

    def filter_bloom_tag_above_vapi(self, min_exposure_cnt: float = 18.5) -> List[QuestionBankValidationPipelineBloomTagRecord]:
        """Return BloomTag records in validation_pipeline where exposure_cnt_vapi >= threshold."""
        return [r for r in self._qbk_vapi_bloom__registry.values() if r.exposure_cnt_vapi >= min_exposure_cnt]

    def export_bloom_tag_snapshot_vapi(self) -> str:
        """Serialize BloomTag validation_pipeline registry state as JSON snapshot."""
        qbk_vapi_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_vapi_stage,
                "exposure_cnt": r.exposure_cnt_vapi,
                "score": r.compute_bloom_tag_score_vapi(),
            }
            for r in self._qbk_vapi_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "validation_pipeline", "entity": "BloomTag", "rows": qbk_vapi_bloom__rows}, indent=2)

@dataclass
class QuestionBankValidationPipelineDistractorStatRecord:
    """Business Invariant Validator record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_vapi_stage: str = "AUTHORED"
    p_value_vapi: float = 21.5
    qbk_vapi_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "vapi", "distractor_stat"])
    qbk_vapi_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_vapi(self, weight: float = 1.27) -> float:
        """Evaluate vapi weighted p_value score for DistractorStat."""
        qbk_vapi_distra_raw = (self.p_value_vapi * weight) + 2.5
        qbk_vapi_distra_clamped = max(19.0, min(165.0, qbk_vapi_distra_raw))
        return round(qbk_vapi_distra_clamped, 4)

    def validate_distractor_stat_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat validation_pipeline invariants and p_value bounds [19.0, 165.0]."""
        qbk_vapi_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_vapi_distra_issues.append("QBK-vapi-05: missing distractor_stat_id")
        if self.p_value_vapi < 19.0 or self.p_value_vapi > 165.0:
            qbk_vapi_distra_issues.append(f"QBK-vapi-05: p_value={self.p_value_vapi} outside [19.0, 165.0]")
        if self.question_bank_vapi_stage not in QBK_VALIDATION_PIPELINE_STATES:
            qbk_vapi_distra_issues.append(f"QBK-vapi-05: invalid stage {self.question_bank_vapi_stage}")
        return len(qbk_vapi_distra_issues) == 0, qbk_vapi_distra_issues


class QuestionBankValidationPipelineDistractorStatProcessor:
    """Business Invariant Validator processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 165
    QBK_DISTRACTOR_STAT_FACTOR = 1.27

    def __init__(self):
        self._qbk_vapi_distra_registry: Dict[str, QuestionBankValidationPipelineDistractorStatRecord] = {}
        self._qbk_vapi_distra_audit: List[str] = []

    def upsert_distractor_stat_vapi(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankValidationPipelineDistractorStatRecord:
        """Create or update DistractorStat record with p_value in validation_pipeline."""
        qbk_vapi_distra_rec = QuestionBankValidationPipelineDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_vapi_stage=stage,
            p_value_vapi=float(value),
        )
        self._qbk_vapi_distra_registry[rec_id] = qbk_vapi_distra_rec
        self._qbk_vapi_distra_audit.append(f"QBK:vapi:DistractorStat:{rec_id}={value:.2f}")
        return qbk_vapi_distra_rec

    def audit_distractor_stat_drift(self, qbk_vapi_distra_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DistractorStat threshold drift and integrity digest."""
        qbk_vapi_distra_breaches = [x for x in qbk_vapi_distra_obs if x < 19.0 or x > 165.0]
        qbk_vapi_distra_digest_src = f"QBK:vapi:DistractorStat:{len(qbk_vapi_distra_obs)}:{len(qbk_vapi_distra_breaches)}"
        qbk_vapi_distra_digest = hashlib.sha256(qbk_vapi_distra_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_vapi_distra_ratio = round(len(qbk_vapi_distra_breaches) / float(len(qbk_vapi_distra_obs)), 4) if qbk_vapi_distra_obs else 0.0
        return {
            "entity": "DistractorStat",
            "total": len(qbk_vapi_distra_obs),
            "breaches": len(qbk_vapi_distra_breaches),
            "breach_ratio": qbk_vapi_distra_ratio,
            "digest": qbk_vapi_distra_digest,
        }

    def filter_distractor_stat_above_vapi(self, min_p_value: float = 33.0) -> List[QuestionBankValidationPipelineDistractorStatRecord]:
        """Return DistractorStat records in validation_pipeline where p_value_vapi >= threshold."""
        return [r for r in self._qbk_vapi_distra_registry.values() if r.p_value_vapi >= min_p_value]

    def export_distractor_stat_snapshot_vapi(self) -> str:
        """Serialize DistractorStat validation_pipeline registry state as JSON snapshot."""
        qbk_vapi_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_vapi_stage,
                "p_value": r.p_value_vapi,
                "score": r.compute_distractor_stat_score_vapi(),
            }
            for r in self._qbk_vapi_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "validation_pipeline", "entity": "DistractorStat", "rows": qbk_vapi_distra_rows}, indent=2)

@dataclass
class QuestionBankValidationPipelineDifficultyParamRecord:
    """Business Invariant Validator record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_vapi_stage: str = "CALIBRATED"
    discrimination_vapi: float = 9.2
    qbk_vapi_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "vapi", "difficulty_param"])
    qbk_vapi_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_vapi(self, weight: float = 1.44) -> float:
        """Evaluate vapi weighted discrimination score for DifficultyParam."""
        qbk_vapi_diffic_raw = (self.discrimination_vapi * weight) + 4.2
        qbk_vapi_diffic_clamped = max(5.0, min(194.0, qbk_vapi_diffic_raw))
        return round(qbk_vapi_diffic_clamped, 4)

    def validate_difficulty_param_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam validation_pipeline invariants and discrimination bounds [5.0, 194.0]."""
        qbk_vapi_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_vapi_diffic_issues.append("QBK-vapi-06: missing difficulty_param_id")
        if self.discrimination_vapi < 5.0 or self.discrimination_vapi > 194.0:
            qbk_vapi_diffic_issues.append(f"QBK-vapi-06: discrimination={self.discrimination_vapi} outside [5.0, 194.0]")
        if self.question_bank_vapi_stage not in QBK_VALIDATION_PIPELINE_STATES:
            qbk_vapi_diffic_issues.append(f"QBK-vapi-06: invalid stage {self.question_bank_vapi_stage}")
        return len(qbk_vapi_diffic_issues) == 0, qbk_vapi_diffic_issues


class QuestionBankValidationPipelineDifficultyParamProcessor:
    """Business Invariant Validator processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 194
    QBK_DIFFICULTY_PARAM_FACTOR = 1.44

    def __init__(self):
        self._qbk_vapi_diffic_registry: Dict[str, QuestionBankValidationPipelineDifficultyParamRecord] = {}
        self._qbk_vapi_diffic_audit: List[str] = []

    def upsert_difficulty_param_vapi(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankValidationPipelineDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in validation_pipeline."""
        qbk_vapi_diffic_rec = QuestionBankValidationPipelineDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_vapi_stage=stage,
            discrimination_vapi=float(value),
        )
        self._qbk_vapi_diffic_registry[rec_id] = qbk_vapi_diffic_rec
        self._qbk_vapi_diffic_audit.append(f"QBK:vapi:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_vapi_diffic_rec

    def entropy_difficulty_param_buckets(self, qbk_vapi_diffic_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for DifficultyParam."""
        if not qbk_vapi_diffic_points:
            return {"entity": "DifficultyParam", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        qbk_vapi_diffic_lo, qbk_vapi_diffic_hi = min(qbk_vapi_diffic_points), max(qbk_vapi_diffic_points)
        qbk_vapi_diffic_span = (qbk_vapi_diffic_hi - qbk_vapi_diffic_lo) or 1.0
        qbk_vapi_diffic_hist = [0] * bins
        for qbk_vapi_diffic_p in qbk_vapi_diffic_points:
            qbk_vapi_diffic_bi = min(bins - 1, int(((qbk_vapi_diffic_p - qbk_vapi_diffic_lo) / qbk_vapi_diffic_span) * bins))
            qbk_vapi_diffic_hist[qbk_vapi_diffic_bi] += 1
        qbk_vapi_diffic_tot = float(len(qbk_vapi_diffic_points))
        qbk_vapi_diffic_ent = -sum((c / qbk_vapi_diffic_tot) * math.log2(c / qbk_vapi_diffic_tot) for c in qbk_vapi_diffic_hist if c > 0)
        return {
            "entity": "DifficultyParam",
            "bins": qbk_vapi_diffic_hist,
            "entropy": round(qbk_vapi_diffic_ent, 4),
        }

    def filter_difficulty_param_above_vapi(self, min_discrimination: float = 22.5) -> List[QuestionBankValidationPipelineDifficultyParamRecord]:
        """Return DifficultyParam records in validation_pipeline where discrimination_vapi >= threshold."""
        return [r for r in self._qbk_vapi_diffic_registry.values() if r.discrimination_vapi >= min_discrimination]

    def export_difficulty_param_snapshot_vapi(self) -> str:
        """Serialize DifficultyParam validation_pipeline registry state as JSON snapshot."""
        qbk_vapi_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_vapi_stage,
                "discrimination": r.discrimination_vapi,
                "score": r.compute_difficulty_param_score_vapi(),
            }
            for r in self._qbk_vapi_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "validation_pipeline", "entity": "DifficultyParam", "rows": qbk_vapi_diffic_rows}, indent=2)
