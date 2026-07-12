"""Enterprise LMS Question Bank: Entity Schema & Type Annotations.

Domain Code: QBK | Module: question_bank.schema_definitions
Implements dataclass schemas, field constraints, and typed JSON serialization for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_SCHEMA_DEFINITIONS_VERSION = "2.6.1"
QBK_SCHEMA_DEFINITIONS_SEED = 271
QBK_SCHEMA_DEFINITIONS_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_SCHEMA_DEFINITIONS_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankSchemaDefinitionsDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.46
    discrimination: float = 1.05
    guess_param: float = 11.0
    exposure_cnt: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "schema_definitions"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_schema_definitions_271"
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

class QuestionBankSchemaDefinitionsService:
    """Specialized Entity Schema & Type Annotations controller for Question Bank (QBK)."""

    def __init__(self, capacity: int = 371):
        self.capacity = capacity
        self._question_bank_schema_definitions_items: Dict[str, QuestionBankSchemaDefinitionsDescriptor] = {}
        self._question_bank_schema_definitions_events: List[str] = []

    def register_item_stem_qbk(self, item: QuestionBankSchemaDefinitionsDescriptor) -> QuestionBankSchemaDefinitionsDescriptor:
        """Register ItemStem descriptor inside Question Bank schema_definitions."""
        uid = item.question_bank_uid
        self._question_bank_schema_definitions_items[uid] = item
        self._question_bank_schema_definitions_events.append(f"QBK:SCHEMA_DEFINITIONS:REG:{uid}")
        return item

    def summarize_qti_envelope_qbk(self) -> Dict[str, Any]:
        """Summarize p_value and discrimination across registered QtiEnvelope records."""
        items = list(self._question_bank_schema_definitions_items.values())
        if not items:
            return {"domain": "question_bank", "archetype": "schema_definitions", "count": 0, "p_value_avg": 0.0}
        avg_m0 = sum(getattr(it, "p_value", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "discrimination", 0.0) for it in items) / len(items)
        return {
            "domain": "question_bank",
            "archetype": "schema_definitions",
            "count": len(items),
            "p_value_avg": round(avg_m0, 4),
            "discrimination_avg": round(avg_m1, 4),
        }

@dataclass
class QuestionBankSchemaDefinitionsItemStemRecord:
    """Entity Schema & Type Annotations record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_scde_stage: str = "AUTHORED"
    p_value_scde: float = 23.4
    qbk_scde_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "scde", "item_stem"])
    qbk_scde_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_scde(self, weight: float = 1.16) -> float:
        """Evaluate scde weighted p_value score for ItemStem."""
        qbk_scde_item_s_raw = (self.p_value_scde * weight) + 1.4
        qbk_scde_item_s_clamped = max(22.0, min(171.0, qbk_scde_item_s_raw))
        return round(qbk_scde_item_s_clamped, 4)

    def validate_item_stem_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem schema_definitions invariants and p_value bounds [22.0, 171.0]."""
        qbk_scde_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_scde_item_s_issues.append("QBK-scde-01: missing item_stem_id")
        if self.p_value_scde < 22.0 or self.p_value_scde > 171.0:
            qbk_scde_item_s_issues.append(f"QBK-scde-01: p_value={self.p_value_scde} outside [22.0, 171.0]")
        if self.question_bank_scde_stage not in QBK_SCHEMA_DEFINITIONS_STATES:
            qbk_scde_item_s_issues.append(f"QBK-scde-01: invalid stage {self.question_bank_scde_stage}")
        return len(qbk_scde_item_s_issues) == 0, qbk_scde_item_s_issues


class QuestionBankSchemaDefinitionsItemStemProcessor:
    """Entity Schema & Type Annotations processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 171
    QBK_ITEM_STEM_FACTOR = 1.16

    def __init__(self):
        self._qbk_scde_item_s_registry: Dict[str, QuestionBankSchemaDefinitionsItemStemRecord] = {}
        self._qbk_scde_item_s_audit: List[str] = []

    def upsert_item_stem_scde(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankSchemaDefinitionsItemStemRecord:
        """Create or update ItemStem record with p_value in schema_definitions."""
        qbk_scde_item_s_rec = QuestionBankSchemaDefinitionsItemStemRecord(
            item_stem_id=rec_id,
            question_bank_scde_stage=stage,
            p_value_scde=float(value),
        )
        self._qbk_scde_item_s_registry[rec_id] = qbk_scde_item_s_rec
        self._qbk_scde_item_s_audit.append(f"QBK:scde:ItemStem:{rec_id}={value:.2f}")
        return qbk_scde_item_s_rec

    def evaluate_item_stem_cohort(self, qbk_scde_item_s_samples: List[float]) -> Dict[str, Any]:
        """Compute ItemStem cohort dispersion and z-score outlier count."""
        if not qbk_scde_item_s_samples:
            return {"entity": "ItemStem", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_scde_item_s_scaled = [round((v * self.QBK_ITEM_STEM_FACTOR) + 1.4, 4) for v in qbk_scde_item_s_samples]
        qbk_scde_item_s_n = len(qbk_scde_item_s_scaled)
        qbk_scde_item_s_mean = sum(qbk_scde_item_s_scaled) / float(qbk_scde_item_s_n)
        qbk_scde_item_s_var = sum((x - qbk_scde_item_s_mean) ** 2 for x in qbk_scde_item_s_scaled) / float(qbk_scde_item_s_n)
        qbk_scde_item_s_std = math.sqrt(qbk_scde_item_s_var) or 1e-6
        qbk_scde_item_s_outliers = sum(1 for x in qbk_scde_item_s_scaled if abs(x - qbk_scde_item_s_mean) > 2.0 * qbk_scde_item_s_std)
        return {
            "entity": "ItemStem",
            "metric": "p_value",
            "count": qbk_scde_item_s_n,
            "mean": round(qbk_scde_item_s_mean, 4),
            "std_dev": round(qbk_scde_item_s_std, 4),
            "outliers": qbk_scde_item_s_outliers,
        }

    def filter_item_stem_above_scde(self, min_p_value: float = 22.0) -> List[QuestionBankSchemaDefinitionsItemStemRecord]:
        """Return ItemStem records in schema_definitions where p_value_scde >= threshold."""
        return [r for r in self._qbk_scde_item_s_registry.values() if r.p_value_scde >= min_p_value]

    def export_item_stem_snapshot_scde(self) -> str:
        """Serialize ItemStem schema_definitions registry state as JSON snapshot."""
        qbk_scde_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_scde_stage,
                "p_value": r.p_value_scde,
                "score": r.compute_item_stem_score_scde(),
            }
            for r in self._qbk_scde_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "schema_definitions", "entity": "ItemStem", "rows": qbk_scde_item_s_rows}, indent=2)

@dataclass
class QuestionBankSchemaDefinitionsQtiEnvelopeRecord:
    """Entity Schema & Type Annotations record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_scde_stage: str = "CALIBRATED"
    discrimination_scde: float = 8.3
    qbk_scde_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "scde", "qti_envelope"])
    qbk_scde_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_scde(self, weight: float = 1.33) -> float:
        """Evaluate scde weighted discrimination score for QtiEnvelope."""
        qbk_scde_qti_en_raw = (self.discrimination_scde * weight) + 0.3
        qbk_scde_qti_en_clamped = max(8.0, min(50.0, qbk_scde_qti_en_raw))
        return round(qbk_scde_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope schema_definitions invariants and discrimination bounds [8.0, 50.0]."""
        qbk_scde_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_scde_qti_en_issues.append("QBK-scde-02: missing qti_envelope_id")
        if self.discrimination_scde < 8.0 or self.discrimination_scde > 50.0:
            qbk_scde_qti_en_issues.append(f"QBK-scde-02: discrimination={self.discrimination_scde} outside [8.0, 50.0]")
        if self.question_bank_scde_stage not in QBK_SCHEMA_DEFINITIONS_STATES:
            qbk_scde_qti_en_issues.append(f"QBK-scde-02: invalid stage {self.question_bank_scde_stage}")
        return len(qbk_scde_qti_en_issues) == 0, qbk_scde_qti_en_issues


class QuestionBankSchemaDefinitionsQtiEnvelopeProcessor:
    """Entity Schema & Type Annotations processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 50
    QBK_QTI_ENVELOPE_FACTOR = 1.33

    def __init__(self):
        self._qbk_scde_qti_en_registry: Dict[str, QuestionBankSchemaDefinitionsQtiEnvelopeRecord] = {}
        self._qbk_scde_qti_en_audit: List[str] = []

    def upsert_qti_envelope_scde(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankSchemaDefinitionsQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in schema_definitions."""
        qbk_scde_qti_en_rec = QuestionBankSchemaDefinitionsQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_scde_stage=stage,
            discrimination_scde=float(value),
        )
        self._qbk_scde_qti_en_registry[rec_id] = qbk_scde_qti_en_rec
        self._qbk_scde_qti_en_audit.append(f"QBK:scde:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_scde_qti_en_rec

    def smooth_qti_envelope_series(self, qbk_scde_qti_en_series: List[float], alpha: float = 0.47) -> Dict[str, Any]:
        """Apply exponential smoothing over QtiEnvelope discrimination time series."""
        if not qbk_scde_qti_en_series:
            return {"entity": "QtiEnvelope", "mode": "ema_scde", "ema": 0.0, "slope": 0.0}
        qbk_scde_qti_en_ema = qbk_scde_qti_en_series[0] * self.QBK_QTI_ENVELOPE_FACTOR
        qbk_scde_qti_en_prev = qbk_scde_qti_en_ema
        for qbk_scde_qti_en_pt in qbk_scde_qti_en_series[1:]:
            qbk_scde_qti_en_prev = qbk_scde_qti_en_ema
            qbk_scde_qti_en_adj = (qbk_scde_qti_en_pt * self.QBK_QTI_ENVELOPE_FACTOR) + 0.3
            qbk_scde_qti_en_ema = (alpha * qbk_scde_qti_en_adj) + ((1.0 - alpha) * qbk_scde_qti_en_ema)
        return {
            "entity": "QtiEnvelope",
            "metric": "discrimination",
            "ema": round(qbk_scde_qti_en_ema, 4),
            "slope": round(qbk_scde_qti_en_ema - qbk_scde_qti_en_prev, 4),
        }

    def filter_qti_envelope_above_scde(self, min_discrimination: float = 11.5) -> List[QuestionBankSchemaDefinitionsQtiEnvelopeRecord]:
        """Return QtiEnvelope records in schema_definitions where discrimination_scde >= threshold."""
        return [r for r in self._qbk_scde_qti_en_registry.values() if r.discrimination_scde >= min_discrimination]

    def export_qti_envelope_snapshot_scde(self) -> str:
        """Serialize QtiEnvelope schema_definitions registry state as JSON snapshot."""
        qbk_scde_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_scde_stage,
                "discrimination": r.discrimination_scde,
                "score": r.compute_qti_envelope_score_scde(),
            }
            for r in self._qbk_scde_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "schema_definitions", "entity": "QtiEnvelope", "rows": qbk_scde_qti_en_rows}, indent=2)

@dataclass
class QuestionBankSchemaDefinitionsAikenBlockRecord:
    """Entity Schema & Type Annotations record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_scde_stage: str = "ACTIVE"
    guess_param_scde: float = 22.9
    qbk_scde_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "scde", "aiken_block"])
    qbk_scde_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_scde(self, weight: float = 1.5) -> float:
        """Evaluate scde weighted guess_param score for AikenBlock."""
        qbk_scde_aiken__raw = (self.guess_param_scde * weight) + 3.9
        qbk_scde_aiken__clamped = max(19.0, min(79.0, qbk_scde_aiken__raw))
        return round(qbk_scde_aiken__clamped, 4)

    def validate_aiken_block_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock schema_definitions invariants and guess_param bounds [19.0, 79.0]."""
        qbk_scde_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_scde_aiken__issues.append("QBK-scde-03: missing aiken_block_id")
        if self.guess_param_scde < 19.0 or self.guess_param_scde > 79.0:
            qbk_scde_aiken__issues.append(f"QBK-scde-03: guess_param={self.guess_param_scde} outside [19.0, 79.0]")
        if self.question_bank_scde_stage not in QBK_SCHEMA_DEFINITIONS_STATES:
            qbk_scde_aiken__issues.append(f"QBK-scde-03: invalid stage {self.question_bank_scde_stage}")
        return len(qbk_scde_aiken__issues) == 0, qbk_scde_aiken__issues


class QuestionBankSchemaDefinitionsAikenBlockProcessor:
    """Entity Schema & Type Annotations processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 79
    QBK_AIKEN_BLOCK_FACTOR = 1.5

    def __init__(self):
        self._qbk_scde_aiken__registry: Dict[str, QuestionBankSchemaDefinitionsAikenBlockRecord] = {}
        self._qbk_scde_aiken__audit: List[str] = []

    def upsert_aiken_block_scde(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankSchemaDefinitionsAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in schema_definitions."""
        qbk_scde_aiken__rec = QuestionBankSchemaDefinitionsAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_scde_stage=stage,
            guess_param_scde=float(value),
        )
        self._qbk_scde_aiken__registry[rec_id] = qbk_scde_aiken__rec
        self._qbk_scde_aiken__audit.append(f"QBK:scde:AikenBlock:{rec_id}={value:.2f}")
        return qbk_scde_aiken__rec

    def quantiles_aiken_block_band(self, qbk_scde_aiken__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AikenBlock guess_param."""
        if not qbk_scde_aiken__values:
            return {"entity": "AikenBlock", "mode": "quantile_scde", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_scde_aiken__sorted = sorted(round(v * self.QBK_AIKEN_BLOCK_FACTOR + 3.9, 4) for v in qbk_scde_aiken__values)
        qbk_scde_aiken__k = len(qbk_scde_aiken__sorted) - 1
        qbk_scde_aiken__p25 = qbk_scde_aiken__sorted[int(0.25 * qbk_scde_aiken__k)]
        qbk_scde_aiken__p50 = qbk_scde_aiken__sorted[int(0.50 * qbk_scde_aiken__k)]
        qbk_scde_aiken__p90 = qbk_scde_aiken__sorted[int(0.90 * qbk_scde_aiken__k)]
        return {
            "entity": "AikenBlock",
            "metric": "guess_param",
            "p25": qbk_scde_aiken__p25,
            "p50": qbk_scde_aiken__p50,
            "p90": qbk_scde_aiken__p90,
        }

    def filter_aiken_block_above_scde(self, min_guess_param: float = 26.0) -> List[QuestionBankSchemaDefinitionsAikenBlockRecord]:
        """Return AikenBlock records in schema_definitions where guess_param_scde >= threshold."""
        return [r for r in self._qbk_scde_aiken__registry.values() if r.guess_param_scde >= min_guess_param]

    def export_aiken_block_snapshot_scde(self) -> str:
        """Serialize AikenBlock schema_definitions registry state as JSON snapshot."""
        qbk_scde_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_scde_stage,
                "guess_param": r.guess_param_scde,
                "score": r.compute_aiken_block_score_scde(),
            }
            for r in self._qbk_scde_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "schema_definitions", "entity": "AikenBlock", "rows": qbk_scde_aiken__rows}, indent=2)

@dataclass
class QuestionBankSchemaDefinitionsBloomTagRecord:
    """Entity Schema & Type Annotations record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_scde_stage: str = "RETIRED"
    exposure_cnt_scde: float = 7.8
    qbk_scde_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "scde", "bloom_tag"])
    qbk_scde_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_scde(self, weight: float = 1.67) -> float:
        """Evaluate scde weighted exposure_cnt score for BloomTag."""
        qbk_scde_bloom__raw = (self.exposure_cnt_scde * weight) + 2.8
        qbk_scde_bloom__clamped = max(5.0, min(108.0, qbk_scde_bloom__raw))
        return round(qbk_scde_bloom__clamped, 4)

    def validate_bloom_tag_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag schema_definitions invariants and exposure_cnt bounds [5.0, 108.0]."""
        qbk_scde_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_scde_bloom__issues.append("QBK-scde-04: missing bloom_tag_id")
        if self.exposure_cnt_scde < 5.0 or self.exposure_cnt_scde > 108.0:
            qbk_scde_bloom__issues.append(f"QBK-scde-04: exposure_cnt={self.exposure_cnt_scde} outside [5.0, 108.0]")
        if self.question_bank_scde_stage not in QBK_SCHEMA_DEFINITIONS_STATES:
            qbk_scde_bloom__issues.append(f"QBK-scde-04: invalid stage {self.question_bank_scde_stage}")
        return len(qbk_scde_bloom__issues) == 0, qbk_scde_bloom__issues


class QuestionBankSchemaDefinitionsBloomTagProcessor:
    """Entity Schema & Type Annotations processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 108
    QBK_BLOOM_TAG_FACTOR = 1.67

    def __init__(self):
        self._qbk_scde_bloom__registry: Dict[str, QuestionBankSchemaDefinitionsBloomTagRecord] = {}
        self._qbk_scde_bloom__audit: List[str] = []

    def upsert_bloom_tag_scde(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankSchemaDefinitionsBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in schema_definitions."""
        qbk_scde_bloom__rec = QuestionBankSchemaDefinitionsBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_scde_stage=stage,
            exposure_cnt_scde=float(value),
        )
        self._qbk_scde_bloom__registry[rec_id] = qbk_scde_bloom__rec
        self._qbk_scde_bloom__audit.append(f"QBK:scde:BloomTag:{rec_id}={value:.2f}")
        return qbk_scde_bloom__rec

    def audit_bloom_tag_drift(self, qbk_scde_bloom__obs: List[float]) -> Dict[str, Any]:
        """Evaluate BloomTag threshold drift and integrity digest."""
        qbk_scde_bloom__breaches = [x for x in qbk_scde_bloom__obs if x < 5.0 or x > 108.0]
        qbk_scde_bloom__digest_src = f"QBK:scde:BloomTag:{len(qbk_scde_bloom__obs)}:{len(qbk_scde_bloom__breaches)}"
        qbk_scde_bloom__digest = hashlib.sha256(qbk_scde_bloom__digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_scde_bloom__ratio = round(len(qbk_scde_bloom__breaches) / float(len(qbk_scde_bloom__obs)), 4) if qbk_scde_bloom__obs else 0.0
        return {
            "entity": "BloomTag",
            "total": len(qbk_scde_bloom__obs),
            "breaches": len(qbk_scde_bloom__breaches),
            "breach_ratio": qbk_scde_bloom__ratio,
            "digest": qbk_scde_bloom__digest,
        }

    def filter_bloom_tag_above_scde(self, min_exposure_cnt: float = 15.5) -> List[QuestionBankSchemaDefinitionsBloomTagRecord]:
        """Return BloomTag records in schema_definitions where exposure_cnt_scde >= threshold."""
        return [r for r in self._qbk_scde_bloom__registry.values() if r.exposure_cnt_scde >= min_exposure_cnt]

    def export_bloom_tag_snapshot_scde(self) -> str:
        """Serialize BloomTag schema_definitions registry state as JSON snapshot."""
        qbk_scde_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_scde_stage,
                "exposure_cnt": r.exposure_cnt_scde,
                "score": r.compute_bloom_tag_score_scde(),
            }
            for r in self._qbk_scde_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "schema_definitions", "entity": "BloomTag", "rows": qbk_scde_bloom__rows}, indent=2)

@dataclass
class QuestionBankSchemaDefinitionsDistractorStatRecord:
    """Entity Schema & Type Annotations record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_scde_stage: str = "AUTHORED"
    p_value_scde: float = 17.7
    qbk_scde_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "scde", "distractor_stat"])
    qbk_scde_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_scde(self, weight: float = 1.84) -> float:
        """Evaluate scde weighted p_value score for DistractorStat."""
        qbk_scde_distra_raw = (self.p_value_scde * weight) + 1.7
        qbk_scde_distra_clamped = max(16.0, min(137.0, qbk_scde_distra_raw))
        return round(qbk_scde_distra_clamped, 4)

    def validate_distractor_stat_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat schema_definitions invariants and p_value bounds [16.0, 137.0]."""
        qbk_scde_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_scde_distra_issues.append("QBK-scde-05: missing distractor_stat_id")
        if self.p_value_scde < 16.0 or self.p_value_scde > 137.0:
            qbk_scde_distra_issues.append(f"QBK-scde-05: p_value={self.p_value_scde} outside [16.0, 137.0]")
        if self.question_bank_scde_stage not in QBK_SCHEMA_DEFINITIONS_STATES:
            qbk_scde_distra_issues.append(f"QBK-scde-05: invalid stage {self.question_bank_scde_stage}")
        return len(qbk_scde_distra_issues) == 0, qbk_scde_distra_issues


class QuestionBankSchemaDefinitionsDistractorStatProcessor:
    """Entity Schema & Type Annotations processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 137
    QBK_DISTRACTOR_STAT_FACTOR = 1.84

    def __init__(self):
        self._qbk_scde_distra_registry: Dict[str, QuestionBankSchemaDefinitionsDistractorStatRecord] = {}
        self._qbk_scde_distra_audit: List[str] = []

    def upsert_distractor_stat_scde(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankSchemaDefinitionsDistractorStatRecord:
        """Create or update DistractorStat record with p_value in schema_definitions."""
        qbk_scde_distra_rec = QuestionBankSchemaDefinitionsDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_scde_stage=stage,
            p_value_scde=float(value),
        )
        self._qbk_scde_distra_registry[rec_id] = qbk_scde_distra_rec
        self._qbk_scde_distra_audit.append(f"QBK:scde:DistractorStat:{rec_id}={value:.2f}")
        return qbk_scde_distra_rec

    def entropy_distractor_stat_buckets(self, qbk_scde_distra_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for DistractorStat."""
        if not qbk_scde_distra_points:
            return {"entity": "DistractorStat", "mode": "entropy_scde", "entropy": 0.0, "bins": bins}
        qbk_scde_distra_lo, qbk_scde_distra_hi = min(qbk_scde_distra_points), max(qbk_scde_distra_points)
        qbk_scde_distra_span = (qbk_scde_distra_hi - qbk_scde_distra_lo) or 1.0
        qbk_scde_distra_hist = [0] * bins
        for qbk_scde_distra_p in qbk_scde_distra_points:
            qbk_scde_distra_bi = min(bins - 1, int(((qbk_scde_distra_p - qbk_scde_distra_lo) / qbk_scde_distra_span) * bins))
            qbk_scde_distra_hist[qbk_scde_distra_bi] += 1
        qbk_scde_distra_tot = float(len(qbk_scde_distra_points))
        qbk_scde_distra_ent = -sum((c / qbk_scde_distra_tot) * math.log2(c / qbk_scde_distra_tot) for c in qbk_scde_distra_hist if c > 0)
        return {
            "entity": "DistractorStat",
            "bins": qbk_scde_distra_hist,
            "entropy": round(qbk_scde_distra_ent, 4),
        }

    def filter_distractor_stat_above_scde(self, min_p_value: float = 30.0) -> List[QuestionBankSchemaDefinitionsDistractorStatRecord]:
        """Return DistractorStat records in schema_definitions where p_value_scde >= threshold."""
        return [r for r in self._qbk_scde_distra_registry.values() if r.p_value_scde >= min_p_value]

    def export_distractor_stat_snapshot_scde(self) -> str:
        """Serialize DistractorStat schema_definitions registry state as JSON snapshot."""
        qbk_scde_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_scde_stage,
                "p_value": r.p_value_scde,
                "score": r.compute_distractor_stat_score_scde(),
            }
            for r in self._qbk_scde_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "schema_definitions", "entity": "DistractorStat", "rows": qbk_scde_distra_rows}, indent=2)

@dataclass
class QuestionBankSchemaDefinitionsDifficultyParamRecord:
    """Entity Schema & Type Annotations record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_scde_stage: str = "CALIBRATED"
    discrimination_scde: float = 2.6
    qbk_scde_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "scde", "difficulty_param"])
    qbk_scde_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_scde(self, weight: float = 1.16) -> float:
        """Evaluate scde weighted discrimination score for DifficultyParam."""
        qbk_scde_diffic_raw = (self.discrimination_scde * weight) + 0.6
        qbk_scde_diffic_clamped = max(2.0, min(166.0, qbk_scde_diffic_raw))
        return round(qbk_scde_diffic_clamped, 4)

    def validate_difficulty_param_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam schema_definitions invariants and discrimination bounds [2.0, 166.0]."""
        qbk_scde_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_scde_diffic_issues.append("QBK-scde-06: missing difficulty_param_id")
        if self.discrimination_scde < 2.0 or self.discrimination_scde > 166.0:
            qbk_scde_diffic_issues.append(f"QBK-scde-06: discrimination={self.discrimination_scde} outside [2.0, 166.0]")
        if self.question_bank_scde_stage not in QBK_SCHEMA_DEFINITIONS_STATES:
            qbk_scde_diffic_issues.append(f"QBK-scde-06: invalid stage {self.question_bank_scde_stage}")
        return len(qbk_scde_diffic_issues) == 0, qbk_scde_diffic_issues


class QuestionBankSchemaDefinitionsDifficultyParamProcessor:
    """Entity Schema & Type Annotations processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 166
    QBK_DIFFICULTY_PARAM_FACTOR = 1.16

    def __init__(self):
        self._qbk_scde_diffic_registry: Dict[str, QuestionBankSchemaDefinitionsDifficultyParamRecord] = {}
        self._qbk_scde_diffic_audit: List[str] = []

    def upsert_difficulty_param_scde(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankSchemaDefinitionsDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in schema_definitions."""
        qbk_scde_diffic_rec = QuestionBankSchemaDefinitionsDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_scde_stage=stage,
            discrimination_scde=float(value),
        )
        self._qbk_scde_diffic_registry[rec_id] = qbk_scde_diffic_rec
        self._qbk_scde_diffic_audit.append(f"QBK:scde:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_scde_diffic_rec

    def evaluate_difficulty_param_cohort(self, qbk_scde_diffic_samples: List[float]) -> Dict[str, Any]:
        """Compute DifficultyParam cohort dispersion and z-score outlier count."""
        if not qbk_scde_diffic_samples:
            return {"entity": "DifficultyParam", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_scde_diffic_scaled = [round((v * self.QBK_DIFFICULTY_PARAM_FACTOR) + 0.6, 4) for v in qbk_scde_diffic_samples]
        qbk_scde_diffic_n = len(qbk_scde_diffic_scaled)
        qbk_scde_diffic_mean = sum(qbk_scde_diffic_scaled) / float(qbk_scde_diffic_n)
        qbk_scde_diffic_var = sum((x - qbk_scde_diffic_mean) ** 2 for x in qbk_scde_diffic_scaled) / float(qbk_scde_diffic_n)
        qbk_scde_diffic_std = math.sqrt(qbk_scde_diffic_var) or 1e-6
        qbk_scde_diffic_outliers = sum(1 for x in qbk_scde_diffic_scaled if abs(x - qbk_scde_diffic_mean) > 2.0 * qbk_scde_diffic_std)
        return {
            "entity": "DifficultyParam",
            "metric": "discrimination",
            "count": qbk_scde_diffic_n,
            "mean": round(qbk_scde_diffic_mean, 4),
            "std_dev": round(qbk_scde_diffic_std, 4),
            "outliers": qbk_scde_diffic_outliers,
        }

    def filter_difficulty_param_above_scde(self, min_discrimination: float = 19.5) -> List[QuestionBankSchemaDefinitionsDifficultyParamRecord]:
        """Return DifficultyParam records in schema_definitions where discrimination_scde >= threshold."""
        return [r for r in self._qbk_scde_diffic_registry.values() if r.discrimination_scde >= min_discrimination]

    def export_difficulty_param_snapshot_scde(self) -> str:
        """Serialize DifficultyParam schema_definitions registry state as JSON snapshot."""
        qbk_scde_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_scde_stage,
                "discrimination": r.discrimination_scde,
                "score": r.compute_difficulty_param_score_scde(),
            }
            for r in self._qbk_scde_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "schema_definitions", "entity": "DifficultyParam", "rows": qbk_scde_diffic_rows}, indent=2)
