"""Enterprise LMS Question Bank: Institutional Policy Evaluator.

Domain Code: QBK | Module: question_bank.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_POLICY_EVALUATOR_VERSION = "2.6.8"
QBK_POLICY_EVALUATOR_SEED = 348
QBK_POLICY_EVALUATOR_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_POLICY_EVALUATOR_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankPolicyEvaluatorDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.73
    discrimination: float = 1.9
    guess_param: float = 88.0
    exposure_cnt: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_policy_evaluator_348"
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

class QuestionBankPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Question Bank (QBK)."""

    def __init__(self, capacity: int = 448):
        self.capacity = capacity
        self._question_bank_policy_evaluator_items: Dict[str, QuestionBankPolicyEvaluatorDescriptor] = {}
        self._question_bank_policy_evaluator_events: List[str] = []

    def register_item_stem_qbk(self, item: QuestionBankPolicyEvaluatorDescriptor) -> QuestionBankPolicyEvaluatorDescriptor:
        """Register ItemStem descriptor inside Question Bank policy_evaluator."""
        uid = item.question_bank_uid
        self._question_bank_policy_evaluator_items[uid] = item
        self._question_bank_policy_evaluator_events.append(f"QBK:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_qti_envelope_qbk(self) -> Dict[str, Any]:
        """Summarize p_value and discrimination across registered QtiEnvelope records."""
        items = list(self._question_bank_policy_evaluator_items.values())
        if not items:
            return {"domain": "question_bank", "archetype": "policy_evaluator", "count": 0, "p_value_avg": 0.0}
        avg_m0 = sum(getattr(it, "p_value", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "discrimination", 0.0) for it in items) / len(items)
        return {
            "domain": "question_bank",
            "archetype": "policy_evaluator",
            "count": len(items),
            "p_value_avg": round(avg_m0, 4),
            "discrimination_avg": round(avg_m1, 4),
        }

@dataclass
class QuestionBankPolicyEvaluatorItemStemRecord:
    """Institutional Policy Evaluator record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_poev_stage: str = "AUTHORED"
    p_value_poev: float = 25.0
    qbk_poev_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "poev", "item_stem"])
    qbk_poev_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_poev(self, weight: float = 1.08) -> float:
        """Evaluate poev weighted p_value score for ItemStem."""
        qbk_poev_item_s_raw = (self.p_value_poev * weight) + 1.0
        qbk_poev_item_s_clamped = max(24.0, min(98.0, qbk_poev_item_s_raw))
        return round(qbk_poev_item_s_clamped, 4)

    def validate_item_stem_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem policy_evaluator invariants and p_value bounds [24.0, 98.0]."""
        qbk_poev_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_poev_item_s_issues.append("QBK-poev-01: missing item_stem_id")
        if self.p_value_poev < 24.0 or self.p_value_poev > 98.0:
            qbk_poev_item_s_issues.append(f"QBK-poev-01: p_value={self.p_value_poev} outside [24.0, 98.0]")
        if self.question_bank_poev_stage not in QBK_POLICY_EVALUATOR_STATES:
            qbk_poev_item_s_issues.append(f"QBK-poev-01: invalid stage {self.question_bank_poev_stage}")
        return len(qbk_poev_item_s_issues) == 0, qbk_poev_item_s_issues


class QuestionBankPolicyEvaluatorItemStemProcessor:
    """Institutional Policy Evaluator processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 98
    QBK_ITEM_STEM_FACTOR = 1.08

    def __init__(self):
        self._qbk_poev_item_s_registry: Dict[str, QuestionBankPolicyEvaluatorItemStemRecord] = {}
        self._qbk_poev_item_s_audit: List[str] = []

    def upsert_item_stem_poev(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankPolicyEvaluatorItemStemRecord:
        """Create or update ItemStem record with p_value in policy_evaluator."""
        qbk_poev_item_s_rec = QuestionBankPolicyEvaluatorItemStemRecord(
            item_stem_id=rec_id,
            question_bank_poev_stage=stage,
            p_value_poev=float(value),
        )
        self._qbk_poev_item_s_registry[rec_id] = qbk_poev_item_s_rec
        self._qbk_poev_item_s_audit.append(f"QBK:poev:ItemStem:{rec_id}={value:.2f}")
        return qbk_poev_item_s_rec

    def smooth_item_stem_series(self, qbk_poev_item_s_series: List[float], alpha: float = 0.63) -> Dict[str, Any]:
        """Apply exponential smoothing over ItemStem p_value time series."""
        if not qbk_poev_item_s_series:
            return {"entity": "ItemStem", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        qbk_poev_item_s_ema = qbk_poev_item_s_series[0] * self.QBK_ITEM_STEM_FACTOR
        qbk_poev_item_s_prev = qbk_poev_item_s_ema
        for qbk_poev_item_s_pt in qbk_poev_item_s_series[1:]:
            qbk_poev_item_s_prev = qbk_poev_item_s_ema
            qbk_poev_item_s_adj = (qbk_poev_item_s_pt * self.QBK_ITEM_STEM_FACTOR) + 1.0
            qbk_poev_item_s_ema = (alpha * qbk_poev_item_s_adj) + ((1.0 - alpha) * qbk_poev_item_s_ema)
        return {
            "entity": "ItemStem",
            "metric": "p_value",
            "ema": round(qbk_poev_item_s_ema, 4),
            "slope": round(qbk_poev_item_s_ema - qbk_poev_item_s_prev, 4),
        }

    def filter_item_stem_above_poev(self, min_p_value: float = 24.0) -> List[QuestionBankPolicyEvaluatorItemStemRecord]:
        """Return ItemStem records in policy_evaluator where p_value_poev >= threshold."""
        return [r for r in self._qbk_poev_item_s_registry.values() if r.p_value_poev >= min_p_value]

    def export_item_stem_snapshot_poev(self) -> str:
        """Serialize ItemStem policy_evaluator registry state as JSON snapshot."""
        qbk_poev_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_poev_stage,
                "p_value": r.p_value_poev,
                "score": r.compute_item_stem_score_poev(),
            }
            for r in self._qbk_poev_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "policy_evaluator", "entity": "ItemStem", "rows": qbk_poev_item_s_rows}, indent=2)

@dataclass
class QuestionBankPolicyEvaluatorQtiEnvelopeRecord:
    """Institutional Policy Evaluator record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_poev_stage: str = "CALIBRATED"
    discrimination_poev: float = 12.9
    qbk_poev_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "poev", "qti_envelope"])
    qbk_poev_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_poev(self, weight: float = 1.25) -> float:
        """Evaluate poev weighted discrimination score for QtiEnvelope."""
        qbk_poev_qti_en_raw = (self.discrimination_poev * weight) + 2.9
        qbk_poev_qti_en_clamped = max(10.0, min(127.0, qbk_poev_qti_en_raw))
        return round(qbk_poev_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope policy_evaluator invariants and discrimination bounds [10.0, 127.0]."""
        qbk_poev_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_poev_qti_en_issues.append("QBK-poev-02: missing qti_envelope_id")
        if self.discrimination_poev < 10.0 or self.discrimination_poev > 127.0:
            qbk_poev_qti_en_issues.append(f"QBK-poev-02: discrimination={self.discrimination_poev} outside [10.0, 127.0]")
        if self.question_bank_poev_stage not in QBK_POLICY_EVALUATOR_STATES:
            qbk_poev_qti_en_issues.append(f"QBK-poev-02: invalid stage {self.question_bank_poev_stage}")
        return len(qbk_poev_qti_en_issues) == 0, qbk_poev_qti_en_issues


class QuestionBankPolicyEvaluatorQtiEnvelopeProcessor:
    """Institutional Policy Evaluator processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 127
    QBK_QTI_ENVELOPE_FACTOR = 1.25

    def __init__(self):
        self._qbk_poev_qti_en_registry: Dict[str, QuestionBankPolicyEvaluatorQtiEnvelopeRecord] = {}
        self._qbk_poev_qti_en_audit: List[str] = []

    def upsert_qti_envelope_poev(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankPolicyEvaluatorQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in policy_evaluator."""
        qbk_poev_qti_en_rec = QuestionBankPolicyEvaluatorQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_poev_stage=stage,
            discrimination_poev=float(value),
        )
        self._qbk_poev_qti_en_registry[rec_id] = qbk_poev_qti_en_rec
        self._qbk_poev_qti_en_audit.append(f"QBK:poev:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_poev_qti_en_rec

    def quantiles_qti_envelope_band(self, qbk_poev_qti_en_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for QtiEnvelope discrimination."""
        if not qbk_poev_qti_en_values:
            return {"entity": "QtiEnvelope", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_poev_qti_en_sorted = sorted(round(v * self.QBK_QTI_ENVELOPE_FACTOR + 2.9, 4) for v in qbk_poev_qti_en_values)
        qbk_poev_qti_en_k = len(qbk_poev_qti_en_sorted) - 1
        qbk_poev_qti_en_p25 = qbk_poev_qti_en_sorted[int(0.25 * qbk_poev_qti_en_k)]
        qbk_poev_qti_en_p50 = qbk_poev_qti_en_sorted[int(0.50 * qbk_poev_qti_en_k)]
        qbk_poev_qti_en_p90 = qbk_poev_qti_en_sorted[int(0.90 * qbk_poev_qti_en_k)]
        return {
            "entity": "QtiEnvelope",
            "metric": "discrimination",
            "p25": qbk_poev_qti_en_p25,
            "p50": qbk_poev_qti_en_p50,
            "p90": qbk_poev_qti_en_p90,
        }

    def filter_qti_envelope_above_poev(self, min_discrimination: float = 13.5) -> List[QuestionBankPolicyEvaluatorQtiEnvelopeRecord]:
        """Return QtiEnvelope records in policy_evaluator where discrimination_poev >= threshold."""
        return [r for r in self._qbk_poev_qti_en_registry.values() if r.discrimination_poev >= min_discrimination]

    def export_qti_envelope_snapshot_poev(self) -> str:
        """Serialize QtiEnvelope policy_evaluator registry state as JSON snapshot."""
        qbk_poev_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_poev_stage,
                "discrimination": r.discrimination_poev,
                "score": r.compute_qti_envelope_score_poev(),
            }
            for r in self._qbk_poev_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "policy_evaluator", "entity": "QtiEnvelope", "rows": qbk_poev_qti_en_rows}, indent=2)

@dataclass
class QuestionBankPolicyEvaluatorAikenBlockRecord:
    """Institutional Policy Evaluator record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_poev_stage: str = "ACTIVE"
    guess_param_poev: float = 21.1
    qbk_poev_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "poev", "aiken_block"])
    qbk_poev_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_poev(self, weight: float = 1.42) -> float:
        """Evaluate poev weighted guess_param score for AikenBlock."""
        qbk_poev_aiken__raw = (self.guess_param_poev * weight) + 0.1
        qbk_poev_aiken__clamped = max(21.0, min(156.0, qbk_poev_aiken__raw))
        return round(qbk_poev_aiken__clamped, 4)

    def validate_aiken_block_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock policy_evaluator invariants and guess_param bounds [21.0, 156.0]."""
        qbk_poev_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_poev_aiken__issues.append("QBK-poev-03: missing aiken_block_id")
        if self.guess_param_poev < 21.0 or self.guess_param_poev > 156.0:
            qbk_poev_aiken__issues.append(f"QBK-poev-03: guess_param={self.guess_param_poev} outside [21.0, 156.0]")
        if self.question_bank_poev_stage not in QBK_POLICY_EVALUATOR_STATES:
            qbk_poev_aiken__issues.append(f"QBK-poev-03: invalid stage {self.question_bank_poev_stage}")
        return len(qbk_poev_aiken__issues) == 0, qbk_poev_aiken__issues


class QuestionBankPolicyEvaluatorAikenBlockProcessor:
    """Institutional Policy Evaluator processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 156
    QBK_AIKEN_BLOCK_FACTOR = 1.42

    def __init__(self):
        self._qbk_poev_aiken__registry: Dict[str, QuestionBankPolicyEvaluatorAikenBlockRecord] = {}
        self._qbk_poev_aiken__audit: List[str] = []

    def upsert_aiken_block_poev(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankPolicyEvaluatorAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in policy_evaluator."""
        qbk_poev_aiken__rec = QuestionBankPolicyEvaluatorAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_poev_stage=stage,
            guess_param_poev=float(value),
        )
        self._qbk_poev_aiken__registry[rec_id] = qbk_poev_aiken__rec
        self._qbk_poev_aiken__audit.append(f"QBK:poev:AikenBlock:{rec_id}={value:.2f}")
        return qbk_poev_aiken__rec

    def audit_aiken_block_drift(self, qbk_poev_aiken__obs: List[float]) -> Dict[str, Any]:
        """Evaluate AikenBlock threshold drift and integrity digest."""
        qbk_poev_aiken__breaches = [x for x in qbk_poev_aiken__obs if x < 21.0 or x > 156.0]
        qbk_poev_aiken__digest_src = f"QBK:poev:AikenBlock:{len(qbk_poev_aiken__obs)}:{len(qbk_poev_aiken__breaches)}"
        qbk_poev_aiken__digest = hashlib.sha256(qbk_poev_aiken__digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_poev_aiken__ratio = round(len(qbk_poev_aiken__breaches) / float(len(qbk_poev_aiken__obs)), 4) if qbk_poev_aiken__obs else 0.0
        return {
            "entity": "AikenBlock",
            "total": len(qbk_poev_aiken__obs),
            "breaches": len(qbk_poev_aiken__breaches),
            "breach_ratio": qbk_poev_aiken__ratio,
            "digest": qbk_poev_aiken__digest,
        }

    def filter_aiken_block_above_poev(self, min_guess_param: float = 28.0) -> List[QuestionBankPolicyEvaluatorAikenBlockRecord]:
        """Return AikenBlock records in policy_evaluator where guess_param_poev >= threshold."""
        return [r for r in self._qbk_poev_aiken__registry.values() if r.guess_param_poev >= min_guess_param]

    def export_aiken_block_snapshot_poev(self) -> str:
        """Serialize AikenBlock policy_evaluator registry state as JSON snapshot."""
        qbk_poev_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_poev_stage,
                "guess_param": r.guess_param_poev,
                "score": r.compute_aiken_block_score_poev(),
            }
            for r in self._qbk_poev_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "policy_evaluator", "entity": "AikenBlock", "rows": qbk_poev_aiken__rows}, indent=2)

@dataclass
class QuestionBankPolicyEvaluatorBloomTagRecord:
    """Institutional Policy Evaluator record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_poev_stage: str = "RETIRED"
    exposure_cnt_poev: float = 9.0
    qbk_poev_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "poev", "bloom_tag"])
    qbk_poev_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_poev(self, weight: float = 1.59) -> float:
        """Evaluate poev weighted exposure_cnt score for BloomTag."""
        qbk_poev_bloom__raw = (self.exposure_cnt_poev * weight) + 2.0
        qbk_poev_bloom__clamped = max(7.0, min(185.0, qbk_poev_bloom__raw))
        return round(qbk_poev_bloom__clamped, 4)

    def validate_bloom_tag_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag policy_evaluator invariants and exposure_cnt bounds [7.0, 185.0]."""
        qbk_poev_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_poev_bloom__issues.append("QBK-poev-04: missing bloom_tag_id")
        if self.exposure_cnt_poev < 7.0 or self.exposure_cnt_poev > 185.0:
            qbk_poev_bloom__issues.append(f"QBK-poev-04: exposure_cnt={self.exposure_cnt_poev} outside [7.0, 185.0]")
        if self.question_bank_poev_stage not in QBK_POLICY_EVALUATOR_STATES:
            qbk_poev_bloom__issues.append(f"QBK-poev-04: invalid stage {self.question_bank_poev_stage}")
        return len(qbk_poev_bloom__issues) == 0, qbk_poev_bloom__issues


class QuestionBankPolicyEvaluatorBloomTagProcessor:
    """Institutional Policy Evaluator processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 185
    QBK_BLOOM_TAG_FACTOR = 1.59

    def __init__(self):
        self._qbk_poev_bloom__registry: Dict[str, QuestionBankPolicyEvaluatorBloomTagRecord] = {}
        self._qbk_poev_bloom__audit: List[str] = []

    def upsert_bloom_tag_poev(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankPolicyEvaluatorBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in policy_evaluator."""
        qbk_poev_bloom__rec = QuestionBankPolicyEvaluatorBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_poev_stage=stage,
            exposure_cnt_poev=float(value),
        )
        self._qbk_poev_bloom__registry[rec_id] = qbk_poev_bloom__rec
        self._qbk_poev_bloom__audit.append(f"QBK:poev:BloomTag:{rec_id}={value:.2f}")
        return qbk_poev_bloom__rec

    def entropy_bloom_tag_buckets(self, qbk_poev_bloom__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for BloomTag."""
        if not qbk_poev_bloom__points:
            return {"entity": "BloomTag", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        qbk_poev_bloom__lo, qbk_poev_bloom__hi = min(qbk_poev_bloom__points), max(qbk_poev_bloom__points)
        qbk_poev_bloom__span = (qbk_poev_bloom__hi - qbk_poev_bloom__lo) or 1.0
        qbk_poev_bloom__hist = [0] * bins
        for qbk_poev_bloom__p in qbk_poev_bloom__points:
            qbk_poev_bloom__bi = min(bins - 1, int(((qbk_poev_bloom__p - qbk_poev_bloom__lo) / qbk_poev_bloom__span) * bins))
            qbk_poev_bloom__hist[qbk_poev_bloom__bi] += 1
        qbk_poev_bloom__tot = float(len(qbk_poev_bloom__points))
        qbk_poev_bloom__ent = -sum((c / qbk_poev_bloom__tot) * math.log2(c / qbk_poev_bloom__tot) for c in qbk_poev_bloom__hist if c > 0)
        return {
            "entity": "BloomTag",
            "bins": qbk_poev_bloom__hist,
            "entropy": round(qbk_poev_bloom__ent, 4),
        }

    def filter_bloom_tag_above_poev(self, min_exposure_cnt: float = 17.5) -> List[QuestionBankPolicyEvaluatorBloomTagRecord]:
        """Return BloomTag records in policy_evaluator where exposure_cnt_poev >= threshold."""
        return [r for r in self._qbk_poev_bloom__registry.values() if r.exposure_cnt_poev >= min_exposure_cnt]

    def export_bloom_tag_snapshot_poev(self) -> str:
        """Serialize BloomTag policy_evaluator registry state as JSON snapshot."""
        qbk_poev_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_poev_stage,
                "exposure_cnt": r.exposure_cnt_poev,
                "score": r.compute_bloom_tag_score_poev(),
            }
            for r in self._qbk_poev_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "policy_evaluator", "entity": "BloomTag", "rows": qbk_poev_bloom__rows}, indent=2)

@dataclass
class QuestionBankPolicyEvaluatorDistractorStatRecord:
    """Institutional Policy Evaluator record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_poev_stage: str = "AUTHORED"
    p_value_poev: float = 21.9
    qbk_poev_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "poev", "distractor_stat"])
    qbk_poev_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_poev(self, weight: float = 1.76) -> float:
        """Evaluate poev weighted p_value score for DistractorStat."""
        qbk_poev_distra_raw = (self.p_value_poev * weight) + 3.9
        qbk_poev_distra_clamped = max(18.0, min(64.0, qbk_poev_distra_raw))
        return round(qbk_poev_distra_clamped, 4)

    def validate_distractor_stat_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat policy_evaluator invariants and p_value bounds [18.0, 64.0]."""
        qbk_poev_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_poev_distra_issues.append("QBK-poev-05: missing distractor_stat_id")
        if self.p_value_poev < 18.0 or self.p_value_poev > 64.0:
            qbk_poev_distra_issues.append(f"QBK-poev-05: p_value={self.p_value_poev} outside [18.0, 64.0]")
        if self.question_bank_poev_stage not in QBK_POLICY_EVALUATOR_STATES:
            qbk_poev_distra_issues.append(f"QBK-poev-05: invalid stage {self.question_bank_poev_stage}")
        return len(qbk_poev_distra_issues) == 0, qbk_poev_distra_issues


class QuestionBankPolicyEvaluatorDistractorStatProcessor:
    """Institutional Policy Evaluator processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 64
    QBK_DISTRACTOR_STAT_FACTOR = 1.76

    def __init__(self):
        self._qbk_poev_distra_registry: Dict[str, QuestionBankPolicyEvaluatorDistractorStatRecord] = {}
        self._qbk_poev_distra_audit: List[str] = []

    def upsert_distractor_stat_poev(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankPolicyEvaluatorDistractorStatRecord:
        """Create or update DistractorStat record with p_value in policy_evaluator."""
        qbk_poev_distra_rec = QuestionBankPolicyEvaluatorDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_poev_stage=stage,
            p_value_poev=float(value),
        )
        self._qbk_poev_distra_registry[rec_id] = qbk_poev_distra_rec
        self._qbk_poev_distra_audit.append(f"QBK:poev:DistractorStat:{rec_id}={value:.2f}")
        return qbk_poev_distra_rec

    def evaluate_distractor_stat_cohort(self, qbk_poev_distra_samples: List[float]) -> Dict[str, Any]:
        """Compute DistractorStat cohort dispersion and z-score outlier count."""
        if not qbk_poev_distra_samples:
            return {"entity": "DistractorStat", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_poev_distra_scaled = [round((v * self.QBK_DISTRACTOR_STAT_FACTOR) + 3.9, 4) for v in qbk_poev_distra_samples]
        qbk_poev_distra_n = len(qbk_poev_distra_scaled)
        qbk_poev_distra_mean = sum(qbk_poev_distra_scaled) / float(qbk_poev_distra_n)
        qbk_poev_distra_var = sum((x - qbk_poev_distra_mean) ** 2 for x in qbk_poev_distra_scaled) / float(qbk_poev_distra_n)
        qbk_poev_distra_std = math.sqrt(qbk_poev_distra_var) or 1e-6
        qbk_poev_distra_outliers = sum(1 for x in qbk_poev_distra_scaled if abs(x - qbk_poev_distra_mean) > 2.0 * qbk_poev_distra_std)
        return {
            "entity": "DistractorStat",
            "metric": "p_value",
            "count": qbk_poev_distra_n,
            "mean": round(qbk_poev_distra_mean, 4),
            "std_dev": round(qbk_poev_distra_std, 4),
            "outliers": qbk_poev_distra_outliers,
        }

    def filter_distractor_stat_above_poev(self, min_p_value: float = 32.0) -> List[QuestionBankPolicyEvaluatorDistractorStatRecord]:
        """Return DistractorStat records in policy_evaluator where p_value_poev >= threshold."""
        return [r for r in self._qbk_poev_distra_registry.values() if r.p_value_poev >= min_p_value]

    def export_distractor_stat_snapshot_poev(self) -> str:
        """Serialize DistractorStat policy_evaluator registry state as JSON snapshot."""
        qbk_poev_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_poev_stage,
                "p_value": r.p_value_poev,
                "score": r.compute_distractor_stat_score_poev(),
            }
            for r in self._qbk_poev_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "policy_evaluator", "entity": "DistractorStat", "rows": qbk_poev_distra_rows}, indent=2)

@dataclass
class QuestionBankPolicyEvaluatorDifficultyParamRecord:
    """Institutional Policy Evaluator record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_poev_stage: str = "CALIBRATED"
    discrimination_poev: float = 5.1
    qbk_poev_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "poev", "difficulty_param"])
    qbk_poev_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_poev(self, weight: float = 1.08) -> float:
        """Evaluate poev weighted discrimination score for DifficultyParam."""
        qbk_poev_diffic_raw = (self.discrimination_poev * weight) + 1.1
        qbk_poev_diffic_clamped = max(4.0, min(93.0, qbk_poev_diffic_raw))
        return round(qbk_poev_diffic_clamped, 4)

    def validate_difficulty_param_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam policy_evaluator invariants and discrimination bounds [4.0, 93.0]."""
        qbk_poev_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_poev_diffic_issues.append("QBK-poev-06: missing difficulty_param_id")
        if self.discrimination_poev < 4.0 or self.discrimination_poev > 93.0:
            qbk_poev_diffic_issues.append(f"QBK-poev-06: discrimination={self.discrimination_poev} outside [4.0, 93.0]")
        if self.question_bank_poev_stage not in QBK_POLICY_EVALUATOR_STATES:
            qbk_poev_diffic_issues.append(f"QBK-poev-06: invalid stage {self.question_bank_poev_stage}")
        return len(qbk_poev_diffic_issues) == 0, qbk_poev_diffic_issues


class QuestionBankPolicyEvaluatorDifficultyParamProcessor:
    """Institutional Policy Evaluator processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 93
    QBK_DIFFICULTY_PARAM_FACTOR = 1.08

    def __init__(self):
        self._qbk_poev_diffic_registry: Dict[str, QuestionBankPolicyEvaluatorDifficultyParamRecord] = {}
        self._qbk_poev_diffic_audit: List[str] = []

    def upsert_difficulty_param_poev(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankPolicyEvaluatorDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in policy_evaluator."""
        qbk_poev_diffic_rec = QuestionBankPolicyEvaluatorDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_poev_stage=stage,
            discrimination_poev=float(value),
        )
        self._qbk_poev_diffic_registry[rec_id] = qbk_poev_diffic_rec
        self._qbk_poev_diffic_audit.append(f"QBK:poev:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_poev_diffic_rec

    def smooth_difficulty_param_series(self, qbk_poev_diffic_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over DifficultyParam discrimination time series."""
        if not qbk_poev_diffic_series:
            return {"entity": "DifficultyParam", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        qbk_poev_diffic_ema = qbk_poev_diffic_series[0] * self.QBK_DIFFICULTY_PARAM_FACTOR
        qbk_poev_diffic_prev = qbk_poev_diffic_ema
        for qbk_poev_diffic_pt in qbk_poev_diffic_series[1:]:
            qbk_poev_diffic_prev = qbk_poev_diffic_ema
            qbk_poev_diffic_adj = (qbk_poev_diffic_pt * self.QBK_DIFFICULTY_PARAM_FACTOR) + 1.1
            qbk_poev_diffic_ema = (alpha * qbk_poev_diffic_adj) + ((1.0 - alpha) * qbk_poev_diffic_ema)
        return {
            "entity": "DifficultyParam",
            "metric": "discrimination",
            "ema": round(qbk_poev_diffic_ema, 4),
            "slope": round(qbk_poev_diffic_ema - qbk_poev_diffic_prev, 4),
        }

    def filter_difficulty_param_above_poev(self, min_discrimination: float = 21.5) -> List[QuestionBankPolicyEvaluatorDifficultyParamRecord]:
        """Return DifficultyParam records in policy_evaluator where discrimination_poev >= threshold."""
        return [r for r in self._qbk_poev_diffic_registry.values() if r.discrimination_poev >= min_discrimination]

    def export_difficulty_param_snapshot_poev(self) -> str:
        """Serialize DifficultyParam policy_evaluator registry state as JSON snapshot."""
        qbk_poev_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_poev_stage,
                "discrimination": r.discrimination_poev,
                "score": r.compute_difficulty_param_score_poev(),
            }
            for r in self._qbk_poev_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "policy_evaluator", "entity": "DifficultyParam", "rows": qbk_poev_diffic_rows}, indent=2)
