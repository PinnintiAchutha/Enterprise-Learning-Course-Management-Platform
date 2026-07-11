"""Enterprise LMS Question Bank: Alert & Notification Dispatcher.

Domain Code: QBK | Module: question_bank.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_NOTIFICATION_DISPATCHER_VERSION = "2.6.0"
QBK_NOTIFICATION_DISPATCHER_SEED = 390
QBK_NOTIFICATION_DISPATCHER_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_NOTIFICATION_DISPATCHER_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankNotificationDispatcherDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.65
    discrimination: float = 1.0
    guess_param: float = 40.0
    exposure_cnt: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_notification_dispatcher_390"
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

class QuestionBankNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Question Bank (QBK)."""

    def __init__(self, capacity: int = 490):
        self.capacity = capacity
        self._question_bank_notification_dispatcher_items: Dict[str, QuestionBankNotificationDispatcherDescriptor] = {}
        self._question_bank_notification_dispatcher_events: List[str] = []

    def register_item_stem_qbk(self, item: QuestionBankNotificationDispatcherDescriptor) -> QuestionBankNotificationDispatcherDescriptor:
        """Register ItemStem descriptor inside Question Bank notification_dispatcher."""
        uid = item.question_bank_uid
        self._question_bank_notification_dispatcher_items[uid] = item
        self._question_bank_notification_dispatcher_events.append(f"QBK:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_qti_envelope_qbk(self) -> Dict[str, Any]:
        """Summarize p_value and discrimination across registered QtiEnvelope records."""
        items = list(self._question_bank_notification_dispatcher_items.values())
        if not items:
            return {"domain": "question_bank", "archetype": "notification_dispatcher", "count": 0, "p_value_avg": 0.0}
        avg_m0 = sum(getattr(it, "p_value", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "discrimination", 0.0) for it in items) / len(items)
        return {
            "domain": "question_bank",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "p_value_avg": round(avg_m0, 4),
            "discrimination_avg": round(avg_m1, 4),
        }

@dataclass
class QuestionBankNotificationDispatcherItemStemRecord:
    """Alert & Notification Dispatcher record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_nodi_stage: str = "AUTHORED"
    p_value_nodi: float = 20.2
    qbk_nodi_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "nodi", "item_stem"])
    qbk_nodi_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_nodi(self, weight: float = 1.5) -> float:
        """Evaluate nodi weighted p_value score for ItemStem."""
        qbk_nodi_item_s_raw = (self.p_value_nodi * weight) + 4.2
        qbk_nodi_item_s_clamped = max(16.0, min(140.0, qbk_nodi_item_s_raw))
        return round(qbk_nodi_item_s_clamped, 4)

    def validate_item_stem_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem notification_dispatcher invariants and p_value bounds [16.0, 140.0]."""
        qbk_nodi_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_nodi_item_s_issues.append("QBK-nodi-01: missing item_stem_id")
        if self.p_value_nodi < 16.0 or self.p_value_nodi > 140.0:
            qbk_nodi_item_s_issues.append(f"QBK-nodi-01: p_value={self.p_value_nodi} outside [16.0, 140.0]")
        if self.question_bank_nodi_stage not in QBK_NOTIFICATION_DISPATCHER_STATES:
            qbk_nodi_item_s_issues.append(f"QBK-nodi-01: invalid stage {self.question_bank_nodi_stage}")
        return len(qbk_nodi_item_s_issues) == 0, qbk_nodi_item_s_issues


class QuestionBankNotificationDispatcherItemStemProcessor:
    """Alert & Notification Dispatcher processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 140
    QBK_ITEM_STEM_FACTOR = 1.5

    def __init__(self):
        self._qbk_nodi_item_s_registry: Dict[str, QuestionBankNotificationDispatcherItemStemRecord] = {}
        self._qbk_nodi_item_s_audit: List[str] = []

    def upsert_item_stem_nodi(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankNotificationDispatcherItemStemRecord:
        """Create or update ItemStem record with p_value in notification_dispatcher."""
        qbk_nodi_item_s_rec = QuestionBankNotificationDispatcherItemStemRecord(
            item_stem_id=rec_id,
            question_bank_nodi_stage=stage,
            p_value_nodi=float(value),
        )
        self._qbk_nodi_item_s_registry[rec_id] = qbk_nodi_item_s_rec
        self._qbk_nodi_item_s_audit.append(f"QBK:nodi:ItemStem:{rec_id}={value:.2f}")
        return qbk_nodi_item_s_rec

    def quantiles_item_stem_band(self, qbk_nodi_item_s_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ItemStem p_value."""
        if not qbk_nodi_item_s_values:
            return {"entity": "ItemStem", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_nodi_item_s_sorted = sorted(round(v * self.QBK_ITEM_STEM_FACTOR + 4.2, 4) for v in qbk_nodi_item_s_values)
        qbk_nodi_item_s_k = len(qbk_nodi_item_s_sorted) - 1
        qbk_nodi_item_s_p25 = qbk_nodi_item_s_sorted[int(0.25 * qbk_nodi_item_s_k)]
        qbk_nodi_item_s_p50 = qbk_nodi_item_s_sorted[int(0.50 * qbk_nodi_item_s_k)]
        qbk_nodi_item_s_p90 = qbk_nodi_item_s_sorted[int(0.90 * qbk_nodi_item_s_k)]
        return {
            "entity": "ItemStem",
            "metric": "p_value",
            "p25": qbk_nodi_item_s_p25,
            "p50": qbk_nodi_item_s_p50,
            "p90": qbk_nodi_item_s_p90,
        }

    def filter_item_stem_above_nodi(self, min_p_value: float = 16.0) -> List[QuestionBankNotificationDispatcherItemStemRecord]:
        """Return ItemStem records in notification_dispatcher where p_value_nodi >= threshold."""
        return [r for r in self._qbk_nodi_item_s_registry.values() if r.p_value_nodi >= min_p_value]

    def export_item_stem_snapshot_nodi(self) -> str:
        """Serialize ItemStem notification_dispatcher registry state as JSON snapshot."""
        qbk_nodi_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_nodi_stage,
                "p_value": r.p_value_nodi,
                "score": r.compute_item_stem_score_nodi(),
            }
            for r in self._qbk_nodi_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "notification_dispatcher", "entity": "ItemStem", "rows": qbk_nodi_item_s_rows}, indent=2)

@dataclass
class QuestionBankNotificationDispatcherQtiEnvelopeRecord:
    """Alert & Notification Dispatcher record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_nodi_stage: str = "CALIBRATED"
    discrimination_nodi: float = 2.9
    qbk_nodi_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "nodi", "qti_envelope"])
    qbk_nodi_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_nodi(self, weight: float = 1.67) -> float:
        """Evaluate nodi weighted discrimination score for QtiEnvelope."""
        qbk_nodi_qti_en_raw = (self.discrimination_nodi * weight) + 0.9
        qbk_nodi_qti_en_clamped = max(2.0, min(169.0, qbk_nodi_qti_en_raw))
        return round(qbk_nodi_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope notification_dispatcher invariants and discrimination bounds [2.0, 169.0]."""
        qbk_nodi_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_nodi_qti_en_issues.append("QBK-nodi-02: missing qti_envelope_id")
        if self.discrimination_nodi < 2.0 or self.discrimination_nodi > 169.0:
            qbk_nodi_qti_en_issues.append(f"QBK-nodi-02: discrimination={self.discrimination_nodi} outside [2.0, 169.0]")
        if self.question_bank_nodi_stage not in QBK_NOTIFICATION_DISPATCHER_STATES:
            qbk_nodi_qti_en_issues.append(f"QBK-nodi-02: invalid stage {self.question_bank_nodi_stage}")
        return len(qbk_nodi_qti_en_issues) == 0, qbk_nodi_qti_en_issues


class QuestionBankNotificationDispatcherQtiEnvelopeProcessor:
    """Alert & Notification Dispatcher processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 169
    QBK_QTI_ENVELOPE_FACTOR = 1.67

    def __init__(self):
        self._qbk_nodi_qti_en_registry: Dict[str, QuestionBankNotificationDispatcherQtiEnvelopeRecord] = {}
        self._qbk_nodi_qti_en_audit: List[str] = []

    def upsert_qti_envelope_nodi(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankNotificationDispatcherQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in notification_dispatcher."""
        qbk_nodi_qti_en_rec = QuestionBankNotificationDispatcherQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_nodi_stage=stage,
            discrimination_nodi=float(value),
        )
        self._qbk_nodi_qti_en_registry[rec_id] = qbk_nodi_qti_en_rec
        self._qbk_nodi_qti_en_audit.append(f"QBK:nodi:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_nodi_qti_en_rec

    def audit_qti_envelope_drift(self, qbk_nodi_qti_en_obs: List[float]) -> Dict[str, Any]:
        """Evaluate QtiEnvelope threshold drift and integrity digest."""
        qbk_nodi_qti_en_breaches = [x for x in qbk_nodi_qti_en_obs if x < 2.0 or x > 169.0]
        qbk_nodi_qti_en_digest_src = f"QBK:nodi:QtiEnvelope:{len(qbk_nodi_qti_en_obs)}:{len(qbk_nodi_qti_en_breaches)}"
        qbk_nodi_qti_en_digest = hashlib.sha256(qbk_nodi_qti_en_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_nodi_qti_en_ratio = round(len(qbk_nodi_qti_en_breaches) / float(len(qbk_nodi_qti_en_obs)), 4) if qbk_nodi_qti_en_obs else 0.0
        return {
            "entity": "QtiEnvelope",
            "total": len(qbk_nodi_qti_en_obs),
            "breaches": len(qbk_nodi_qti_en_breaches),
            "breach_ratio": qbk_nodi_qti_en_ratio,
            "digest": qbk_nodi_qti_en_digest,
        }

    def filter_qti_envelope_above_nodi(self, min_discrimination: float = 5.5) -> List[QuestionBankNotificationDispatcherQtiEnvelopeRecord]:
        """Return QtiEnvelope records in notification_dispatcher where discrimination_nodi >= threshold."""
        return [r for r in self._qbk_nodi_qti_en_registry.values() if r.discrimination_nodi >= min_discrimination]

    def export_qti_envelope_snapshot_nodi(self) -> str:
        """Serialize QtiEnvelope notification_dispatcher registry state as JSON snapshot."""
        qbk_nodi_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_nodi_stage,
                "discrimination": r.discrimination_nodi,
                "score": r.compute_qti_envelope_score_nodi(),
            }
            for r in self._qbk_nodi_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "notification_dispatcher", "entity": "QtiEnvelope", "rows": qbk_nodi_qti_en_rows}, indent=2)

@dataclass
class QuestionBankNotificationDispatcherAikenBlockRecord:
    """Alert & Notification Dispatcher record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_nodi_stage: str = "ACTIVE"
    guess_param_nodi: float = 15.3
    qbk_nodi_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "nodi", "aiken_block"])
    qbk_nodi_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_nodi(self, weight: float = 1.84) -> float:
        """Evaluate nodi weighted guess_param score for AikenBlock."""
        qbk_nodi_aiken__raw = (self.guess_param_nodi * weight) + 2.3
        qbk_nodi_aiken__clamped = max(13.0, min(198.0, qbk_nodi_aiken__raw))
        return round(qbk_nodi_aiken__clamped, 4)

    def validate_aiken_block_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock notification_dispatcher invariants and guess_param bounds [13.0, 198.0]."""
        qbk_nodi_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_nodi_aiken__issues.append("QBK-nodi-03: missing aiken_block_id")
        if self.guess_param_nodi < 13.0 or self.guess_param_nodi > 198.0:
            qbk_nodi_aiken__issues.append(f"QBK-nodi-03: guess_param={self.guess_param_nodi} outside [13.0, 198.0]")
        if self.question_bank_nodi_stage not in QBK_NOTIFICATION_DISPATCHER_STATES:
            qbk_nodi_aiken__issues.append(f"QBK-nodi-03: invalid stage {self.question_bank_nodi_stage}")
        return len(qbk_nodi_aiken__issues) == 0, qbk_nodi_aiken__issues


class QuestionBankNotificationDispatcherAikenBlockProcessor:
    """Alert & Notification Dispatcher processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 198
    QBK_AIKEN_BLOCK_FACTOR = 1.84

    def __init__(self):
        self._qbk_nodi_aiken__registry: Dict[str, QuestionBankNotificationDispatcherAikenBlockRecord] = {}
        self._qbk_nodi_aiken__audit: List[str] = []

    def upsert_aiken_block_nodi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankNotificationDispatcherAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in notification_dispatcher."""
        qbk_nodi_aiken__rec = QuestionBankNotificationDispatcherAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_nodi_stage=stage,
            guess_param_nodi=float(value),
        )
        self._qbk_nodi_aiken__registry[rec_id] = qbk_nodi_aiken__rec
        self._qbk_nodi_aiken__audit.append(f"QBK:nodi:AikenBlock:{rec_id}={value:.2f}")
        return qbk_nodi_aiken__rec

    def entropy_aiken_block_buckets(self, qbk_nodi_aiken__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for AikenBlock."""
        if not qbk_nodi_aiken__points:
            return {"entity": "AikenBlock", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        qbk_nodi_aiken__lo, qbk_nodi_aiken__hi = min(qbk_nodi_aiken__points), max(qbk_nodi_aiken__points)
        qbk_nodi_aiken__span = (qbk_nodi_aiken__hi - qbk_nodi_aiken__lo) or 1.0
        qbk_nodi_aiken__hist = [0] * bins
        for qbk_nodi_aiken__p in qbk_nodi_aiken__points:
            qbk_nodi_aiken__bi = min(bins - 1, int(((qbk_nodi_aiken__p - qbk_nodi_aiken__lo) / qbk_nodi_aiken__span) * bins))
            qbk_nodi_aiken__hist[qbk_nodi_aiken__bi] += 1
        qbk_nodi_aiken__tot = float(len(qbk_nodi_aiken__points))
        qbk_nodi_aiken__ent = -sum((c / qbk_nodi_aiken__tot) * math.log2(c / qbk_nodi_aiken__tot) for c in qbk_nodi_aiken__hist if c > 0)
        return {
            "entity": "AikenBlock",
            "bins": qbk_nodi_aiken__hist,
            "entropy": round(qbk_nodi_aiken__ent, 4),
        }

    def filter_aiken_block_above_nodi(self, min_guess_param: float = 20.0) -> List[QuestionBankNotificationDispatcherAikenBlockRecord]:
        """Return AikenBlock records in notification_dispatcher where guess_param_nodi >= threshold."""
        return [r for r in self._qbk_nodi_aiken__registry.values() if r.guess_param_nodi >= min_guess_param]

    def export_aiken_block_snapshot_nodi(self) -> str:
        """Serialize AikenBlock notification_dispatcher registry state as JSON snapshot."""
        qbk_nodi_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_nodi_stage,
                "guess_param": r.guess_param_nodi,
                "score": r.compute_aiken_block_score_nodi(),
            }
            for r in self._qbk_nodi_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "notification_dispatcher", "entity": "AikenBlock", "rows": qbk_nodi_aiken__rows}, indent=2)

@dataclass
class QuestionBankNotificationDispatcherBloomTagRecord:
    """Alert & Notification Dispatcher record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_nodi_stage: str = "RETIRED"
    exposure_cnt_nodi: float = 27.7
    qbk_nodi_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "nodi", "bloom_tag"])
    qbk_nodi_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_nodi(self, weight: float = 1.16) -> float:
        """Evaluate nodi weighted exposure_cnt score for BloomTag."""
        qbk_nodi_bloom__raw = (self.exposure_cnt_nodi * weight) + 3.7
        qbk_nodi_bloom__clamped = max(24.0, min(77.0, qbk_nodi_bloom__raw))
        return round(qbk_nodi_bloom__clamped, 4)

    def validate_bloom_tag_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag notification_dispatcher invariants and exposure_cnt bounds [24.0, 77.0]."""
        qbk_nodi_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_nodi_bloom__issues.append("QBK-nodi-04: missing bloom_tag_id")
        if self.exposure_cnt_nodi < 24.0 or self.exposure_cnt_nodi > 77.0:
            qbk_nodi_bloom__issues.append(f"QBK-nodi-04: exposure_cnt={self.exposure_cnt_nodi} outside [24.0, 77.0]")
        if self.question_bank_nodi_stage not in QBK_NOTIFICATION_DISPATCHER_STATES:
            qbk_nodi_bloom__issues.append(f"QBK-nodi-04: invalid stage {self.question_bank_nodi_stage}")
        return len(qbk_nodi_bloom__issues) == 0, qbk_nodi_bloom__issues


class QuestionBankNotificationDispatcherBloomTagProcessor:
    """Alert & Notification Dispatcher processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 77
    QBK_BLOOM_TAG_FACTOR = 1.16

    def __init__(self):
        self._qbk_nodi_bloom__registry: Dict[str, QuestionBankNotificationDispatcherBloomTagRecord] = {}
        self._qbk_nodi_bloom__audit: List[str] = []

    def upsert_bloom_tag_nodi(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankNotificationDispatcherBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in notification_dispatcher."""
        qbk_nodi_bloom__rec = QuestionBankNotificationDispatcherBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_nodi_stage=stage,
            exposure_cnt_nodi=float(value),
        )
        self._qbk_nodi_bloom__registry[rec_id] = qbk_nodi_bloom__rec
        self._qbk_nodi_bloom__audit.append(f"QBK:nodi:BloomTag:{rec_id}={value:.2f}")
        return qbk_nodi_bloom__rec

    def evaluate_bloom_tag_cohort(self, qbk_nodi_bloom__samples: List[float]) -> Dict[str, Any]:
        """Compute BloomTag cohort dispersion and z-score outlier count."""
        if not qbk_nodi_bloom__samples:
            return {"entity": "BloomTag", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_nodi_bloom__scaled = [round((v * self.QBK_BLOOM_TAG_FACTOR) + 3.7, 4) for v in qbk_nodi_bloom__samples]
        qbk_nodi_bloom__n = len(qbk_nodi_bloom__scaled)
        qbk_nodi_bloom__mean = sum(qbk_nodi_bloom__scaled) / float(qbk_nodi_bloom__n)
        qbk_nodi_bloom__var = sum((x - qbk_nodi_bloom__mean) ** 2 for x in qbk_nodi_bloom__scaled) / float(qbk_nodi_bloom__n)
        qbk_nodi_bloom__std = math.sqrt(qbk_nodi_bloom__var) or 1e-6
        qbk_nodi_bloom__outliers = sum(1 for x in qbk_nodi_bloom__scaled if abs(x - qbk_nodi_bloom__mean) > 2.0 * qbk_nodi_bloom__std)
        return {
            "entity": "BloomTag",
            "metric": "exposure_cnt",
            "count": qbk_nodi_bloom__n,
            "mean": round(qbk_nodi_bloom__mean, 4),
            "std_dev": round(qbk_nodi_bloom__std, 4),
            "outliers": qbk_nodi_bloom__outliers,
        }

    def filter_bloom_tag_above_nodi(self, min_exposure_cnt: float = 34.5) -> List[QuestionBankNotificationDispatcherBloomTagRecord]:
        """Return BloomTag records in notification_dispatcher where exposure_cnt_nodi >= threshold."""
        return [r for r in self._qbk_nodi_bloom__registry.values() if r.exposure_cnt_nodi >= min_exposure_cnt]

    def export_bloom_tag_snapshot_nodi(self) -> str:
        """Serialize BloomTag notification_dispatcher registry state as JSON snapshot."""
        qbk_nodi_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_nodi_stage,
                "exposure_cnt": r.exposure_cnt_nodi,
                "score": r.compute_bloom_tag_score_nodi(),
            }
            for r in self._qbk_nodi_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "notification_dispatcher", "entity": "BloomTag", "rows": qbk_nodi_bloom__rows}, indent=2)

@dataclass
class QuestionBankNotificationDispatcherDistractorStatRecord:
    """Alert & Notification Dispatcher record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_nodi_stage: str = "AUTHORED"
    p_value_nodi: float = 10.4
    qbk_nodi_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "nodi", "distractor_stat"])
    qbk_nodi_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_nodi(self, weight: float = 1.33) -> float:
        """Evaluate nodi weighted p_value score for DistractorStat."""
        qbk_nodi_distra_raw = (self.p_value_nodi * weight) + 0.4
        qbk_nodi_distra_clamped = max(10.0, min(106.0, qbk_nodi_distra_raw))
        return round(qbk_nodi_distra_clamped, 4)

    def validate_distractor_stat_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat notification_dispatcher invariants and p_value bounds [10.0, 106.0]."""
        qbk_nodi_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_nodi_distra_issues.append("QBK-nodi-05: missing distractor_stat_id")
        if self.p_value_nodi < 10.0 or self.p_value_nodi > 106.0:
            qbk_nodi_distra_issues.append(f"QBK-nodi-05: p_value={self.p_value_nodi} outside [10.0, 106.0]")
        if self.question_bank_nodi_stage not in QBK_NOTIFICATION_DISPATCHER_STATES:
            qbk_nodi_distra_issues.append(f"QBK-nodi-05: invalid stage {self.question_bank_nodi_stage}")
        return len(qbk_nodi_distra_issues) == 0, qbk_nodi_distra_issues


class QuestionBankNotificationDispatcherDistractorStatProcessor:
    """Alert & Notification Dispatcher processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 106
    QBK_DISTRACTOR_STAT_FACTOR = 1.33

    def __init__(self):
        self._qbk_nodi_distra_registry: Dict[str, QuestionBankNotificationDispatcherDistractorStatRecord] = {}
        self._qbk_nodi_distra_audit: List[str] = []

    def upsert_distractor_stat_nodi(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankNotificationDispatcherDistractorStatRecord:
        """Create or update DistractorStat record with p_value in notification_dispatcher."""
        qbk_nodi_distra_rec = QuestionBankNotificationDispatcherDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_nodi_stage=stage,
            p_value_nodi=float(value),
        )
        self._qbk_nodi_distra_registry[rec_id] = qbk_nodi_distra_rec
        self._qbk_nodi_distra_audit.append(f"QBK:nodi:DistractorStat:{rec_id}={value:.2f}")
        return qbk_nodi_distra_rec

    def smooth_distractor_stat_series(self, qbk_nodi_distra_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over DistractorStat p_value time series."""
        if not qbk_nodi_distra_series:
            return {"entity": "DistractorStat", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        qbk_nodi_distra_ema = qbk_nodi_distra_series[0] * self.QBK_DISTRACTOR_STAT_FACTOR
        qbk_nodi_distra_prev = qbk_nodi_distra_ema
        for qbk_nodi_distra_pt in qbk_nodi_distra_series[1:]:
            qbk_nodi_distra_prev = qbk_nodi_distra_ema
            qbk_nodi_distra_adj = (qbk_nodi_distra_pt * self.QBK_DISTRACTOR_STAT_FACTOR) + 0.4
            qbk_nodi_distra_ema = (alpha * qbk_nodi_distra_adj) + ((1.0 - alpha) * qbk_nodi_distra_ema)
        return {
            "entity": "DistractorStat",
            "metric": "p_value",
            "ema": round(qbk_nodi_distra_ema, 4),
            "slope": round(qbk_nodi_distra_ema - qbk_nodi_distra_prev, 4),
        }

    def filter_distractor_stat_above_nodi(self, min_p_value: float = 24.0) -> List[QuestionBankNotificationDispatcherDistractorStatRecord]:
        """Return DistractorStat records in notification_dispatcher where p_value_nodi >= threshold."""
        return [r for r in self._qbk_nodi_distra_registry.values() if r.p_value_nodi >= min_p_value]

    def export_distractor_stat_snapshot_nodi(self) -> str:
        """Serialize DistractorStat notification_dispatcher registry state as JSON snapshot."""
        qbk_nodi_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_nodi_stage,
                "p_value": r.p_value_nodi,
                "score": r.compute_distractor_stat_score_nodi(),
            }
            for r in self._qbk_nodi_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "notification_dispatcher", "entity": "DistractorStat", "rows": qbk_nodi_distra_rows}, indent=2)

@dataclass
class QuestionBankNotificationDispatcherDifficultyParamRecord:
    """Alert & Notification Dispatcher record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_nodi_stage: str = "CALIBRATED"
    discrimination_nodi: float = 22.8
    qbk_nodi_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "nodi", "difficulty_param"])
    qbk_nodi_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_nodi(self, weight: float = 1.5) -> float:
        """Evaluate nodi weighted discrimination score for DifficultyParam."""
        qbk_nodi_diffic_raw = (self.discrimination_nodi * weight) + 1.8
        qbk_nodi_diffic_clamped = max(21.0, min(135.0, qbk_nodi_diffic_raw))
        return round(qbk_nodi_diffic_clamped, 4)

    def validate_difficulty_param_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam notification_dispatcher invariants and discrimination bounds [21.0, 135.0]."""
        qbk_nodi_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_nodi_diffic_issues.append("QBK-nodi-06: missing difficulty_param_id")
        if self.discrimination_nodi < 21.0 or self.discrimination_nodi > 135.0:
            qbk_nodi_diffic_issues.append(f"QBK-nodi-06: discrimination={self.discrimination_nodi} outside [21.0, 135.0]")
        if self.question_bank_nodi_stage not in QBK_NOTIFICATION_DISPATCHER_STATES:
            qbk_nodi_diffic_issues.append(f"QBK-nodi-06: invalid stage {self.question_bank_nodi_stage}")
        return len(qbk_nodi_diffic_issues) == 0, qbk_nodi_diffic_issues


class QuestionBankNotificationDispatcherDifficultyParamProcessor:
    """Alert & Notification Dispatcher processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 135
    QBK_DIFFICULTY_PARAM_FACTOR = 1.5

    def __init__(self):
        self._qbk_nodi_diffic_registry: Dict[str, QuestionBankNotificationDispatcherDifficultyParamRecord] = {}
        self._qbk_nodi_diffic_audit: List[str] = []

    def upsert_difficulty_param_nodi(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankNotificationDispatcherDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in notification_dispatcher."""
        qbk_nodi_diffic_rec = QuestionBankNotificationDispatcherDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_nodi_stage=stage,
            discrimination_nodi=float(value),
        )
        self._qbk_nodi_diffic_registry[rec_id] = qbk_nodi_diffic_rec
        self._qbk_nodi_diffic_audit.append(f"QBK:nodi:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_nodi_diffic_rec

    def quantiles_difficulty_param_band(self, qbk_nodi_diffic_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DifficultyParam discrimination."""
        if not qbk_nodi_diffic_values:
            return {"entity": "DifficultyParam", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_nodi_diffic_sorted = sorted(round(v * self.QBK_DIFFICULTY_PARAM_FACTOR + 1.8, 4) for v in qbk_nodi_diffic_values)
        qbk_nodi_diffic_k = len(qbk_nodi_diffic_sorted) - 1
        qbk_nodi_diffic_p25 = qbk_nodi_diffic_sorted[int(0.25 * qbk_nodi_diffic_k)]
        qbk_nodi_diffic_p50 = qbk_nodi_diffic_sorted[int(0.50 * qbk_nodi_diffic_k)]
        qbk_nodi_diffic_p90 = qbk_nodi_diffic_sorted[int(0.90 * qbk_nodi_diffic_k)]
        return {
            "entity": "DifficultyParam",
            "metric": "discrimination",
            "p25": qbk_nodi_diffic_p25,
            "p50": qbk_nodi_diffic_p50,
            "p90": qbk_nodi_diffic_p90,
        }

    def filter_difficulty_param_above_nodi(self, min_discrimination: float = 38.5) -> List[QuestionBankNotificationDispatcherDifficultyParamRecord]:
        """Return DifficultyParam records in notification_dispatcher where discrimination_nodi >= threshold."""
        return [r for r in self._qbk_nodi_diffic_registry.values() if r.discrimination_nodi >= min_discrimination]

    def export_difficulty_param_snapshot_nodi(self) -> str:
        """Serialize DifficultyParam notification_dispatcher registry state as JSON snapshot."""
        qbk_nodi_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_nodi_stage,
                "discrimination": r.discrimination_nodi,
                "score": r.compute_difficulty_param_score_nodi(),
            }
            for r in self._qbk_nodi_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "notification_dispatcher", "entity": "DifficultyParam", "rows": qbk_nodi_diffic_rows}, indent=2)
