"""Enterprise LMS Question Bank: Domain Event Bus Subscriber.

Domain Code: QBK | Module: question_bank.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.2"
QBK_EVENT_BUS_SUBSCRIBER_SEED = 292
QBK_EVENT_BUS_SUBSCRIBER_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_EVENT_BUS_SUBSCRIBER_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankEventBusSubscriberDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.67
    discrimination: float = 2.1
    guess_param: float = 32.0
    exposure_cnt: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_event_bus_subscriber_292"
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

class QuestionBankEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Question Bank (QBK)."""

    def __init__(self, capacity: int = 392):
        self.capacity = capacity
        self._question_bank_event_bus_subscriber_items: Dict[str, QuestionBankEventBusSubscriberDescriptor] = {}
        self._question_bank_event_bus_subscriber_events: List[str] = []

    def register_item_stem_qbk(self, item: QuestionBankEventBusSubscriberDescriptor) -> QuestionBankEventBusSubscriberDescriptor:
        """Register ItemStem descriptor inside Question Bank event_bus_subscriber."""
        uid = item.question_bank_uid
        self._question_bank_event_bus_subscriber_items[uid] = item
        self._question_bank_event_bus_subscriber_events.append(f"QBK:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_qti_envelope_qbk(self) -> Dict[str, Any]:
        """Summarize p_value and discrimination across registered QtiEnvelope records."""
        items = list(self._question_bank_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "question_bank", "archetype": "event_bus_subscriber", "count": 0, "p_value_avg": 0.0}
        avg_m0 = sum(getattr(it, "p_value", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "discrimination", 0.0) for it in items) / len(items)
        return {
            "domain": "question_bank",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "p_value_avg": round(avg_m0, 4),
            "discrimination_avg": round(avg_m1, 4),
        }

@dataclass
class QuestionBankEventBusSubscriberItemStemRecord:
    """Domain Event Bus Subscriber record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_evbusu_stage: str = "AUTHORED"
    p_value_evbusu: float = 21.0
    qbk_evbusu_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "evbusu", "item_stem"])
    qbk_evbusu_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_evbusu(self, weight: float = 1.37) -> float:
        """Evaluate evbusu weighted p_value score for ItemStem."""
        qbk_evbusu_item_s_raw = (self.p_value_evbusu * weight) + 3.0
        qbk_evbusu_item_s_clamped = max(18.0, min(192.0, qbk_evbusu_item_s_raw))
        return round(qbk_evbusu_item_s_clamped, 4)

    def validate_item_stem_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem event_bus_subscriber invariants and p_value bounds [18.0, 192.0]."""
        qbk_evbusu_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_evbusu_item_s_issues.append("QBK-evbusu-01: missing item_stem_id")
        if self.p_value_evbusu < 18.0 or self.p_value_evbusu > 192.0:
            qbk_evbusu_item_s_issues.append(f"QBK-evbusu-01: p_value={self.p_value_evbusu} outside [18.0, 192.0]")
        if self.question_bank_evbusu_stage not in QBK_EVENT_BUS_SUBSCRIBER_STATES:
            qbk_evbusu_item_s_issues.append(f"QBK-evbusu-01: invalid stage {self.question_bank_evbusu_stage}")
        return len(qbk_evbusu_item_s_issues) == 0, qbk_evbusu_item_s_issues


class QuestionBankEventBusSubscriberItemStemProcessor:
    """Domain Event Bus Subscriber processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 192
    QBK_ITEM_STEM_FACTOR = 1.37

    def __init__(self):
        self._qbk_evbusu_item_s_registry: Dict[str, QuestionBankEventBusSubscriberItemStemRecord] = {}
        self._qbk_evbusu_item_s_audit: List[str] = []

    def upsert_item_stem_evbusu(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankEventBusSubscriberItemStemRecord:
        """Create or update ItemStem record with p_value in event_bus_subscriber."""
        qbk_evbusu_item_s_rec = QuestionBankEventBusSubscriberItemStemRecord(
            item_stem_id=rec_id,
            question_bank_evbusu_stage=stage,
            p_value_evbusu=float(value),
        )
        self._qbk_evbusu_item_s_registry[rec_id] = qbk_evbusu_item_s_rec
        self._qbk_evbusu_item_s_audit.append(f"QBK:evbusu:ItemStem:{rec_id}={value:.2f}")
        return qbk_evbusu_item_s_rec

    def audit_item_stem_drift(self, qbk_evbusu_item_s_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ItemStem threshold drift and integrity digest."""
        qbk_evbusu_item_s_breaches = [x for x in qbk_evbusu_item_s_obs if x < 18.0 or x > 192.0]
        qbk_evbusu_item_s_digest_src = f"QBK:evbusu:ItemStem:{len(qbk_evbusu_item_s_obs)}:{len(qbk_evbusu_item_s_breaches)}"
        qbk_evbusu_item_s_digest = hashlib.sha256(qbk_evbusu_item_s_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_evbusu_item_s_ratio = round(len(qbk_evbusu_item_s_breaches) / float(len(qbk_evbusu_item_s_obs)), 4) if qbk_evbusu_item_s_obs else 0.0
        return {
            "entity": "ItemStem",
            "total": len(qbk_evbusu_item_s_obs),
            "breaches": len(qbk_evbusu_item_s_breaches),
            "breach_ratio": qbk_evbusu_item_s_ratio,
            "digest": qbk_evbusu_item_s_digest,
        }

    def filter_item_stem_above_evbusu(self, min_p_value: float = 18.0) -> List[QuestionBankEventBusSubscriberItemStemRecord]:
        """Return ItemStem records in event_bus_subscriber where p_value_evbusu >= threshold."""
        return [r for r in self._qbk_evbusu_item_s_registry.values() if r.p_value_evbusu >= min_p_value]

    def export_item_stem_snapshot_evbusu(self) -> str:
        """Serialize ItemStem event_bus_subscriber registry state as JSON snapshot."""
        qbk_evbusu_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_evbusu_stage,
                "p_value": r.p_value_evbusu,
                "score": r.compute_item_stem_score_evbusu(),
            }
            for r in self._qbk_evbusu_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "event_bus_subscriber", "entity": "ItemStem", "rows": qbk_evbusu_item_s_rows}, indent=2)

@dataclass
class QuestionBankEventBusSubscriberQtiEnvelopeRecord:
    """Domain Event Bus Subscriber record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_evbusu_stage: str = "CALIBRATED"
    discrimination_evbusu: float = 8.0
    qbk_evbusu_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "evbusu", "qti_envelope"])
    qbk_evbusu_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_evbusu(self, weight: float = 1.54) -> float:
        """Evaluate evbusu weighted discrimination score for QtiEnvelope."""
        qbk_evbusu_qti_en_raw = (self.discrimination_evbusu * weight) + 4.0
        qbk_evbusu_qti_en_clamped = max(4.0, min(71.0, qbk_evbusu_qti_en_raw))
        return round(qbk_evbusu_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope event_bus_subscriber invariants and discrimination bounds [4.0, 71.0]."""
        qbk_evbusu_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_evbusu_qti_en_issues.append("QBK-evbusu-02: missing qti_envelope_id")
        if self.discrimination_evbusu < 4.0 or self.discrimination_evbusu > 71.0:
            qbk_evbusu_qti_en_issues.append(f"QBK-evbusu-02: discrimination={self.discrimination_evbusu} outside [4.0, 71.0]")
        if self.question_bank_evbusu_stage not in QBK_EVENT_BUS_SUBSCRIBER_STATES:
            qbk_evbusu_qti_en_issues.append(f"QBK-evbusu-02: invalid stage {self.question_bank_evbusu_stage}")
        return len(qbk_evbusu_qti_en_issues) == 0, qbk_evbusu_qti_en_issues


class QuestionBankEventBusSubscriberQtiEnvelopeProcessor:
    """Domain Event Bus Subscriber processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 71
    QBK_QTI_ENVELOPE_FACTOR = 1.54

    def __init__(self):
        self._qbk_evbusu_qti_en_registry: Dict[str, QuestionBankEventBusSubscriberQtiEnvelopeRecord] = {}
        self._qbk_evbusu_qti_en_audit: List[str] = []

    def upsert_qti_envelope_evbusu(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankEventBusSubscriberQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in event_bus_subscriber."""
        qbk_evbusu_qti_en_rec = QuestionBankEventBusSubscriberQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_evbusu_stage=stage,
            discrimination_evbusu=float(value),
        )
        self._qbk_evbusu_qti_en_registry[rec_id] = qbk_evbusu_qti_en_rec
        self._qbk_evbusu_qti_en_audit.append(f"QBK:evbusu:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_evbusu_qti_en_rec

    def entropy_qti_envelope_buckets(self, qbk_evbusu_qti_en_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for QtiEnvelope."""
        if not qbk_evbusu_qti_en_points:
            return {"entity": "QtiEnvelope", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        qbk_evbusu_qti_en_lo, qbk_evbusu_qti_en_hi = min(qbk_evbusu_qti_en_points), max(qbk_evbusu_qti_en_points)
        qbk_evbusu_qti_en_span = (qbk_evbusu_qti_en_hi - qbk_evbusu_qti_en_lo) or 1.0
        qbk_evbusu_qti_en_hist = [0] * bins
        for qbk_evbusu_qti_en_p in qbk_evbusu_qti_en_points:
            qbk_evbusu_qti_en_bi = min(bins - 1, int(((qbk_evbusu_qti_en_p - qbk_evbusu_qti_en_lo) / qbk_evbusu_qti_en_span) * bins))
            qbk_evbusu_qti_en_hist[qbk_evbusu_qti_en_bi] += 1
        qbk_evbusu_qti_en_tot = float(len(qbk_evbusu_qti_en_points))
        qbk_evbusu_qti_en_ent = -sum((c / qbk_evbusu_qti_en_tot) * math.log2(c / qbk_evbusu_qti_en_tot) for c in qbk_evbusu_qti_en_hist if c > 0)
        return {
            "entity": "QtiEnvelope",
            "bins": qbk_evbusu_qti_en_hist,
            "entropy": round(qbk_evbusu_qti_en_ent, 4),
        }

    def filter_qti_envelope_above_evbusu(self, min_discrimination: float = 7.5) -> List[QuestionBankEventBusSubscriberQtiEnvelopeRecord]:
        """Return QtiEnvelope records in event_bus_subscriber where discrimination_evbusu >= threshold."""
        return [r for r in self._qbk_evbusu_qti_en_registry.values() if r.discrimination_evbusu >= min_discrimination]

    def export_qti_envelope_snapshot_evbusu(self) -> str:
        """Serialize QtiEnvelope event_bus_subscriber registry state as JSON snapshot."""
        qbk_evbusu_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_evbusu_stage,
                "discrimination": r.discrimination_evbusu,
                "score": r.compute_qti_envelope_score_evbusu(),
            }
            for r in self._qbk_evbusu_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "event_bus_subscriber", "entity": "QtiEnvelope", "rows": qbk_evbusu_qti_en_rows}, indent=2)

@dataclass
class QuestionBankEventBusSubscriberAikenBlockRecord:
    """Domain Event Bus Subscriber record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_evbusu_stage: str = "ACTIVE"
    guess_param_evbusu: float = 15.3
    qbk_evbusu_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "evbusu", "aiken_block"])
    qbk_evbusu_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_evbusu(self, weight: float = 1.71) -> float:
        """Evaluate evbusu weighted guess_param score for AikenBlock."""
        qbk_evbusu_aiken__raw = (self.guess_param_evbusu * weight) + 0.3
        qbk_evbusu_aiken__clamped = max(15.0, min(100.0, qbk_evbusu_aiken__raw))
        return round(qbk_evbusu_aiken__clamped, 4)

    def validate_aiken_block_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock event_bus_subscriber invariants and guess_param bounds [15.0, 100.0]."""
        qbk_evbusu_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_evbusu_aiken__issues.append("QBK-evbusu-03: missing aiken_block_id")
        if self.guess_param_evbusu < 15.0 or self.guess_param_evbusu > 100.0:
            qbk_evbusu_aiken__issues.append(f"QBK-evbusu-03: guess_param={self.guess_param_evbusu} outside [15.0, 100.0]")
        if self.question_bank_evbusu_stage not in QBK_EVENT_BUS_SUBSCRIBER_STATES:
            qbk_evbusu_aiken__issues.append(f"QBK-evbusu-03: invalid stage {self.question_bank_evbusu_stage}")
        return len(qbk_evbusu_aiken__issues) == 0, qbk_evbusu_aiken__issues


class QuestionBankEventBusSubscriberAikenBlockProcessor:
    """Domain Event Bus Subscriber processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 100
    QBK_AIKEN_BLOCK_FACTOR = 1.71

    def __init__(self):
        self._qbk_evbusu_aiken__registry: Dict[str, QuestionBankEventBusSubscriberAikenBlockRecord] = {}
        self._qbk_evbusu_aiken__audit: List[str] = []

    def upsert_aiken_block_evbusu(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankEventBusSubscriberAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in event_bus_subscriber."""
        qbk_evbusu_aiken__rec = QuestionBankEventBusSubscriberAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_evbusu_stage=stage,
            guess_param_evbusu=float(value),
        )
        self._qbk_evbusu_aiken__registry[rec_id] = qbk_evbusu_aiken__rec
        self._qbk_evbusu_aiken__audit.append(f"QBK:evbusu:AikenBlock:{rec_id}={value:.2f}")
        return qbk_evbusu_aiken__rec

    def evaluate_aiken_block_cohort(self, qbk_evbusu_aiken__samples: List[float]) -> Dict[str, Any]:
        """Compute AikenBlock cohort dispersion and z-score outlier count."""
        if not qbk_evbusu_aiken__samples:
            return {"entity": "AikenBlock", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_evbusu_aiken__scaled = [round((v * self.QBK_AIKEN_BLOCK_FACTOR) + 0.3, 4) for v in qbk_evbusu_aiken__samples]
        qbk_evbusu_aiken__n = len(qbk_evbusu_aiken__scaled)
        qbk_evbusu_aiken__mean = sum(qbk_evbusu_aiken__scaled) / float(qbk_evbusu_aiken__n)
        qbk_evbusu_aiken__var = sum((x - qbk_evbusu_aiken__mean) ** 2 for x in qbk_evbusu_aiken__scaled) / float(qbk_evbusu_aiken__n)
        qbk_evbusu_aiken__std = math.sqrt(qbk_evbusu_aiken__var) or 1e-6
        qbk_evbusu_aiken__outliers = sum(1 for x in qbk_evbusu_aiken__scaled if abs(x - qbk_evbusu_aiken__mean) > 2.0 * qbk_evbusu_aiken__std)
        return {
            "entity": "AikenBlock",
            "metric": "guess_param",
            "count": qbk_evbusu_aiken__n,
            "mean": round(qbk_evbusu_aiken__mean, 4),
            "std_dev": round(qbk_evbusu_aiken__std, 4),
            "outliers": qbk_evbusu_aiken__outliers,
        }

    def filter_aiken_block_above_evbusu(self, min_guess_param: float = 22.0) -> List[QuestionBankEventBusSubscriberAikenBlockRecord]:
        """Return AikenBlock records in event_bus_subscriber where guess_param_evbusu >= threshold."""
        return [r for r in self._qbk_evbusu_aiken__registry.values() if r.guess_param_evbusu >= min_guess_param]

    def export_aiken_block_snapshot_evbusu(self) -> str:
        """Serialize AikenBlock event_bus_subscriber registry state as JSON snapshot."""
        qbk_evbusu_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_evbusu_stage,
                "guess_param": r.guess_param_evbusu,
                "score": r.compute_aiken_block_score_evbusu(),
            }
            for r in self._qbk_evbusu_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "event_bus_subscriber", "entity": "AikenBlock", "rows": qbk_evbusu_aiken__rows}, indent=2)

@dataclass
class QuestionBankEventBusSubscriberBloomTagRecord:
    """Domain Event Bus Subscriber record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_evbusu_stage: str = "RETIRED"
    exposure_cnt_evbusu: float = 2.3
    qbk_evbusu_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "evbusu", "bloom_tag"])
    qbk_evbusu_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_evbusu(self, weight: float = 1.03) -> float:
        """Evaluate evbusu weighted exposure_cnt score for BloomTag."""
        qbk_evbusu_bloom__raw = (self.exposure_cnt_evbusu * weight) + 1.3
        qbk_evbusu_bloom__clamped = max(1.0, min(129.0, qbk_evbusu_bloom__raw))
        return round(qbk_evbusu_bloom__clamped, 4)

    def validate_bloom_tag_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag event_bus_subscriber invariants and exposure_cnt bounds [1.0, 129.0]."""
        qbk_evbusu_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_evbusu_bloom__issues.append("QBK-evbusu-04: missing bloom_tag_id")
        if self.exposure_cnt_evbusu < 1.0 or self.exposure_cnt_evbusu > 129.0:
            qbk_evbusu_bloom__issues.append(f"QBK-evbusu-04: exposure_cnt={self.exposure_cnt_evbusu} outside [1.0, 129.0]")
        if self.question_bank_evbusu_stage not in QBK_EVENT_BUS_SUBSCRIBER_STATES:
            qbk_evbusu_bloom__issues.append(f"QBK-evbusu-04: invalid stage {self.question_bank_evbusu_stage}")
        return len(qbk_evbusu_bloom__issues) == 0, qbk_evbusu_bloom__issues


class QuestionBankEventBusSubscriberBloomTagProcessor:
    """Domain Event Bus Subscriber processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 129
    QBK_BLOOM_TAG_FACTOR = 1.03

    def __init__(self):
        self._qbk_evbusu_bloom__registry: Dict[str, QuestionBankEventBusSubscriberBloomTagRecord] = {}
        self._qbk_evbusu_bloom__audit: List[str] = []

    def upsert_bloom_tag_evbusu(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankEventBusSubscriberBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in event_bus_subscriber."""
        qbk_evbusu_bloom__rec = QuestionBankEventBusSubscriberBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_evbusu_stage=stage,
            exposure_cnt_evbusu=float(value),
        )
        self._qbk_evbusu_bloom__registry[rec_id] = qbk_evbusu_bloom__rec
        self._qbk_evbusu_bloom__audit.append(f"QBK:evbusu:BloomTag:{rec_id}={value:.2f}")
        return qbk_evbusu_bloom__rec

    def smooth_bloom_tag_series(self, qbk_evbusu_bloom__series: List[float], alpha: float = 0.7) -> Dict[str, Any]:
        """Apply exponential smoothing over BloomTag exposure_cnt time series."""
        if not qbk_evbusu_bloom__series:
            return {"entity": "BloomTag", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        qbk_evbusu_bloom__ema = qbk_evbusu_bloom__series[0] * self.QBK_BLOOM_TAG_FACTOR
        qbk_evbusu_bloom__prev = qbk_evbusu_bloom__ema
        for qbk_evbusu_bloom__pt in qbk_evbusu_bloom__series[1:]:
            qbk_evbusu_bloom__prev = qbk_evbusu_bloom__ema
            qbk_evbusu_bloom__adj = (qbk_evbusu_bloom__pt * self.QBK_BLOOM_TAG_FACTOR) + 1.3
            qbk_evbusu_bloom__ema = (alpha * qbk_evbusu_bloom__adj) + ((1.0 - alpha) * qbk_evbusu_bloom__ema)
        return {
            "entity": "BloomTag",
            "metric": "exposure_cnt",
            "ema": round(qbk_evbusu_bloom__ema, 4),
            "slope": round(qbk_evbusu_bloom__ema - qbk_evbusu_bloom__prev, 4),
        }

    def filter_bloom_tag_above_evbusu(self, min_exposure_cnt: float = 11.5) -> List[QuestionBankEventBusSubscriberBloomTagRecord]:
        """Return BloomTag records in event_bus_subscriber where exposure_cnt_evbusu >= threshold."""
        return [r for r in self._qbk_evbusu_bloom__registry.values() if r.exposure_cnt_evbusu >= min_exposure_cnt]

    def export_bloom_tag_snapshot_evbusu(self) -> str:
        """Serialize BloomTag event_bus_subscriber registry state as JSON snapshot."""
        qbk_evbusu_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_evbusu_stage,
                "exposure_cnt": r.exposure_cnt_evbusu,
                "score": r.compute_bloom_tag_score_evbusu(),
            }
            for r in self._qbk_evbusu_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "event_bus_subscriber", "entity": "BloomTag", "rows": qbk_evbusu_bloom__rows}, indent=2)

@dataclass
class QuestionBankEventBusSubscriberDistractorStatRecord:
    """Domain Event Bus Subscriber record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_evbusu_stage: str = "AUTHORED"
    p_value_evbusu: float = 14.3
    qbk_evbusu_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "evbusu", "distractor_stat"])
    qbk_evbusu_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_evbusu(self, weight: float = 1.2) -> float:
        """Evaluate evbusu weighted p_value score for DistractorStat."""
        qbk_evbusu_distra_raw = (self.p_value_evbusu * weight) + 2.3
        qbk_evbusu_distra_clamped = max(12.0, min(158.0, qbk_evbusu_distra_raw))
        return round(qbk_evbusu_distra_clamped, 4)

    def validate_distractor_stat_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat event_bus_subscriber invariants and p_value bounds [12.0, 158.0]."""
        qbk_evbusu_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_evbusu_distra_issues.append("QBK-evbusu-05: missing distractor_stat_id")
        if self.p_value_evbusu < 12.0 or self.p_value_evbusu > 158.0:
            qbk_evbusu_distra_issues.append(f"QBK-evbusu-05: p_value={self.p_value_evbusu} outside [12.0, 158.0]")
        if self.question_bank_evbusu_stage not in QBK_EVENT_BUS_SUBSCRIBER_STATES:
            qbk_evbusu_distra_issues.append(f"QBK-evbusu-05: invalid stage {self.question_bank_evbusu_stage}")
        return len(qbk_evbusu_distra_issues) == 0, qbk_evbusu_distra_issues


class QuestionBankEventBusSubscriberDistractorStatProcessor:
    """Domain Event Bus Subscriber processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 158
    QBK_DISTRACTOR_STAT_FACTOR = 1.2

    def __init__(self):
        self._qbk_evbusu_distra_registry: Dict[str, QuestionBankEventBusSubscriberDistractorStatRecord] = {}
        self._qbk_evbusu_distra_audit: List[str] = []

    def upsert_distractor_stat_evbusu(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankEventBusSubscriberDistractorStatRecord:
        """Create or update DistractorStat record with p_value in event_bus_subscriber."""
        qbk_evbusu_distra_rec = QuestionBankEventBusSubscriberDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_evbusu_stage=stage,
            p_value_evbusu=float(value),
        )
        self._qbk_evbusu_distra_registry[rec_id] = qbk_evbusu_distra_rec
        self._qbk_evbusu_distra_audit.append(f"QBK:evbusu:DistractorStat:{rec_id}={value:.2f}")
        return qbk_evbusu_distra_rec

    def quantiles_distractor_stat_band(self, qbk_evbusu_distra_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DistractorStat p_value."""
        if not qbk_evbusu_distra_values:
            return {"entity": "DistractorStat", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_evbusu_distra_sorted = sorted(round(v * self.QBK_DISTRACTOR_STAT_FACTOR + 2.3, 4) for v in qbk_evbusu_distra_values)
        qbk_evbusu_distra_k = len(qbk_evbusu_distra_sorted) - 1
        qbk_evbusu_distra_p25 = qbk_evbusu_distra_sorted[int(0.25 * qbk_evbusu_distra_k)]
        qbk_evbusu_distra_p50 = qbk_evbusu_distra_sorted[int(0.50 * qbk_evbusu_distra_k)]
        qbk_evbusu_distra_p90 = qbk_evbusu_distra_sorted[int(0.90 * qbk_evbusu_distra_k)]
        return {
            "entity": "DistractorStat",
            "metric": "p_value",
            "p25": qbk_evbusu_distra_p25,
            "p50": qbk_evbusu_distra_p50,
            "p90": qbk_evbusu_distra_p90,
        }

    def filter_distractor_stat_above_evbusu(self, min_p_value: float = 26.0) -> List[QuestionBankEventBusSubscriberDistractorStatRecord]:
        """Return DistractorStat records in event_bus_subscriber where p_value_evbusu >= threshold."""
        return [r for r in self._qbk_evbusu_distra_registry.values() if r.p_value_evbusu >= min_p_value]

    def export_distractor_stat_snapshot_evbusu(self) -> str:
        """Serialize DistractorStat event_bus_subscriber registry state as JSON snapshot."""
        qbk_evbusu_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_evbusu_stage,
                "p_value": r.p_value_evbusu,
                "score": r.compute_distractor_stat_score_evbusu(),
            }
            for r in self._qbk_evbusu_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "event_bus_subscriber", "entity": "DistractorStat", "rows": qbk_evbusu_distra_rows}, indent=2)

@dataclass
class QuestionBankEventBusSubscriberDifficultyParamRecord:
    """Domain Event Bus Subscriber record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_evbusu_stage: str = "CALIBRATED"
    discrimination_evbusu: float = 26.3
    qbk_evbusu_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "evbusu", "difficulty_param"])
    qbk_evbusu_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_evbusu(self, weight: float = 1.37) -> float:
        """Evaluate evbusu weighted discrimination score for DifficultyParam."""
        qbk_evbusu_diffic_raw = (self.discrimination_evbusu * weight) + 3.3
        qbk_evbusu_diffic_clamped = max(23.0, min(187.0, qbk_evbusu_diffic_raw))
        return round(qbk_evbusu_diffic_clamped, 4)

    def validate_difficulty_param_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam event_bus_subscriber invariants and discrimination bounds [23.0, 187.0]."""
        qbk_evbusu_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_evbusu_diffic_issues.append("QBK-evbusu-06: missing difficulty_param_id")
        if self.discrimination_evbusu < 23.0 or self.discrimination_evbusu > 187.0:
            qbk_evbusu_diffic_issues.append(f"QBK-evbusu-06: discrimination={self.discrimination_evbusu} outside [23.0, 187.0]")
        if self.question_bank_evbusu_stage not in QBK_EVENT_BUS_SUBSCRIBER_STATES:
            qbk_evbusu_diffic_issues.append(f"QBK-evbusu-06: invalid stage {self.question_bank_evbusu_stage}")
        return len(qbk_evbusu_diffic_issues) == 0, qbk_evbusu_diffic_issues


class QuestionBankEventBusSubscriberDifficultyParamProcessor:
    """Domain Event Bus Subscriber processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 187
    QBK_DIFFICULTY_PARAM_FACTOR = 1.37

    def __init__(self):
        self._qbk_evbusu_diffic_registry: Dict[str, QuestionBankEventBusSubscriberDifficultyParamRecord] = {}
        self._qbk_evbusu_diffic_audit: List[str] = []

    def upsert_difficulty_param_evbusu(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankEventBusSubscriberDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in event_bus_subscriber."""
        qbk_evbusu_diffic_rec = QuestionBankEventBusSubscriberDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_evbusu_stage=stage,
            discrimination_evbusu=float(value),
        )
        self._qbk_evbusu_diffic_registry[rec_id] = qbk_evbusu_diffic_rec
        self._qbk_evbusu_diffic_audit.append(f"QBK:evbusu:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_evbusu_diffic_rec

    def audit_difficulty_param_drift(self, qbk_evbusu_diffic_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DifficultyParam threshold drift and integrity digest."""
        qbk_evbusu_diffic_breaches = [x for x in qbk_evbusu_diffic_obs if x < 23.0 or x > 187.0]
        qbk_evbusu_diffic_digest_src = f"QBK:evbusu:DifficultyParam:{len(qbk_evbusu_diffic_obs)}:{len(qbk_evbusu_diffic_breaches)}"
        qbk_evbusu_diffic_digest = hashlib.sha256(qbk_evbusu_diffic_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_evbusu_diffic_ratio = round(len(qbk_evbusu_diffic_breaches) / float(len(qbk_evbusu_diffic_obs)), 4) if qbk_evbusu_diffic_obs else 0.0
        return {
            "entity": "DifficultyParam",
            "total": len(qbk_evbusu_diffic_obs),
            "breaches": len(qbk_evbusu_diffic_breaches),
            "breach_ratio": qbk_evbusu_diffic_ratio,
            "digest": qbk_evbusu_diffic_digest,
        }

    def filter_difficulty_param_above_evbusu(self, min_discrimination: float = 40.5) -> List[QuestionBankEventBusSubscriberDifficultyParamRecord]:
        """Return DifficultyParam records in event_bus_subscriber where discrimination_evbusu >= threshold."""
        return [r for r in self._qbk_evbusu_diffic_registry.values() if r.discrimination_evbusu >= min_discrimination]

    def export_difficulty_param_snapshot_evbusu(self) -> str:
        """Serialize DifficultyParam event_bus_subscriber registry state as JSON snapshot."""
        qbk_evbusu_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_evbusu_stage,
                "discrimination": r.discrimination_evbusu,
                "score": r.compute_difficulty_param_score_evbusu(),
            }
            for r in self._qbk_evbusu_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "event_bus_subscriber", "entity": "DifficultyParam", "rows": qbk_evbusu_diffic_rows}, indent=2)
