"""Enterprise LMS Question Bank: Business Intelligence Data Connector.

Domain Code: QBK | Module: question_bank.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_BI_CONNECTOR_VERSION = "2.6.7"
QBK_BI_CONNECTOR_SEED = 397
QBK_BI_CONNECTOR_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_BI_CONNECTOR_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankBiConnectorDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.72
    discrimination: float = 1.35
    guess_param: float = 47.0
    exposure_cnt: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_bi_connector_397"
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

class QuestionBankBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Question Bank (QBK)."""

    def __init__(self, capacity: int = 497):
        self.capacity = capacity
        self._question_bank_bi_connector_items: Dict[str, QuestionBankBiConnectorDescriptor] = {}
        self._question_bank_bi_connector_events: List[str] = []

    def register_item_stem_qbk(self, item: QuestionBankBiConnectorDescriptor) -> QuestionBankBiConnectorDescriptor:
        """Register ItemStem descriptor inside Question Bank bi_connector."""
        uid = item.question_bank_uid
        self._question_bank_bi_connector_items[uid] = item
        self._question_bank_bi_connector_events.append(f"QBK:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_qti_envelope_qbk(self) -> Dict[str, Any]:
        """Summarize p_value and discrimination across registered QtiEnvelope records."""
        items = list(self._question_bank_bi_connector_items.values())
        if not items:
            return {"domain": "question_bank", "archetype": "bi_connector", "count": 0, "p_value_avg": 0.0}
        avg_m0 = sum(getattr(it, "p_value", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "discrimination", 0.0) for it in items) / len(items)
        return {
            "domain": "question_bank",
            "archetype": "bi_connector",
            "count": len(items),
            "p_value_avg": round(avg_m0, 4),
            "discrimination_avg": round(avg_m1, 4),
        }

@dataclass
class QuestionBankBiConnectorItemStemRecord:
    """Business Intelligence Data Connector record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_bico_stage: str = "AUTHORED"
    p_value_bico: float = 24.6
    qbk_bico_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "bico", "item_stem"])
    qbk_bico_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_bico(self, weight: float = 1.57) -> float:
        """Evaluate bico weighted p_value score for ItemStem."""
        qbk_bico_item_s_raw = (self.p_value_bico * weight) + 1.6
        qbk_bico_item_s_clamped = max(23.0, min(147.0, qbk_bico_item_s_raw))
        return round(qbk_bico_item_s_clamped, 4)

    def validate_item_stem_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem bi_connector invariants and p_value bounds [23.0, 147.0]."""
        qbk_bico_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_bico_item_s_issues.append("QBK-bico-01: missing item_stem_id")
        if self.p_value_bico < 23.0 or self.p_value_bico > 147.0:
            qbk_bico_item_s_issues.append(f"QBK-bico-01: p_value={self.p_value_bico} outside [23.0, 147.0]")
        if self.question_bank_bico_stage not in QBK_BI_CONNECTOR_STATES:
            qbk_bico_item_s_issues.append(f"QBK-bico-01: invalid stage {self.question_bank_bico_stage}")
        return len(qbk_bico_item_s_issues) == 0, qbk_bico_item_s_issues


class QuestionBankBiConnectorItemStemProcessor:
    """Business Intelligence Data Connector processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 147
    QBK_ITEM_STEM_FACTOR = 1.57

    def __init__(self):
        self._qbk_bico_item_s_registry: Dict[str, QuestionBankBiConnectorItemStemRecord] = {}
        self._qbk_bico_item_s_audit: List[str] = []

    def upsert_item_stem_bico(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankBiConnectorItemStemRecord:
        """Create or update ItemStem record with p_value in bi_connector."""
        qbk_bico_item_s_rec = QuestionBankBiConnectorItemStemRecord(
            item_stem_id=rec_id,
            question_bank_bico_stage=stage,
            p_value_bico=float(value),
        )
        self._qbk_bico_item_s_registry[rec_id] = qbk_bico_item_s_rec
        self._qbk_bico_item_s_audit.append(f"QBK:bico:ItemStem:{rec_id}={value:.2f}")
        return qbk_bico_item_s_rec

    def audit_item_stem_drift(self, qbk_bico_item_s_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ItemStem threshold drift and integrity digest."""
        qbk_bico_item_s_breaches = [x for x in qbk_bico_item_s_obs if x < 23.0 or x > 147.0]
        qbk_bico_item_s_digest_src = f"QBK:bico:ItemStem:{len(qbk_bico_item_s_obs)}:{len(qbk_bico_item_s_breaches)}"
        qbk_bico_item_s_digest = hashlib.sha256(qbk_bico_item_s_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_bico_item_s_ratio = round(len(qbk_bico_item_s_breaches) / float(len(qbk_bico_item_s_obs)), 4) if qbk_bico_item_s_obs else 0.0
        return {
            "entity": "ItemStem",
            "total": len(qbk_bico_item_s_obs),
            "breaches": len(qbk_bico_item_s_breaches),
            "breach_ratio": qbk_bico_item_s_ratio,
            "digest": qbk_bico_item_s_digest,
        }

    def filter_item_stem_above_bico(self, min_p_value: float = 23.0) -> List[QuestionBankBiConnectorItemStemRecord]:
        """Return ItemStem records in bi_connector where p_value_bico >= threshold."""
        return [r for r in self._qbk_bico_item_s_registry.values() if r.p_value_bico >= min_p_value]

    def export_item_stem_snapshot_bico(self) -> str:
        """Serialize ItemStem bi_connector registry state as JSON snapshot."""
        qbk_bico_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_bico_stage,
                "p_value": r.p_value_bico,
                "score": r.compute_item_stem_score_bico(),
            }
            for r in self._qbk_bico_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "bi_connector", "entity": "ItemStem", "rows": qbk_bico_item_s_rows}, indent=2)

@dataclass
class QuestionBankBiConnectorQtiEnvelopeRecord:
    """Business Intelligence Data Connector record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_bico_stage: str = "CALIBRATED"
    discrimination_bico: float = 12.7
    qbk_bico_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "bico", "qti_envelope"])
    qbk_bico_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_bico(self, weight: float = 1.74) -> float:
        """Evaluate bico weighted discrimination score for QtiEnvelope."""
        qbk_bico_qti_en_raw = (self.discrimination_bico * weight) + 3.7
        qbk_bico_qti_en_clamped = max(9.0, min(176.0, qbk_bico_qti_en_raw))
        return round(qbk_bico_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope bi_connector invariants and discrimination bounds [9.0, 176.0]."""
        qbk_bico_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_bico_qti_en_issues.append("QBK-bico-02: missing qti_envelope_id")
        if self.discrimination_bico < 9.0 or self.discrimination_bico > 176.0:
            qbk_bico_qti_en_issues.append(f"QBK-bico-02: discrimination={self.discrimination_bico} outside [9.0, 176.0]")
        if self.question_bank_bico_stage not in QBK_BI_CONNECTOR_STATES:
            qbk_bico_qti_en_issues.append(f"QBK-bico-02: invalid stage {self.question_bank_bico_stage}")
        return len(qbk_bico_qti_en_issues) == 0, qbk_bico_qti_en_issues


class QuestionBankBiConnectorQtiEnvelopeProcessor:
    """Business Intelligence Data Connector processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 176
    QBK_QTI_ENVELOPE_FACTOR = 1.74

    def __init__(self):
        self._qbk_bico_qti_en_registry: Dict[str, QuestionBankBiConnectorQtiEnvelopeRecord] = {}
        self._qbk_bico_qti_en_audit: List[str] = []

    def upsert_qti_envelope_bico(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankBiConnectorQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in bi_connector."""
        qbk_bico_qti_en_rec = QuestionBankBiConnectorQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_bico_stage=stage,
            discrimination_bico=float(value),
        )
        self._qbk_bico_qti_en_registry[rec_id] = qbk_bico_qti_en_rec
        self._qbk_bico_qti_en_audit.append(f"QBK:bico:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_bico_qti_en_rec

    def entropy_qti_envelope_buckets(self, qbk_bico_qti_en_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for QtiEnvelope."""
        if not qbk_bico_qti_en_points:
            return {"entity": "QtiEnvelope", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        qbk_bico_qti_en_lo, qbk_bico_qti_en_hi = min(qbk_bico_qti_en_points), max(qbk_bico_qti_en_points)
        qbk_bico_qti_en_span = (qbk_bico_qti_en_hi - qbk_bico_qti_en_lo) or 1.0
        qbk_bico_qti_en_hist = [0] * bins
        for qbk_bico_qti_en_p in qbk_bico_qti_en_points:
            qbk_bico_qti_en_bi = min(bins - 1, int(((qbk_bico_qti_en_p - qbk_bico_qti_en_lo) / qbk_bico_qti_en_span) * bins))
            qbk_bico_qti_en_hist[qbk_bico_qti_en_bi] += 1
        qbk_bico_qti_en_tot = float(len(qbk_bico_qti_en_points))
        qbk_bico_qti_en_ent = -sum((c / qbk_bico_qti_en_tot) * math.log2(c / qbk_bico_qti_en_tot) for c in qbk_bico_qti_en_hist if c > 0)
        return {
            "entity": "QtiEnvelope",
            "bins": qbk_bico_qti_en_hist,
            "entropy": round(qbk_bico_qti_en_ent, 4),
        }

    def filter_qti_envelope_above_bico(self, min_discrimination: float = 12.5) -> List[QuestionBankBiConnectorQtiEnvelopeRecord]:
        """Return QtiEnvelope records in bi_connector where discrimination_bico >= threshold."""
        return [r for r in self._qbk_bico_qti_en_registry.values() if r.discrimination_bico >= min_discrimination]

    def export_qti_envelope_snapshot_bico(self) -> str:
        """Serialize QtiEnvelope bi_connector registry state as JSON snapshot."""
        qbk_bico_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_bico_stage,
                "discrimination": r.discrimination_bico,
                "score": r.compute_qti_envelope_score_bico(),
            }
            for r in self._qbk_bico_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "bi_connector", "entity": "QtiEnvelope", "rows": qbk_bico_qti_en_rows}, indent=2)

@dataclass
class QuestionBankBiConnectorAikenBlockRecord:
    """Business Intelligence Data Connector record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_bico_stage: str = "ACTIVE"
    guess_param_bico: float = 21.1
    qbk_bico_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "bico", "aiken_block"])
    qbk_bico_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_bico(self, weight: float = 1.06) -> float:
        """Evaluate bico weighted guess_param score for AikenBlock."""
        qbk_bico_aiken__raw = (self.guess_param_bico * weight) + 1.1
        qbk_bico_aiken__clamped = max(20.0, min(55.0, qbk_bico_aiken__raw))
        return round(qbk_bico_aiken__clamped, 4)

    def validate_aiken_block_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock bi_connector invariants and guess_param bounds [20.0, 55.0]."""
        qbk_bico_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_bico_aiken__issues.append("QBK-bico-03: missing aiken_block_id")
        if self.guess_param_bico < 20.0 or self.guess_param_bico > 55.0:
            qbk_bico_aiken__issues.append(f"QBK-bico-03: guess_param={self.guess_param_bico} outside [20.0, 55.0]")
        if self.question_bank_bico_stage not in QBK_BI_CONNECTOR_STATES:
            qbk_bico_aiken__issues.append(f"QBK-bico-03: invalid stage {self.question_bank_bico_stage}")
        return len(qbk_bico_aiken__issues) == 0, qbk_bico_aiken__issues


class QuestionBankBiConnectorAikenBlockProcessor:
    """Business Intelligence Data Connector processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 55
    QBK_AIKEN_BLOCK_FACTOR = 1.06

    def __init__(self):
        self._qbk_bico_aiken__registry: Dict[str, QuestionBankBiConnectorAikenBlockRecord] = {}
        self._qbk_bico_aiken__audit: List[str] = []

    def upsert_aiken_block_bico(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankBiConnectorAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in bi_connector."""
        qbk_bico_aiken__rec = QuestionBankBiConnectorAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_bico_stage=stage,
            guess_param_bico=float(value),
        )
        self._qbk_bico_aiken__registry[rec_id] = qbk_bico_aiken__rec
        self._qbk_bico_aiken__audit.append(f"QBK:bico:AikenBlock:{rec_id}={value:.2f}")
        return qbk_bico_aiken__rec

    def evaluate_aiken_block_cohort(self, qbk_bico_aiken__samples: List[float]) -> Dict[str, Any]:
        """Compute AikenBlock cohort dispersion and z-score outlier count."""
        if not qbk_bico_aiken__samples:
            return {"entity": "AikenBlock", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_bico_aiken__scaled = [round((v * self.QBK_AIKEN_BLOCK_FACTOR) + 1.1, 4) for v in qbk_bico_aiken__samples]
        qbk_bico_aiken__n = len(qbk_bico_aiken__scaled)
        qbk_bico_aiken__mean = sum(qbk_bico_aiken__scaled) / float(qbk_bico_aiken__n)
        qbk_bico_aiken__var = sum((x - qbk_bico_aiken__mean) ** 2 for x in qbk_bico_aiken__scaled) / float(qbk_bico_aiken__n)
        qbk_bico_aiken__std = math.sqrt(qbk_bico_aiken__var) or 1e-6
        qbk_bico_aiken__outliers = sum(1 for x in qbk_bico_aiken__scaled if abs(x - qbk_bico_aiken__mean) > 2.0 * qbk_bico_aiken__std)
        return {
            "entity": "AikenBlock",
            "metric": "guess_param",
            "count": qbk_bico_aiken__n,
            "mean": round(qbk_bico_aiken__mean, 4),
            "std_dev": round(qbk_bico_aiken__std, 4),
            "outliers": qbk_bico_aiken__outliers,
        }

    def filter_aiken_block_above_bico(self, min_guess_param: float = 27.0) -> List[QuestionBankBiConnectorAikenBlockRecord]:
        """Return AikenBlock records in bi_connector where guess_param_bico >= threshold."""
        return [r for r in self._qbk_bico_aiken__registry.values() if r.guess_param_bico >= min_guess_param]

    def export_aiken_block_snapshot_bico(self) -> str:
        """Serialize AikenBlock bi_connector registry state as JSON snapshot."""
        qbk_bico_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_bico_stage,
                "guess_param": r.guess_param_bico,
                "score": r.compute_aiken_block_score_bico(),
            }
            for r in self._qbk_bico_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "bi_connector", "entity": "AikenBlock", "rows": qbk_bico_aiken__rows}, indent=2)

@dataclass
class QuestionBankBiConnectorBloomTagRecord:
    """Business Intelligence Data Connector record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_bico_stage: str = "RETIRED"
    exposure_cnt_bico: float = 9.2
    qbk_bico_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "bico", "bloom_tag"])
    qbk_bico_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_bico(self, weight: float = 1.23) -> float:
        """Evaluate bico weighted exposure_cnt score for BloomTag."""
        qbk_bico_bloom__raw = (self.exposure_cnt_bico * weight) + 3.2
        qbk_bico_bloom__clamped = max(6.0, min(84.0, qbk_bico_bloom__raw))
        return round(qbk_bico_bloom__clamped, 4)

    def validate_bloom_tag_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag bi_connector invariants and exposure_cnt bounds [6.0, 84.0]."""
        qbk_bico_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_bico_bloom__issues.append("QBK-bico-04: missing bloom_tag_id")
        if self.exposure_cnt_bico < 6.0 or self.exposure_cnt_bico > 84.0:
            qbk_bico_bloom__issues.append(f"QBK-bico-04: exposure_cnt={self.exposure_cnt_bico} outside [6.0, 84.0]")
        if self.question_bank_bico_stage not in QBK_BI_CONNECTOR_STATES:
            qbk_bico_bloom__issues.append(f"QBK-bico-04: invalid stage {self.question_bank_bico_stage}")
        return len(qbk_bico_bloom__issues) == 0, qbk_bico_bloom__issues


class QuestionBankBiConnectorBloomTagProcessor:
    """Business Intelligence Data Connector processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 84
    QBK_BLOOM_TAG_FACTOR = 1.23

    def __init__(self):
        self._qbk_bico_bloom__registry: Dict[str, QuestionBankBiConnectorBloomTagRecord] = {}
        self._qbk_bico_bloom__audit: List[str] = []

    def upsert_bloom_tag_bico(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankBiConnectorBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in bi_connector."""
        qbk_bico_bloom__rec = QuestionBankBiConnectorBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_bico_stage=stage,
            exposure_cnt_bico=float(value),
        )
        self._qbk_bico_bloom__registry[rec_id] = qbk_bico_bloom__rec
        self._qbk_bico_bloom__audit.append(f"QBK:bico:BloomTag:{rec_id}={value:.2f}")
        return qbk_bico_bloom__rec

    def smooth_bloom_tag_series(self, qbk_bico_bloom__series: List[float], alpha: float = 0.55) -> Dict[str, Any]:
        """Apply exponential smoothing over BloomTag exposure_cnt time series."""
        if not qbk_bico_bloom__series:
            return {"entity": "BloomTag", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        qbk_bico_bloom__ema = qbk_bico_bloom__series[0] * self.QBK_BLOOM_TAG_FACTOR
        qbk_bico_bloom__prev = qbk_bico_bloom__ema
        for qbk_bico_bloom__pt in qbk_bico_bloom__series[1:]:
            qbk_bico_bloom__prev = qbk_bico_bloom__ema
            qbk_bico_bloom__adj = (qbk_bico_bloom__pt * self.QBK_BLOOM_TAG_FACTOR) + 3.2
            qbk_bico_bloom__ema = (alpha * qbk_bico_bloom__adj) + ((1.0 - alpha) * qbk_bico_bloom__ema)
        return {
            "entity": "BloomTag",
            "metric": "exposure_cnt",
            "ema": round(qbk_bico_bloom__ema, 4),
            "slope": round(qbk_bico_bloom__ema - qbk_bico_bloom__prev, 4),
        }

    def filter_bloom_tag_above_bico(self, min_exposure_cnt: float = 16.5) -> List[QuestionBankBiConnectorBloomTagRecord]:
        """Return BloomTag records in bi_connector where exposure_cnt_bico >= threshold."""
        return [r for r in self._qbk_bico_bloom__registry.values() if r.exposure_cnt_bico >= min_exposure_cnt]

    def export_bloom_tag_snapshot_bico(self) -> str:
        """Serialize BloomTag bi_connector registry state as JSON snapshot."""
        qbk_bico_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_bico_stage,
                "exposure_cnt": r.exposure_cnt_bico,
                "score": r.compute_bloom_tag_score_bico(),
            }
            for r in self._qbk_bico_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "bi_connector", "entity": "BloomTag", "rows": qbk_bico_bloom__rows}, indent=2)

@dataclass
class QuestionBankBiConnectorDistractorStatRecord:
    """Business Intelligence Data Connector record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_bico_stage: str = "AUTHORED"
    p_value_bico: float = 17.6
    qbk_bico_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "bico", "distractor_stat"])
    qbk_bico_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_bico(self, weight: float = 1.4) -> float:
        """Evaluate bico weighted p_value score for DistractorStat."""
        qbk_bico_distra_raw = (self.p_value_bico * weight) + 0.6
        qbk_bico_distra_clamped = max(17.0, min(113.0, qbk_bico_distra_raw))
        return round(qbk_bico_distra_clamped, 4)

    def validate_distractor_stat_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat bi_connector invariants and p_value bounds [17.0, 113.0]."""
        qbk_bico_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_bico_distra_issues.append("QBK-bico-05: missing distractor_stat_id")
        if self.p_value_bico < 17.0 or self.p_value_bico > 113.0:
            qbk_bico_distra_issues.append(f"QBK-bico-05: p_value={self.p_value_bico} outside [17.0, 113.0]")
        if self.question_bank_bico_stage not in QBK_BI_CONNECTOR_STATES:
            qbk_bico_distra_issues.append(f"QBK-bico-05: invalid stage {self.question_bank_bico_stage}")
        return len(qbk_bico_distra_issues) == 0, qbk_bico_distra_issues


class QuestionBankBiConnectorDistractorStatProcessor:
    """Business Intelligence Data Connector processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 113
    QBK_DISTRACTOR_STAT_FACTOR = 1.4

    def __init__(self):
        self._qbk_bico_distra_registry: Dict[str, QuestionBankBiConnectorDistractorStatRecord] = {}
        self._qbk_bico_distra_audit: List[str] = []

    def upsert_distractor_stat_bico(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankBiConnectorDistractorStatRecord:
        """Create or update DistractorStat record with p_value in bi_connector."""
        qbk_bico_distra_rec = QuestionBankBiConnectorDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_bico_stage=stage,
            p_value_bico=float(value),
        )
        self._qbk_bico_distra_registry[rec_id] = qbk_bico_distra_rec
        self._qbk_bico_distra_audit.append(f"QBK:bico:DistractorStat:{rec_id}={value:.2f}")
        return qbk_bico_distra_rec

    def quantiles_distractor_stat_band(self, qbk_bico_distra_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DistractorStat p_value."""
        if not qbk_bico_distra_values:
            return {"entity": "DistractorStat", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_bico_distra_sorted = sorted(round(v * self.QBK_DISTRACTOR_STAT_FACTOR + 0.6, 4) for v in qbk_bico_distra_values)
        qbk_bico_distra_k = len(qbk_bico_distra_sorted) - 1
        qbk_bico_distra_p25 = qbk_bico_distra_sorted[int(0.25 * qbk_bico_distra_k)]
        qbk_bico_distra_p50 = qbk_bico_distra_sorted[int(0.50 * qbk_bico_distra_k)]
        qbk_bico_distra_p90 = qbk_bico_distra_sorted[int(0.90 * qbk_bico_distra_k)]
        return {
            "entity": "DistractorStat",
            "metric": "p_value",
            "p25": qbk_bico_distra_p25,
            "p50": qbk_bico_distra_p50,
            "p90": qbk_bico_distra_p90,
        }

    def filter_distractor_stat_above_bico(self, min_p_value: float = 31.0) -> List[QuestionBankBiConnectorDistractorStatRecord]:
        """Return DistractorStat records in bi_connector where p_value_bico >= threshold."""
        return [r for r in self._qbk_bico_distra_registry.values() if r.p_value_bico >= min_p_value]

    def export_distractor_stat_snapshot_bico(self) -> str:
        """Serialize DistractorStat bi_connector registry state as JSON snapshot."""
        qbk_bico_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_bico_stage,
                "p_value": r.p_value_bico,
                "score": r.compute_distractor_stat_score_bico(),
            }
            for r in self._qbk_bico_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "bi_connector", "entity": "DistractorStat", "rows": qbk_bico_distra_rows}, indent=2)

@dataclass
class QuestionBankBiConnectorDifficultyParamRecord:
    """Business Intelligence Data Connector record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_bico_stage: str = "CALIBRATED"
    discrimination_bico: float = 5.7
    qbk_bico_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "bico", "difficulty_param"])
    qbk_bico_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_bico(self, weight: float = 1.57) -> float:
        """Evaluate bico weighted discrimination score for DifficultyParam."""
        qbk_bico_diffic_raw = (self.discrimination_bico * weight) + 2.7
        qbk_bico_diffic_clamped = max(3.0, min(142.0, qbk_bico_diffic_raw))
        return round(qbk_bico_diffic_clamped, 4)

    def validate_difficulty_param_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam bi_connector invariants and discrimination bounds [3.0, 142.0]."""
        qbk_bico_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_bico_diffic_issues.append("QBK-bico-06: missing difficulty_param_id")
        if self.discrimination_bico < 3.0 or self.discrimination_bico > 142.0:
            qbk_bico_diffic_issues.append(f"QBK-bico-06: discrimination={self.discrimination_bico} outside [3.0, 142.0]")
        if self.question_bank_bico_stage not in QBK_BI_CONNECTOR_STATES:
            qbk_bico_diffic_issues.append(f"QBK-bico-06: invalid stage {self.question_bank_bico_stage}")
        return len(qbk_bico_diffic_issues) == 0, qbk_bico_diffic_issues


class QuestionBankBiConnectorDifficultyParamProcessor:
    """Business Intelligence Data Connector processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 142
    QBK_DIFFICULTY_PARAM_FACTOR = 1.57

    def __init__(self):
        self._qbk_bico_diffic_registry: Dict[str, QuestionBankBiConnectorDifficultyParamRecord] = {}
        self._qbk_bico_diffic_audit: List[str] = []

    def upsert_difficulty_param_bico(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankBiConnectorDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in bi_connector."""
        qbk_bico_diffic_rec = QuestionBankBiConnectorDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_bico_stage=stage,
            discrimination_bico=float(value),
        )
        self._qbk_bico_diffic_registry[rec_id] = qbk_bico_diffic_rec
        self._qbk_bico_diffic_audit.append(f"QBK:bico:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_bico_diffic_rec

    def audit_difficulty_param_drift(self, qbk_bico_diffic_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DifficultyParam threshold drift and integrity digest."""
        qbk_bico_diffic_breaches = [x for x in qbk_bico_diffic_obs if x < 3.0 or x > 142.0]
        qbk_bico_diffic_digest_src = f"QBK:bico:DifficultyParam:{len(qbk_bico_diffic_obs)}:{len(qbk_bico_diffic_breaches)}"
        qbk_bico_diffic_digest = hashlib.sha256(qbk_bico_diffic_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_bico_diffic_ratio = round(len(qbk_bico_diffic_breaches) / float(len(qbk_bico_diffic_obs)), 4) if qbk_bico_diffic_obs else 0.0
        return {
            "entity": "DifficultyParam",
            "total": len(qbk_bico_diffic_obs),
            "breaches": len(qbk_bico_diffic_breaches),
            "breach_ratio": qbk_bico_diffic_ratio,
            "digest": qbk_bico_diffic_digest,
        }

    def filter_difficulty_param_above_bico(self, min_discrimination: float = 20.5) -> List[QuestionBankBiConnectorDifficultyParamRecord]:
        """Return DifficultyParam records in bi_connector where discrimination_bico >= threshold."""
        return [r for r in self._qbk_bico_diffic_registry.values() if r.discrimination_bico >= min_discrimination]

    def export_difficulty_param_snapshot_bico(self) -> str:
        """Serialize DifficultyParam bi_connector registry state as JSON snapshot."""
        qbk_bico_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_bico_stage,
                "discrimination": r.discrimination_bico,
                "score": r.compute_difficulty_param_score_bico(),
            }
            for r in self._qbk_bico_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "bi_connector", "entity": "DifficultyParam", "rows": qbk_bico_diffic_rows}, indent=2)
