"""Enterprise LMS Question Bank: Analytical Report Aggregator.

Domain Code: QBK | Module: question_bank.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_REPORT_AGGREGATOR_VERSION = "2.6.3"
QBK_REPORT_AGGREGATOR_SEED = 313
QBK_REPORT_AGGREGATOR_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_REPORT_AGGREGATOR_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankReportAggregatorDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.38
    discrimination: float = 1.65
    guess_param: float = 53.0
    exposure_cnt: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_report_aggregator_313"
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

class QuestionBankReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Question Bank (QBK)."""

    def __init__(self, capacity: int = 413):
        self.capacity = capacity
        self._question_bank_report_aggregator_items: Dict[str, QuestionBankReportAggregatorDescriptor] = {}
        self._question_bank_report_aggregator_events: List[str] = []

    def register_item_stem_qbk(self, item: QuestionBankReportAggregatorDescriptor) -> QuestionBankReportAggregatorDescriptor:
        """Register ItemStem descriptor inside Question Bank report_aggregator."""
        uid = item.question_bank_uid
        self._question_bank_report_aggregator_items[uid] = item
        self._question_bank_report_aggregator_events.append(f"QBK:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_qti_envelope_qbk(self) -> Dict[str, Any]:
        """Summarize p_value and discrimination across registered QtiEnvelope records."""
        items = list(self._question_bank_report_aggregator_items.values())
        if not items:
            return {"domain": "question_bank", "archetype": "report_aggregator", "count": 0, "p_value_avg": 0.0}
        avg_m0 = sum(getattr(it, "p_value", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "discrimination", 0.0) for it in items) / len(items)
        return {
            "domain": "question_bank",
            "archetype": "report_aggregator",
            "count": len(items),
            "p_value_avg": round(avg_m0, 4),
            "discrimination_avg": round(avg_m1, 4),
        }

@dataclass
class QuestionBankReportAggregatorItemStemRecord:
    """Analytical Report Aggregator record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_reag_stage: str = "AUTHORED"
    p_value_reag: float = 18.6
    qbk_reag_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "reag", "item_stem"])
    qbk_reag_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_reag(self, weight: float = 1.58) -> float:
        """Evaluate reag weighted p_value score for ItemStem."""
        qbk_reag_item_s_raw = (self.p_value_reag * weight) + 4.6
        qbk_reag_item_s_clamped = max(14.0, min(63.0, qbk_reag_item_s_raw))
        return round(qbk_reag_item_s_clamped, 4)

    def validate_item_stem_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem report_aggregator invariants and p_value bounds [14.0, 63.0]."""
        qbk_reag_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_reag_item_s_issues.append("QBK-reag-01: missing item_stem_id")
        if self.p_value_reag < 14.0 or self.p_value_reag > 63.0:
            qbk_reag_item_s_issues.append(f"QBK-reag-01: p_value={self.p_value_reag} outside [14.0, 63.0]")
        if self.question_bank_reag_stage not in QBK_REPORT_AGGREGATOR_STATES:
            qbk_reag_item_s_issues.append(f"QBK-reag-01: invalid stage {self.question_bank_reag_stage}")
        return len(qbk_reag_item_s_issues) == 0, qbk_reag_item_s_issues


class QuestionBankReportAggregatorItemStemProcessor:
    """Analytical Report Aggregator processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 63
    QBK_ITEM_STEM_FACTOR = 1.58

    def __init__(self):
        self._qbk_reag_item_s_registry: Dict[str, QuestionBankReportAggregatorItemStemRecord] = {}
        self._qbk_reag_item_s_audit: List[str] = []

    def upsert_item_stem_reag(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankReportAggregatorItemStemRecord:
        """Create or update ItemStem record with p_value in report_aggregator."""
        qbk_reag_item_s_rec = QuestionBankReportAggregatorItemStemRecord(
            item_stem_id=rec_id,
            question_bank_reag_stage=stage,
            p_value_reag=float(value),
        )
        self._qbk_reag_item_s_registry[rec_id] = qbk_reag_item_s_rec
        self._qbk_reag_item_s_audit.append(f"QBK:reag:ItemStem:{rec_id}={value:.2f}")
        return qbk_reag_item_s_rec

    def smooth_item_stem_series(self, qbk_reag_item_s_series: List[float], alpha: float = 0.28) -> Dict[str, Any]:
        """Apply exponential smoothing over ItemStem p_value time series."""
        if not qbk_reag_item_s_series:
            return {"entity": "ItemStem", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        qbk_reag_item_s_ema = qbk_reag_item_s_series[0] * self.QBK_ITEM_STEM_FACTOR
        qbk_reag_item_s_prev = qbk_reag_item_s_ema
        for qbk_reag_item_s_pt in qbk_reag_item_s_series[1:]:
            qbk_reag_item_s_prev = qbk_reag_item_s_ema
            qbk_reag_item_s_adj = (qbk_reag_item_s_pt * self.QBK_ITEM_STEM_FACTOR) + 4.6
            qbk_reag_item_s_ema = (alpha * qbk_reag_item_s_adj) + ((1.0 - alpha) * qbk_reag_item_s_ema)
        return {
            "entity": "ItemStem",
            "metric": "p_value",
            "ema": round(qbk_reag_item_s_ema, 4),
            "slope": round(qbk_reag_item_s_ema - qbk_reag_item_s_prev, 4),
        }

    def filter_item_stem_above_reag(self, min_p_value: float = 14.0) -> List[QuestionBankReportAggregatorItemStemRecord]:
        """Return ItemStem records in report_aggregator where p_value_reag >= threshold."""
        return [r for r in self._qbk_reag_item_s_registry.values() if r.p_value_reag >= min_p_value]

    def export_item_stem_snapshot_reag(self) -> str:
        """Serialize ItemStem report_aggregator registry state as JSON snapshot."""
        qbk_reag_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_reag_stage,
                "p_value": r.p_value_reag,
                "score": r.compute_item_stem_score_reag(),
            }
            for r in self._qbk_reag_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "report_aggregator", "entity": "ItemStem", "rows": qbk_reag_item_s_rows}, indent=2)

@dataclass
class QuestionBankReportAggregatorQtiEnvelopeRecord:
    """Analytical Report Aggregator record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_reag_stage: str = "CALIBRATED"
    discrimination_reag: float = 28.0
    qbk_reag_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "reag", "qti_envelope"])
    qbk_reag_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_reag(self, weight: float = 1.75) -> float:
        """Evaluate reag weighted discrimination score for QtiEnvelope."""
        qbk_reag_qti_en_raw = (self.discrimination_reag * weight) + 3.0
        qbk_reag_qti_en_clamped = max(25.0, min(92.0, qbk_reag_qti_en_raw))
        return round(qbk_reag_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope report_aggregator invariants and discrimination bounds [25.0, 92.0]."""
        qbk_reag_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_reag_qti_en_issues.append("QBK-reag-02: missing qti_envelope_id")
        if self.discrimination_reag < 25.0 or self.discrimination_reag > 92.0:
            qbk_reag_qti_en_issues.append(f"QBK-reag-02: discrimination={self.discrimination_reag} outside [25.0, 92.0]")
        if self.question_bank_reag_stage not in QBK_REPORT_AGGREGATOR_STATES:
            qbk_reag_qti_en_issues.append(f"QBK-reag-02: invalid stage {self.question_bank_reag_stage}")
        return len(qbk_reag_qti_en_issues) == 0, qbk_reag_qti_en_issues


class QuestionBankReportAggregatorQtiEnvelopeProcessor:
    """Analytical Report Aggregator processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 92
    QBK_QTI_ENVELOPE_FACTOR = 1.75

    def __init__(self):
        self._qbk_reag_qti_en_registry: Dict[str, QuestionBankReportAggregatorQtiEnvelopeRecord] = {}
        self._qbk_reag_qti_en_audit: List[str] = []

    def upsert_qti_envelope_reag(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankReportAggregatorQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in report_aggregator."""
        qbk_reag_qti_en_rec = QuestionBankReportAggregatorQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_reag_stage=stage,
            discrimination_reag=float(value),
        )
        self._qbk_reag_qti_en_registry[rec_id] = qbk_reag_qti_en_rec
        self._qbk_reag_qti_en_audit.append(f"QBK:reag:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_reag_qti_en_rec

    def quantiles_qti_envelope_band(self, qbk_reag_qti_en_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for QtiEnvelope discrimination."""
        if not qbk_reag_qti_en_values:
            return {"entity": "QtiEnvelope", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_reag_qti_en_sorted = sorted(round(v * self.QBK_QTI_ENVELOPE_FACTOR + 3.0, 4) for v in qbk_reag_qti_en_values)
        qbk_reag_qti_en_k = len(qbk_reag_qti_en_sorted) - 1
        qbk_reag_qti_en_p25 = qbk_reag_qti_en_sorted[int(0.25 * qbk_reag_qti_en_k)]
        qbk_reag_qti_en_p50 = qbk_reag_qti_en_sorted[int(0.50 * qbk_reag_qti_en_k)]
        qbk_reag_qti_en_p90 = qbk_reag_qti_en_sorted[int(0.90 * qbk_reag_qti_en_k)]
        return {
            "entity": "QtiEnvelope",
            "metric": "discrimination",
            "p25": qbk_reag_qti_en_p25,
            "p50": qbk_reag_qti_en_p50,
            "p90": qbk_reag_qti_en_p90,
        }

    def filter_qti_envelope_above_reag(self, min_discrimination: float = 28.5) -> List[QuestionBankReportAggregatorQtiEnvelopeRecord]:
        """Return QtiEnvelope records in report_aggregator where discrimination_reag >= threshold."""
        return [r for r in self._qbk_reag_qti_en_registry.values() if r.discrimination_reag >= min_discrimination]

    def export_qti_envelope_snapshot_reag(self) -> str:
        """Serialize QtiEnvelope report_aggregator registry state as JSON snapshot."""
        qbk_reag_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_reag_stage,
                "discrimination": r.discrimination_reag,
                "score": r.compute_qti_envelope_score_reag(),
            }
            for r in self._qbk_reag_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "report_aggregator", "entity": "QtiEnvelope", "rows": qbk_reag_qti_en_rows}, indent=2)

@dataclass
class QuestionBankReportAggregatorAikenBlockRecord:
    """Analytical Report Aggregator record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_reag_stage: str = "ACTIVE"
    guess_param_reag: float = 12.4
    qbk_reag_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "reag", "aiken_block"])
    qbk_reag_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_reag(self, weight: float = 1.07) -> float:
        """Evaluate reag weighted guess_param score for AikenBlock."""
        qbk_reag_aiken__raw = (self.guess_param_reag * weight) + 1.4
        qbk_reag_aiken__clamped = max(11.0, min(121.0, qbk_reag_aiken__raw))
        return round(qbk_reag_aiken__clamped, 4)

    def validate_aiken_block_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock report_aggregator invariants and guess_param bounds [11.0, 121.0]."""
        qbk_reag_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_reag_aiken__issues.append("QBK-reag-03: missing aiken_block_id")
        if self.guess_param_reag < 11.0 or self.guess_param_reag > 121.0:
            qbk_reag_aiken__issues.append(f"QBK-reag-03: guess_param={self.guess_param_reag} outside [11.0, 121.0]")
        if self.question_bank_reag_stage not in QBK_REPORT_AGGREGATOR_STATES:
            qbk_reag_aiken__issues.append(f"QBK-reag-03: invalid stage {self.question_bank_reag_stage}")
        return len(qbk_reag_aiken__issues) == 0, qbk_reag_aiken__issues


class QuestionBankReportAggregatorAikenBlockProcessor:
    """Analytical Report Aggregator processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 121
    QBK_AIKEN_BLOCK_FACTOR = 1.07

    def __init__(self):
        self._qbk_reag_aiken__registry: Dict[str, QuestionBankReportAggregatorAikenBlockRecord] = {}
        self._qbk_reag_aiken__audit: List[str] = []

    def upsert_aiken_block_reag(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankReportAggregatorAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in report_aggregator."""
        qbk_reag_aiken__rec = QuestionBankReportAggregatorAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_reag_stage=stage,
            guess_param_reag=float(value),
        )
        self._qbk_reag_aiken__registry[rec_id] = qbk_reag_aiken__rec
        self._qbk_reag_aiken__audit.append(f"QBK:reag:AikenBlock:{rec_id}={value:.2f}")
        return qbk_reag_aiken__rec

    def audit_aiken_block_drift(self, qbk_reag_aiken__obs: List[float]) -> Dict[str, Any]:
        """Evaluate AikenBlock threshold drift and integrity digest."""
        qbk_reag_aiken__breaches = [x for x in qbk_reag_aiken__obs if x < 11.0 or x > 121.0]
        qbk_reag_aiken__digest_src = f"QBK:reag:AikenBlock:{len(qbk_reag_aiken__obs)}:{len(qbk_reag_aiken__breaches)}"
        qbk_reag_aiken__digest = hashlib.sha256(qbk_reag_aiken__digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_reag_aiken__ratio = round(len(qbk_reag_aiken__breaches) / float(len(qbk_reag_aiken__obs)), 4) if qbk_reag_aiken__obs else 0.0
        return {
            "entity": "AikenBlock",
            "total": len(qbk_reag_aiken__obs),
            "breaches": len(qbk_reag_aiken__breaches),
            "breach_ratio": qbk_reag_aiken__ratio,
            "digest": qbk_reag_aiken__digest,
        }

    def filter_aiken_block_above_reag(self, min_guess_param: float = 18.0) -> List[QuestionBankReportAggregatorAikenBlockRecord]:
        """Return AikenBlock records in report_aggregator where guess_param_reag >= threshold."""
        return [r for r in self._qbk_reag_aiken__registry.values() if r.guess_param_reag >= min_guess_param]

    def export_aiken_block_snapshot_reag(self) -> str:
        """Serialize AikenBlock report_aggregator registry state as JSON snapshot."""
        qbk_reag_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_reag_stage,
                "guess_param": r.guess_param_reag,
                "score": r.compute_aiken_block_score_reag(),
            }
            for r in self._qbk_reag_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "report_aggregator", "entity": "AikenBlock", "rows": qbk_reag_aiken__rows}, indent=2)

@dataclass
class QuestionBankReportAggregatorBloomTagRecord:
    """Analytical Report Aggregator record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_reag_stage: str = "RETIRED"
    exposure_cnt_reag: float = 26.5
    qbk_reag_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "reag", "bloom_tag"])
    qbk_reag_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_reag(self, weight: float = 1.24) -> float:
        """Evaluate reag weighted exposure_cnt score for BloomTag."""
        qbk_reag_bloom__raw = (self.exposure_cnt_reag * weight) + 4.5
        qbk_reag_bloom__clamped = max(22.0, min(150.0, qbk_reag_bloom__raw))
        return round(qbk_reag_bloom__clamped, 4)

    def validate_bloom_tag_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag report_aggregator invariants and exposure_cnt bounds [22.0, 150.0]."""
        qbk_reag_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_reag_bloom__issues.append("QBK-reag-04: missing bloom_tag_id")
        if self.exposure_cnt_reag < 22.0 or self.exposure_cnt_reag > 150.0:
            qbk_reag_bloom__issues.append(f"QBK-reag-04: exposure_cnt={self.exposure_cnt_reag} outside [22.0, 150.0]")
        if self.question_bank_reag_stage not in QBK_REPORT_AGGREGATOR_STATES:
            qbk_reag_bloom__issues.append(f"QBK-reag-04: invalid stage {self.question_bank_reag_stage}")
        return len(qbk_reag_bloom__issues) == 0, qbk_reag_bloom__issues


class QuestionBankReportAggregatorBloomTagProcessor:
    """Analytical Report Aggregator processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 150
    QBK_BLOOM_TAG_FACTOR = 1.24

    def __init__(self):
        self._qbk_reag_bloom__registry: Dict[str, QuestionBankReportAggregatorBloomTagRecord] = {}
        self._qbk_reag_bloom__audit: List[str] = []

    def upsert_bloom_tag_reag(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankReportAggregatorBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in report_aggregator."""
        qbk_reag_bloom__rec = QuestionBankReportAggregatorBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_reag_stage=stage,
            exposure_cnt_reag=float(value),
        )
        self._qbk_reag_bloom__registry[rec_id] = qbk_reag_bloom__rec
        self._qbk_reag_bloom__audit.append(f"QBK:reag:BloomTag:{rec_id}={value:.2f}")
        return qbk_reag_bloom__rec

    def entropy_bloom_tag_buckets(self, qbk_reag_bloom__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for BloomTag."""
        if not qbk_reag_bloom__points:
            return {"entity": "BloomTag", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        qbk_reag_bloom__lo, qbk_reag_bloom__hi = min(qbk_reag_bloom__points), max(qbk_reag_bloom__points)
        qbk_reag_bloom__span = (qbk_reag_bloom__hi - qbk_reag_bloom__lo) or 1.0
        qbk_reag_bloom__hist = [0] * bins
        for qbk_reag_bloom__p in qbk_reag_bloom__points:
            qbk_reag_bloom__bi = min(bins - 1, int(((qbk_reag_bloom__p - qbk_reag_bloom__lo) / qbk_reag_bloom__span) * bins))
            qbk_reag_bloom__hist[qbk_reag_bloom__bi] += 1
        qbk_reag_bloom__tot = float(len(qbk_reag_bloom__points))
        qbk_reag_bloom__ent = -sum((c / qbk_reag_bloom__tot) * math.log2(c / qbk_reag_bloom__tot) for c in qbk_reag_bloom__hist if c > 0)
        return {
            "entity": "BloomTag",
            "bins": qbk_reag_bloom__hist,
            "entropy": round(qbk_reag_bloom__ent, 4),
        }

    def filter_bloom_tag_above_reag(self, min_exposure_cnt: float = 32.5) -> List[QuestionBankReportAggregatorBloomTagRecord]:
        """Return BloomTag records in report_aggregator where exposure_cnt_reag >= threshold."""
        return [r for r in self._qbk_reag_bloom__registry.values() if r.exposure_cnt_reag >= min_exposure_cnt]

    def export_bloom_tag_snapshot_reag(self) -> str:
        """Serialize BloomTag report_aggregator registry state as JSON snapshot."""
        qbk_reag_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_reag_stage,
                "exposure_cnt": r.exposure_cnt_reag,
                "score": r.compute_bloom_tag_score_reag(),
            }
            for r in self._qbk_reag_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "report_aggregator", "entity": "BloomTag", "rows": qbk_reag_bloom__rows}, indent=2)

@dataclass
class QuestionBankReportAggregatorDistractorStatRecord:
    """Analytical Report Aggregator record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_reag_stage: str = "AUTHORED"
    p_value_reag: float = 10.9
    qbk_reag_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "reag", "distractor_stat"])
    qbk_reag_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_reag(self, weight: float = 1.41) -> float:
        """Evaluate reag weighted p_value score for DistractorStat."""
        qbk_reag_distra_raw = (self.p_value_reag * weight) + 2.9
        qbk_reag_distra_clamped = max(8.0, min(179.0, qbk_reag_distra_raw))
        return round(qbk_reag_distra_clamped, 4)

    def validate_distractor_stat_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat report_aggregator invariants and p_value bounds [8.0, 179.0]."""
        qbk_reag_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_reag_distra_issues.append("QBK-reag-05: missing distractor_stat_id")
        if self.p_value_reag < 8.0 or self.p_value_reag > 179.0:
            qbk_reag_distra_issues.append(f"QBK-reag-05: p_value={self.p_value_reag} outside [8.0, 179.0]")
        if self.question_bank_reag_stage not in QBK_REPORT_AGGREGATOR_STATES:
            qbk_reag_distra_issues.append(f"QBK-reag-05: invalid stage {self.question_bank_reag_stage}")
        return len(qbk_reag_distra_issues) == 0, qbk_reag_distra_issues


class QuestionBankReportAggregatorDistractorStatProcessor:
    """Analytical Report Aggregator processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 179
    QBK_DISTRACTOR_STAT_FACTOR = 1.41

    def __init__(self):
        self._qbk_reag_distra_registry: Dict[str, QuestionBankReportAggregatorDistractorStatRecord] = {}
        self._qbk_reag_distra_audit: List[str] = []

    def upsert_distractor_stat_reag(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankReportAggregatorDistractorStatRecord:
        """Create or update DistractorStat record with p_value in report_aggregator."""
        qbk_reag_distra_rec = QuestionBankReportAggregatorDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_reag_stage=stage,
            p_value_reag=float(value),
        )
        self._qbk_reag_distra_registry[rec_id] = qbk_reag_distra_rec
        self._qbk_reag_distra_audit.append(f"QBK:reag:DistractorStat:{rec_id}={value:.2f}")
        return qbk_reag_distra_rec

    def evaluate_distractor_stat_cohort(self, qbk_reag_distra_samples: List[float]) -> Dict[str, Any]:
        """Compute DistractorStat cohort dispersion and z-score outlier count."""
        if not qbk_reag_distra_samples:
            return {"entity": "DistractorStat", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_reag_distra_scaled = [round((v * self.QBK_DISTRACTOR_STAT_FACTOR) + 2.9, 4) for v in qbk_reag_distra_samples]
        qbk_reag_distra_n = len(qbk_reag_distra_scaled)
        qbk_reag_distra_mean = sum(qbk_reag_distra_scaled) / float(qbk_reag_distra_n)
        qbk_reag_distra_var = sum((x - qbk_reag_distra_mean) ** 2 for x in qbk_reag_distra_scaled) / float(qbk_reag_distra_n)
        qbk_reag_distra_std = math.sqrt(qbk_reag_distra_var) or 1e-6
        qbk_reag_distra_outliers = sum(1 for x in qbk_reag_distra_scaled if abs(x - qbk_reag_distra_mean) > 2.0 * qbk_reag_distra_std)
        return {
            "entity": "DistractorStat",
            "metric": "p_value",
            "count": qbk_reag_distra_n,
            "mean": round(qbk_reag_distra_mean, 4),
            "std_dev": round(qbk_reag_distra_std, 4),
            "outliers": qbk_reag_distra_outliers,
        }

    def filter_distractor_stat_above_reag(self, min_p_value: float = 22.0) -> List[QuestionBankReportAggregatorDistractorStatRecord]:
        """Return DistractorStat records in report_aggregator where p_value_reag >= threshold."""
        return [r for r in self._qbk_reag_distra_registry.values() if r.p_value_reag >= min_p_value]

    def export_distractor_stat_snapshot_reag(self) -> str:
        """Serialize DistractorStat report_aggregator registry state as JSON snapshot."""
        qbk_reag_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_reag_stage,
                "p_value": r.p_value_reag,
                "score": r.compute_distractor_stat_score_reag(),
            }
            for r in self._qbk_reag_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "report_aggregator", "entity": "DistractorStat", "rows": qbk_reag_distra_rows}, indent=2)

@dataclass
class QuestionBankReportAggregatorDifficultyParamRecord:
    """Analytical Report Aggregator record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_reag_stage: str = "CALIBRATED"
    discrimination_reag: float = 20.3
    qbk_reag_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "reag", "difficulty_param"])
    qbk_reag_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_reag(self, weight: float = 1.58) -> float:
        """Evaluate reag weighted discrimination score for DifficultyParam."""
        qbk_reag_diffic_raw = (self.discrimination_reag * weight) + 1.3
        qbk_reag_diffic_clamped = max(19.0, min(58.0, qbk_reag_diffic_raw))
        return round(qbk_reag_diffic_clamped, 4)

    def validate_difficulty_param_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam report_aggregator invariants and discrimination bounds [19.0, 58.0]."""
        qbk_reag_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_reag_diffic_issues.append("QBK-reag-06: missing difficulty_param_id")
        if self.discrimination_reag < 19.0 or self.discrimination_reag > 58.0:
            qbk_reag_diffic_issues.append(f"QBK-reag-06: discrimination={self.discrimination_reag} outside [19.0, 58.0]")
        if self.question_bank_reag_stage not in QBK_REPORT_AGGREGATOR_STATES:
            qbk_reag_diffic_issues.append(f"QBK-reag-06: invalid stage {self.question_bank_reag_stage}")
        return len(qbk_reag_diffic_issues) == 0, qbk_reag_diffic_issues


class QuestionBankReportAggregatorDifficultyParamProcessor:
    """Analytical Report Aggregator processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 58
    QBK_DIFFICULTY_PARAM_FACTOR = 1.58

    def __init__(self):
        self._qbk_reag_diffic_registry: Dict[str, QuestionBankReportAggregatorDifficultyParamRecord] = {}
        self._qbk_reag_diffic_audit: List[str] = []

    def upsert_difficulty_param_reag(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankReportAggregatorDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in report_aggregator."""
        qbk_reag_diffic_rec = QuestionBankReportAggregatorDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_reag_stage=stage,
            discrimination_reag=float(value),
        )
        self._qbk_reag_diffic_registry[rec_id] = qbk_reag_diffic_rec
        self._qbk_reag_diffic_audit.append(f"QBK:reag:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_reag_diffic_rec

    def smooth_difficulty_param_series(self, qbk_reag_diffic_series: List[float], alpha: float = 0.33) -> Dict[str, Any]:
        """Apply exponential smoothing over DifficultyParam discrimination time series."""
        if not qbk_reag_diffic_series:
            return {"entity": "DifficultyParam", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        qbk_reag_diffic_ema = qbk_reag_diffic_series[0] * self.QBK_DIFFICULTY_PARAM_FACTOR
        qbk_reag_diffic_prev = qbk_reag_diffic_ema
        for qbk_reag_diffic_pt in qbk_reag_diffic_series[1:]:
            qbk_reag_diffic_prev = qbk_reag_diffic_ema
            qbk_reag_diffic_adj = (qbk_reag_diffic_pt * self.QBK_DIFFICULTY_PARAM_FACTOR) + 1.3
            qbk_reag_diffic_ema = (alpha * qbk_reag_diffic_adj) + ((1.0 - alpha) * qbk_reag_diffic_ema)
        return {
            "entity": "DifficultyParam",
            "metric": "discrimination",
            "ema": round(qbk_reag_diffic_ema, 4),
            "slope": round(qbk_reag_diffic_ema - qbk_reag_diffic_prev, 4),
        }

    def filter_difficulty_param_above_reag(self, min_discrimination: float = 36.5) -> List[QuestionBankReportAggregatorDifficultyParamRecord]:
        """Return DifficultyParam records in report_aggregator where discrimination_reag >= threshold."""
        return [r for r in self._qbk_reag_diffic_registry.values() if r.discrimination_reag >= min_discrimination]

    def export_difficulty_param_snapshot_reag(self) -> str:
        """Serialize DifficultyParam report_aggregator registry state as JSON snapshot."""
        qbk_reag_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_reag_stage,
                "discrimination": r.discrimination_reag,
                "score": r.compute_difficulty_param_score_reag(),
            }
            for r in self._qbk_reag_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "report_aggregator", "entity": "DifficultyParam", "rows": qbk_reag_diffic_rows}, indent=2)
