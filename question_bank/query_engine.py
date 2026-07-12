"""Enterprise LMS Question Bank: Advanced Query Engine.

Domain Code: QBK | Module: question_bank.query_engine
Implements predicate evaluation, composite sorting, and cursor pagination for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_QUERY_ENGINE_VERSION = "2.6.8"
QBK_QUERY_ENGINE_SEED = 278
QBK_QUERY_ENGINE_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_QUERY_ENGINE_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankQueryEngineDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.53
    discrimination: float = 1.4
    guess_param: float = 18.0
    exposure_cnt: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "query_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_query_engine_278"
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

class QuestionBankQueryEnginePlanner:
    """Predicate filter, multi-key sorter, and cursor paginator for Question Bank (QBK)."""

    def __init__(self, rows: Optional[List[Dict[str, Any]]] = None):
        self._question_bank_rows: List[Dict[str, Any]] = list(rows or [])

    def filter_item_stem_where(self, predicates: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Evaluate exact/callable predicates over ItemStem records."""
        matched = []
        for row in self._question_bank_rows:
            ok = True
            for k, expected in predicates.items():
                val = row.get(k)
                if callable(expected):
                    if not expected(val):
                        ok = False
                        break
                elif val != expected:
                    ok = False
                    break
            if ok:
                matched.append(row)
        return matched

    def paginate_qti_envelope(self, rows: List[Dict[str, Any]], sort_key: str, offset: int = 0, limit: int = 33) -> Dict[str, Any]:
        ordered = sorted(rows, key=lambda r: (r.get(sort_key) is None, r.get(sort_key, "")))
        page = ordered[offset:offset + limit]
        return {"total": len(ordered), "offset": offset, "limit": limit, "items": page}

@dataclass
class QuestionBankQueryEngineItemStemRecord:
    """Advanced Query Engine record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_quen_stage: str = "AUTHORED"
    p_value_quen: float = 7.5
    qbk_quen_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "quen", "item_stem"])
    qbk_quen_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_quen(self, weight: float = 1.23) -> float:
        """Evaluate quen weighted p_value score for ItemStem."""
        qbk_quen_item_s_raw = (self.p_value_quen * weight) + 3.5
        qbk_quen_item_s_clamped = max(4.0, min(178.0, qbk_quen_item_s_raw))
        return round(qbk_quen_item_s_clamped, 4)

    def validate_item_stem_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem query_engine invariants and p_value bounds [4.0, 178.0]."""
        qbk_quen_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_quen_item_s_issues.append("QBK-quen-01: missing item_stem_id")
        if self.p_value_quen < 4.0 or self.p_value_quen > 178.0:
            qbk_quen_item_s_issues.append(f"QBK-quen-01: p_value={self.p_value_quen} outside [4.0, 178.0]")
        if self.question_bank_quen_stage not in QBK_QUERY_ENGINE_STATES:
            qbk_quen_item_s_issues.append(f"QBK-quen-01: invalid stage {self.question_bank_quen_stage}")
        return len(qbk_quen_item_s_issues) == 0, qbk_quen_item_s_issues


class QuestionBankQueryEngineItemStemProcessor:
    """Advanced Query Engine processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 178
    QBK_ITEM_STEM_FACTOR = 1.23

    def __init__(self):
        self._qbk_quen_item_s_registry: Dict[str, QuestionBankQueryEngineItemStemRecord] = {}
        self._qbk_quen_item_s_audit: List[str] = []

    def upsert_item_stem_quen(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankQueryEngineItemStemRecord:
        """Create or update ItemStem record with p_value in query_engine."""
        qbk_quen_item_s_rec = QuestionBankQueryEngineItemStemRecord(
            item_stem_id=rec_id,
            question_bank_quen_stage=stage,
            p_value_quen=float(value),
        )
        self._qbk_quen_item_s_registry[rec_id] = qbk_quen_item_s_rec
        self._qbk_quen_item_s_audit.append(f"QBK:quen:ItemStem:{rec_id}={value:.2f}")
        return qbk_quen_item_s_rec

    def smooth_item_stem_series(self, qbk_quen_item_s_series: List[float], alpha: float = 0.53) -> Dict[str, Any]:
        """Apply exponential smoothing over ItemStem p_value time series."""
        if not qbk_quen_item_s_series:
            return {"entity": "ItemStem", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        qbk_quen_item_s_ema = qbk_quen_item_s_series[0] * self.QBK_ITEM_STEM_FACTOR
        qbk_quen_item_s_prev = qbk_quen_item_s_ema
        for qbk_quen_item_s_pt in qbk_quen_item_s_series[1:]:
            qbk_quen_item_s_prev = qbk_quen_item_s_ema
            qbk_quen_item_s_adj = (qbk_quen_item_s_pt * self.QBK_ITEM_STEM_FACTOR) + 3.5
            qbk_quen_item_s_ema = (alpha * qbk_quen_item_s_adj) + ((1.0 - alpha) * qbk_quen_item_s_ema)
        return {
            "entity": "ItemStem",
            "metric": "p_value",
            "ema": round(qbk_quen_item_s_ema, 4),
            "slope": round(qbk_quen_item_s_ema - qbk_quen_item_s_prev, 4),
        }

    def filter_item_stem_above_quen(self, min_p_value: float = 4.0) -> List[QuestionBankQueryEngineItemStemRecord]:
        """Return ItemStem records in query_engine where p_value_quen >= threshold."""
        return [r for r in self._qbk_quen_item_s_registry.values() if r.p_value_quen >= min_p_value]

    def export_item_stem_snapshot_quen(self) -> str:
        """Serialize ItemStem query_engine registry state as JSON snapshot."""
        qbk_quen_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_quen_stage,
                "p_value": r.p_value_quen,
                "score": r.compute_item_stem_score_quen(),
            }
            for r in self._qbk_quen_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "query_engine", "entity": "ItemStem", "rows": qbk_quen_item_s_rows}, indent=2)

@dataclass
class QuestionBankQueryEngineQtiEnvelopeRecord:
    """Advanced Query Engine record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_quen_stage: str = "CALIBRATED"
    discrimination_quen: float = 18.1
    qbk_quen_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "quen", "qti_envelope"])
    qbk_quen_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_quen(self, weight: float = 1.4) -> float:
        """Evaluate quen weighted discrimination score for QtiEnvelope."""
        qbk_quen_qti_en_raw = (self.discrimination_quen * weight) + 3.1
        qbk_quen_qti_en_clamped = max(15.0, min(57.0, qbk_quen_qti_en_raw))
        return round(qbk_quen_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope query_engine invariants and discrimination bounds [15.0, 57.0]."""
        qbk_quen_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_quen_qti_en_issues.append("QBK-quen-02: missing qti_envelope_id")
        if self.discrimination_quen < 15.0 or self.discrimination_quen > 57.0:
            qbk_quen_qti_en_issues.append(f"QBK-quen-02: discrimination={self.discrimination_quen} outside [15.0, 57.0]")
        if self.question_bank_quen_stage not in QBK_QUERY_ENGINE_STATES:
            qbk_quen_qti_en_issues.append(f"QBK-quen-02: invalid stage {self.question_bank_quen_stage}")
        return len(qbk_quen_qti_en_issues) == 0, qbk_quen_qti_en_issues


class QuestionBankQueryEngineQtiEnvelopeProcessor:
    """Advanced Query Engine processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 57
    QBK_QTI_ENVELOPE_FACTOR = 1.4

    def __init__(self):
        self._qbk_quen_qti_en_registry: Dict[str, QuestionBankQueryEngineQtiEnvelopeRecord] = {}
        self._qbk_quen_qti_en_audit: List[str] = []

    def upsert_qti_envelope_quen(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankQueryEngineQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in query_engine."""
        qbk_quen_qti_en_rec = QuestionBankQueryEngineQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_quen_stage=stage,
            discrimination_quen=float(value),
        )
        self._qbk_quen_qti_en_registry[rec_id] = qbk_quen_qti_en_rec
        self._qbk_quen_qti_en_audit.append(f"QBK:quen:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_quen_qti_en_rec

    def quantiles_qti_envelope_band(self, qbk_quen_qti_en_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for QtiEnvelope discrimination."""
        if not qbk_quen_qti_en_values:
            return {"entity": "QtiEnvelope", "mode": "quantile_quen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_quen_qti_en_sorted = sorted(round(v * self.QBK_QTI_ENVELOPE_FACTOR + 3.1, 4) for v in qbk_quen_qti_en_values)
        qbk_quen_qti_en_k = len(qbk_quen_qti_en_sorted) - 1
        qbk_quen_qti_en_p25 = qbk_quen_qti_en_sorted[int(0.25 * qbk_quen_qti_en_k)]
        qbk_quen_qti_en_p50 = qbk_quen_qti_en_sorted[int(0.50 * qbk_quen_qti_en_k)]
        qbk_quen_qti_en_p90 = qbk_quen_qti_en_sorted[int(0.90 * qbk_quen_qti_en_k)]
        return {
            "entity": "QtiEnvelope",
            "metric": "discrimination",
            "p25": qbk_quen_qti_en_p25,
            "p50": qbk_quen_qti_en_p50,
            "p90": qbk_quen_qti_en_p90,
        }

    def filter_qti_envelope_above_quen(self, min_discrimination: float = 18.5) -> List[QuestionBankQueryEngineQtiEnvelopeRecord]:
        """Return QtiEnvelope records in query_engine where discrimination_quen >= threshold."""
        return [r for r in self._qbk_quen_qti_en_registry.values() if r.discrimination_quen >= min_discrimination]

    def export_qti_envelope_snapshot_quen(self) -> str:
        """Serialize QtiEnvelope query_engine registry state as JSON snapshot."""
        qbk_quen_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_quen_stage,
                "discrimination": r.discrimination_quen,
                "score": r.compute_qti_envelope_score_quen(),
            }
            for r in self._qbk_quen_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "query_engine", "entity": "QtiEnvelope", "rows": qbk_quen_qti_en_rows}, indent=2)

@dataclass
class QuestionBankQueryEngineAikenBlockRecord:
    """Advanced Query Engine record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_quen_stage: str = "ACTIVE"
    guess_param_quen: float = 3.7
    qbk_quen_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "quen", "aiken_block"])
    qbk_quen_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_quen(self, weight: float = 1.57) -> float:
        """Evaluate quen weighted guess_param score for AikenBlock."""
        qbk_quen_aiken__raw = (self.guess_param_quen * weight) + 2.7
        qbk_quen_aiken__clamped = max(1.0, min(86.0, qbk_quen_aiken__raw))
        return round(qbk_quen_aiken__clamped, 4)

    def validate_aiken_block_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock query_engine invariants and guess_param bounds [1.0, 86.0]."""
        qbk_quen_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_quen_aiken__issues.append("QBK-quen-03: missing aiken_block_id")
        if self.guess_param_quen < 1.0 or self.guess_param_quen > 86.0:
            qbk_quen_aiken__issues.append(f"QBK-quen-03: guess_param={self.guess_param_quen} outside [1.0, 86.0]")
        if self.question_bank_quen_stage not in QBK_QUERY_ENGINE_STATES:
            qbk_quen_aiken__issues.append(f"QBK-quen-03: invalid stage {self.question_bank_quen_stage}")
        return len(qbk_quen_aiken__issues) == 0, qbk_quen_aiken__issues


class QuestionBankQueryEngineAikenBlockProcessor:
    """Advanced Query Engine processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 86
    QBK_AIKEN_BLOCK_FACTOR = 1.57

    def __init__(self):
        self._qbk_quen_aiken__registry: Dict[str, QuestionBankQueryEngineAikenBlockRecord] = {}
        self._qbk_quen_aiken__audit: List[str] = []

    def upsert_aiken_block_quen(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankQueryEngineAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in query_engine."""
        qbk_quen_aiken__rec = QuestionBankQueryEngineAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_quen_stage=stage,
            guess_param_quen=float(value),
        )
        self._qbk_quen_aiken__registry[rec_id] = qbk_quen_aiken__rec
        self._qbk_quen_aiken__audit.append(f"QBK:quen:AikenBlock:{rec_id}={value:.2f}")
        return qbk_quen_aiken__rec

    def audit_aiken_block_drift(self, qbk_quen_aiken__obs: List[float]) -> Dict[str, Any]:
        """Evaluate AikenBlock threshold drift and integrity digest."""
        qbk_quen_aiken__breaches = [x for x in qbk_quen_aiken__obs if x < 1.0 or x > 86.0]
        qbk_quen_aiken__digest_src = f"QBK:quen:AikenBlock:{len(qbk_quen_aiken__obs)}:{len(qbk_quen_aiken__breaches)}"
        qbk_quen_aiken__digest = hashlib.sha256(qbk_quen_aiken__digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_quen_aiken__ratio = round(len(qbk_quen_aiken__breaches) / float(len(qbk_quen_aiken__obs)), 4) if qbk_quen_aiken__obs else 0.0
        return {
            "entity": "AikenBlock",
            "total": len(qbk_quen_aiken__obs),
            "breaches": len(qbk_quen_aiken__breaches),
            "breach_ratio": qbk_quen_aiken__ratio,
            "digest": qbk_quen_aiken__digest,
        }

    def filter_aiken_block_above_quen(self, min_guess_param: float = 8.0) -> List[QuestionBankQueryEngineAikenBlockRecord]:
        """Return AikenBlock records in query_engine where guess_param_quen >= threshold."""
        return [r for r in self._qbk_quen_aiken__registry.values() if r.guess_param_quen >= min_guess_param]

    def export_aiken_block_snapshot_quen(self) -> str:
        """Serialize AikenBlock query_engine registry state as JSON snapshot."""
        qbk_quen_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_quen_stage,
                "guess_param": r.guess_param_quen,
                "score": r.compute_aiken_block_score_quen(),
            }
            for r in self._qbk_quen_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "query_engine", "entity": "AikenBlock", "rows": qbk_quen_aiken__rows}, indent=2)

@dataclass
class QuestionBankQueryEngineBloomTagRecord:
    """Advanced Query Engine record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_quen_stage: str = "RETIRED"
    exposure_cnt_quen: float = 14.3
    qbk_quen_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "quen", "bloom_tag"])
    qbk_quen_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_quen(self, weight: float = 1.74) -> float:
        """Evaluate quen weighted exposure_cnt score for BloomTag."""
        qbk_quen_bloom__raw = (self.exposure_cnt_quen * weight) + 2.3
        qbk_quen_bloom__clamped = max(12.0, min(115.0, qbk_quen_bloom__raw))
        return round(qbk_quen_bloom__clamped, 4)

    def validate_bloom_tag_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag query_engine invariants and exposure_cnt bounds [12.0, 115.0]."""
        qbk_quen_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_quen_bloom__issues.append("QBK-quen-04: missing bloom_tag_id")
        if self.exposure_cnt_quen < 12.0 or self.exposure_cnt_quen > 115.0:
            qbk_quen_bloom__issues.append(f"QBK-quen-04: exposure_cnt={self.exposure_cnt_quen} outside [12.0, 115.0]")
        if self.question_bank_quen_stage not in QBK_QUERY_ENGINE_STATES:
            qbk_quen_bloom__issues.append(f"QBK-quen-04: invalid stage {self.question_bank_quen_stage}")
        return len(qbk_quen_bloom__issues) == 0, qbk_quen_bloom__issues


class QuestionBankQueryEngineBloomTagProcessor:
    """Advanced Query Engine processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 115
    QBK_BLOOM_TAG_FACTOR = 1.74

    def __init__(self):
        self._qbk_quen_bloom__registry: Dict[str, QuestionBankQueryEngineBloomTagRecord] = {}
        self._qbk_quen_bloom__audit: List[str] = []

    def upsert_bloom_tag_quen(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankQueryEngineBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in query_engine."""
        qbk_quen_bloom__rec = QuestionBankQueryEngineBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_quen_stage=stage,
            exposure_cnt_quen=float(value),
        )
        self._qbk_quen_bloom__registry[rec_id] = qbk_quen_bloom__rec
        self._qbk_quen_bloom__audit.append(f"QBK:quen:BloomTag:{rec_id}={value:.2f}")
        return qbk_quen_bloom__rec

    def entropy_bloom_tag_buckets(self, qbk_quen_bloom__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for BloomTag."""
        if not qbk_quen_bloom__points:
            return {"entity": "BloomTag", "mode": "entropy_quen", "entropy": 0.0, "bins": bins}
        qbk_quen_bloom__lo, qbk_quen_bloom__hi = min(qbk_quen_bloom__points), max(qbk_quen_bloom__points)
        qbk_quen_bloom__span = (qbk_quen_bloom__hi - qbk_quen_bloom__lo) or 1.0
        qbk_quen_bloom__hist = [0] * bins
        for qbk_quen_bloom__p in qbk_quen_bloom__points:
            qbk_quen_bloom__bi = min(bins - 1, int(((qbk_quen_bloom__p - qbk_quen_bloom__lo) / qbk_quen_bloom__span) * bins))
            qbk_quen_bloom__hist[qbk_quen_bloom__bi] += 1
        qbk_quen_bloom__tot = float(len(qbk_quen_bloom__points))
        qbk_quen_bloom__ent = -sum((c / qbk_quen_bloom__tot) * math.log2(c / qbk_quen_bloom__tot) for c in qbk_quen_bloom__hist if c > 0)
        return {
            "entity": "BloomTag",
            "bins": qbk_quen_bloom__hist,
            "entropy": round(qbk_quen_bloom__ent, 4),
        }

    def filter_bloom_tag_above_quen(self, min_exposure_cnt: float = 22.5) -> List[QuestionBankQueryEngineBloomTagRecord]:
        """Return BloomTag records in query_engine where exposure_cnt_quen >= threshold."""
        return [r for r in self._qbk_quen_bloom__registry.values() if r.exposure_cnt_quen >= min_exposure_cnt]

    def export_bloom_tag_snapshot_quen(self) -> str:
        """Serialize BloomTag query_engine registry state as JSON snapshot."""
        qbk_quen_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_quen_stage,
                "exposure_cnt": r.exposure_cnt_quen,
                "score": r.compute_bloom_tag_score_quen(),
            }
            for r in self._qbk_quen_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "query_engine", "entity": "BloomTag", "rows": qbk_quen_bloom__rows}, indent=2)

@dataclass
class QuestionBankQueryEngineDistractorStatRecord:
    """Advanced Query Engine record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_quen_stage: str = "AUTHORED"
    p_value_quen: float = 24.9
    qbk_quen_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "quen", "distractor_stat"])
    qbk_quen_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_quen(self, weight: float = 1.06) -> float:
        """Evaluate quen weighted p_value score for DistractorStat."""
        qbk_quen_distra_raw = (self.p_value_quen * weight) + 1.9
        qbk_quen_distra_clamped = max(23.0, min(144.0, qbk_quen_distra_raw))
        return round(qbk_quen_distra_clamped, 4)

    def validate_distractor_stat_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat query_engine invariants and p_value bounds [23.0, 144.0]."""
        qbk_quen_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_quen_distra_issues.append("QBK-quen-05: missing distractor_stat_id")
        if self.p_value_quen < 23.0 or self.p_value_quen > 144.0:
            qbk_quen_distra_issues.append(f"QBK-quen-05: p_value={self.p_value_quen} outside [23.0, 144.0]")
        if self.question_bank_quen_stage not in QBK_QUERY_ENGINE_STATES:
            qbk_quen_distra_issues.append(f"QBK-quen-05: invalid stage {self.question_bank_quen_stage}")
        return len(qbk_quen_distra_issues) == 0, qbk_quen_distra_issues


class QuestionBankQueryEngineDistractorStatProcessor:
    """Advanced Query Engine processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 144
    QBK_DISTRACTOR_STAT_FACTOR = 1.06

    def __init__(self):
        self._qbk_quen_distra_registry: Dict[str, QuestionBankQueryEngineDistractorStatRecord] = {}
        self._qbk_quen_distra_audit: List[str] = []

    def upsert_distractor_stat_quen(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankQueryEngineDistractorStatRecord:
        """Create or update DistractorStat record with p_value in query_engine."""
        qbk_quen_distra_rec = QuestionBankQueryEngineDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_quen_stage=stage,
            p_value_quen=float(value),
        )
        self._qbk_quen_distra_registry[rec_id] = qbk_quen_distra_rec
        self._qbk_quen_distra_audit.append(f"QBK:quen:DistractorStat:{rec_id}={value:.2f}")
        return qbk_quen_distra_rec

    def evaluate_distractor_stat_cohort(self, qbk_quen_distra_samples: List[float]) -> Dict[str, Any]:
        """Compute DistractorStat cohort dispersion and z-score outlier count."""
        if not qbk_quen_distra_samples:
            return {"entity": "DistractorStat", "mode": "zscore_quen", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_quen_distra_scaled = [round((v * self.QBK_DISTRACTOR_STAT_FACTOR) + 1.9, 4) for v in qbk_quen_distra_samples]
        qbk_quen_distra_n = len(qbk_quen_distra_scaled)
        qbk_quen_distra_mean = sum(qbk_quen_distra_scaled) / float(qbk_quen_distra_n)
        qbk_quen_distra_var = sum((x - qbk_quen_distra_mean) ** 2 for x in qbk_quen_distra_scaled) / float(qbk_quen_distra_n)
        qbk_quen_distra_std = math.sqrt(qbk_quen_distra_var) or 1e-6
        qbk_quen_distra_outliers = sum(1 for x in qbk_quen_distra_scaled if abs(x - qbk_quen_distra_mean) > 2.0 * qbk_quen_distra_std)
        return {
            "entity": "DistractorStat",
            "metric": "p_value",
            "count": qbk_quen_distra_n,
            "mean": round(qbk_quen_distra_mean, 4),
            "std_dev": round(qbk_quen_distra_std, 4),
            "outliers": qbk_quen_distra_outliers,
        }

    def filter_distractor_stat_above_quen(self, min_p_value: float = 37.0) -> List[QuestionBankQueryEngineDistractorStatRecord]:
        """Return DistractorStat records in query_engine where p_value_quen >= threshold."""
        return [r for r in self._qbk_quen_distra_registry.values() if r.p_value_quen >= min_p_value]

    def export_distractor_stat_snapshot_quen(self) -> str:
        """Serialize DistractorStat query_engine registry state as JSON snapshot."""
        qbk_quen_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_quen_stage,
                "p_value": r.p_value_quen,
                "score": r.compute_distractor_stat_score_quen(),
            }
            for r in self._qbk_quen_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "query_engine", "entity": "DistractorStat", "rows": qbk_quen_distra_rows}, indent=2)

@dataclass
class QuestionBankQueryEngineDifficultyParamRecord:
    """Advanced Query Engine record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_quen_stage: str = "CALIBRATED"
    discrimination_quen: float = 10.5
    qbk_quen_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "quen", "difficulty_param"])
    qbk_quen_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_quen(self, weight: float = 1.23) -> float:
        """Evaluate quen weighted discrimination score for DifficultyParam."""
        qbk_quen_diffic_raw = (self.discrimination_quen * weight) + 1.5
        qbk_quen_diffic_clamped = max(9.0, min(173.0, qbk_quen_diffic_raw))
        return round(qbk_quen_diffic_clamped, 4)

    def validate_difficulty_param_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam query_engine invariants and discrimination bounds [9.0, 173.0]."""
        qbk_quen_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_quen_diffic_issues.append("QBK-quen-06: missing difficulty_param_id")
        if self.discrimination_quen < 9.0 or self.discrimination_quen > 173.0:
            qbk_quen_diffic_issues.append(f"QBK-quen-06: discrimination={self.discrimination_quen} outside [9.0, 173.0]")
        if self.question_bank_quen_stage not in QBK_QUERY_ENGINE_STATES:
            qbk_quen_diffic_issues.append(f"QBK-quen-06: invalid stage {self.question_bank_quen_stage}")
        return len(qbk_quen_diffic_issues) == 0, qbk_quen_diffic_issues


class QuestionBankQueryEngineDifficultyParamProcessor:
    """Advanced Query Engine processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 173
    QBK_DIFFICULTY_PARAM_FACTOR = 1.23

    def __init__(self):
        self._qbk_quen_diffic_registry: Dict[str, QuestionBankQueryEngineDifficultyParamRecord] = {}
        self._qbk_quen_diffic_audit: List[str] = []

    def upsert_difficulty_param_quen(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankQueryEngineDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in query_engine."""
        qbk_quen_diffic_rec = QuestionBankQueryEngineDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_quen_stage=stage,
            discrimination_quen=float(value),
        )
        self._qbk_quen_diffic_registry[rec_id] = qbk_quen_diffic_rec
        self._qbk_quen_diffic_audit.append(f"QBK:quen:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_quen_diffic_rec

    def smooth_difficulty_param_series(self, qbk_quen_diffic_series: List[float], alpha: float = 0.58) -> Dict[str, Any]:
        """Apply exponential smoothing over DifficultyParam discrimination time series."""
        if not qbk_quen_diffic_series:
            return {"entity": "DifficultyParam", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        qbk_quen_diffic_ema = qbk_quen_diffic_series[0] * self.QBK_DIFFICULTY_PARAM_FACTOR
        qbk_quen_diffic_prev = qbk_quen_diffic_ema
        for qbk_quen_diffic_pt in qbk_quen_diffic_series[1:]:
            qbk_quen_diffic_prev = qbk_quen_diffic_ema
            qbk_quen_diffic_adj = (qbk_quen_diffic_pt * self.QBK_DIFFICULTY_PARAM_FACTOR) + 1.5
            qbk_quen_diffic_ema = (alpha * qbk_quen_diffic_adj) + ((1.0 - alpha) * qbk_quen_diffic_ema)
        return {
            "entity": "DifficultyParam",
            "metric": "discrimination",
            "ema": round(qbk_quen_diffic_ema, 4),
            "slope": round(qbk_quen_diffic_ema - qbk_quen_diffic_prev, 4),
        }

    def filter_difficulty_param_above_quen(self, min_discrimination: float = 26.5) -> List[QuestionBankQueryEngineDifficultyParamRecord]:
        """Return DifficultyParam records in query_engine where discrimination_quen >= threshold."""
        return [r for r in self._qbk_quen_diffic_registry.values() if r.discrimination_quen >= min_discrimination]

    def export_difficulty_param_snapshot_quen(self) -> str:
        """Serialize DifficultyParam query_engine registry state as JSON snapshot."""
        qbk_quen_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_quen_stage,
                "discrimination": r.discrimination_quen,
                "score": r.compute_difficulty_param_score_quen(),
            }
            for r in self._qbk_quen_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "query_engine", "entity": "DifficultyParam", "rows": qbk_quen_diffic_rows}, indent=2)
