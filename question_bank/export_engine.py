"""Enterprise LMS Question Bank: Multi-Format Export Engine.

Domain Code: QBK | Module: question_bank.export_engine
Implements CSV, JSONL, XML, and tabular payload serialization streams for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_EXPORT_ENGINE_VERSION = "2.6.2"
QBK_EXPORT_ENGINE_SEED = 362
QBK_EXPORT_ENGINE_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_EXPORT_ENGINE_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankExportEngineDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.37
    discrimination: float = 1.1
    guess_param: float = 12.0
    exposure_cnt: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "export_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_export_engine_362"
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

class QuestionBankExportEngineService:
    """Specialized Multi-Format Export Engine controller for Question Bank (QBK)."""

    def __init__(self, capacity: int = 462):
        self.capacity = capacity
        self._question_bank_export_engine_items: Dict[str, QuestionBankExportEngineDescriptor] = {}
        self._question_bank_export_engine_events: List[str] = []

    def register_item_stem_qbk(self, item: QuestionBankExportEngineDescriptor) -> QuestionBankExportEngineDescriptor:
        """Register ItemStem descriptor inside Question Bank export_engine."""
        uid = item.question_bank_uid
        self._question_bank_export_engine_items[uid] = item
        self._question_bank_export_engine_events.append(f"QBK:EXPORT_ENGINE:REG:{uid}")
        return item

    def summarize_qti_envelope_qbk(self) -> Dict[str, Any]:
        """Summarize p_value and discrimination across registered QtiEnvelope records."""
        items = list(self._question_bank_export_engine_items.values())
        if not items:
            return {"domain": "question_bank", "archetype": "export_engine", "count": 0, "p_value_avg": 0.0}
        avg_m0 = sum(getattr(it, "p_value", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "discrimination", 0.0) for it in items) / len(items)
        return {
            "domain": "question_bank",
            "archetype": "export_engine",
            "count": len(items),
            "p_value_avg": round(avg_m0, 4),
            "discrimination_avg": round(avg_m1, 4),
        }

@dataclass
class QuestionBankExportEngineItemStemRecord:
    """Multi-Format Export Engine record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_exen_stage: str = "AUTHORED"
    p_value_exen: float = 13.5
    qbk_exen_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "exen", "item_stem"])
    qbk_exen_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_exen(self, weight: float = 1.22) -> float:
        """Evaluate exen weighted p_value score for ItemStem."""
        qbk_exen_item_s_raw = (self.p_value_exen * weight) + 0.5
        qbk_exen_item_s_clamped = max(13.0, min(112.0, qbk_exen_item_s_raw))
        return round(qbk_exen_item_s_clamped, 4)

    def validate_item_stem_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem export_engine invariants and p_value bounds [13.0, 112.0]."""
        qbk_exen_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_exen_item_s_issues.append("QBK-exen-01: missing item_stem_id")
        if self.p_value_exen < 13.0 or self.p_value_exen > 112.0:
            qbk_exen_item_s_issues.append(f"QBK-exen-01: p_value={self.p_value_exen} outside [13.0, 112.0]")
        if self.question_bank_exen_stage not in QBK_EXPORT_ENGINE_STATES:
            qbk_exen_item_s_issues.append(f"QBK-exen-01: invalid stage {self.question_bank_exen_stage}")
        return len(qbk_exen_item_s_issues) == 0, qbk_exen_item_s_issues


class QuestionBankExportEngineItemStemProcessor:
    """Multi-Format Export Engine processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 112
    QBK_ITEM_STEM_FACTOR = 1.22

    def __init__(self):
        self._qbk_exen_item_s_registry: Dict[str, QuestionBankExportEngineItemStemRecord] = {}
        self._qbk_exen_item_s_audit: List[str] = []

    def upsert_item_stem_exen(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankExportEngineItemStemRecord:
        """Create or update ItemStem record with p_value in export_engine."""
        qbk_exen_item_s_rec = QuestionBankExportEngineItemStemRecord(
            item_stem_id=rec_id,
            question_bank_exen_stage=stage,
            p_value_exen=float(value),
        )
        self._qbk_exen_item_s_registry[rec_id] = qbk_exen_item_s_rec
        self._qbk_exen_item_s_audit.append(f"QBK:exen:ItemStem:{rec_id}={value:.2f}")
        return qbk_exen_item_s_rec

    def audit_item_stem_drift(self, qbk_exen_item_s_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ItemStem threshold drift and integrity digest."""
        qbk_exen_item_s_breaches = [x for x in qbk_exen_item_s_obs if x < 13.0 or x > 112.0]
        qbk_exen_item_s_digest_src = f"QBK:exen:ItemStem:{len(qbk_exen_item_s_obs)}:{len(qbk_exen_item_s_breaches)}"
        qbk_exen_item_s_digest = hashlib.sha256(qbk_exen_item_s_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_exen_item_s_ratio = round(len(qbk_exen_item_s_breaches) / float(len(qbk_exen_item_s_obs)), 4) if qbk_exen_item_s_obs else 0.0
        return {
            "entity": "ItemStem",
            "total": len(qbk_exen_item_s_obs),
            "breaches": len(qbk_exen_item_s_breaches),
            "breach_ratio": qbk_exen_item_s_ratio,
            "digest": qbk_exen_item_s_digest,
        }

    def filter_item_stem_above_exen(self, min_p_value: float = 13.0) -> List[QuestionBankExportEngineItemStemRecord]:
        """Return ItemStem records in export_engine where p_value_exen >= threshold."""
        return [r for r in self._qbk_exen_item_s_registry.values() if r.p_value_exen >= min_p_value]

    def export_item_stem_snapshot_exen(self) -> str:
        """Serialize ItemStem export_engine registry state as JSON snapshot."""
        qbk_exen_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_exen_stage,
                "p_value": r.p_value_exen,
                "score": r.compute_item_stem_score_exen(),
            }
            for r in self._qbk_exen_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "export_engine", "entity": "ItemStem", "rows": qbk_exen_item_s_rows}, indent=2)

@dataclass
class QuestionBankExportEngineQtiEnvelopeRecord:
    """Multi-Format Export Engine record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_exen_stage: str = "CALIBRATED"
    discrimination_exen: float = 27.8
    qbk_exen_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "exen", "qti_envelope"])
    qbk_exen_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_exen(self, weight: float = 1.39) -> float:
        """Evaluate exen weighted discrimination score for QtiEnvelope."""
        qbk_exen_qti_en_raw = (self.discrimination_exen * weight) + 3.8
        qbk_exen_qti_en_clamped = max(24.0, min(141.0, qbk_exen_qti_en_raw))
        return round(qbk_exen_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope export_engine invariants and discrimination bounds [24.0, 141.0]."""
        qbk_exen_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_exen_qti_en_issues.append("QBK-exen-02: missing qti_envelope_id")
        if self.discrimination_exen < 24.0 or self.discrimination_exen > 141.0:
            qbk_exen_qti_en_issues.append(f"QBK-exen-02: discrimination={self.discrimination_exen} outside [24.0, 141.0]")
        if self.question_bank_exen_stage not in QBK_EXPORT_ENGINE_STATES:
            qbk_exen_qti_en_issues.append(f"QBK-exen-02: invalid stage {self.question_bank_exen_stage}")
        return len(qbk_exen_qti_en_issues) == 0, qbk_exen_qti_en_issues


class QuestionBankExportEngineQtiEnvelopeProcessor:
    """Multi-Format Export Engine processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 141
    QBK_QTI_ENVELOPE_FACTOR = 1.39

    def __init__(self):
        self._qbk_exen_qti_en_registry: Dict[str, QuestionBankExportEngineQtiEnvelopeRecord] = {}
        self._qbk_exen_qti_en_audit: List[str] = []

    def upsert_qti_envelope_exen(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankExportEngineQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in export_engine."""
        qbk_exen_qti_en_rec = QuestionBankExportEngineQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_exen_stage=stage,
            discrimination_exen=float(value),
        )
        self._qbk_exen_qti_en_registry[rec_id] = qbk_exen_qti_en_rec
        self._qbk_exen_qti_en_audit.append(f"QBK:exen:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_exen_qti_en_rec

    def entropy_qti_envelope_buckets(self, qbk_exen_qti_en_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for QtiEnvelope."""
        if not qbk_exen_qti_en_points:
            return {"entity": "QtiEnvelope", "mode": "entropy_exen", "entropy": 0.0, "bins": bins}
        qbk_exen_qti_en_lo, qbk_exen_qti_en_hi = min(qbk_exen_qti_en_points), max(qbk_exen_qti_en_points)
        qbk_exen_qti_en_span = (qbk_exen_qti_en_hi - qbk_exen_qti_en_lo) or 1.0
        qbk_exen_qti_en_hist = [0] * bins
        for qbk_exen_qti_en_p in qbk_exen_qti_en_points:
            qbk_exen_qti_en_bi = min(bins - 1, int(((qbk_exen_qti_en_p - qbk_exen_qti_en_lo) / qbk_exen_qti_en_span) * bins))
            qbk_exen_qti_en_hist[qbk_exen_qti_en_bi] += 1
        qbk_exen_qti_en_tot = float(len(qbk_exen_qti_en_points))
        qbk_exen_qti_en_ent = -sum((c / qbk_exen_qti_en_tot) * math.log2(c / qbk_exen_qti_en_tot) for c in qbk_exen_qti_en_hist if c > 0)
        return {
            "entity": "QtiEnvelope",
            "bins": qbk_exen_qti_en_hist,
            "entropy": round(qbk_exen_qti_en_ent, 4),
        }

    def filter_qti_envelope_above_exen(self, min_discrimination: float = 27.5) -> List[QuestionBankExportEngineQtiEnvelopeRecord]:
        """Return QtiEnvelope records in export_engine where discrimination_exen >= threshold."""
        return [r for r in self._qbk_exen_qti_en_registry.values() if r.discrimination_exen >= min_discrimination]

    def export_qti_envelope_snapshot_exen(self) -> str:
        """Serialize QtiEnvelope export_engine registry state as JSON snapshot."""
        qbk_exen_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_exen_stage,
                "discrimination": r.discrimination_exen,
                "score": r.compute_qti_envelope_score_exen(),
            }
            for r in self._qbk_exen_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "export_engine", "entity": "QtiEnvelope", "rows": qbk_exen_qti_en_rows}, indent=2)

@dataclass
class QuestionBankExportEngineAikenBlockRecord:
    """Multi-Format Export Engine record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_exen_stage: str = "ACTIVE"
    guess_param_exen: float = 12.4
    qbk_exen_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "exen", "aiken_block"])
    qbk_exen_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_exen(self, weight: float = 1.56) -> float:
        """Evaluate exen weighted guess_param score for AikenBlock."""
        qbk_exen_aiken__raw = (self.guess_param_exen * weight) + 2.4
        qbk_exen_aiken__clamped = max(10.0, min(170.0, qbk_exen_aiken__raw))
        return round(qbk_exen_aiken__clamped, 4)

    def validate_aiken_block_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock export_engine invariants and guess_param bounds [10.0, 170.0]."""
        qbk_exen_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_exen_aiken__issues.append("QBK-exen-03: missing aiken_block_id")
        if self.guess_param_exen < 10.0 or self.guess_param_exen > 170.0:
            qbk_exen_aiken__issues.append(f"QBK-exen-03: guess_param={self.guess_param_exen} outside [10.0, 170.0]")
        if self.question_bank_exen_stage not in QBK_EXPORT_ENGINE_STATES:
            qbk_exen_aiken__issues.append(f"QBK-exen-03: invalid stage {self.question_bank_exen_stage}")
        return len(qbk_exen_aiken__issues) == 0, qbk_exen_aiken__issues


class QuestionBankExportEngineAikenBlockProcessor:
    """Multi-Format Export Engine processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 170
    QBK_AIKEN_BLOCK_FACTOR = 1.56

    def __init__(self):
        self._qbk_exen_aiken__registry: Dict[str, QuestionBankExportEngineAikenBlockRecord] = {}
        self._qbk_exen_aiken__audit: List[str] = []

    def upsert_aiken_block_exen(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankExportEngineAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in export_engine."""
        qbk_exen_aiken__rec = QuestionBankExportEngineAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_exen_stage=stage,
            guess_param_exen=float(value),
        )
        self._qbk_exen_aiken__registry[rec_id] = qbk_exen_aiken__rec
        self._qbk_exen_aiken__audit.append(f"QBK:exen:AikenBlock:{rec_id}={value:.2f}")
        return qbk_exen_aiken__rec

    def evaluate_aiken_block_cohort(self, qbk_exen_aiken__samples: List[float]) -> Dict[str, Any]:
        """Compute AikenBlock cohort dispersion and z-score outlier count."""
        if not qbk_exen_aiken__samples:
            return {"entity": "AikenBlock", "mode": "zscore_exen", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_exen_aiken__scaled = [round((v * self.QBK_AIKEN_BLOCK_FACTOR) + 2.4, 4) for v in qbk_exen_aiken__samples]
        qbk_exen_aiken__n = len(qbk_exen_aiken__scaled)
        qbk_exen_aiken__mean = sum(qbk_exen_aiken__scaled) / float(qbk_exen_aiken__n)
        qbk_exen_aiken__var = sum((x - qbk_exen_aiken__mean) ** 2 for x in qbk_exen_aiken__scaled) / float(qbk_exen_aiken__n)
        qbk_exen_aiken__std = math.sqrt(qbk_exen_aiken__var) or 1e-6
        qbk_exen_aiken__outliers = sum(1 for x in qbk_exen_aiken__scaled if abs(x - qbk_exen_aiken__mean) > 2.0 * qbk_exen_aiken__std)
        return {
            "entity": "AikenBlock",
            "metric": "guess_param",
            "count": qbk_exen_aiken__n,
            "mean": round(qbk_exen_aiken__mean, 4),
            "std_dev": round(qbk_exen_aiken__std, 4),
            "outliers": qbk_exen_aiken__outliers,
        }

    def filter_aiken_block_above_exen(self, min_guess_param: float = 17.0) -> List[QuestionBankExportEngineAikenBlockRecord]:
        """Return AikenBlock records in export_engine where guess_param_exen >= threshold."""
        return [r for r in self._qbk_exen_aiken__registry.values() if r.guess_param_exen >= min_guess_param]

    def export_aiken_block_snapshot_exen(self) -> str:
        """Serialize AikenBlock export_engine registry state as JSON snapshot."""
        qbk_exen_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_exen_stage,
                "guess_param": r.guess_param_exen,
                "score": r.compute_aiken_block_score_exen(),
            }
            for r in self._qbk_exen_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "export_engine", "entity": "AikenBlock", "rows": qbk_exen_aiken__rows}, indent=2)

@dataclass
class QuestionBankExportEngineBloomTagRecord:
    """Multi-Format Export Engine record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_exen_stage: str = "RETIRED"
    exposure_cnt_exen: float = 22.0
    qbk_exen_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "exen", "bloom_tag"])
    qbk_exen_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_exen(self, weight: float = 1.73) -> float:
        """Evaluate exen weighted exposure_cnt score for BloomTag."""
        qbk_exen_bloom__raw = (self.exposure_cnt_exen * weight) + 1.0
        qbk_exen_bloom__clamped = max(21.0, min(199.0, qbk_exen_bloom__raw))
        return round(qbk_exen_bloom__clamped, 4)

    def validate_bloom_tag_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag export_engine invariants and exposure_cnt bounds [21.0, 199.0]."""
        qbk_exen_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_exen_bloom__issues.append("QBK-exen-04: missing bloom_tag_id")
        if self.exposure_cnt_exen < 21.0 or self.exposure_cnt_exen > 199.0:
            qbk_exen_bloom__issues.append(f"QBK-exen-04: exposure_cnt={self.exposure_cnt_exen} outside [21.0, 199.0]")
        if self.question_bank_exen_stage not in QBK_EXPORT_ENGINE_STATES:
            qbk_exen_bloom__issues.append(f"QBK-exen-04: invalid stage {self.question_bank_exen_stage}")
        return len(qbk_exen_bloom__issues) == 0, qbk_exen_bloom__issues


class QuestionBankExportEngineBloomTagProcessor:
    """Multi-Format Export Engine processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 199
    QBK_BLOOM_TAG_FACTOR = 1.73

    def __init__(self):
        self._qbk_exen_bloom__registry: Dict[str, QuestionBankExportEngineBloomTagRecord] = {}
        self._qbk_exen_bloom__audit: List[str] = []

    def upsert_bloom_tag_exen(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankExportEngineBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in export_engine."""
        qbk_exen_bloom__rec = QuestionBankExportEngineBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_exen_stage=stage,
            exposure_cnt_exen=float(value),
        )
        self._qbk_exen_bloom__registry[rec_id] = qbk_exen_bloom__rec
        self._qbk_exen_bloom__audit.append(f"QBK:exen:BloomTag:{rec_id}={value:.2f}")
        return qbk_exen_bloom__rec

    def smooth_bloom_tag_series(self, qbk_exen_bloom__series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over BloomTag exposure_cnt time series."""
        if not qbk_exen_bloom__series:
            return {"entity": "BloomTag", "mode": "ema_exen", "ema": 0.0, "slope": 0.0}
        qbk_exen_bloom__ema = qbk_exen_bloom__series[0] * self.QBK_BLOOM_TAG_FACTOR
        qbk_exen_bloom__prev = qbk_exen_bloom__ema
        for qbk_exen_bloom__pt in qbk_exen_bloom__series[1:]:
            qbk_exen_bloom__prev = qbk_exen_bloom__ema
            qbk_exen_bloom__adj = (qbk_exen_bloom__pt * self.QBK_BLOOM_TAG_FACTOR) + 1.0
            qbk_exen_bloom__ema = (alpha * qbk_exen_bloom__adj) + ((1.0 - alpha) * qbk_exen_bloom__ema)
        return {
            "entity": "BloomTag",
            "metric": "exposure_cnt",
            "ema": round(qbk_exen_bloom__ema, 4),
            "slope": round(qbk_exen_bloom__ema - qbk_exen_bloom__prev, 4),
        }

    def filter_bloom_tag_above_exen(self, min_exposure_cnt: float = 31.5) -> List[QuestionBankExportEngineBloomTagRecord]:
        """Return BloomTag records in export_engine where exposure_cnt_exen >= threshold."""
        return [r for r in self._qbk_exen_bloom__registry.values() if r.exposure_cnt_exen >= min_exposure_cnt]

    def export_bloom_tag_snapshot_exen(self) -> str:
        """Serialize BloomTag export_engine registry state as JSON snapshot."""
        qbk_exen_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_exen_stage,
                "exposure_cnt": r.exposure_cnt_exen,
                "score": r.compute_bloom_tag_score_exen(),
            }
            for r in self._qbk_exen_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "export_engine", "entity": "BloomTag", "rows": qbk_exen_bloom__rows}, indent=2)

@dataclass
class QuestionBankExportEngineDistractorStatRecord:
    """Multi-Format Export Engine record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_exen_stage: str = "AUTHORED"
    p_value_exen: float = 11.3
    qbk_exen_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "exen", "distractor_stat"])
    qbk_exen_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_exen(self, weight: float = 1.05) -> float:
        """Evaluate exen weighted p_value score for DistractorStat."""
        qbk_exen_distra_raw = (self.p_value_exen * weight) + 4.3
        qbk_exen_distra_clamped = max(7.0, min(78.0, qbk_exen_distra_raw))
        return round(qbk_exen_distra_clamped, 4)

    def validate_distractor_stat_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat export_engine invariants and p_value bounds [7.0, 78.0]."""
        qbk_exen_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_exen_distra_issues.append("QBK-exen-05: missing distractor_stat_id")
        if self.p_value_exen < 7.0 or self.p_value_exen > 78.0:
            qbk_exen_distra_issues.append(f"QBK-exen-05: p_value={self.p_value_exen} outside [7.0, 78.0]")
        if self.question_bank_exen_stage not in QBK_EXPORT_ENGINE_STATES:
            qbk_exen_distra_issues.append(f"QBK-exen-05: invalid stage {self.question_bank_exen_stage}")
        return len(qbk_exen_distra_issues) == 0, qbk_exen_distra_issues


class QuestionBankExportEngineDistractorStatProcessor:
    """Multi-Format Export Engine processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 78
    QBK_DISTRACTOR_STAT_FACTOR = 1.05

    def __init__(self):
        self._qbk_exen_distra_registry: Dict[str, QuestionBankExportEngineDistractorStatRecord] = {}
        self._qbk_exen_distra_audit: List[str] = []

    def upsert_distractor_stat_exen(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankExportEngineDistractorStatRecord:
        """Create or update DistractorStat record with p_value in export_engine."""
        qbk_exen_distra_rec = QuestionBankExportEngineDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_exen_stage=stage,
            p_value_exen=float(value),
        )
        self._qbk_exen_distra_registry[rec_id] = qbk_exen_distra_rec
        self._qbk_exen_distra_audit.append(f"QBK:exen:DistractorStat:{rec_id}={value:.2f}")
        return qbk_exen_distra_rec

    def quantiles_distractor_stat_band(self, qbk_exen_distra_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DistractorStat p_value."""
        if not qbk_exen_distra_values:
            return {"entity": "DistractorStat", "mode": "quantile_exen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_exen_distra_sorted = sorted(round(v * self.QBK_DISTRACTOR_STAT_FACTOR + 4.3, 4) for v in qbk_exen_distra_values)
        qbk_exen_distra_k = len(qbk_exen_distra_sorted) - 1
        qbk_exen_distra_p25 = qbk_exen_distra_sorted[int(0.25 * qbk_exen_distra_k)]
        qbk_exen_distra_p50 = qbk_exen_distra_sorted[int(0.50 * qbk_exen_distra_k)]
        qbk_exen_distra_p90 = qbk_exen_distra_sorted[int(0.90 * qbk_exen_distra_k)]
        return {
            "entity": "DistractorStat",
            "metric": "p_value",
            "p25": qbk_exen_distra_p25,
            "p50": qbk_exen_distra_p50,
            "p90": qbk_exen_distra_p90,
        }

    def filter_distractor_stat_above_exen(self, min_p_value: float = 21.0) -> List[QuestionBankExportEngineDistractorStatRecord]:
        """Return DistractorStat records in export_engine where p_value_exen >= threshold."""
        return [r for r in self._qbk_exen_distra_registry.values() if r.p_value_exen >= min_p_value]

    def export_distractor_stat_snapshot_exen(self) -> str:
        """Serialize DistractorStat export_engine registry state as JSON snapshot."""
        qbk_exen_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_exen_stage,
                "p_value": r.p_value_exen,
                "score": r.compute_distractor_stat_score_exen(),
            }
            for r in self._qbk_exen_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "export_engine", "entity": "DistractorStat", "rows": qbk_exen_distra_rows}, indent=2)

@dataclass
class QuestionBankExportEngineDifficultyParamRecord:
    """Multi-Format Export Engine record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_exen_stage: str = "CALIBRATED"
    discrimination_exen: float = 20.9
    qbk_exen_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "exen", "difficulty_param"])
    qbk_exen_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_exen(self, weight: float = 1.22) -> float:
        """Evaluate exen weighted discrimination score for DifficultyParam."""
        qbk_exen_diffic_raw = (self.discrimination_exen * weight) + 2.9
        qbk_exen_diffic_clamped = max(18.0, min(107.0, qbk_exen_diffic_raw))
        return round(qbk_exen_diffic_clamped, 4)

    def validate_difficulty_param_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam export_engine invariants and discrimination bounds [18.0, 107.0]."""
        qbk_exen_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_exen_diffic_issues.append("QBK-exen-06: missing difficulty_param_id")
        if self.discrimination_exen < 18.0 or self.discrimination_exen > 107.0:
            qbk_exen_diffic_issues.append(f"QBK-exen-06: discrimination={self.discrimination_exen} outside [18.0, 107.0]")
        if self.question_bank_exen_stage not in QBK_EXPORT_ENGINE_STATES:
            qbk_exen_diffic_issues.append(f"QBK-exen-06: invalid stage {self.question_bank_exen_stage}")
        return len(qbk_exen_diffic_issues) == 0, qbk_exen_diffic_issues


class QuestionBankExportEngineDifficultyParamProcessor:
    """Multi-Format Export Engine processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 107
    QBK_DIFFICULTY_PARAM_FACTOR = 1.22

    def __init__(self):
        self._qbk_exen_diffic_registry: Dict[str, QuestionBankExportEngineDifficultyParamRecord] = {}
        self._qbk_exen_diffic_audit: List[str] = []

    def upsert_difficulty_param_exen(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankExportEngineDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in export_engine."""
        qbk_exen_diffic_rec = QuestionBankExportEngineDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_exen_stage=stage,
            discrimination_exen=float(value),
        )
        self._qbk_exen_diffic_registry[rec_id] = qbk_exen_diffic_rec
        self._qbk_exen_diffic_audit.append(f"QBK:exen:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_exen_diffic_rec

    def audit_difficulty_param_drift(self, qbk_exen_diffic_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DifficultyParam threshold drift and integrity digest."""
        qbk_exen_diffic_breaches = [x for x in qbk_exen_diffic_obs if x < 18.0 or x > 107.0]
        qbk_exen_diffic_digest_src = f"QBK:exen:DifficultyParam:{len(qbk_exen_diffic_obs)}:{len(qbk_exen_diffic_breaches)}"
        qbk_exen_diffic_digest = hashlib.sha256(qbk_exen_diffic_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_exen_diffic_ratio = round(len(qbk_exen_diffic_breaches) / float(len(qbk_exen_diffic_obs)), 4) if qbk_exen_diffic_obs else 0.0
        return {
            "entity": "DifficultyParam",
            "total": len(qbk_exen_diffic_obs),
            "breaches": len(qbk_exen_diffic_breaches),
            "breach_ratio": qbk_exen_diffic_ratio,
            "digest": qbk_exen_diffic_digest,
        }

    def filter_difficulty_param_above_exen(self, min_discrimination: float = 35.5) -> List[QuestionBankExportEngineDifficultyParamRecord]:
        """Return DifficultyParam records in export_engine where discrimination_exen >= threshold."""
        return [r for r in self._qbk_exen_diffic_registry.values() if r.discrimination_exen >= min_discrimination]

    def export_difficulty_param_snapshot_exen(self) -> str:
        """Serialize DifficultyParam export_engine registry state as JSON snapshot."""
        qbk_exen_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_exen_stage,
                "discrimination": r.discrimination_exen,
                "score": r.compute_difficulty_param_score_exen(),
            }
            for r in self._qbk_exen_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "export_engine", "entity": "DifficultyParam", "rows": qbk_exen_diffic_rows}, indent=2)
