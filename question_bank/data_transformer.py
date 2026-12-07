"""Enterprise LMS Question Bank: ETL Data Transformer.

Domain Code: QBK | Module: question_bank.data_transformer
Implements field normalization, enrichment mapping, and schema projection for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_DATA_TRANSFORMER_VERSION = "2.6.6"
QBK_DATA_TRANSFORMER_SEED = 306
QBK_DATA_TRANSFORMER_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_DATA_TRANSFORMER_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankDataTransformerDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.31
    discrimination: float = 1.3
    guess_param: float = 46.0
    exposure_cnt: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_data_transformer_306"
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

class QuestionBankDataTransformerService:
    """Specialized ETL Data Transformer controller for Question Bank (QBK)."""

    def __init__(self, capacity: int = 406):
        self.capacity = capacity
        self._question_bank_data_transformer_items: Dict[str, QuestionBankDataTransformerDescriptor] = {}
        self._question_bank_data_transformer_events: List[str] = []

    def register_item_stem_qbk(self, item: QuestionBankDataTransformerDescriptor) -> QuestionBankDataTransformerDescriptor:
        """Register ItemStem descriptor inside Question Bank data_transformer."""
        uid = item.question_bank_uid
        self._question_bank_data_transformer_items[uid] = item
        self._question_bank_data_transformer_events.append(f"QBK:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_qti_envelope_qbk(self) -> Dict[str, Any]:
        """Summarize p_value and discrimination across registered QtiEnvelope records."""
        items = list(self._question_bank_data_transformer_items.values())
        if not items:
            return {"domain": "question_bank", "archetype": "data_transformer", "count": 0, "p_value_avg": 0.0}
        avg_m0 = sum(getattr(it, "p_value", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "discrimination", 0.0) for it in items) / len(items)
        return {
            "domain": "question_bank",
            "archetype": "data_transformer",
            "count": len(items),
            "p_value_avg": round(avg_m0, 4),
            "discrimination_avg": round(avg_m1, 4),
        }

@dataclass
class QuestionBankDataTransformerItemStemRecord:
    """ETL Data Transformer record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_datr_stage: str = "AUTHORED"
    p_value_datr: float = 9.5
    qbk_datr_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "datr", "item_stem"])
    qbk_datr_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_datr(self, weight: float = 1.51) -> float:
        """Evaluate datr weighted p_value score for ItemStem."""
        qbk_datr_item_s_raw = (self.p_value_datr * weight) + 2.5
        qbk_datr_item_s_clamped = max(7.0, min(56.0, qbk_datr_item_s_raw))
        return round(qbk_datr_item_s_clamped, 4)

    def validate_item_stem_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem data_transformer invariants and p_value bounds [7.0, 56.0]."""
        qbk_datr_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_datr_item_s_issues.append("QBK-datr-01: missing item_stem_id")
        if self.p_value_datr < 7.0 or self.p_value_datr > 56.0:
            qbk_datr_item_s_issues.append(f"QBK-datr-01: p_value={self.p_value_datr} outside [7.0, 56.0]")
        if self.question_bank_datr_stage not in QBK_DATA_TRANSFORMER_STATES:
            qbk_datr_item_s_issues.append(f"QBK-datr-01: invalid stage {self.question_bank_datr_stage}")
        return len(qbk_datr_item_s_issues) == 0, qbk_datr_item_s_issues


class QuestionBankDataTransformerItemStemProcessor:
    """ETL Data Transformer processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 56
    QBK_ITEM_STEM_FACTOR = 1.51

    def __init__(self):
        self._qbk_datr_item_s_registry: Dict[str, QuestionBankDataTransformerItemStemRecord] = {}
        self._qbk_datr_item_s_audit: List[str] = []

    def upsert_item_stem_datr(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankDataTransformerItemStemRecord:
        """Create or update ItemStem record with p_value in data_transformer."""
        qbk_datr_item_s_rec = QuestionBankDataTransformerItemStemRecord(
            item_stem_id=rec_id,
            question_bank_datr_stage=stage,
            p_value_datr=float(value),
        )
        self._qbk_datr_item_s_registry[rec_id] = qbk_datr_item_s_rec
        self._qbk_datr_item_s_audit.append(f"QBK:datr:ItemStem:{rec_id}={value:.2f}")
        return qbk_datr_item_s_rec

    def evaluate_item_stem_cohort(self, qbk_datr_item_s_samples: List[float]) -> Dict[str, Any]:
        """Compute ItemStem cohort dispersion and z-score outlier count."""
        if not qbk_datr_item_s_samples:
            return {"entity": "ItemStem", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_datr_item_s_scaled = [round((v * self.QBK_ITEM_STEM_FACTOR) + 2.5, 4) for v in qbk_datr_item_s_samples]
        qbk_datr_item_s_n = len(qbk_datr_item_s_scaled)
        qbk_datr_item_s_mean = sum(qbk_datr_item_s_scaled) / float(qbk_datr_item_s_n)
        qbk_datr_item_s_var = sum((x - qbk_datr_item_s_mean) ** 2 for x in qbk_datr_item_s_scaled) / float(qbk_datr_item_s_n)
        qbk_datr_item_s_std = math.sqrt(qbk_datr_item_s_var) or 1e-6
        qbk_datr_item_s_outliers = sum(1 for x in qbk_datr_item_s_scaled if abs(x - qbk_datr_item_s_mean) > 2.0 * qbk_datr_item_s_std)
        return {
            "entity": "ItemStem",
            "metric": "p_value",
            "count": qbk_datr_item_s_n,
            "mean": round(qbk_datr_item_s_mean, 4),
            "std_dev": round(qbk_datr_item_s_std, 4),
            "outliers": qbk_datr_item_s_outliers,
        }

    def filter_item_stem_above_datr(self, min_p_value: float = 7.0) -> List[QuestionBankDataTransformerItemStemRecord]:
        """Return ItemStem records in data_transformer where p_value_datr >= threshold."""
        return [r for r in self._qbk_datr_item_s_registry.values() if r.p_value_datr >= min_p_value]

    def export_item_stem_snapshot_datr(self) -> str:
        """Serialize ItemStem data_transformer registry state as JSON snapshot."""
        qbk_datr_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_datr_stage,
                "p_value": r.p_value_datr,
                "score": r.compute_item_stem_score_datr(),
            }
            for r in self._qbk_datr_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "data_transformer", "entity": "ItemStem", "rows": qbk_datr_item_s_rows}, indent=2)

@dataclass
class QuestionBankDataTransformerQtiEnvelopeRecord:
    """ETL Data Transformer record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_datr_stage: str = "CALIBRATED"
    discrimination_datr: float = 18.2
    qbk_datr_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "datr", "qti_envelope"])
    qbk_datr_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_datr(self, weight: float = 1.68) -> float:
        """Evaluate datr weighted discrimination score for QtiEnvelope."""
        qbk_datr_qti_en_raw = (self.discrimination_datr * weight) + 0.2
        qbk_datr_qti_en_clamped = max(18.0, min(85.0, qbk_datr_qti_en_raw))
        return round(qbk_datr_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope data_transformer invariants and discrimination bounds [18.0, 85.0]."""
        qbk_datr_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_datr_qti_en_issues.append("QBK-datr-02: missing qti_envelope_id")
        if self.discrimination_datr < 18.0 or self.discrimination_datr > 85.0:
            qbk_datr_qti_en_issues.append(f"QBK-datr-02: discrimination={self.discrimination_datr} outside [18.0, 85.0]")
        if self.question_bank_datr_stage not in QBK_DATA_TRANSFORMER_STATES:
            qbk_datr_qti_en_issues.append(f"QBK-datr-02: invalid stage {self.question_bank_datr_stage}")
        return len(qbk_datr_qti_en_issues) == 0, qbk_datr_qti_en_issues


class QuestionBankDataTransformerQtiEnvelopeProcessor:
    """ETL Data Transformer processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 85
    QBK_QTI_ENVELOPE_FACTOR = 1.68

    def __init__(self):
        self._qbk_datr_qti_en_registry: Dict[str, QuestionBankDataTransformerQtiEnvelopeRecord] = {}
        self._qbk_datr_qti_en_audit: List[str] = []

    def upsert_qti_envelope_datr(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankDataTransformerQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in data_transformer."""
        qbk_datr_qti_en_rec = QuestionBankDataTransformerQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_datr_stage=stage,
            discrimination_datr=float(value),
        )
        self._qbk_datr_qti_en_registry[rec_id] = qbk_datr_qti_en_rec
        self._qbk_datr_qti_en_audit.append(f"QBK:datr:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_datr_qti_en_rec

    def smooth_qti_envelope_series(self, qbk_datr_qti_en_series: List[float], alpha: float = 0.22) -> Dict[str, Any]:
        """Apply exponential smoothing over QtiEnvelope discrimination time series."""
        if not qbk_datr_qti_en_series:
            return {"entity": "QtiEnvelope", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        qbk_datr_qti_en_ema = qbk_datr_qti_en_series[0] * self.QBK_QTI_ENVELOPE_FACTOR
        qbk_datr_qti_en_prev = qbk_datr_qti_en_ema
        for qbk_datr_qti_en_pt in qbk_datr_qti_en_series[1:]:
            qbk_datr_qti_en_prev = qbk_datr_qti_en_ema
            qbk_datr_qti_en_adj = (qbk_datr_qti_en_pt * self.QBK_QTI_ENVELOPE_FACTOR) + 0.2
            qbk_datr_qti_en_ema = (alpha * qbk_datr_qti_en_adj) + ((1.0 - alpha) * qbk_datr_qti_en_ema)
        return {
            "entity": "QtiEnvelope",
            "metric": "discrimination",
            "ema": round(qbk_datr_qti_en_ema, 4),
            "slope": round(qbk_datr_qti_en_ema - qbk_datr_qti_en_prev, 4),
        }

    def filter_qti_envelope_above_datr(self, min_discrimination: float = 21.5) -> List[QuestionBankDataTransformerQtiEnvelopeRecord]:
        """Return QtiEnvelope records in data_transformer where discrimination_datr >= threshold."""
        return [r for r in self._qbk_datr_qti_en_registry.values() if r.discrimination_datr >= min_discrimination]

    def export_qti_envelope_snapshot_datr(self) -> str:
        """Serialize QtiEnvelope data_transformer registry state as JSON snapshot."""
        qbk_datr_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_datr_stage,
                "discrimination": r.discrimination_datr,
                "score": r.compute_qti_envelope_score_datr(),
            }
            for r in self._qbk_datr_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "data_transformer", "entity": "QtiEnvelope", "rows": qbk_datr_qti_en_rows}, indent=2)

@dataclass
class QuestionBankDataTransformerAikenBlockRecord:
    """ETL Data Transformer record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_datr_stage: str = "ACTIVE"
    guess_param_datr: float = 6.6
    qbk_datr_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "datr", "aiken_block"])
    qbk_datr_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_datr(self, weight: float = 1.0) -> float:
        """Evaluate datr weighted guess_param score for AikenBlock."""
        qbk_datr_aiken__raw = (self.guess_param_datr * weight) + 2.6
        qbk_datr_aiken__clamped = max(4.0, min(114.0, qbk_datr_aiken__raw))
        return round(qbk_datr_aiken__clamped, 4)

    def validate_aiken_block_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock data_transformer invariants and guess_param bounds [4.0, 114.0]."""
        qbk_datr_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_datr_aiken__issues.append("QBK-datr-03: missing aiken_block_id")
        if self.guess_param_datr < 4.0 or self.guess_param_datr > 114.0:
            qbk_datr_aiken__issues.append(f"QBK-datr-03: guess_param={self.guess_param_datr} outside [4.0, 114.0]")
        if self.question_bank_datr_stage not in QBK_DATA_TRANSFORMER_STATES:
            qbk_datr_aiken__issues.append(f"QBK-datr-03: invalid stage {self.question_bank_datr_stage}")
        return len(qbk_datr_aiken__issues) == 0, qbk_datr_aiken__issues


class QuestionBankDataTransformerAikenBlockProcessor:
    """ETL Data Transformer processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 114
    QBK_AIKEN_BLOCK_FACTOR = 1.0

    def __init__(self):
        self._qbk_datr_aiken__registry: Dict[str, QuestionBankDataTransformerAikenBlockRecord] = {}
        self._qbk_datr_aiken__audit: List[str] = []

    def upsert_aiken_block_datr(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankDataTransformerAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in data_transformer."""
        qbk_datr_aiken__rec = QuestionBankDataTransformerAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_datr_stage=stage,
            guess_param_datr=float(value),
        )
        self._qbk_datr_aiken__registry[rec_id] = qbk_datr_aiken__rec
        self._qbk_datr_aiken__audit.append(f"QBK:datr:AikenBlock:{rec_id}={value:.2f}")
        return qbk_datr_aiken__rec

    def quantiles_aiken_block_band(self, qbk_datr_aiken__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AikenBlock guess_param."""
        if not qbk_datr_aiken__values:
            return {"entity": "AikenBlock", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_datr_aiken__sorted = sorted(round(v * self.QBK_AIKEN_BLOCK_FACTOR + 2.6, 4) for v in qbk_datr_aiken__values)
        qbk_datr_aiken__k = len(qbk_datr_aiken__sorted) - 1
        qbk_datr_aiken__p25 = qbk_datr_aiken__sorted[int(0.25 * qbk_datr_aiken__k)]
        qbk_datr_aiken__p50 = qbk_datr_aiken__sorted[int(0.50 * qbk_datr_aiken__k)]
        qbk_datr_aiken__p90 = qbk_datr_aiken__sorted[int(0.90 * qbk_datr_aiken__k)]
        return {
            "entity": "AikenBlock",
            "metric": "guess_param",
            "p25": qbk_datr_aiken__p25,
            "p50": qbk_datr_aiken__p50,
            "p90": qbk_datr_aiken__p90,
        }

    def filter_aiken_block_above_datr(self, min_guess_param: float = 11.0) -> List[QuestionBankDataTransformerAikenBlockRecord]:
        """Return AikenBlock records in data_transformer where guess_param_datr >= threshold."""
        return [r for r in self._qbk_datr_aiken__registry.values() if r.guess_param_datr >= min_guess_param]

    def export_aiken_block_snapshot_datr(self) -> str:
        """Serialize AikenBlock data_transformer registry state as JSON snapshot."""
        qbk_datr_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_datr_stage,
                "guess_param": r.guess_param_datr,
                "score": r.compute_aiken_block_score_datr(),
            }
            for r in self._qbk_datr_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "data_transformer", "entity": "AikenBlock", "rows": qbk_datr_aiken__rows}, indent=2)

@dataclass
class QuestionBankDataTransformerBloomTagRecord:
    """ETL Data Transformer record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_datr_stage: str = "RETIRED"
    exposure_cnt_datr: float = 15.3
    qbk_datr_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "datr", "bloom_tag"])
    qbk_datr_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_datr(self, weight: float = 1.17) -> float:
        """Evaluate datr weighted exposure_cnt score for BloomTag."""
        qbk_datr_bloom__raw = (self.exposure_cnt_datr * weight) + 0.3
        qbk_datr_bloom__clamped = max(15.0, min(143.0, qbk_datr_bloom__raw))
        return round(qbk_datr_bloom__clamped, 4)

    def validate_bloom_tag_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag data_transformer invariants and exposure_cnt bounds [15.0, 143.0]."""
        qbk_datr_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_datr_bloom__issues.append("QBK-datr-04: missing bloom_tag_id")
        if self.exposure_cnt_datr < 15.0 or self.exposure_cnt_datr > 143.0:
            qbk_datr_bloom__issues.append(f"QBK-datr-04: exposure_cnt={self.exposure_cnt_datr} outside [15.0, 143.0]")
        if self.question_bank_datr_stage not in QBK_DATA_TRANSFORMER_STATES:
            qbk_datr_bloom__issues.append(f"QBK-datr-04: invalid stage {self.question_bank_datr_stage}")
        return len(qbk_datr_bloom__issues) == 0, qbk_datr_bloom__issues


class QuestionBankDataTransformerBloomTagProcessor:
    """ETL Data Transformer processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 143
    QBK_BLOOM_TAG_FACTOR = 1.17

    def __init__(self):
        self._qbk_datr_bloom__registry: Dict[str, QuestionBankDataTransformerBloomTagRecord] = {}
        self._qbk_datr_bloom__audit: List[str] = []

    def upsert_bloom_tag_datr(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankDataTransformerBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in data_transformer."""
        qbk_datr_bloom__rec = QuestionBankDataTransformerBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_datr_stage=stage,
            exposure_cnt_datr=float(value),
        )
        self._qbk_datr_bloom__registry[rec_id] = qbk_datr_bloom__rec
        self._qbk_datr_bloom__audit.append(f"QBK:datr:BloomTag:{rec_id}={value:.2f}")
        return qbk_datr_bloom__rec

    def audit_bloom_tag_drift(self, qbk_datr_bloom__obs: List[float]) -> Dict[str, Any]:
        """Evaluate BloomTag threshold drift and integrity digest."""
        qbk_datr_bloom__breaches = [x for x in qbk_datr_bloom__obs if x < 15.0 or x > 143.0]
        qbk_datr_bloom__digest_src = f"QBK:datr:BloomTag:{len(qbk_datr_bloom__obs)}:{len(qbk_datr_bloom__breaches)}"
        qbk_datr_bloom__digest = hashlib.sha256(qbk_datr_bloom__digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_datr_bloom__ratio = round(len(qbk_datr_bloom__breaches) / float(len(qbk_datr_bloom__obs)), 4) if qbk_datr_bloom__obs else 0.0
        return {
            "entity": "BloomTag",
            "total": len(qbk_datr_bloom__obs),
            "breaches": len(qbk_datr_bloom__breaches),
            "breach_ratio": qbk_datr_bloom__ratio,
            "digest": qbk_datr_bloom__digest,
        }

    def filter_bloom_tag_above_datr(self, min_exposure_cnt: float = 25.5) -> List[QuestionBankDataTransformerBloomTagRecord]:
        """Return BloomTag records in data_transformer where exposure_cnt_datr >= threshold."""
        return [r for r in self._qbk_datr_bloom__registry.values() if r.exposure_cnt_datr >= min_exposure_cnt]

    def export_bloom_tag_snapshot_datr(self) -> str:
        """Serialize BloomTag data_transformer registry state as JSON snapshot."""
        qbk_datr_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_datr_stage,
                "exposure_cnt": r.exposure_cnt_datr,
                "score": r.compute_bloom_tag_score_datr(),
            }
            for r in self._qbk_datr_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "data_transformer", "entity": "BloomTag", "rows": qbk_datr_bloom__rows}, indent=2)

@dataclass
class QuestionBankDataTransformerDistractorStatRecord:
    """ETL Data Transformer record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_datr_stage: str = "AUTHORED"
    p_value_datr: float = 3.7
    qbk_datr_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "datr", "distractor_stat"])
    qbk_datr_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_datr(self, weight: float = 1.34) -> float:
        """Evaluate datr weighted p_value score for DistractorStat."""
        qbk_datr_distra_raw = (self.p_value_datr * weight) + 2.7
        qbk_datr_distra_clamped = max(1.0, min(172.0, qbk_datr_distra_raw))
        return round(qbk_datr_distra_clamped, 4)

    def validate_distractor_stat_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat data_transformer invariants and p_value bounds [1.0, 172.0]."""
        qbk_datr_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_datr_distra_issues.append("QBK-datr-05: missing distractor_stat_id")
        if self.p_value_datr < 1.0 or self.p_value_datr > 172.0:
            qbk_datr_distra_issues.append(f"QBK-datr-05: p_value={self.p_value_datr} outside [1.0, 172.0]")
        if self.question_bank_datr_stage not in QBK_DATA_TRANSFORMER_STATES:
            qbk_datr_distra_issues.append(f"QBK-datr-05: invalid stage {self.question_bank_datr_stage}")
        return len(qbk_datr_distra_issues) == 0, qbk_datr_distra_issues


class QuestionBankDataTransformerDistractorStatProcessor:
    """ETL Data Transformer processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 172
    QBK_DISTRACTOR_STAT_FACTOR = 1.34

    def __init__(self):
        self._qbk_datr_distra_registry: Dict[str, QuestionBankDataTransformerDistractorStatRecord] = {}
        self._qbk_datr_distra_audit: List[str] = []

    def upsert_distractor_stat_datr(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankDataTransformerDistractorStatRecord:
        """Create or update DistractorStat record with p_value in data_transformer."""
        qbk_datr_distra_rec = QuestionBankDataTransformerDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_datr_stage=stage,
            p_value_datr=float(value),
        )
        self._qbk_datr_distra_registry[rec_id] = qbk_datr_distra_rec
        self._qbk_datr_distra_audit.append(f"QBK:datr:DistractorStat:{rec_id}={value:.2f}")
        return qbk_datr_distra_rec

    def entropy_distractor_stat_buckets(self, qbk_datr_distra_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for DistractorStat."""
        if not qbk_datr_distra_points:
            return {"entity": "DistractorStat", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        qbk_datr_distra_lo, qbk_datr_distra_hi = min(qbk_datr_distra_points), max(qbk_datr_distra_points)
        qbk_datr_distra_span = (qbk_datr_distra_hi - qbk_datr_distra_lo) or 1.0
        qbk_datr_distra_hist = [0] * bins
        for qbk_datr_distra_p in qbk_datr_distra_points:
            qbk_datr_distra_bi = min(bins - 1, int(((qbk_datr_distra_p - qbk_datr_distra_lo) / qbk_datr_distra_span) * bins))
            qbk_datr_distra_hist[qbk_datr_distra_bi] += 1
        qbk_datr_distra_tot = float(len(qbk_datr_distra_points))
        qbk_datr_distra_ent = -sum((c / qbk_datr_distra_tot) * math.log2(c / qbk_datr_distra_tot) for c in qbk_datr_distra_hist if c > 0)
        return {
            "entity": "DistractorStat",
            "bins": qbk_datr_distra_hist,
            "entropy": round(qbk_datr_distra_ent, 4),
        }

    def filter_distractor_stat_above_datr(self, min_p_value: float = 15.0) -> List[QuestionBankDataTransformerDistractorStatRecord]:
        """Return DistractorStat records in data_transformer where p_value_datr >= threshold."""
        return [r for r in self._qbk_datr_distra_registry.values() if r.p_value_datr >= min_p_value]

    def export_distractor_stat_snapshot_datr(self) -> str:
        """Serialize DistractorStat data_transformer registry state as JSON snapshot."""
        qbk_datr_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_datr_stage,
                "p_value": r.p_value_datr,
                "score": r.compute_distractor_stat_score_datr(),
            }
            for r in self._qbk_datr_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "data_transformer", "entity": "DistractorStat", "rows": qbk_datr_distra_rows}, indent=2)

@dataclass
class QuestionBankDataTransformerDifficultyParamRecord:
    """ETL Data Transformer record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_datr_stage: str = "CALIBRATED"
    discrimination_datr: float = 12.4
    qbk_datr_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "datr", "difficulty_param"])
    qbk_datr_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_datr(self, weight: float = 1.51) -> float:
        """Evaluate datr weighted discrimination score for DifficultyParam."""
        qbk_datr_diffic_raw = (self.discrimination_datr * weight) + 0.4
        qbk_datr_diffic_clamped = max(12.0, min(51.0, qbk_datr_diffic_raw))
        return round(qbk_datr_diffic_clamped, 4)

    def validate_difficulty_param_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam data_transformer invariants and discrimination bounds [12.0, 51.0]."""
        qbk_datr_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_datr_diffic_issues.append("QBK-datr-06: missing difficulty_param_id")
        if self.discrimination_datr < 12.0 or self.discrimination_datr > 51.0:
            qbk_datr_diffic_issues.append(f"QBK-datr-06: discrimination={self.discrimination_datr} outside [12.0, 51.0]")
        if self.question_bank_datr_stage not in QBK_DATA_TRANSFORMER_STATES:
            qbk_datr_diffic_issues.append(f"QBK-datr-06: invalid stage {self.question_bank_datr_stage}")
        return len(qbk_datr_diffic_issues) == 0, qbk_datr_diffic_issues


class QuestionBankDataTransformerDifficultyParamProcessor:
    """ETL Data Transformer processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 51
    QBK_DIFFICULTY_PARAM_FACTOR = 1.51

    def __init__(self):
        self._qbk_datr_diffic_registry: Dict[str, QuestionBankDataTransformerDifficultyParamRecord] = {}
        self._qbk_datr_diffic_audit: List[str] = []

    def upsert_difficulty_param_datr(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankDataTransformerDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in data_transformer."""
        qbk_datr_diffic_rec = QuestionBankDataTransformerDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_datr_stage=stage,
            discrimination_datr=float(value),
        )
        self._qbk_datr_diffic_registry[rec_id] = qbk_datr_diffic_rec
        self._qbk_datr_diffic_audit.append(f"QBK:datr:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_datr_diffic_rec

    def evaluate_difficulty_param_cohort(self, qbk_datr_diffic_samples: List[float]) -> Dict[str, Any]:
        """Compute DifficultyParam cohort dispersion and z-score outlier count."""
        if not qbk_datr_diffic_samples:
            return {"entity": "DifficultyParam", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_datr_diffic_scaled = [round((v * self.QBK_DIFFICULTY_PARAM_FACTOR) + 0.4, 4) for v in qbk_datr_diffic_samples]
        qbk_datr_diffic_n = len(qbk_datr_diffic_scaled)
        qbk_datr_diffic_mean = sum(qbk_datr_diffic_scaled) / float(qbk_datr_diffic_n)
        qbk_datr_diffic_var = sum((x - qbk_datr_diffic_mean) ** 2 for x in qbk_datr_diffic_scaled) / float(qbk_datr_diffic_n)
        qbk_datr_diffic_std = math.sqrt(qbk_datr_diffic_var) or 1e-6
        qbk_datr_diffic_outliers = sum(1 for x in qbk_datr_diffic_scaled if abs(x - qbk_datr_diffic_mean) > 2.0 * qbk_datr_diffic_std)
        return {
            "entity": "DifficultyParam",
            "metric": "discrimination",
            "count": qbk_datr_diffic_n,
            "mean": round(qbk_datr_diffic_mean, 4),
            "std_dev": round(qbk_datr_diffic_std, 4),
            "outliers": qbk_datr_diffic_outliers,
        }

    def filter_difficulty_param_above_datr(self, min_discrimination: float = 29.5) -> List[QuestionBankDataTransformerDifficultyParamRecord]:
        """Return DifficultyParam records in data_transformer where discrimination_datr >= threshold."""
        return [r for r in self._qbk_datr_diffic_registry.values() if r.discrimination_datr >= min_discrimination]

    def export_difficulty_param_snapshot_datr(self) -> str:
        """Serialize DifficultyParam data_transformer registry state as JSON snapshot."""
        qbk_datr_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_datr_stage,
                "discrimination": r.discrimination_datr,
                "score": r.compute_difficulty_param_score_datr(),
            }
            for r in self._qbk_datr_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "data_transformer", "entity": "DifficultyParam", "rows": qbk_datr_diffic_rows}, indent=2)
