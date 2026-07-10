"""Enterprise LMS Question Bank: API Integration Contract.

Domain Code: QBK | Module: question_bank.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_INTEGRATION_CONTRACT_VERSION = "2.6.4"
QBK_INTEGRATION_CONTRACT_SEED = 404
QBK_INTEGRATION_CONTRACT_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_INTEGRATION_CONTRACT_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankIntegrationContractDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.29
    discrimination: float = 1.7
    guess_param: float = 54.0
    exposure_cnt: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_integration_contract_404"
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

class QuestionBankIntegrationContractService:
    """Specialized API Integration Contract controller for Question Bank (QBK)."""

    def __init__(self, capacity: int = 104):
        self.capacity = capacity
        self._question_bank_integration_contract_items: Dict[str, QuestionBankIntegrationContractDescriptor] = {}
        self._question_bank_integration_contract_events: List[str] = []

    def register_item_stem_qbk(self, item: QuestionBankIntegrationContractDescriptor) -> QuestionBankIntegrationContractDescriptor:
        """Register ItemStem descriptor inside Question Bank integration_contract."""
        uid = item.question_bank_uid
        self._question_bank_integration_contract_items[uid] = item
        self._question_bank_integration_contract_events.append(f"QBK:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_qti_envelope_qbk(self) -> Dict[str, Any]:
        """Summarize p_value and discrimination across registered QtiEnvelope records."""
        items = list(self._question_bank_integration_contract_items.values())
        if not items:
            return {"domain": "question_bank", "archetype": "integration_contract", "count": 0, "p_value_avg": 0.0}
        avg_m0 = sum(getattr(it, "p_value", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "discrimination", 0.0) for it in items) / len(items)
        return {
            "domain": "question_bank",
            "archetype": "integration_contract",
            "count": len(items),
            "p_value_avg": round(avg_m0, 4),
            "discrimination_avg": round(avg_m1, 4),
        }

@dataclass
class QuestionBankIntegrationContractItemStemRecord:
    """API Integration Contract record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_inco_stage: str = "AUTHORED"
    p_value_inco: float = 8.7
    qbk_inco_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "inco", "item_stem"])
    qbk_inco_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_inco(self, weight: float = 1.64) -> float:
        """Evaluate inco weighted p_value score for ItemStem."""
        qbk_inco_item_s_raw = (self.p_value_inco * weight) + 3.7
        qbk_inco_item_s_clamped = max(5.0, min(154.0, qbk_inco_item_s_raw))
        return round(qbk_inco_item_s_clamped, 4)

    def validate_item_stem_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem integration_contract invariants and p_value bounds [5.0, 154.0]."""
        qbk_inco_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_inco_item_s_issues.append("QBK-inco-01: missing item_stem_id")
        if self.p_value_inco < 5.0 or self.p_value_inco > 154.0:
            qbk_inco_item_s_issues.append(f"QBK-inco-01: p_value={self.p_value_inco} outside [5.0, 154.0]")
        if self.question_bank_inco_stage not in QBK_INTEGRATION_CONTRACT_STATES:
            qbk_inco_item_s_issues.append(f"QBK-inco-01: invalid stage {self.question_bank_inco_stage}")
        return len(qbk_inco_item_s_issues) == 0, qbk_inco_item_s_issues


class QuestionBankIntegrationContractItemStemProcessor:
    """API Integration Contract processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 154
    QBK_ITEM_STEM_FACTOR = 1.64

    def __init__(self):
        self._qbk_inco_item_s_registry: Dict[str, QuestionBankIntegrationContractItemStemRecord] = {}
        self._qbk_inco_item_s_audit: List[str] = []

    def upsert_item_stem_inco(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankIntegrationContractItemStemRecord:
        """Create or update ItemStem record with p_value in integration_contract."""
        qbk_inco_item_s_rec = QuestionBankIntegrationContractItemStemRecord(
            item_stem_id=rec_id,
            question_bank_inco_stage=stage,
            p_value_inco=float(value),
        )
        self._qbk_inco_item_s_registry[rec_id] = qbk_inco_item_s_rec
        self._qbk_inco_item_s_audit.append(f"QBK:inco:ItemStem:{rec_id}={value:.2f}")
        return qbk_inco_item_s_rec

    def entropy_item_stem_buckets(self, qbk_inco_item_s_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ItemStem."""
        if not qbk_inco_item_s_points:
            return {"entity": "ItemStem", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        qbk_inco_item_s_lo, qbk_inco_item_s_hi = min(qbk_inco_item_s_points), max(qbk_inco_item_s_points)
        qbk_inco_item_s_span = (qbk_inco_item_s_hi - qbk_inco_item_s_lo) or 1.0
        qbk_inco_item_s_hist = [0] * bins
        for qbk_inco_item_s_p in qbk_inco_item_s_points:
            qbk_inco_item_s_bi = min(bins - 1, int(((qbk_inco_item_s_p - qbk_inco_item_s_lo) / qbk_inco_item_s_span) * bins))
            qbk_inco_item_s_hist[qbk_inco_item_s_bi] += 1
        qbk_inco_item_s_tot = float(len(qbk_inco_item_s_points))
        qbk_inco_item_s_ent = -sum((c / qbk_inco_item_s_tot) * math.log2(c / qbk_inco_item_s_tot) for c in qbk_inco_item_s_hist if c > 0)
        return {
            "entity": "ItemStem",
            "bins": qbk_inco_item_s_hist,
            "entropy": round(qbk_inco_item_s_ent, 4),
        }

    def filter_item_stem_above_inco(self, min_p_value: float = 5.0) -> List[QuestionBankIntegrationContractItemStemRecord]:
        """Return ItemStem records in integration_contract where p_value_inco >= threshold."""
        return [r for r in self._qbk_inco_item_s_registry.values() if r.p_value_inco >= min_p_value]

    def export_item_stem_snapshot_inco(self) -> str:
        """Serialize ItemStem integration_contract registry state as JSON snapshot."""
        qbk_inco_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_inco_stage,
                "p_value": r.p_value_inco,
                "score": r.compute_item_stem_score_inco(),
            }
            for r in self._qbk_inco_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "integration_contract", "entity": "ItemStem", "rows": qbk_inco_item_s_rows}, indent=2)

@dataclass
class QuestionBankIntegrationContractQtiEnvelopeRecord:
    """API Integration Contract record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_inco_stage: str = "CALIBRATED"
    discrimination_inco: float = 17.8
    qbk_inco_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "inco", "qti_envelope"])
    qbk_inco_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_inco(self, weight: float = 1.81) -> float:
        """Evaluate inco weighted discrimination score for QtiEnvelope."""
        qbk_inco_qti_en_raw = (self.discrimination_inco * weight) + 1.8
        qbk_inco_qti_en_clamped = max(16.0, min(183.0, qbk_inco_qti_en_raw))
        return round(qbk_inco_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope integration_contract invariants and discrimination bounds [16.0, 183.0]."""
        qbk_inco_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_inco_qti_en_issues.append("QBK-inco-02: missing qti_envelope_id")
        if self.discrimination_inco < 16.0 or self.discrimination_inco > 183.0:
            qbk_inco_qti_en_issues.append(f"QBK-inco-02: discrimination={self.discrimination_inco} outside [16.0, 183.0]")
        if self.question_bank_inco_stage not in QBK_INTEGRATION_CONTRACT_STATES:
            qbk_inco_qti_en_issues.append(f"QBK-inco-02: invalid stage {self.question_bank_inco_stage}")
        return len(qbk_inco_qti_en_issues) == 0, qbk_inco_qti_en_issues


class QuestionBankIntegrationContractQtiEnvelopeProcessor:
    """API Integration Contract processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 183
    QBK_QTI_ENVELOPE_FACTOR = 1.81

    def __init__(self):
        self._qbk_inco_qti_en_registry: Dict[str, QuestionBankIntegrationContractQtiEnvelopeRecord] = {}
        self._qbk_inco_qti_en_audit: List[str] = []

    def upsert_qti_envelope_inco(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankIntegrationContractQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in integration_contract."""
        qbk_inco_qti_en_rec = QuestionBankIntegrationContractQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_inco_stage=stage,
            discrimination_inco=float(value),
        )
        self._qbk_inco_qti_en_registry[rec_id] = qbk_inco_qti_en_rec
        self._qbk_inco_qti_en_audit.append(f"QBK:inco:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_inco_qti_en_rec

    def evaluate_qti_envelope_cohort(self, qbk_inco_qti_en_samples: List[float]) -> Dict[str, Any]:
        """Compute QtiEnvelope cohort dispersion and z-score outlier count."""
        if not qbk_inco_qti_en_samples:
            return {"entity": "QtiEnvelope", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_inco_qti_en_scaled = [round((v * self.QBK_QTI_ENVELOPE_FACTOR) + 1.8, 4) for v in qbk_inco_qti_en_samples]
        qbk_inco_qti_en_n = len(qbk_inco_qti_en_scaled)
        qbk_inco_qti_en_mean = sum(qbk_inco_qti_en_scaled) / float(qbk_inco_qti_en_n)
        qbk_inco_qti_en_var = sum((x - qbk_inco_qti_en_mean) ** 2 for x in qbk_inco_qti_en_scaled) / float(qbk_inco_qti_en_n)
        qbk_inco_qti_en_std = math.sqrt(qbk_inco_qti_en_var) or 1e-6
        qbk_inco_qti_en_outliers = sum(1 for x in qbk_inco_qti_en_scaled if abs(x - qbk_inco_qti_en_mean) > 2.0 * qbk_inco_qti_en_std)
        return {
            "entity": "QtiEnvelope",
            "metric": "discrimination",
            "count": qbk_inco_qti_en_n,
            "mean": round(qbk_inco_qti_en_mean, 4),
            "std_dev": round(qbk_inco_qti_en_std, 4),
            "outliers": qbk_inco_qti_en_outliers,
        }

    def filter_qti_envelope_above_inco(self, min_discrimination: float = 19.5) -> List[QuestionBankIntegrationContractQtiEnvelopeRecord]:
        """Return QtiEnvelope records in integration_contract where discrimination_inco >= threshold."""
        return [r for r in self._qbk_inco_qti_en_registry.values() if r.discrimination_inco >= min_discrimination]

    def export_qti_envelope_snapshot_inco(self) -> str:
        """Serialize QtiEnvelope integration_contract registry state as JSON snapshot."""
        qbk_inco_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_inco_stage,
                "discrimination": r.discrimination_inco,
                "score": r.compute_qti_envelope_score_inco(),
            }
            for r in self._qbk_inco_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "integration_contract", "entity": "QtiEnvelope", "rows": qbk_inco_qti_en_rows}, indent=2)

@dataclass
class QuestionBankIntegrationContractAikenBlockRecord:
    """API Integration Contract record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_inco_stage: str = "ACTIVE"
    guess_param_inco: float = 6.6
    qbk_inco_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "inco", "aiken_block"])
    qbk_inco_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_inco(self, weight: float = 1.13) -> float:
        """Evaluate inco weighted guess_param score for AikenBlock."""
        qbk_inco_aiken__raw = (self.guess_param_inco * weight) + 4.6
        qbk_inco_aiken__clamped = max(2.0, min(62.0, qbk_inco_aiken__raw))
        return round(qbk_inco_aiken__clamped, 4)

    def validate_aiken_block_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock integration_contract invariants and guess_param bounds [2.0, 62.0]."""
        qbk_inco_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_inco_aiken__issues.append("QBK-inco-03: missing aiken_block_id")
        if self.guess_param_inco < 2.0 or self.guess_param_inco > 62.0:
            qbk_inco_aiken__issues.append(f"QBK-inco-03: guess_param={self.guess_param_inco} outside [2.0, 62.0]")
        if self.question_bank_inco_stage not in QBK_INTEGRATION_CONTRACT_STATES:
            qbk_inco_aiken__issues.append(f"QBK-inco-03: invalid stage {self.question_bank_inco_stage}")
        return len(qbk_inco_aiken__issues) == 0, qbk_inco_aiken__issues


class QuestionBankIntegrationContractAikenBlockProcessor:
    """API Integration Contract processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 62
    QBK_AIKEN_BLOCK_FACTOR = 1.13

    def __init__(self):
        self._qbk_inco_aiken__registry: Dict[str, QuestionBankIntegrationContractAikenBlockRecord] = {}
        self._qbk_inco_aiken__audit: List[str] = []

    def upsert_aiken_block_inco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankIntegrationContractAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in integration_contract."""
        qbk_inco_aiken__rec = QuestionBankIntegrationContractAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_inco_stage=stage,
            guess_param_inco=float(value),
        )
        self._qbk_inco_aiken__registry[rec_id] = qbk_inco_aiken__rec
        self._qbk_inco_aiken__audit.append(f"QBK:inco:AikenBlock:{rec_id}={value:.2f}")
        return qbk_inco_aiken__rec

    def smooth_aiken_block_series(self, qbk_inco_aiken__series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over AikenBlock guess_param time series."""
        if not qbk_inco_aiken__series:
            return {"entity": "AikenBlock", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        qbk_inco_aiken__ema = qbk_inco_aiken__series[0] * self.QBK_AIKEN_BLOCK_FACTOR
        qbk_inco_aiken__prev = qbk_inco_aiken__ema
        for qbk_inco_aiken__pt in qbk_inco_aiken__series[1:]:
            qbk_inco_aiken__prev = qbk_inco_aiken__ema
            qbk_inco_aiken__adj = (qbk_inco_aiken__pt * self.QBK_AIKEN_BLOCK_FACTOR) + 4.6
            qbk_inco_aiken__ema = (alpha * qbk_inco_aiken__adj) + ((1.0 - alpha) * qbk_inco_aiken__ema)
        return {
            "entity": "AikenBlock",
            "metric": "guess_param",
            "ema": round(qbk_inco_aiken__ema, 4),
            "slope": round(qbk_inco_aiken__ema - qbk_inco_aiken__prev, 4),
        }

    def filter_aiken_block_above_inco(self, min_guess_param: float = 9.0) -> List[QuestionBankIntegrationContractAikenBlockRecord]:
        """Return AikenBlock records in integration_contract where guess_param_inco >= threshold."""
        return [r for r in self._qbk_inco_aiken__registry.values() if r.guess_param_inco >= min_guess_param]

    def export_aiken_block_snapshot_inco(self) -> str:
        """Serialize AikenBlock integration_contract registry state as JSON snapshot."""
        qbk_inco_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_inco_stage,
                "guess_param": r.guess_param_inco,
                "score": r.compute_aiken_block_score_inco(),
            }
            for r in self._qbk_inco_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "integration_contract", "entity": "AikenBlock", "rows": qbk_inco_aiken__rows}, indent=2)

@dataclass
class QuestionBankIntegrationContractBloomTagRecord:
    """API Integration Contract record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_inco_stage: str = "RETIRED"
    exposure_cnt_inco: float = 15.7
    qbk_inco_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "inco", "bloom_tag"])
    qbk_inco_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_inco(self, weight: float = 1.3) -> float:
        """Evaluate inco weighted exposure_cnt score for BloomTag."""
        qbk_inco_bloom__raw = (self.exposure_cnt_inco * weight) + 2.7
        qbk_inco_bloom__clamped = max(13.0, min(91.0, qbk_inco_bloom__raw))
        return round(qbk_inco_bloom__clamped, 4)

    def validate_bloom_tag_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag integration_contract invariants and exposure_cnt bounds [13.0, 91.0]."""
        qbk_inco_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_inco_bloom__issues.append("QBK-inco-04: missing bloom_tag_id")
        if self.exposure_cnt_inco < 13.0 or self.exposure_cnt_inco > 91.0:
            qbk_inco_bloom__issues.append(f"QBK-inco-04: exposure_cnt={self.exposure_cnt_inco} outside [13.0, 91.0]")
        if self.question_bank_inco_stage not in QBK_INTEGRATION_CONTRACT_STATES:
            qbk_inco_bloom__issues.append(f"QBK-inco-04: invalid stage {self.question_bank_inco_stage}")
        return len(qbk_inco_bloom__issues) == 0, qbk_inco_bloom__issues


class QuestionBankIntegrationContractBloomTagProcessor:
    """API Integration Contract processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 91
    QBK_BLOOM_TAG_FACTOR = 1.3

    def __init__(self):
        self._qbk_inco_bloom__registry: Dict[str, QuestionBankIntegrationContractBloomTagRecord] = {}
        self._qbk_inco_bloom__audit: List[str] = []

    def upsert_bloom_tag_inco(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankIntegrationContractBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in integration_contract."""
        qbk_inco_bloom__rec = QuestionBankIntegrationContractBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_inco_stage=stage,
            exposure_cnt_inco=float(value),
        )
        self._qbk_inco_bloom__registry[rec_id] = qbk_inco_bloom__rec
        self._qbk_inco_bloom__audit.append(f"QBK:inco:BloomTag:{rec_id}={value:.2f}")
        return qbk_inco_bloom__rec

    def quantiles_bloom_tag_band(self, qbk_inco_bloom__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BloomTag exposure_cnt."""
        if not qbk_inco_bloom__values:
            return {"entity": "BloomTag", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_inco_bloom__sorted = sorted(round(v * self.QBK_BLOOM_TAG_FACTOR + 2.7, 4) for v in qbk_inco_bloom__values)
        qbk_inco_bloom__k = len(qbk_inco_bloom__sorted) - 1
        qbk_inco_bloom__p25 = qbk_inco_bloom__sorted[int(0.25 * qbk_inco_bloom__k)]
        qbk_inco_bloom__p50 = qbk_inco_bloom__sorted[int(0.50 * qbk_inco_bloom__k)]
        qbk_inco_bloom__p90 = qbk_inco_bloom__sorted[int(0.90 * qbk_inco_bloom__k)]
        return {
            "entity": "BloomTag",
            "metric": "exposure_cnt",
            "p25": qbk_inco_bloom__p25,
            "p50": qbk_inco_bloom__p50,
            "p90": qbk_inco_bloom__p90,
        }

    def filter_bloom_tag_above_inco(self, min_exposure_cnt: float = 23.5) -> List[QuestionBankIntegrationContractBloomTagRecord]:
        """Return BloomTag records in integration_contract where exposure_cnt_inco >= threshold."""
        return [r for r in self._qbk_inco_bloom__registry.values() if r.exposure_cnt_inco >= min_exposure_cnt]

    def export_bloom_tag_snapshot_inco(self) -> str:
        """Serialize BloomTag integration_contract registry state as JSON snapshot."""
        qbk_inco_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_inco_stage,
                "exposure_cnt": r.exposure_cnt_inco,
                "score": r.compute_bloom_tag_score_inco(),
            }
            for r in self._qbk_inco_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "integration_contract", "entity": "BloomTag", "rows": qbk_inco_bloom__rows}, indent=2)

@dataclass
class QuestionBankIntegrationContractDistractorStatRecord:
    """API Integration Contract record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_inco_stage: str = "AUTHORED"
    p_value_inco: float = 24.8
    qbk_inco_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "inco", "distractor_stat"])
    qbk_inco_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_inco(self, weight: float = 1.47) -> float:
        """Evaluate inco weighted p_value score for DistractorStat."""
        qbk_inco_distra_raw = (self.p_value_inco * weight) + 0.8
        qbk_inco_distra_clamped = max(24.0, min(120.0, qbk_inco_distra_raw))
        return round(qbk_inco_distra_clamped, 4)

    def validate_distractor_stat_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat integration_contract invariants and p_value bounds [24.0, 120.0]."""
        qbk_inco_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_inco_distra_issues.append("QBK-inco-05: missing distractor_stat_id")
        if self.p_value_inco < 24.0 or self.p_value_inco > 120.0:
            qbk_inco_distra_issues.append(f"QBK-inco-05: p_value={self.p_value_inco} outside [24.0, 120.0]")
        if self.question_bank_inco_stage not in QBK_INTEGRATION_CONTRACT_STATES:
            qbk_inco_distra_issues.append(f"QBK-inco-05: invalid stage {self.question_bank_inco_stage}")
        return len(qbk_inco_distra_issues) == 0, qbk_inco_distra_issues


class QuestionBankIntegrationContractDistractorStatProcessor:
    """API Integration Contract processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 120
    QBK_DISTRACTOR_STAT_FACTOR = 1.47

    def __init__(self):
        self._qbk_inco_distra_registry: Dict[str, QuestionBankIntegrationContractDistractorStatRecord] = {}
        self._qbk_inco_distra_audit: List[str] = []

    def upsert_distractor_stat_inco(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankIntegrationContractDistractorStatRecord:
        """Create or update DistractorStat record with p_value in integration_contract."""
        qbk_inco_distra_rec = QuestionBankIntegrationContractDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_inco_stage=stage,
            p_value_inco=float(value),
        )
        self._qbk_inco_distra_registry[rec_id] = qbk_inco_distra_rec
        self._qbk_inco_distra_audit.append(f"QBK:inco:DistractorStat:{rec_id}={value:.2f}")
        return qbk_inco_distra_rec

    def audit_distractor_stat_drift(self, qbk_inco_distra_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DistractorStat threshold drift and integrity digest."""
        qbk_inco_distra_breaches = [x for x in qbk_inco_distra_obs if x < 24.0 or x > 120.0]
        qbk_inco_distra_digest_src = f"QBK:inco:DistractorStat:{len(qbk_inco_distra_obs)}:{len(qbk_inco_distra_breaches)}"
        qbk_inco_distra_digest = hashlib.sha256(qbk_inco_distra_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_inco_distra_ratio = round(len(qbk_inco_distra_breaches) / float(len(qbk_inco_distra_obs)), 4) if qbk_inco_distra_obs else 0.0
        return {
            "entity": "DistractorStat",
            "total": len(qbk_inco_distra_obs),
            "breaches": len(qbk_inco_distra_breaches),
            "breach_ratio": qbk_inco_distra_ratio,
            "digest": qbk_inco_distra_digest,
        }

    def filter_distractor_stat_above_inco(self, min_p_value: float = 38.0) -> List[QuestionBankIntegrationContractDistractorStatRecord]:
        """Return DistractorStat records in integration_contract where p_value_inco >= threshold."""
        return [r for r in self._qbk_inco_distra_registry.values() if r.p_value_inco >= min_p_value]

    def export_distractor_stat_snapshot_inco(self) -> str:
        """Serialize DistractorStat integration_contract registry state as JSON snapshot."""
        qbk_inco_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_inco_stage,
                "p_value": r.p_value_inco,
                "score": r.compute_distractor_stat_score_inco(),
            }
            for r in self._qbk_inco_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "integration_contract", "entity": "DistractorStat", "rows": qbk_inco_distra_rows}, indent=2)

@dataclass
class QuestionBankIntegrationContractDifficultyParamRecord:
    """API Integration Contract record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_inco_stage: str = "CALIBRATED"
    discrimination_inco: float = 13.6
    qbk_inco_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "inco", "difficulty_param"])
    qbk_inco_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_inco(self, weight: float = 1.64) -> float:
        """Evaluate inco weighted discrimination score for DifficultyParam."""
        qbk_inco_diffic_raw = (self.discrimination_inco * weight) + 3.6
        qbk_inco_diffic_clamped = max(10.0, min(149.0, qbk_inco_diffic_raw))
        return round(qbk_inco_diffic_clamped, 4)

    def validate_difficulty_param_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam integration_contract invariants and discrimination bounds [10.0, 149.0]."""
        qbk_inco_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_inco_diffic_issues.append("QBK-inco-06: missing difficulty_param_id")
        if self.discrimination_inco < 10.0 or self.discrimination_inco > 149.0:
            qbk_inco_diffic_issues.append(f"QBK-inco-06: discrimination={self.discrimination_inco} outside [10.0, 149.0]")
        if self.question_bank_inco_stage not in QBK_INTEGRATION_CONTRACT_STATES:
            qbk_inco_diffic_issues.append(f"QBK-inco-06: invalid stage {self.question_bank_inco_stage}")
        return len(qbk_inco_diffic_issues) == 0, qbk_inco_diffic_issues


class QuestionBankIntegrationContractDifficultyParamProcessor:
    """API Integration Contract processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 149
    QBK_DIFFICULTY_PARAM_FACTOR = 1.64

    def __init__(self):
        self._qbk_inco_diffic_registry: Dict[str, QuestionBankIntegrationContractDifficultyParamRecord] = {}
        self._qbk_inco_diffic_audit: List[str] = []

    def upsert_difficulty_param_inco(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankIntegrationContractDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in integration_contract."""
        qbk_inco_diffic_rec = QuestionBankIntegrationContractDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_inco_stage=stage,
            discrimination_inco=float(value),
        )
        self._qbk_inco_diffic_registry[rec_id] = qbk_inco_diffic_rec
        self._qbk_inco_diffic_audit.append(f"QBK:inco:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_inco_diffic_rec

    def entropy_difficulty_param_buckets(self, qbk_inco_diffic_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for DifficultyParam."""
        if not qbk_inco_diffic_points:
            return {"entity": "DifficultyParam", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        qbk_inco_diffic_lo, qbk_inco_diffic_hi = min(qbk_inco_diffic_points), max(qbk_inco_diffic_points)
        qbk_inco_diffic_span = (qbk_inco_diffic_hi - qbk_inco_diffic_lo) or 1.0
        qbk_inco_diffic_hist = [0] * bins
        for qbk_inco_diffic_p in qbk_inco_diffic_points:
            qbk_inco_diffic_bi = min(bins - 1, int(((qbk_inco_diffic_p - qbk_inco_diffic_lo) / qbk_inco_diffic_span) * bins))
            qbk_inco_diffic_hist[qbk_inco_diffic_bi] += 1
        qbk_inco_diffic_tot = float(len(qbk_inco_diffic_points))
        qbk_inco_diffic_ent = -sum((c / qbk_inco_diffic_tot) * math.log2(c / qbk_inco_diffic_tot) for c in qbk_inco_diffic_hist if c > 0)
        return {
            "entity": "DifficultyParam",
            "bins": qbk_inco_diffic_hist,
            "entropy": round(qbk_inco_diffic_ent, 4),
        }

    def filter_difficulty_param_above_inco(self, min_discrimination: float = 27.5) -> List[QuestionBankIntegrationContractDifficultyParamRecord]:
        """Return DifficultyParam records in integration_contract where discrimination_inco >= threshold."""
        return [r for r in self._qbk_inco_diffic_registry.values() if r.discrimination_inco >= min_discrimination]

    def export_difficulty_param_snapshot_inco(self) -> str:
        """Serialize DifficultyParam integration_contract registry state as JSON snapshot."""
        qbk_inco_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_inco_stage,
                "discrimination": r.discrimination_inco,
                "score": r.compute_difficulty_param_score_inco(),
            }
            for r in self._qbk_inco_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "integration_contract", "entity": "DifficultyParam", "rows": qbk_inco_diffic_rows}, indent=2)
