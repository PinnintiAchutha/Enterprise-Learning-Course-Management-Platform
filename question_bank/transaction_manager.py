"""Enterprise LMS Question Bank: Transaction & Rollback Manager.

Domain Code: QBK | Module: question_bank.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_TRANSACTION_MANAGER_VERSION = "2.6.5"
QBK_TRANSACTION_MANAGER_SEED = 285
QBK_TRANSACTION_MANAGER_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_TRANSACTION_MANAGER_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankTransactionManagerDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.6
    discrimination: float = 1.75
    guess_param: float = 25.0
    exposure_cnt: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_transaction_manager_285"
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

class QuestionBankTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Question Bank (QBK)."""

    def __init__(self):
        self._question_bank_locks: Dict[str, str] = {}
        self._question_bank_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_item_stem_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on ItemStem resource_key for tx_id."""
        holder = self._question_bank_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._question_bank_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._question_bank_journal)
        return True

    def record_qti_envelope_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._question_bank_journal.append((tx_id, key, dict(previous_state)))

    def rollback_qti_envelope(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo QtiEnvelope mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._question_bank_journal) > mark:
            j_tx, j_key, prev = self._question_bank_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._question_bank_locks.items() if v == tx_id]:
            del self._question_bank_locks[rk]
        return reverted

@dataclass
class QuestionBankTransactionManagerItemStemRecord:
    """Transaction & Rollback Manager record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_trma_stage: str = "AUTHORED"
    p_value_trma: float = 11.9
    qbk_trma_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "trma", "item_stem"])
    qbk_trma_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_trma(self, weight: float = 1.3) -> float:
        """Evaluate trma weighted p_value score for ItemStem."""
        qbk_trma_item_s_raw = (self.p_value_trma * weight) + 0.9
        qbk_trma_item_s_clamped = max(11.0, min(185.0, qbk_trma_item_s_raw))
        return round(qbk_trma_item_s_clamped, 4)

    def validate_item_stem_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem transaction_manager invariants and p_value bounds [11.0, 185.0]."""
        qbk_trma_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_trma_item_s_issues.append("QBK-trma-01: missing item_stem_id")
        if self.p_value_trma < 11.0 or self.p_value_trma > 185.0:
            qbk_trma_item_s_issues.append(f"QBK-trma-01: p_value={self.p_value_trma} outside [11.0, 185.0]")
        if self.question_bank_trma_stage not in QBK_TRANSACTION_MANAGER_STATES:
            qbk_trma_item_s_issues.append(f"QBK-trma-01: invalid stage {self.question_bank_trma_stage}")
        return len(qbk_trma_item_s_issues) == 0, qbk_trma_item_s_issues


class QuestionBankTransactionManagerItemStemProcessor:
    """Transaction & Rollback Manager processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 185
    QBK_ITEM_STEM_FACTOR = 1.3

    def __init__(self):
        self._qbk_trma_item_s_registry: Dict[str, QuestionBankTransactionManagerItemStemRecord] = {}
        self._qbk_trma_item_s_audit: List[str] = []

    def upsert_item_stem_trma(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankTransactionManagerItemStemRecord:
        """Create or update ItemStem record with p_value in transaction_manager."""
        qbk_trma_item_s_rec = QuestionBankTransactionManagerItemStemRecord(
            item_stem_id=rec_id,
            question_bank_trma_stage=stage,
            p_value_trma=float(value),
        )
        self._qbk_trma_item_s_registry[rec_id] = qbk_trma_item_s_rec
        self._qbk_trma_item_s_audit.append(f"QBK:trma:ItemStem:{rec_id}={value:.2f}")
        return qbk_trma_item_s_rec

    def quantiles_item_stem_band(self, qbk_trma_item_s_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ItemStem p_value."""
        if not qbk_trma_item_s_values:
            return {"entity": "ItemStem", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_trma_item_s_sorted = sorted(round(v * self.QBK_ITEM_STEM_FACTOR + 0.9, 4) for v in qbk_trma_item_s_values)
        qbk_trma_item_s_k = len(qbk_trma_item_s_sorted) - 1
        qbk_trma_item_s_p25 = qbk_trma_item_s_sorted[int(0.25 * qbk_trma_item_s_k)]
        qbk_trma_item_s_p50 = qbk_trma_item_s_sorted[int(0.50 * qbk_trma_item_s_k)]
        qbk_trma_item_s_p90 = qbk_trma_item_s_sorted[int(0.90 * qbk_trma_item_s_k)]
        return {
            "entity": "ItemStem",
            "metric": "p_value",
            "p25": qbk_trma_item_s_p25,
            "p50": qbk_trma_item_s_p50,
            "p90": qbk_trma_item_s_p90,
        }

    def filter_item_stem_above_trma(self, min_p_value: float = 11.0) -> List[QuestionBankTransactionManagerItemStemRecord]:
        """Return ItemStem records in transaction_manager where p_value_trma >= threshold."""
        return [r for r in self._qbk_trma_item_s_registry.values() if r.p_value_trma >= min_p_value]

    def export_item_stem_snapshot_trma(self) -> str:
        """Serialize ItemStem transaction_manager registry state as JSON snapshot."""
        qbk_trma_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_trma_stage,
                "p_value": r.p_value_trma,
                "score": r.compute_item_stem_score_trma(),
            }
            for r in self._qbk_trma_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "transaction_manager", "entity": "ItemStem", "rows": qbk_trma_item_s_rows}, indent=2)

@dataclass
class QuestionBankTransactionManagerQtiEnvelopeRecord:
    """Transaction & Rollback Manager record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_trma_stage: str = "CALIBRATED"
    discrimination_trma: float = 23.2
    qbk_trma_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "trma", "qti_envelope"])
    qbk_trma_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_trma(self, weight: float = 1.47) -> float:
        """Evaluate trma weighted discrimination score for QtiEnvelope."""
        qbk_trma_qti_en_raw = (self.discrimination_trma * weight) + 1.2
        qbk_trma_qti_en_clamped = max(22.0, min(64.0, qbk_trma_qti_en_raw))
        return round(qbk_trma_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope transaction_manager invariants and discrimination bounds [22.0, 64.0]."""
        qbk_trma_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_trma_qti_en_issues.append("QBK-trma-02: missing qti_envelope_id")
        if self.discrimination_trma < 22.0 or self.discrimination_trma > 64.0:
            qbk_trma_qti_en_issues.append(f"QBK-trma-02: discrimination={self.discrimination_trma} outside [22.0, 64.0]")
        if self.question_bank_trma_stage not in QBK_TRANSACTION_MANAGER_STATES:
            qbk_trma_qti_en_issues.append(f"QBK-trma-02: invalid stage {self.question_bank_trma_stage}")
        return len(qbk_trma_qti_en_issues) == 0, qbk_trma_qti_en_issues


class QuestionBankTransactionManagerQtiEnvelopeProcessor:
    """Transaction & Rollback Manager processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 64
    QBK_QTI_ENVELOPE_FACTOR = 1.47

    def __init__(self):
        self._qbk_trma_qti_en_registry: Dict[str, QuestionBankTransactionManagerQtiEnvelopeRecord] = {}
        self._qbk_trma_qti_en_audit: List[str] = []

    def upsert_qti_envelope_trma(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankTransactionManagerQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in transaction_manager."""
        qbk_trma_qti_en_rec = QuestionBankTransactionManagerQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_trma_stage=stage,
            discrimination_trma=float(value),
        )
        self._qbk_trma_qti_en_registry[rec_id] = qbk_trma_qti_en_rec
        self._qbk_trma_qti_en_audit.append(f"QBK:trma:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_trma_qti_en_rec

    def audit_qti_envelope_drift(self, qbk_trma_qti_en_obs: List[float]) -> Dict[str, Any]:
        """Evaluate QtiEnvelope threshold drift and integrity digest."""
        qbk_trma_qti_en_breaches = [x for x in qbk_trma_qti_en_obs if x < 22.0 or x > 64.0]
        qbk_trma_qti_en_digest_src = f"QBK:trma:QtiEnvelope:{len(qbk_trma_qti_en_obs)}:{len(qbk_trma_qti_en_breaches)}"
        qbk_trma_qti_en_digest = hashlib.sha256(qbk_trma_qti_en_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_trma_qti_en_ratio = round(len(qbk_trma_qti_en_breaches) / float(len(qbk_trma_qti_en_obs)), 4) if qbk_trma_qti_en_obs else 0.0
        return {
            "entity": "QtiEnvelope",
            "total": len(qbk_trma_qti_en_obs),
            "breaches": len(qbk_trma_qti_en_breaches),
            "breach_ratio": qbk_trma_qti_en_ratio,
            "digest": qbk_trma_qti_en_digest,
        }

    def filter_qti_envelope_above_trma(self, min_discrimination: float = 25.5) -> List[QuestionBankTransactionManagerQtiEnvelopeRecord]:
        """Return QtiEnvelope records in transaction_manager where discrimination_trma >= threshold."""
        return [r for r in self._qbk_trma_qti_en_registry.values() if r.discrimination_trma >= min_discrimination]

    def export_qti_envelope_snapshot_trma(self) -> str:
        """Serialize QtiEnvelope transaction_manager registry state as JSON snapshot."""
        qbk_trma_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_trma_stage,
                "discrimination": r.discrimination_trma,
                "score": r.compute_qti_envelope_score_trma(),
            }
            for r in self._qbk_trma_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "transaction_manager", "entity": "QtiEnvelope", "rows": qbk_trma_qti_en_rows}, indent=2)

@dataclass
class QuestionBankTransactionManagerAikenBlockRecord:
    """Transaction & Rollback Manager record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_trma_stage: str = "ACTIVE"
    guess_param_trma: float = 9.5
    qbk_trma_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "trma", "aiken_block"])
    qbk_trma_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_trma(self, weight: float = 1.64) -> float:
        """Evaluate trma weighted guess_param score for AikenBlock."""
        qbk_trma_aiken__raw = (self.guess_param_trma * weight) + 1.5
        qbk_trma_aiken__clamped = max(8.0, min(93.0, qbk_trma_aiken__raw))
        return round(qbk_trma_aiken__clamped, 4)

    def validate_aiken_block_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock transaction_manager invariants and guess_param bounds [8.0, 93.0]."""
        qbk_trma_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_trma_aiken__issues.append("QBK-trma-03: missing aiken_block_id")
        if self.guess_param_trma < 8.0 or self.guess_param_trma > 93.0:
            qbk_trma_aiken__issues.append(f"QBK-trma-03: guess_param={self.guess_param_trma} outside [8.0, 93.0]")
        if self.question_bank_trma_stage not in QBK_TRANSACTION_MANAGER_STATES:
            qbk_trma_aiken__issues.append(f"QBK-trma-03: invalid stage {self.question_bank_trma_stage}")
        return len(qbk_trma_aiken__issues) == 0, qbk_trma_aiken__issues


class QuestionBankTransactionManagerAikenBlockProcessor:
    """Transaction & Rollback Manager processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 93
    QBK_AIKEN_BLOCK_FACTOR = 1.64

    def __init__(self):
        self._qbk_trma_aiken__registry: Dict[str, QuestionBankTransactionManagerAikenBlockRecord] = {}
        self._qbk_trma_aiken__audit: List[str] = []

    def upsert_aiken_block_trma(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankTransactionManagerAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in transaction_manager."""
        qbk_trma_aiken__rec = QuestionBankTransactionManagerAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_trma_stage=stage,
            guess_param_trma=float(value),
        )
        self._qbk_trma_aiken__registry[rec_id] = qbk_trma_aiken__rec
        self._qbk_trma_aiken__audit.append(f"QBK:trma:AikenBlock:{rec_id}={value:.2f}")
        return qbk_trma_aiken__rec

    def entropy_aiken_block_buckets(self, qbk_trma_aiken__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for AikenBlock."""
        if not qbk_trma_aiken__points:
            return {"entity": "AikenBlock", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        qbk_trma_aiken__lo, qbk_trma_aiken__hi = min(qbk_trma_aiken__points), max(qbk_trma_aiken__points)
        qbk_trma_aiken__span = (qbk_trma_aiken__hi - qbk_trma_aiken__lo) or 1.0
        qbk_trma_aiken__hist = [0] * bins
        for qbk_trma_aiken__p in qbk_trma_aiken__points:
            qbk_trma_aiken__bi = min(bins - 1, int(((qbk_trma_aiken__p - qbk_trma_aiken__lo) / qbk_trma_aiken__span) * bins))
            qbk_trma_aiken__hist[qbk_trma_aiken__bi] += 1
        qbk_trma_aiken__tot = float(len(qbk_trma_aiken__points))
        qbk_trma_aiken__ent = -sum((c / qbk_trma_aiken__tot) * math.log2(c / qbk_trma_aiken__tot) for c in qbk_trma_aiken__hist if c > 0)
        return {
            "entity": "AikenBlock",
            "bins": qbk_trma_aiken__hist,
            "entropy": round(qbk_trma_aiken__ent, 4),
        }

    def filter_aiken_block_above_trma(self, min_guess_param: float = 15.0) -> List[QuestionBankTransactionManagerAikenBlockRecord]:
        """Return AikenBlock records in transaction_manager where guess_param_trma >= threshold."""
        return [r for r in self._qbk_trma_aiken__registry.values() if r.guess_param_trma >= min_guess_param]

    def export_aiken_block_snapshot_trma(self) -> str:
        """Serialize AikenBlock transaction_manager registry state as JSON snapshot."""
        qbk_trma_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_trma_stage,
                "guess_param": r.guess_param_trma,
                "score": r.compute_aiken_block_score_trma(),
            }
            for r in self._qbk_trma_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "transaction_manager", "entity": "AikenBlock", "rows": qbk_trma_aiken__rows}, indent=2)

@dataclass
class QuestionBankTransactionManagerBloomTagRecord:
    """Transaction & Rollback Manager record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_trma_stage: str = "RETIRED"
    exposure_cnt_trma: float = 20.8
    qbk_trma_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "trma", "bloom_tag"])
    qbk_trma_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_trma(self, weight: float = 1.81) -> float:
        """Evaluate trma weighted exposure_cnt score for BloomTag."""
        qbk_trma_bloom__raw = (self.exposure_cnt_trma * weight) + 1.8
        qbk_trma_bloom__clamped = max(19.0, min(122.0, qbk_trma_bloom__raw))
        return round(qbk_trma_bloom__clamped, 4)

    def validate_bloom_tag_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag transaction_manager invariants and exposure_cnt bounds [19.0, 122.0]."""
        qbk_trma_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_trma_bloom__issues.append("QBK-trma-04: missing bloom_tag_id")
        if self.exposure_cnt_trma < 19.0 or self.exposure_cnt_trma > 122.0:
            qbk_trma_bloom__issues.append(f"QBK-trma-04: exposure_cnt={self.exposure_cnt_trma} outside [19.0, 122.0]")
        if self.question_bank_trma_stage not in QBK_TRANSACTION_MANAGER_STATES:
            qbk_trma_bloom__issues.append(f"QBK-trma-04: invalid stage {self.question_bank_trma_stage}")
        return len(qbk_trma_bloom__issues) == 0, qbk_trma_bloom__issues


class QuestionBankTransactionManagerBloomTagProcessor:
    """Transaction & Rollback Manager processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 122
    QBK_BLOOM_TAG_FACTOR = 1.81

    def __init__(self):
        self._qbk_trma_bloom__registry: Dict[str, QuestionBankTransactionManagerBloomTagRecord] = {}
        self._qbk_trma_bloom__audit: List[str] = []

    def upsert_bloom_tag_trma(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankTransactionManagerBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in transaction_manager."""
        qbk_trma_bloom__rec = QuestionBankTransactionManagerBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_trma_stage=stage,
            exposure_cnt_trma=float(value),
        )
        self._qbk_trma_bloom__registry[rec_id] = qbk_trma_bloom__rec
        self._qbk_trma_bloom__audit.append(f"QBK:trma:BloomTag:{rec_id}={value:.2f}")
        return qbk_trma_bloom__rec

    def evaluate_bloom_tag_cohort(self, qbk_trma_bloom__samples: List[float]) -> Dict[str, Any]:
        """Compute BloomTag cohort dispersion and z-score outlier count."""
        if not qbk_trma_bloom__samples:
            return {"entity": "BloomTag", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_trma_bloom__scaled = [round((v * self.QBK_BLOOM_TAG_FACTOR) + 1.8, 4) for v in qbk_trma_bloom__samples]
        qbk_trma_bloom__n = len(qbk_trma_bloom__scaled)
        qbk_trma_bloom__mean = sum(qbk_trma_bloom__scaled) / float(qbk_trma_bloom__n)
        qbk_trma_bloom__var = sum((x - qbk_trma_bloom__mean) ** 2 for x in qbk_trma_bloom__scaled) / float(qbk_trma_bloom__n)
        qbk_trma_bloom__std = math.sqrt(qbk_trma_bloom__var) or 1e-6
        qbk_trma_bloom__outliers = sum(1 for x in qbk_trma_bloom__scaled if abs(x - qbk_trma_bloom__mean) > 2.0 * qbk_trma_bloom__std)
        return {
            "entity": "BloomTag",
            "metric": "exposure_cnt",
            "count": qbk_trma_bloom__n,
            "mean": round(qbk_trma_bloom__mean, 4),
            "std_dev": round(qbk_trma_bloom__std, 4),
            "outliers": qbk_trma_bloom__outliers,
        }

    def filter_bloom_tag_above_trma(self, min_exposure_cnt: float = 29.5) -> List[QuestionBankTransactionManagerBloomTagRecord]:
        """Return BloomTag records in transaction_manager where exposure_cnt_trma >= threshold."""
        return [r for r in self._qbk_trma_bloom__registry.values() if r.exposure_cnt_trma >= min_exposure_cnt]

    def export_bloom_tag_snapshot_trma(self) -> str:
        """Serialize BloomTag transaction_manager registry state as JSON snapshot."""
        qbk_trma_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_trma_stage,
                "exposure_cnt": r.exposure_cnt_trma,
                "score": r.compute_bloom_tag_score_trma(),
            }
            for r in self._qbk_trma_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "transaction_manager", "entity": "BloomTag", "rows": qbk_trma_bloom__rows}, indent=2)

@dataclass
class QuestionBankTransactionManagerDistractorStatRecord:
    """Transaction & Rollback Manager record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_trma_stage: str = "AUTHORED"
    p_value_trma: float = 7.1
    qbk_trma_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "trma", "distractor_stat"])
    qbk_trma_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_trma(self, weight: float = 1.13) -> float:
        """Evaluate trma weighted p_value score for DistractorStat."""
        qbk_trma_distra_raw = (self.p_value_trma * weight) + 2.1
        qbk_trma_distra_clamped = max(5.0, min(151.0, qbk_trma_distra_raw))
        return round(qbk_trma_distra_clamped, 4)

    def validate_distractor_stat_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat transaction_manager invariants and p_value bounds [5.0, 151.0]."""
        qbk_trma_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_trma_distra_issues.append("QBK-trma-05: missing distractor_stat_id")
        if self.p_value_trma < 5.0 or self.p_value_trma > 151.0:
            qbk_trma_distra_issues.append(f"QBK-trma-05: p_value={self.p_value_trma} outside [5.0, 151.0]")
        if self.question_bank_trma_stage not in QBK_TRANSACTION_MANAGER_STATES:
            qbk_trma_distra_issues.append(f"QBK-trma-05: invalid stage {self.question_bank_trma_stage}")
        return len(qbk_trma_distra_issues) == 0, qbk_trma_distra_issues


class QuestionBankTransactionManagerDistractorStatProcessor:
    """Transaction & Rollback Manager processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 151
    QBK_DISTRACTOR_STAT_FACTOR = 1.13

    def __init__(self):
        self._qbk_trma_distra_registry: Dict[str, QuestionBankTransactionManagerDistractorStatRecord] = {}
        self._qbk_trma_distra_audit: List[str] = []

    def upsert_distractor_stat_trma(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankTransactionManagerDistractorStatRecord:
        """Create or update DistractorStat record with p_value in transaction_manager."""
        qbk_trma_distra_rec = QuestionBankTransactionManagerDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_trma_stage=stage,
            p_value_trma=float(value),
        )
        self._qbk_trma_distra_registry[rec_id] = qbk_trma_distra_rec
        self._qbk_trma_distra_audit.append(f"QBK:trma:DistractorStat:{rec_id}={value:.2f}")
        return qbk_trma_distra_rec

    def smooth_distractor_stat_series(self, qbk_trma_distra_series: List[float], alpha: float = 0.64) -> Dict[str, Any]:
        """Apply exponential smoothing over DistractorStat p_value time series."""
        if not qbk_trma_distra_series:
            return {"entity": "DistractorStat", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        qbk_trma_distra_ema = qbk_trma_distra_series[0] * self.QBK_DISTRACTOR_STAT_FACTOR
        qbk_trma_distra_prev = qbk_trma_distra_ema
        for qbk_trma_distra_pt in qbk_trma_distra_series[1:]:
            qbk_trma_distra_prev = qbk_trma_distra_ema
            qbk_trma_distra_adj = (qbk_trma_distra_pt * self.QBK_DISTRACTOR_STAT_FACTOR) + 2.1
            qbk_trma_distra_ema = (alpha * qbk_trma_distra_adj) + ((1.0 - alpha) * qbk_trma_distra_ema)
        return {
            "entity": "DistractorStat",
            "metric": "p_value",
            "ema": round(qbk_trma_distra_ema, 4),
            "slope": round(qbk_trma_distra_ema - qbk_trma_distra_prev, 4),
        }

    def filter_distractor_stat_above_trma(self, min_p_value: float = 19.0) -> List[QuestionBankTransactionManagerDistractorStatRecord]:
        """Return DistractorStat records in transaction_manager where p_value_trma >= threshold."""
        return [r for r in self._qbk_trma_distra_registry.values() if r.p_value_trma >= min_p_value]

    def export_distractor_stat_snapshot_trma(self) -> str:
        """Serialize DistractorStat transaction_manager registry state as JSON snapshot."""
        qbk_trma_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_trma_stage,
                "p_value": r.p_value_trma,
                "score": r.compute_distractor_stat_score_trma(),
            }
            for r in self._qbk_trma_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "transaction_manager", "entity": "DistractorStat", "rows": qbk_trma_distra_rows}, indent=2)

@dataclass
class QuestionBankTransactionManagerDifficultyParamRecord:
    """Transaction & Rollback Manager record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_trma_stage: str = "CALIBRATED"
    discrimination_trma: float = 18.4
    qbk_trma_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "trma", "difficulty_param"])
    qbk_trma_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_trma(self, weight: float = 1.3) -> float:
        """Evaluate trma weighted discrimination score for DifficultyParam."""
        qbk_trma_diffic_raw = (self.discrimination_trma * weight) + 2.4
        qbk_trma_diffic_clamped = max(16.0, min(180.0, qbk_trma_diffic_raw))
        return round(qbk_trma_diffic_clamped, 4)

    def validate_difficulty_param_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam transaction_manager invariants and discrimination bounds [16.0, 180.0]."""
        qbk_trma_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_trma_diffic_issues.append("QBK-trma-06: missing difficulty_param_id")
        if self.discrimination_trma < 16.0 or self.discrimination_trma > 180.0:
            qbk_trma_diffic_issues.append(f"QBK-trma-06: discrimination={self.discrimination_trma} outside [16.0, 180.0]")
        if self.question_bank_trma_stage not in QBK_TRANSACTION_MANAGER_STATES:
            qbk_trma_diffic_issues.append(f"QBK-trma-06: invalid stage {self.question_bank_trma_stage}")
        return len(qbk_trma_diffic_issues) == 0, qbk_trma_diffic_issues


class QuestionBankTransactionManagerDifficultyParamProcessor:
    """Transaction & Rollback Manager processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 180
    QBK_DIFFICULTY_PARAM_FACTOR = 1.3

    def __init__(self):
        self._qbk_trma_diffic_registry: Dict[str, QuestionBankTransactionManagerDifficultyParamRecord] = {}
        self._qbk_trma_diffic_audit: List[str] = []

    def upsert_difficulty_param_trma(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankTransactionManagerDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in transaction_manager."""
        qbk_trma_diffic_rec = QuestionBankTransactionManagerDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_trma_stage=stage,
            discrimination_trma=float(value),
        )
        self._qbk_trma_diffic_registry[rec_id] = qbk_trma_diffic_rec
        self._qbk_trma_diffic_audit.append(f"QBK:trma:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_trma_diffic_rec

    def quantiles_difficulty_param_band(self, qbk_trma_diffic_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DifficultyParam discrimination."""
        if not qbk_trma_diffic_values:
            return {"entity": "DifficultyParam", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_trma_diffic_sorted = sorted(round(v * self.QBK_DIFFICULTY_PARAM_FACTOR + 2.4, 4) for v in qbk_trma_diffic_values)
        qbk_trma_diffic_k = len(qbk_trma_diffic_sorted) - 1
        qbk_trma_diffic_p25 = qbk_trma_diffic_sorted[int(0.25 * qbk_trma_diffic_k)]
        qbk_trma_diffic_p50 = qbk_trma_diffic_sorted[int(0.50 * qbk_trma_diffic_k)]
        qbk_trma_diffic_p90 = qbk_trma_diffic_sorted[int(0.90 * qbk_trma_diffic_k)]
        return {
            "entity": "DifficultyParam",
            "metric": "discrimination",
            "p25": qbk_trma_diffic_p25,
            "p50": qbk_trma_diffic_p50,
            "p90": qbk_trma_diffic_p90,
        }

    def filter_difficulty_param_above_trma(self, min_discrimination: float = 33.5) -> List[QuestionBankTransactionManagerDifficultyParamRecord]:
        """Return DifficultyParam records in transaction_manager where discrimination_trma >= threshold."""
        return [r for r in self._qbk_trma_diffic_registry.values() if r.discrimination_trma >= min_discrimination]

    def export_difficulty_param_snapshot_trma(self) -> str:
        """Serialize DifficultyParam transaction_manager registry state as JSON snapshot."""
        qbk_trma_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_trma_stage,
                "discrimination": r.discrimination_trma,
                "score": r.compute_difficulty_param_score_trma(),
            }
            for r in self._qbk_trma_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "transaction_manager", "entity": "DifficultyParam", "rows": qbk_trma_diffic_rows}, indent=2)
