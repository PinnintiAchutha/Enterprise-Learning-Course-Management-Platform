"""Enterprise LMS Question Bank: Cryptographic Audit Recorder.

Domain Code: QBK | Module: question_bank.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_AUDIT_RECORDER_VERSION = "2.6.7"
QBK_AUDIT_RECORDER_SEED = 327
QBK_AUDIT_RECORDER_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_AUDIT_RECORDER_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankAuditRecorderDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.52
    discrimination: float = 2.35
    guess_param: float = 67.0
    exposure_cnt: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_audit_recorder_327"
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

class QuestionBankAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Question Bank (QBK)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"qbk_audit_recorder_327_genesis").hexdigest()
        self._question_bank_blocks: List[Dict[str, Any]] = []

    def append_item_stem_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable ItemStem audit block linked to previous SHA-256 digest."""
        prev = self._question_bank_blocks[-1]["block_hash"] if self._question_bank_blocks else self._genesis
        seq = len(self._question_bank_blocks) + 1
        body = {
            "seq": seq,
            "domain": "question_bank",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._question_bank_blocks.append(body)
        return body

    def verify_qti_envelope_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full QtiEnvelope ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._question_bank_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class QuestionBankAuditRecorderItemStemRecord:
    """Cryptographic Audit Recorder record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_aure_stage: str = "AUTHORED"
    p_value_aure: float = 7.1
    qbk_aure_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "aure", "item_stem"])
    qbk_aure_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_aure(self, weight: float = 1.72) -> float:
        """Evaluate aure weighted p_value score for ItemStem."""
        qbk_aure_item_s_raw = (self.p_value_aure * weight) + 4.1
        qbk_aure_item_s_clamped = max(3.0, min(77.0, qbk_aure_item_s_raw))
        return round(qbk_aure_item_s_clamped, 4)

    def validate_item_stem_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem audit_recorder invariants and p_value bounds [3.0, 77.0]."""
        qbk_aure_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_aure_item_s_issues.append("QBK-aure-01: missing item_stem_id")
        if self.p_value_aure < 3.0 or self.p_value_aure > 77.0:
            qbk_aure_item_s_issues.append(f"QBK-aure-01: p_value={self.p_value_aure} outside [3.0, 77.0]")
        if self.question_bank_aure_stage not in QBK_AUDIT_RECORDER_STATES:
            qbk_aure_item_s_issues.append(f"QBK-aure-01: invalid stage {self.question_bank_aure_stage}")
        return len(qbk_aure_item_s_issues) == 0, qbk_aure_item_s_issues


class QuestionBankAuditRecorderItemStemProcessor:
    """Cryptographic Audit Recorder processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 77
    QBK_ITEM_STEM_FACTOR = 1.72

    def __init__(self):
        self._qbk_aure_item_s_registry: Dict[str, QuestionBankAuditRecorderItemStemRecord] = {}
        self._qbk_aure_item_s_audit: List[str] = []

    def upsert_item_stem_aure(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankAuditRecorderItemStemRecord:
        """Create or update ItemStem record with p_value in audit_recorder."""
        qbk_aure_item_s_rec = QuestionBankAuditRecorderItemStemRecord(
            item_stem_id=rec_id,
            question_bank_aure_stage=stage,
            p_value_aure=float(value),
        )
        self._qbk_aure_item_s_registry[rec_id] = qbk_aure_item_s_rec
        self._qbk_aure_item_s_audit.append(f"QBK:aure:ItemStem:{rec_id}={value:.2f}")
        return qbk_aure_item_s_rec

    def audit_item_stem_drift(self, qbk_aure_item_s_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ItemStem threshold drift and integrity digest."""
        qbk_aure_item_s_breaches = [x for x in qbk_aure_item_s_obs if x < 3.0 or x > 77.0]
        qbk_aure_item_s_digest_src = f"QBK:aure:ItemStem:{len(qbk_aure_item_s_obs)}:{len(qbk_aure_item_s_breaches)}"
        qbk_aure_item_s_digest = hashlib.sha256(qbk_aure_item_s_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_aure_item_s_ratio = round(len(qbk_aure_item_s_breaches) / float(len(qbk_aure_item_s_obs)), 4) if qbk_aure_item_s_obs else 0.0
        return {
            "entity": "ItemStem",
            "total": len(qbk_aure_item_s_obs),
            "breaches": len(qbk_aure_item_s_breaches),
            "breach_ratio": qbk_aure_item_s_ratio,
            "digest": qbk_aure_item_s_digest,
        }

    def filter_item_stem_above_aure(self, min_p_value: float = 3.0) -> List[QuestionBankAuditRecorderItemStemRecord]:
        """Return ItemStem records in audit_recorder where p_value_aure >= threshold."""
        return [r for r in self._qbk_aure_item_s_registry.values() if r.p_value_aure >= min_p_value]

    def export_item_stem_snapshot_aure(self) -> str:
        """Serialize ItemStem audit_recorder registry state as JSON snapshot."""
        qbk_aure_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_aure_stage,
                "p_value": r.p_value_aure,
                "score": r.compute_item_stem_score_aure(),
            }
            for r in self._qbk_aure_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "audit_recorder", "entity": "ItemStem", "rows": qbk_aure_item_s_rows}, indent=2)

@dataclass
class QuestionBankAuditRecorderQtiEnvelopeRecord:
    """Cryptographic Audit Recorder record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_aure_stage: str = "CALIBRATED"
    discrimination_aure: float = 17.9
    qbk_aure_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "aure", "qti_envelope"])
    qbk_aure_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_aure(self, weight: float = 1.04) -> float:
        """Evaluate aure weighted discrimination score for QtiEnvelope."""
        qbk_aure_qti_en_raw = (self.discrimination_aure * weight) + 3.9
        qbk_aure_qti_en_clamped = max(14.0, min(106.0, qbk_aure_qti_en_raw))
        return round(qbk_aure_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope audit_recorder invariants and discrimination bounds [14.0, 106.0]."""
        qbk_aure_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_aure_qti_en_issues.append("QBK-aure-02: missing qti_envelope_id")
        if self.discrimination_aure < 14.0 or self.discrimination_aure > 106.0:
            qbk_aure_qti_en_issues.append(f"QBK-aure-02: discrimination={self.discrimination_aure} outside [14.0, 106.0]")
        if self.question_bank_aure_stage not in QBK_AUDIT_RECORDER_STATES:
            qbk_aure_qti_en_issues.append(f"QBK-aure-02: invalid stage {self.question_bank_aure_stage}")
        return len(qbk_aure_qti_en_issues) == 0, qbk_aure_qti_en_issues


class QuestionBankAuditRecorderQtiEnvelopeProcessor:
    """Cryptographic Audit Recorder processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 106
    QBK_QTI_ENVELOPE_FACTOR = 1.04

    def __init__(self):
        self._qbk_aure_qti_en_registry: Dict[str, QuestionBankAuditRecorderQtiEnvelopeRecord] = {}
        self._qbk_aure_qti_en_audit: List[str] = []

    def upsert_qti_envelope_aure(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankAuditRecorderQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in audit_recorder."""
        qbk_aure_qti_en_rec = QuestionBankAuditRecorderQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_aure_stage=stage,
            discrimination_aure=float(value),
        )
        self._qbk_aure_qti_en_registry[rec_id] = qbk_aure_qti_en_rec
        self._qbk_aure_qti_en_audit.append(f"QBK:aure:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_aure_qti_en_rec

    def entropy_qti_envelope_buckets(self, qbk_aure_qti_en_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for QtiEnvelope."""
        if not qbk_aure_qti_en_points:
            return {"entity": "QtiEnvelope", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        qbk_aure_qti_en_lo, qbk_aure_qti_en_hi = min(qbk_aure_qti_en_points), max(qbk_aure_qti_en_points)
        qbk_aure_qti_en_span = (qbk_aure_qti_en_hi - qbk_aure_qti_en_lo) or 1.0
        qbk_aure_qti_en_hist = [0] * bins
        for qbk_aure_qti_en_p in qbk_aure_qti_en_points:
            qbk_aure_qti_en_bi = min(bins - 1, int(((qbk_aure_qti_en_p - qbk_aure_qti_en_lo) / qbk_aure_qti_en_span) * bins))
            qbk_aure_qti_en_hist[qbk_aure_qti_en_bi] += 1
        qbk_aure_qti_en_tot = float(len(qbk_aure_qti_en_points))
        qbk_aure_qti_en_ent = -sum((c / qbk_aure_qti_en_tot) * math.log2(c / qbk_aure_qti_en_tot) for c in qbk_aure_qti_en_hist if c > 0)
        return {
            "entity": "QtiEnvelope",
            "bins": qbk_aure_qti_en_hist,
            "entropy": round(qbk_aure_qti_en_ent, 4),
        }

    def filter_qti_envelope_above_aure(self, min_discrimination: float = 17.5) -> List[QuestionBankAuditRecorderQtiEnvelopeRecord]:
        """Return QtiEnvelope records in audit_recorder where discrimination_aure >= threshold."""
        return [r for r in self._qbk_aure_qti_en_registry.values() if r.discrimination_aure >= min_discrimination]

    def export_qti_envelope_snapshot_aure(self) -> str:
        """Serialize QtiEnvelope audit_recorder registry state as JSON snapshot."""
        qbk_aure_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_aure_stage,
                "discrimination": r.discrimination_aure,
                "score": r.compute_qti_envelope_score_aure(),
            }
            for r in self._qbk_aure_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "audit_recorder", "entity": "QtiEnvelope", "rows": qbk_aure_qti_en_rows}, indent=2)

@dataclass
class QuestionBankAuditRecorderAikenBlockRecord:
    """Cryptographic Audit Recorder record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_aure_stage: str = "ACTIVE"
    guess_param_aure: float = 28.7
    qbk_aure_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "aure", "aiken_block"])
    qbk_aure_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_aure(self, weight: float = 1.21) -> float:
        """Evaluate aure weighted guess_param score for AikenBlock."""
        qbk_aure_aiken__raw = (self.guess_param_aure * weight) + 3.7
        qbk_aure_aiken__clamped = max(25.0, min(135.0, qbk_aure_aiken__raw))
        return round(qbk_aure_aiken__clamped, 4)

    def validate_aiken_block_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock audit_recorder invariants and guess_param bounds [25.0, 135.0]."""
        qbk_aure_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_aure_aiken__issues.append("QBK-aure-03: missing aiken_block_id")
        if self.guess_param_aure < 25.0 or self.guess_param_aure > 135.0:
            qbk_aure_aiken__issues.append(f"QBK-aure-03: guess_param={self.guess_param_aure} outside [25.0, 135.0]")
        if self.question_bank_aure_stage not in QBK_AUDIT_RECORDER_STATES:
            qbk_aure_aiken__issues.append(f"QBK-aure-03: invalid stage {self.question_bank_aure_stage}")
        return len(qbk_aure_aiken__issues) == 0, qbk_aure_aiken__issues


class QuestionBankAuditRecorderAikenBlockProcessor:
    """Cryptographic Audit Recorder processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 135
    QBK_AIKEN_BLOCK_FACTOR = 1.21

    def __init__(self):
        self._qbk_aure_aiken__registry: Dict[str, QuestionBankAuditRecorderAikenBlockRecord] = {}
        self._qbk_aure_aiken__audit: List[str] = []

    def upsert_aiken_block_aure(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankAuditRecorderAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in audit_recorder."""
        qbk_aure_aiken__rec = QuestionBankAuditRecorderAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_aure_stage=stage,
            guess_param_aure=float(value),
        )
        self._qbk_aure_aiken__registry[rec_id] = qbk_aure_aiken__rec
        self._qbk_aure_aiken__audit.append(f"QBK:aure:AikenBlock:{rec_id}={value:.2f}")
        return qbk_aure_aiken__rec

    def evaluate_aiken_block_cohort(self, qbk_aure_aiken__samples: List[float]) -> Dict[str, Any]:
        """Compute AikenBlock cohort dispersion and z-score outlier count."""
        if not qbk_aure_aiken__samples:
            return {"entity": "AikenBlock", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_aure_aiken__scaled = [round((v * self.QBK_AIKEN_BLOCK_FACTOR) + 3.7, 4) for v in qbk_aure_aiken__samples]
        qbk_aure_aiken__n = len(qbk_aure_aiken__scaled)
        qbk_aure_aiken__mean = sum(qbk_aure_aiken__scaled) / float(qbk_aure_aiken__n)
        qbk_aure_aiken__var = sum((x - qbk_aure_aiken__mean) ** 2 for x in qbk_aure_aiken__scaled) / float(qbk_aure_aiken__n)
        qbk_aure_aiken__std = math.sqrt(qbk_aure_aiken__var) or 1e-6
        qbk_aure_aiken__outliers = sum(1 for x in qbk_aure_aiken__scaled if abs(x - qbk_aure_aiken__mean) > 2.0 * qbk_aure_aiken__std)
        return {
            "entity": "AikenBlock",
            "metric": "guess_param",
            "count": qbk_aure_aiken__n,
            "mean": round(qbk_aure_aiken__mean, 4),
            "std_dev": round(qbk_aure_aiken__std, 4),
            "outliers": qbk_aure_aiken__outliers,
        }

    def filter_aiken_block_above_aure(self, min_guess_param: float = 32.0) -> List[QuestionBankAuditRecorderAikenBlockRecord]:
        """Return AikenBlock records in audit_recorder where guess_param_aure >= threshold."""
        return [r for r in self._qbk_aure_aiken__registry.values() if r.guess_param_aure >= min_guess_param]

    def export_aiken_block_snapshot_aure(self) -> str:
        """Serialize AikenBlock audit_recorder registry state as JSON snapshot."""
        qbk_aure_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_aure_stage,
                "guess_param": r.guess_param_aure,
                "score": r.compute_aiken_block_score_aure(),
            }
            for r in self._qbk_aure_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "audit_recorder", "entity": "AikenBlock", "rows": qbk_aure_aiken__rows}, indent=2)

@dataclass
class QuestionBankAuditRecorderBloomTagRecord:
    """Cryptographic Audit Recorder record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_aure_stage: str = "RETIRED"
    exposure_cnt_aure: float = 14.5
    qbk_aure_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "aure", "bloom_tag"])
    qbk_aure_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_aure(self, weight: float = 1.38) -> float:
        """Evaluate aure weighted exposure_cnt score for BloomTag."""
        qbk_aure_bloom__raw = (self.exposure_cnt_aure * weight) + 3.5
        qbk_aure_bloom__clamped = max(11.0, min(164.0, qbk_aure_bloom__raw))
        return round(qbk_aure_bloom__clamped, 4)

    def validate_bloom_tag_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag audit_recorder invariants and exposure_cnt bounds [11.0, 164.0]."""
        qbk_aure_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_aure_bloom__issues.append("QBK-aure-04: missing bloom_tag_id")
        if self.exposure_cnt_aure < 11.0 or self.exposure_cnt_aure > 164.0:
            qbk_aure_bloom__issues.append(f"QBK-aure-04: exposure_cnt={self.exposure_cnt_aure} outside [11.0, 164.0]")
        if self.question_bank_aure_stage not in QBK_AUDIT_RECORDER_STATES:
            qbk_aure_bloom__issues.append(f"QBK-aure-04: invalid stage {self.question_bank_aure_stage}")
        return len(qbk_aure_bloom__issues) == 0, qbk_aure_bloom__issues


class QuestionBankAuditRecorderBloomTagProcessor:
    """Cryptographic Audit Recorder processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 164
    QBK_BLOOM_TAG_FACTOR = 1.38

    def __init__(self):
        self._qbk_aure_bloom__registry: Dict[str, QuestionBankAuditRecorderBloomTagRecord] = {}
        self._qbk_aure_bloom__audit: List[str] = []

    def upsert_bloom_tag_aure(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankAuditRecorderBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in audit_recorder."""
        qbk_aure_bloom__rec = QuestionBankAuditRecorderBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_aure_stage=stage,
            exposure_cnt_aure=float(value),
        )
        self._qbk_aure_bloom__registry[rec_id] = qbk_aure_bloom__rec
        self._qbk_aure_bloom__audit.append(f"QBK:aure:BloomTag:{rec_id}={value:.2f}")
        return qbk_aure_bloom__rec

    def smooth_bloom_tag_series(self, qbk_aure_bloom__series: List[float], alpha: float = 0.45) -> Dict[str, Any]:
        """Apply exponential smoothing over BloomTag exposure_cnt time series."""
        if not qbk_aure_bloom__series:
            return {"entity": "BloomTag", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        qbk_aure_bloom__ema = qbk_aure_bloom__series[0] * self.QBK_BLOOM_TAG_FACTOR
        qbk_aure_bloom__prev = qbk_aure_bloom__ema
        for qbk_aure_bloom__pt in qbk_aure_bloom__series[1:]:
            qbk_aure_bloom__prev = qbk_aure_bloom__ema
            qbk_aure_bloom__adj = (qbk_aure_bloom__pt * self.QBK_BLOOM_TAG_FACTOR) + 3.5
            qbk_aure_bloom__ema = (alpha * qbk_aure_bloom__adj) + ((1.0 - alpha) * qbk_aure_bloom__ema)
        return {
            "entity": "BloomTag",
            "metric": "exposure_cnt",
            "ema": round(qbk_aure_bloom__ema, 4),
            "slope": round(qbk_aure_bloom__ema - qbk_aure_bloom__prev, 4),
        }

    def filter_bloom_tag_above_aure(self, min_exposure_cnt: float = 21.5) -> List[QuestionBankAuditRecorderBloomTagRecord]:
        """Return BloomTag records in audit_recorder where exposure_cnt_aure >= threshold."""
        return [r for r in self._qbk_aure_bloom__registry.values() if r.exposure_cnt_aure >= min_exposure_cnt]

    def export_bloom_tag_snapshot_aure(self) -> str:
        """Serialize BloomTag audit_recorder registry state as JSON snapshot."""
        qbk_aure_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_aure_stage,
                "exposure_cnt": r.exposure_cnt_aure,
                "score": r.compute_bloom_tag_score_aure(),
            }
            for r in self._qbk_aure_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "audit_recorder", "entity": "BloomTag", "rows": qbk_aure_bloom__rows}, indent=2)

@dataclass
class QuestionBankAuditRecorderDistractorStatRecord:
    """Cryptographic Audit Recorder record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_aure_stage: str = "AUTHORED"
    p_value_aure: float = 25.3
    qbk_aure_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "aure", "distractor_stat"])
    qbk_aure_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_aure(self, weight: float = 1.55) -> float:
        """Evaluate aure weighted p_value score for DistractorStat."""
        qbk_aure_distra_raw = (self.p_value_aure * weight) + 3.3
        qbk_aure_distra_clamped = max(22.0, min(193.0, qbk_aure_distra_raw))
        return round(qbk_aure_distra_clamped, 4)

    def validate_distractor_stat_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat audit_recorder invariants and p_value bounds [22.0, 193.0]."""
        qbk_aure_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_aure_distra_issues.append("QBK-aure-05: missing distractor_stat_id")
        if self.p_value_aure < 22.0 or self.p_value_aure > 193.0:
            qbk_aure_distra_issues.append(f"QBK-aure-05: p_value={self.p_value_aure} outside [22.0, 193.0]")
        if self.question_bank_aure_stage not in QBK_AUDIT_RECORDER_STATES:
            qbk_aure_distra_issues.append(f"QBK-aure-05: invalid stage {self.question_bank_aure_stage}")
        return len(qbk_aure_distra_issues) == 0, qbk_aure_distra_issues


class QuestionBankAuditRecorderDistractorStatProcessor:
    """Cryptographic Audit Recorder processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 193
    QBK_DISTRACTOR_STAT_FACTOR = 1.55

    def __init__(self):
        self._qbk_aure_distra_registry: Dict[str, QuestionBankAuditRecorderDistractorStatRecord] = {}
        self._qbk_aure_distra_audit: List[str] = []

    def upsert_distractor_stat_aure(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankAuditRecorderDistractorStatRecord:
        """Create or update DistractorStat record with p_value in audit_recorder."""
        qbk_aure_distra_rec = QuestionBankAuditRecorderDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_aure_stage=stage,
            p_value_aure=float(value),
        )
        self._qbk_aure_distra_registry[rec_id] = qbk_aure_distra_rec
        self._qbk_aure_distra_audit.append(f"QBK:aure:DistractorStat:{rec_id}={value:.2f}")
        return qbk_aure_distra_rec

    def quantiles_distractor_stat_band(self, qbk_aure_distra_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DistractorStat p_value."""
        if not qbk_aure_distra_values:
            return {"entity": "DistractorStat", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_aure_distra_sorted = sorted(round(v * self.QBK_DISTRACTOR_STAT_FACTOR + 3.3, 4) for v in qbk_aure_distra_values)
        qbk_aure_distra_k = len(qbk_aure_distra_sorted) - 1
        qbk_aure_distra_p25 = qbk_aure_distra_sorted[int(0.25 * qbk_aure_distra_k)]
        qbk_aure_distra_p50 = qbk_aure_distra_sorted[int(0.50 * qbk_aure_distra_k)]
        qbk_aure_distra_p90 = qbk_aure_distra_sorted[int(0.90 * qbk_aure_distra_k)]
        return {
            "entity": "DistractorStat",
            "metric": "p_value",
            "p25": qbk_aure_distra_p25,
            "p50": qbk_aure_distra_p50,
            "p90": qbk_aure_distra_p90,
        }

    def filter_distractor_stat_above_aure(self, min_p_value: float = 36.0) -> List[QuestionBankAuditRecorderDistractorStatRecord]:
        """Return DistractorStat records in audit_recorder where p_value_aure >= threshold."""
        return [r for r in self._qbk_aure_distra_registry.values() if r.p_value_aure >= min_p_value]

    def export_distractor_stat_snapshot_aure(self) -> str:
        """Serialize DistractorStat audit_recorder registry state as JSON snapshot."""
        qbk_aure_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_aure_stage,
                "p_value": r.p_value_aure,
                "score": r.compute_distractor_stat_score_aure(),
            }
            for r in self._qbk_aure_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "audit_recorder", "entity": "DistractorStat", "rows": qbk_aure_distra_rows}, indent=2)

@dataclass
class QuestionBankAuditRecorderDifficultyParamRecord:
    """Cryptographic Audit Recorder record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_aure_stage: str = "CALIBRATED"
    discrimination_aure: float = 11.1
    qbk_aure_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "aure", "difficulty_param"])
    qbk_aure_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_aure(self, weight: float = 1.72) -> float:
        """Evaluate aure weighted discrimination score for DifficultyParam."""
        qbk_aure_diffic_raw = (self.discrimination_aure * weight) + 3.1
        qbk_aure_diffic_clamped = max(8.0, min(72.0, qbk_aure_diffic_raw))
        return round(qbk_aure_diffic_clamped, 4)

    def validate_difficulty_param_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam audit_recorder invariants and discrimination bounds [8.0, 72.0]."""
        qbk_aure_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_aure_diffic_issues.append("QBK-aure-06: missing difficulty_param_id")
        if self.discrimination_aure < 8.0 or self.discrimination_aure > 72.0:
            qbk_aure_diffic_issues.append(f"QBK-aure-06: discrimination={self.discrimination_aure} outside [8.0, 72.0]")
        if self.question_bank_aure_stage not in QBK_AUDIT_RECORDER_STATES:
            qbk_aure_diffic_issues.append(f"QBK-aure-06: invalid stage {self.question_bank_aure_stage}")
        return len(qbk_aure_diffic_issues) == 0, qbk_aure_diffic_issues


class QuestionBankAuditRecorderDifficultyParamProcessor:
    """Cryptographic Audit Recorder processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 72
    QBK_DIFFICULTY_PARAM_FACTOR = 1.72

    def __init__(self):
        self._qbk_aure_diffic_registry: Dict[str, QuestionBankAuditRecorderDifficultyParamRecord] = {}
        self._qbk_aure_diffic_audit: List[str] = []

    def upsert_difficulty_param_aure(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankAuditRecorderDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in audit_recorder."""
        qbk_aure_diffic_rec = QuestionBankAuditRecorderDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_aure_stage=stage,
            discrimination_aure=float(value),
        )
        self._qbk_aure_diffic_registry[rec_id] = qbk_aure_diffic_rec
        self._qbk_aure_diffic_audit.append(f"QBK:aure:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_aure_diffic_rec

    def audit_difficulty_param_drift(self, qbk_aure_diffic_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DifficultyParam threshold drift and integrity digest."""
        qbk_aure_diffic_breaches = [x for x in qbk_aure_diffic_obs if x < 8.0 or x > 72.0]
        qbk_aure_diffic_digest_src = f"QBK:aure:DifficultyParam:{len(qbk_aure_diffic_obs)}:{len(qbk_aure_diffic_breaches)}"
        qbk_aure_diffic_digest = hashlib.sha256(qbk_aure_diffic_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_aure_diffic_ratio = round(len(qbk_aure_diffic_breaches) / float(len(qbk_aure_diffic_obs)), 4) if qbk_aure_diffic_obs else 0.0
        return {
            "entity": "DifficultyParam",
            "total": len(qbk_aure_diffic_obs),
            "breaches": len(qbk_aure_diffic_breaches),
            "breach_ratio": qbk_aure_diffic_ratio,
            "digest": qbk_aure_diffic_digest,
        }

    def filter_difficulty_param_above_aure(self, min_discrimination: float = 25.5) -> List[QuestionBankAuditRecorderDifficultyParamRecord]:
        """Return DifficultyParam records in audit_recorder where discrimination_aure >= threshold."""
        return [r for r in self._qbk_aure_diffic_registry.values() if r.discrimination_aure >= min_discrimination]

    def export_difficulty_param_snapshot_aure(self) -> str:
        """Serialize DifficultyParam audit_recorder registry state as JSON snapshot."""
        qbk_aure_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_aure_stage,
                "discrimination": r.discrimination_aure,
                "score": r.compute_difficulty_param_score_aure(),
            }
            for r in self._qbk_aure_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "audit_recorder", "entity": "DifficultyParam", "rows": qbk_aure_diffic_rows}, indent=2)
