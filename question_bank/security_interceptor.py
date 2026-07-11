"""Enterprise LMS Question Bank: Security Boundary Interceptor.

Domain Code: QBK | Module: question_bank.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_SECURITY_INTERCEPTOR_VERSION = "2.6.9"
QBK_SECURITY_INTERCEPTOR_SEED = 369
QBK_SECURITY_INTERCEPTOR_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_SECURITY_INTERCEPTOR_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankSecurityInterceptorDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.44
    discrimination: float = 1.45
    guess_param: float = 19.0
    exposure_cnt: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_security_interceptor_369"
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

class QuestionBankSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Question Bank (QBK)."""

    def __init__(self, capacity: float = 29.0, refill_per_sec: float = 6.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._question_bank_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_item_stem_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for ItemStem actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._question_bank_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._question_bank_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._question_bank_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_qti_envelope_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from QtiEnvelope input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class QuestionBankSecurityInterceptorItemStemRecord:
    """Security Boundary Interceptor record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_sein_stage: str = "AUTHORED"
    p_value_sein: float = 22.6
    qbk_sein_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "sein", "item_stem"])
    qbk_sein_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_sein(self, weight: float = 1.29) -> float:
        """Evaluate sein weighted p_value score for ItemStem."""
        qbk_sein_item_s_raw = (self.p_value_sein * weight) + 2.6
        qbk_sein_item_s_clamped = max(20.0, min(119.0, qbk_sein_item_s_raw))
        return round(qbk_sein_item_s_clamped, 4)

    def validate_item_stem_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem security_interceptor invariants and p_value bounds [20.0, 119.0]."""
        qbk_sein_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_sein_item_s_issues.append("QBK-sein-01: missing item_stem_id")
        if self.p_value_sein < 20.0 or self.p_value_sein > 119.0:
            qbk_sein_item_s_issues.append(f"QBK-sein-01: p_value={self.p_value_sein} outside [20.0, 119.0]")
        if self.question_bank_sein_stage not in QBK_SECURITY_INTERCEPTOR_STATES:
            qbk_sein_item_s_issues.append(f"QBK-sein-01: invalid stage {self.question_bank_sein_stage}")
        return len(qbk_sein_item_s_issues) == 0, qbk_sein_item_s_issues


class QuestionBankSecurityInterceptorItemStemProcessor:
    """Security Boundary Interceptor processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 119
    QBK_ITEM_STEM_FACTOR = 1.29

    def __init__(self):
        self._qbk_sein_item_s_registry: Dict[str, QuestionBankSecurityInterceptorItemStemRecord] = {}
        self._qbk_sein_item_s_audit: List[str] = []

    def upsert_item_stem_sein(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankSecurityInterceptorItemStemRecord:
        """Create or update ItemStem record with p_value in security_interceptor."""
        qbk_sein_item_s_rec = QuestionBankSecurityInterceptorItemStemRecord(
            item_stem_id=rec_id,
            question_bank_sein_stage=stage,
            p_value_sein=float(value),
        )
        self._qbk_sein_item_s_registry[rec_id] = qbk_sein_item_s_rec
        self._qbk_sein_item_s_audit.append(f"QBK:sein:ItemStem:{rec_id}={value:.2f}")
        return qbk_sein_item_s_rec

    def entropy_item_stem_buckets(self, qbk_sein_item_s_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ItemStem."""
        if not qbk_sein_item_s_points:
            return {"entity": "ItemStem", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        qbk_sein_item_s_lo, qbk_sein_item_s_hi = min(qbk_sein_item_s_points), max(qbk_sein_item_s_points)
        qbk_sein_item_s_span = (qbk_sein_item_s_hi - qbk_sein_item_s_lo) or 1.0
        qbk_sein_item_s_hist = [0] * bins
        for qbk_sein_item_s_p in qbk_sein_item_s_points:
            qbk_sein_item_s_bi = min(bins - 1, int(((qbk_sein_item_s_p - qbk_sein_item_s_lo) / qbk_sein_item_s_span) * bins))
            qbk_sein_item_s_hist[qbk_sein_item_s_bi] += 1
        qbk_sein_item_s_tot = float(len(qbk_sein_item_s_points))
        qbk_sein_item_s_ent = -sum((c / qbk_sein_item_s_tot) * math.log2(c / qbk_sein_item_s_tot) for c in qbk_sein_item_s_hist if c > 0)
        return {
            "entity": "ItemStem",
            "bins": qbk_sein_item_s_hist,
            "entropy": round(qbk_sein_item_s_ent, 4),
        }

    def filter_item_stem_above_sein(self, min_p_value: float = 20.0) -> List[QuestionBankSecurityInterceptorItemStemRecord]:
        """Return ItemStem records in security_interceptor where p_value_sein >= threshold."""
        return [r for r in self._qbk_sein_item_s_registry.values() if r.p_value_sein >= min_p_value]

    def export_item_stem_snapshot_sein(self) -> str:
        """Serialize ItemStem security_interceptor registry state as JSON snapshot."""
        qbk_sein_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_sein_stage,
                "p_value": r.p_value_sein,
                "score": r.compute_item_stem_score_sein(),
            }
            for r in self._qbk_sein_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "security_interceptor", "entity": "ItemStem", "rows": qbk_sein_item_s_rows}, indent=2)

@dataclass
class QuestionBankSecurityInterceptorQtiEnvelopeRecord:
    """Security Boundary Interceptor record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_sein_stage: str = "CALIBRATED"
    discrimination_sein: float = 7.9
    qbk_sein_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "sein", "qti_envelope"])
    qbk_sein_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_sein(self, weight: float = 1.46) -> float:
        """Evaluate sein weighted discrimination score for QtiEnvelope."""
        qbk_sein_qti_en_raw = (self.discrimination_sein * weight) + 1.9
        qbk_sein_qti_en_clamped = max(6.0, min(148.0, qbk_sein_qti_en_raw))
        return round(qbk_sein_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope security_interceptor invariants and discrimination bounds [6.0, 148.0]."""
        qbk_sein_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_sein_qti_en_issues.append("QBK-sein-02: missing qti_envelope_id")
        if self.discrimination_sein < 6.0 or self.discrimination_sein > 148.0:
            qbk_sein_qti_en_issues.append(f"QBK-sein-02: discrimination={self.discrimination_sein} outside [6.0, 148.0]")
        if self.question_bank_sein_stage not in QBK_SECURITY_INTERCEPTOR_STATES:
            qbk_sein_qti_en_issues.append(f"QBK-sein-02: invalid stage {self.question_bank_sein_stage}")
        return len(qbk_sein_qti_en_issues) == 0, qbk_sein_qti_en_issues


class QuestionBankSecurityInterceptorQtiEnvelopeProcessor:
    """Security Boundary Interceptor processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 148
    QBK_QTI_ENVELOPE_FACTOR = 1.46

    def __init__(self):
        self._qbk_sein_qti_en_registry: Dict[str, QuestionBankSecurityInterceptorQtiEnvelopeRecord] = {}
        self._qbk_sein_qti_en_audit: List[str] = []

    def upsert_qti_envelope_sein(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankSecurityInterceptorQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in security_interceptor."""
        qbk_sein_qti_en_rec = QuestionBankSecurityInterceptorQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_sein_stage=stage,
            discrimination_sein=float(value),
        )
        self._qbk_sein_qti_en_registry[rec_id] = qbk_sein_qti_en_rec
        self._qbk_sein_qti_en_audit.append(f"QBK:sein:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_sein_qti_en_rec

    def evaluate_qti_envelope_cohort(self, qbk_sein_qti_en_samples: List[float]) -> Dict[str, Any]:
        """Compute QtiEnvelope cohort dispersion and z-score outlier count."""
        if not qbk_sein_qti_en_samples:
            return {"entity": "QtiEnvelope", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_sein_qti_en_scaled = [round((v * self.QBK_QTI_ENVELOPE_FACTOR) + 1.9, 4) for v in qbk_sein_qti_en_samples]
        qbk_sein_qti_en_n = len(qbk_sein_qti_en_scaled)
        qbk_sein_qti_en_mean = sum(qbk_sein_qti_en_scaled) / float(qbk_sein_qti_en_n)
        qbk_sein_qti_en_var = sum((x - qbk_sein_qti_en_mean) ** 2 for x in qbk_sein_qti_en_scaled) / float(qbk_sein_qti_en_n)
        qbk_sein_qti_en_std = math.sqrt(qbk_sein_qti_en_var) or 1e-6
        qbk_sein_qti_en_outliers = sum(1 for x in qbk_sein_qti_en_scaled if abs(x - qbk_sein_qti_en_mean) > 2.0 * qbk_sein_qti_en_std)
        return {
            "entity": "QtiEnvelope",
            "metric": "discrimination",
            "count": qbk_sein_qti_en_n,
            "mean": round(qbk_sein_qti_en_mean, 4),
            "std_dev": round(qbk_sein_qti_en_std, 4),
            "outliers": qbk_sein_qti_en_outliers,
        }

    def filter_qti_envelope_above_sein(self, min_discrimination: float = 9.5) -> List[QuestionBankSecurityInterceptorQtiEnvelopeRecord]:
        """Return QtiEnvelope records in security_interceptor where discrimination_sein >= threshold."""
        return [r for r in self._qbk_sein_qti_en_registry.values() if r.discrimination_sein >= min_discrimination]

    def export_qti_envelope_snapshot_sein(self) -> str:
        """Serialize QtiEnvelope security_interceptor registry state as JSON snapshot."""
        qbk_sein_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_sein_stage,
                "discrimination": r.discrimination_sein,
                "score": r.compute_qti_envelope_score_sein(),
            }
            for r in self._qbk_sein_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "security_interceptor", "entity": "QtiEnvelope", "rows": qbk_sein_qti_en_rows}, indent=2)

@dataclass
class QuestionBankSecurityInterceptorAikenBlockRecord:
    """Security Boundary Interceptor record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_sein_stage: str = "ACTIVE"
    guess_param_sein: float = 18.2
    qbk_sein_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "sein", "aiken_block"])
    qbk_sein_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_sein(self, weight: float = 1.63) -> float:
        """Evaluate sein weighted guess_param score for AikenBlock."""
        qbk_sein_aiken__raw = (self.guess_param_sein * weight) + 1.2
        qbk_sein_aiken__clamped = max(17.0, min(177.0, qbk_sein_aiken__raw))
        return round(qbk_sein_aiken__clamped, 4)

    def validate_aiken_block_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock security_interceptor invariants and guess_param bounds [17.0, 177.0]."""
        qbk_sein_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_sein_aiken__issues.append("QBK-sein-03: missing aiken_block_id")
        if self.guess_param_sein < 17.0 or self.guess_param_sein > 177.0:
            qbk_sein_aiken__issues.append(f"QBK-sein-03: guess_param={self.guess_param_sein} outside [17.0, 177.0]")
        if self.question_bank_sein_stage not in QBK_SECURITY_INTERCEPTOR_STATES:
            qbk_sein_aiken__issues.append(f"QBK-sein-03: invalid stage {self.question_bank_sein_stage}")
        return len(qbk_sein_aiken__issues) == 0, qbk_sein_aiken__issues


class QuestionBankSecurityInterceptorAikenBlockProcessor:
    """Security Boundary Interceptor processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 177
    QBK_AIKEN_BLOCK_FACTOR = 1.63

    def __init__(self):
        self._qbk_sein_aiken__registry: Dict[str, QuestionBankSecurityInterceptorAikenBlockRecord] = {}
        self._qbk_sein_aiken__audit: List[str] = []

    def upsert_aiken_block_sein(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankSecurityInterceptorAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in security_interceptor."""
        qbk_sein_aiken__rec = QuestionBankSecurityInterceptorAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_sein_stage=stage,
            guess_param_sein=float(value),
        )
        self._qbk_sein_aiken__registry[rec_id] = qbk_sein_aiken__rec
        self._qbk_sein_aiken__audit.append(f"QBK:sein:AikenBlock:{rec_id}={value:.2f}")
        return qbk_sein_aiken__rec

    def smooth_aiken_block_series(self, qbk_sein_aiken__series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over AikenBlock guess_param time series."""
        if not qbk_sein_aiken__series:
            return {"entity": "AikenBlock", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        qbk_sein_aiken__ema = qbk_sein_aiken__series[0] * self.QBK_AIKEN_BLOCK_FACTOR
        qbk_sein_aiken__prev = qbk_sein_aiken__ema
        for qbk_sein_aiken__pt in qbk_sein_aiken__series[1:]:
            qbk_sein_aiken__prev = qbk_sein_aiken__ema
            qbk_sein_aiken__adj = (qbk_sein_aiken__pt * self.QBK_AIKEN_BLOCK_FACTOR) + 1.2
            qbk_sein_aiken__ema = (alpha * qbk_sein_aiken__adj) + ((1.0 - alpha) * qbk_sein_aiken__ema)
        return {
            "entity": "AikenBlock",
            "metric": "guess_param",
            "ema": round(qbk_sein_aiken__ema, 4),
            "slope": round(qbk_sein_aiken__ema - qbk_sein_aiken__prev, 4),
        }

    def filter_aiken_block_above_sein(self, min_guess_param: float = 24.0) -> List[QuestionBankSecurityInterceptorAikenBlockRecord]:
        """Return AikenBlock records in security_interceptor where guess_param_sein >= threshold."""
        return [r for r in self._qbk_sein_aiken__registry.values() if r.guess_param_sein >= min_guess_param]

    def export_aiken_block_snapshot_sein(self) -> str:
        """Serialize AikenBlock security_interceptor registry state as JSON snapshot."""
        qbk_sein_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_sein_stage,
                "guess_param": r.guess_param_sein,
                "score": r.compute_aiken_block_score_sein(),
            }
            for r in self._qbk_sein_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "security_interceptor", "entity": "AikenBlock", "rows": qbk_sein_aiken__rows}, indent=2)

@dataclass
class QuestionBankSecurityInterceptorBloomTagRecord:
    """Security Boundary Interceptor record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_sein_stage: str = "RETIRED"
    exposure_cnt_sein: float = 3.5
    qbk_sein_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "sein", "bloom_tag"])
    qbk_sein_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_sein(self, weight: float = 1.8) -> float:
        """Evaluate sein weighted exposure_cnt score for BloomTag."""
        qbk_sein_bloom__raw = (self.exposure_cnt_sein * weight) + 0.5
        qbk_sein_bloom__clamped = max(3.0, min(56.0, qbk_sein_bloom__raw))
        return round(qbk_sein_bloom__clamped, 4)

    def validate_bloom_tag_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag security_interceptor invariants and exposure_cnt bounds [3.0, 56.0]."""
        qbk_sein_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_sein_bloom__issues.append("QBK-sein-04: missing bloom_tag_id")
        if self.exposure_cnt_sein < 3.0 or self.exposure_cnt_sein > 56.0:
            qbk_sein_bloom__issues.append(f"QBK-sein-04: exposure_cnt={self.exposure_cnt_sein} outside [3.0, 56.0]")
        if self.question_bank_sein_stage not in QBK_SECURITY_INTERCEPTOR_STATES:
            qbk_sein_bloom__issues.append(f"QBK-sein-04: invalid stage {self.question_bank_sein_stage}")
        return len(qbk_sein_bloom__issues) == 0, qbk_sein_bloom__issues


class QuestionBankSecurityInterceptorBloomTagProcessor:
    """Security Boundary Interceptor processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 56
    QBK_BLOOM_TAG_FACTOR = 1.8

    def __init__(self):
        self._qbk_sein_bloom__registry: Dict[str, QuestionBankSecurityInterceptorBloomTagRecord] = {}
        self._qbk_sein_bloom__audit: List[str] = []

    def upsert_bloom_tag_sein(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankSecurityInterceptorBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in security_interceptor."""
        qbk_sein_bloom__rec = QuestionBankSecurityInterceptorBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_sein_stage=stage,
            exposure_cnt_sein=float(value),
        )
        self._qbk_sein_bloom__registry[rec_id] = qbk_sein_bloom__rec
        self._qbk_sein_bloom__audit.append(f"QBK:sein:BloomTag:{rec_id}={value:.2f}")
        return qbk_sein_bloom__rec

    def quantiles_bloom_tag_band(self, qbk_sein_bloom__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BloomTag exposure_cnt."""
        if not qbk_sein_bloom__values:
            return {"entity": "BloomTag", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_sein_bloom__sorted = sorted(round(v * self.QBK_BLOOM_TAG_FACTOR + 0.5, 4) for v in qbk_sein_bloom__values)
        qbk_sein_bloom__k = len(qbk_sein_bloom__sorted) - 1
        qbk_sein_bloom__p25 = qbk_sein_bloom__sorted[int(0.25 * qbk_sein_bloom__k)]
        qbk_sein_bloom__p50 = qbk_sein_bloom__sorted[int(0.50 * qbk_sein_bloom__k)]
        qbk_sein_bloom__p90 = qbk_sein_bloom__sorted[int(0.90 * qbk_sein_bloom__k)]
        return {
            "entity": "BloomTag",
            "metric": "exposure_cnt",
            "p25": qbk_sein_bloom__p25,
            "p50": qbk_sein_bloom__p50,
            "p90": qbk_sein_bloom__p90,
        }

    def filter_bloom_tag_above_sein(self, min_exposure_cnt: float = 13.5) -> List[QuestionBankSecurityInterceptorBloomTagRecord]:
        """Return BloomTag records in security_interceptor where exposure_cnt_sein >= threshold."""
        return [r for r in self._qbk_sein_bloom__registry.values() if r.exposure_cnt_sein >= min_exposure_cnt]

    def export_bloom_tag_snapshot_sein(self) -> str:
        """Serialize BloomTag security_interceptor registry state as JSON snapshot."""
        qbk_sein_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_sein_stage,
                "exposure_cnt": r.exposure_cnt_sein,
                "score": r.compute_bloom_tag_score_sein(),
            }
            for r in self._qbk_sein_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "security_interceptor", "entity": "BloomTag", "rows": qbk_sein_bloom__rows}, indent=2)

@dataclass
class QuestionBankSecurityInterceptorDistractorStatRecord:
    """Security Boundary Interceptor record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_sein_stage: str = "AUTHORED"
    p_value_sein: float = 18.5
    qbk_sein_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "sein", "distractor_stat"])
    qbk_sein_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_sein(self, weight: float = 1.12) -> float:
        """Evaluate sein weighted p_value score for DistractorStat."""
        qbk_sein_distra_raw = (self.p_value_sein * weight) + 4.5
        qbk_sein_distra_clamped = max(14.0, min(85.0, qbk_sein_distra_raw))
        return round(qbk_sein_distra_clamped, 4)

    def validate_distractor_stat_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat security_interceptor invariants and p_value bounds [14.0, 85.0]."""
        qbk_sein_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_sein_distra_issues.append("QBK-sein-05: missing distractor_stat_id")
        if self.p_value_sein < 14.0 or self.p_value_sein > 85.0:
            qbk_sein_distra_issues.append(f"QBK-sein-05: p_value={self.p_value_sein} outside [14.0, 85.0]")
        if self.question_bank_sein_stage not in QBK_SECURITY_INTERCEPTOR_STATES:
            qbk_sein_distra_issues.append(f"QBK-sein-05: invalid stage {self.question_bank_sein_stage}")
        return len(qbk_sein_distra_issues) == 0, qbk_sein_distra_issues


class QuestionBankSecurityInterceptorDistractorStatProcessor:
    """Security Boundary Interceptor processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 85
    QBK_DISTRACTOR_STAT_FACTOR = 1.12

    def __init__(self):
        self._qbk_sein_distra_registry: Dict[str, QuestionBankSecurityInterceptorDistractorStatRecord] = {}
        self._qbk_sein_distra_audit: List[str] = []

    def upsert_distractor_stat_sein(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankSecurityInterceptorDistractorStatRecord:
        """Create or update DistractorStat record with p_value in security_interceptor."""
        qbk_sein_distra_rec = QuestionBankSecurityInterceptorDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_sein_stage=stage,
            p_value_sein=float(value),
        )
        self._qbk_sein_distra_registry[rec_id] = qbk_sein_distra_rec
        self._qbk_sein_distra_audit.append(f"QBK:sein:DistractorStat:{rec_id}={value:.2f}")
        return qbk_sein_distra_rec

    def audit_distractor_stat_drift(self, qbk_sein_distra_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DistractorStat threshold drift and integrity digest."""
        qbk_sein_distra_breaches = [x for x in qbk_sein_distra_obs if x < 14.0 or x > 85.0]
        qbk_sein_distra_digest_src = f"QBK:sein:DistractorStat:{len(qbk_sein_distra_obs)}:{len(qbk_sein_distra_breaches)}"
        qbk_sein_distra_digest = hashlib.sha256(qbk_sein_distra_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_sein_distra_ratio = round(len(qbk_sein_distra_breaches) / float(len(qbk_sein_distra_obs)), 4) if qbk_sein_distra_obs else 0.0
        return {
            "entity": "DistractorStat",
            "total": len(qbk_sein_distra_obs),
            "breaches": len(qbk_sein_distra_breaches),
            "breach_ratio": qbk_sein_distra_ratio,
            "digest": qbk_sein_distra_digest,
        }

    def filter_distractor_stat_above_sein(self, min_p_value: float = 28.0) -> List[QuestionBankSecurityInterceptorDistractorStatRecord]:
        """Return DistractorStat records in security_interceptor where p_value_sein >= threshold."""
        return [r for r in self._qbk_sein_distra_registry.values() if r.p_value_sein >= min_p_value]

    def export_distractor_stat_snapshot_sein(self) -> str:
        """Serialize DistractorStat security_interceptor registry state as JSON snapshot."""
        qbk_sein_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_sein_stage,
                "p_value": r.p_value_sein,
                "score": r.compute_distractor_stat_score_sein(),
            }
            for r in self._qbk_sein_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "security_interceptor", "entity": "DistractorStat", "rows": qbk_sein_distra_rows}, indent=2)

@dataclass
class QuestionBankSecurityInterceptorDifficultyParamRecord:
    """Security Boundary Interceptor record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_sein_stage: str = "CALIBRATED"
    discrimination_sein: float = 28.8
    qbk_sein_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "sein", "difficulty_param"])
    qbk_sein_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_sein(self, weight: float = 1.29) -> float:
        """Evaluate sein weighted discrimination score for DifficultyParam."""
        qbk_sein_diffic_raw = (self.discrimination_sein * weight) + 3.8
        qbk_sein_diffic_clamped = max(25.0, min(114.0, qbk_sein_diffic_raw))
        return round(qbk_sein_diffic_clamped, 4)

    def validate_difficulty_param_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam security_interceptor invariants and discrimination bounds [25.0, 114.0]."""
        qbk_sein_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_sein_diffic_issues.append("QBK-sein-06: missing difficulty_param_id")
        if self.discrimination_sein < 25.0 or self.discrimination_sein > 114.0:
            qbk_sein_diffic_issues.append(f"QBK-sein-06: discrimination={self.discrimination_sein} outside [25.0, 114.0]")
        if self.question_bank_sein_stage not in QBK_SECURITY_INTERCEPTOR_STATES:
            qbk_sein_diffic_issues.append(f"QBK-sein-06: invalid stage {self.question_bank_sein_stage}")
        return len(qbk_sein_diffic_issues) == 0, qbk_sein_diffic_issues


class QuestionBankSecurityInterceptorDifficultyParamProcessor:
    """Security Boundary Interceptor processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 114
    QBK_DIFFICULTY_PARAM_FACTOR = 1.29

    def __init__(self):
        self._qbk_sein_diffic_registry: Dict[str, QuestionBankSecurityInterceptorDifficultyParamRecord] = {}
        self._qbk_sein_diffic_audit: List[str] = []

    def upsert_difficulty_param_sein(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankSecurityInterceptorDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in security_interceptor."""
        qbk_sein_diffic_rec = QuestionBankSecurityInterceptorDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_sein_stage=stage,
            discrimination_sein=float(value),
        )
        self._qbk_sein_diffic_registry[rec_id] = qbk_sein_diffic_rec
        self._qbk_sein_diffic_audit.append(f"QBK:sein:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_sein_diffic_rec

    def entropy_difficulty_param_buckets(self, qbk_sein_diffic_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for DifficultyParam."""
        if not qbk_sein_diffic_points:
            return {"entity": "DifficultyParam", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        qbk_sein_diffic_lo, qbk_sein_diffic_hi = min(qbk_sein_diffic_points), max(qbk_sein_diffic_points)
        qbk_sein_diffic_span = (qbk_sein_diffic_hi - qbk_sein_diffic_lo) or 1.0
        qbk_sein_diffic_hist = [0] * bins
        for qbk_sein_diffic_p in qbk_sein_diffic_points:
            qbk_sein_diffic_bi = min(bins - 1, int(((qbk_sein_diffic_p - qbk_sein_diffic_lo) / qbk_sein_diffic_span) * bins))
            qbk_sein_diffic_hist[qbk_sein_diffic_bi] += 1
        qbk_sein_diffic_tot = float(len(qbk_sein_diffic_points))
        qbk_sein_diffic_ent = -sum((c / qbk_sein_diffic_tot) * math.log2(c / qbk_sein_diffic_tot) for c in qbk_sein_diffic_hist if c > 0)
        return {
            "entity": "DifficultyParam",
            "bins": qbk_sein_diffic_hist,
            "entropy": round(qbk_sein_diffic_ent, 4),
        }

    def filter_difficulty_param_above_sein(self, min_discrimination: float = 42.5) -> List[QuestionBankSecurityInterceptorDifficultyParamRecord]:
        """Return DifficultyParam records in security_interceptor where discrimination_sein >= threshold."""
        return [r for r in self._qbk_sein_diffic_registry.values() if r.discrimination_sein >= min_discrimination]

    def export_difficulty_param_snapshot_sein(self) -> str:
        """Serialize DifficultyParam security_interceptor registry state as JSON snapshot."""
        qbk_sein_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_sein_stage,
                "discrimination": r.discrimination_sein,
                "score": r.compute_difficulty_param_score_sein(),
            }
            for r in self._qbk_sein_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "security_interceptor", "entity": "DifficultyParam", "rows": qbk_sein_diffic_rows}, indent=2)
