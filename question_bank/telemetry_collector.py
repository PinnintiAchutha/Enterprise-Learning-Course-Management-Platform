"""Enterprise LMS Question Bank: Performance Telemetry Collector.

Domain Code: QBK | Module: question_bank.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_TELEMETRY_COLLECTOR_VERSION = "2.6.5"
QBK_TELEMETRY_COLLECTOR_SEED = 355
QBK_TELEMETRY_COLLECTOR_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_TELEMETRY_COLLECTOR_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankTelemetryCollectorDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.3
    discrimination: float = 2.25
    guess_param: float = 95.0
    exposure_cnt: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_telemetry_collector_355"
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

class QuestionBankTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Question Bank (QBK)."""

    def __init__(self, window_limit: int = 255):
        self.window_limit = window_limit
        self._question_bank_samples: Dict[str, List[float]] = defaultdict(list)
        self._question_bank_counters: Dict[str, int] = defaultdict(int)

    def record_item_stem_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._question_bank_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._question_bank_counters[operation] += 1

    def percentiles_qti_envelope(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for QtiEnvelope."""
        vals = sorted(self._question_bank_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class QuestionBankTelemetryCollectorItemStemRecord:
    """Performance Telemetry Collector record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_teco_stage: str = "AUTHORED"
    p_value_teco: float = 9.1
    qbk_teco_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "teco", "item_stem"])
    qbk_teco_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_teco(self, weight: float = 1.15) -> float:
        """Evaluate teco weighted p_value score for ItemStem."""
        qbk_teco_item_s_raw = (self.p_value_teco * weight) + 3.1
        qbk_teco_item_s_clamped = max(6.0, min(105.0, qbk_teco_item_s_raw))
        return round(qbk_teco_item_s_clamped, 4)

    def validate_item_stem_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem telemetry_collector invariants and p_value bounds [6.0, 105.0]."""
        qbk_teco_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_teco_item_s_issues.append("QBK-teco-01: missing item_stem_id")
        if self.p_value_teco < 6.0 or self.p_value_teco > 105.0:
            qbk_teco_item_s_issues.append(f"QBK-teco-01: p_value={self.p_value_teco} outside [6.0, 105.0]")
        if self.question_bank_teco_stage not in QBK_TELEMETRY_COLLECTOR_STATES:
            qbk_teco_item_s_issues.append(f"QBK-teco-01: invalid stage {self.question_bank_teco_stage}")
        return len(qbk_teco_item_s_issues) == 0, qbk_teco_item_s_issues


class QuestionBankTelemetryCollectorItemStemProcessor:
    """Performance Telemetry Collector processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 105
    QBK_ITEM_STEM_FACTOR = 1.15

    def __init__(self):
        self._qbk_teco_item_s_registry: Dict[str, QuestionBankTelemetryCollectorItemStemRecord] = {}
        self._qbk_teco_item_s_audit: List[str] = []

    def upsert_item_stem_teco(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankTelemetryCollectorItemStemRecord:
        """Create or update ItemStem record with p_value in telemetry_collector."""
        qbk_teco_item_s_rec = QuestionBankTelemetryCollectorItemStemRecord(
            item_stem_id=rec_id,
            question_bank_teco_stage=stage,
            p_value_teco=float(value),
        )
        self._qbk_teco_item_s_registry[rec_id] = qbk_teco_item_s_rec
        self._qbk_teco_item_s_audit.append(f"QBK:teco:ItemStem:{rec_id}={value:.2f}")
        return qbk_teco_item_s_rec

    def quantiles_item_stem_band(self, qbk_teco_item_s_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ItemStem p_value."""
        if not qbk_teco_item_s_values:
            return {"entity": "ItemStem", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_teco_item_s_sorted = sorted(round(v * self.QBK_ITEM_STEM_FACTOR + 3.1, 4) for v in qbk_teco_item_s_values)
        qbk_teco_item_s_k = len(qbk_teco_item_s_sorted) - 1
        qbk_teco_item_s_p25 = qbk_teco_item_s_sorted[int(0.25 * qbk_teco_item_s_k)]
        qbk_teco_item_s_p50 = qbk_teco_item_s_sorted[int(0.50 * qbk_teco_item_s_k)]
        qbk_teco_item_s_p90 = qbk_teco_item_s_sorted[int(0.90 * qbk_teco_item_s_k)]
        return {
            "entity": "ItemStem",
            "metric": "p_value",
            "p25": qbk_teco_item_s_p25,
            "p50": qbk_teco_item_s_p50,
            "p90": qbk_teco_item_s_p90,
        }

    def filter_item_stem_above_teco(self, min_p_value: float = 6.0) -> List[QuestionBankTelemetryCollectorItemStemRecord]:
        """Return ItemStem records in telemetry_collector where p_value_teco >= threshold."""
        return [r for r in self._qbk_teco_item_s_registry.values() if r.p_value_teco >= min_p_value]

    def export_item_stem_snapshot_teco(self) -> str:
        """Serialize ItemStem telemetry_collector registry state as JSON snapshot."""
        qbk_teco_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_teco_stage,
                "p_value": r.p_value_teco,
                "score": r.compute_item_stem_score_teco(),
            }
            for r in self._qbk_teco_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "telemetry_collector", "entity": "ItemStem", "rows": qbk_teco_item_s_rows}, indent=2)

@dataclass
class QuestionBankTelemetryCollectorQtiEnvelopeRecord:
    """Performance Telemetry Collector record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_teco_stage: str = "CALIBRATED"
    discrimination_teco: float = 18.0
    qbk_teco_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "teco", "qti_envelope"])
    qbk_teco_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_teco(self, weight: float = 1.32) -> float:
        """Evaluate teco weighted discrimination score for QtiEnvelope."""
        qbk_teco_qti_en_raw = (self.discrimination_teco * weight) + 1.0
        qbk_teco_qti_en_clamped = max(17.0, min(134.0, qbk_teco_qti_en_raw))
        return round(qbk_teco_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope telemetry_collector invariants and discrimination bounds [17.0, 134.0]."""
        qbk_teco_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_teco_qti_en_issues.append("QBK-teco-02: missing qti_envelope_id")
        if self.discrimination_teco < 17.0 or self.discrimination_teco > 134.0:
            qbk_teco_qti_en_issues.append(f"QBK-teco-02: discrimination={self.discrimination_teco} outside [17.0, 134.0]")
        if self.question_bank_teco_stage not in QBK_TELEMETRY_COLLECTOR_STATES:
            qbk_teco_qti_en_issues.append(f"QBK-teco-02: invalid stage {self.question_bank_teco_stage}")
        return len(qbk_teco_qti_en_issues) == 0, qbk_teco_qti_en_issues


class QuestionBankTelemetryCollectorQtiEnvelopeProcessor:
    """Performance Telemetry Collector processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 134
    QBK_QTI_ENVELOPE_FACTOR = 1.32

    def __init__(self):
        self._qbk_teco_qti_en_registry: Dict[str, QuestionBankTelemetryCollectorQtiEnvelopeRecord] = {}
        self._qbk_teco_qti_en_audit: List[str] = []

    def upsert_qti_envelope_teco(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankTelemetryCollectorQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in telemetry_collector."""
        qbk_teco_qti_en_rec = QuestionBankTelemetryCollectorQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_teco_stage=stage,
            discrimination_teco=float(value),
        )
        self._qbk_teco_qti_en_registry[rec_id] = qbk_teco_qti_en_rec
        self._qbk_teco_qti_en_audit.append(f"QBK:teco:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_teco_qti_en_rec

    def audit_qti_envelope_drift(self, qbk_teco_qti_en_obs: List[float]) -> Dict[str, Any]:
        """Evaluate QtiEnvelope threshold drift and integrity digest."""
        qbk_teco_qti_en_breaches = [x for x in qbk_teco_qti_en_obs if x < 17.0 or x > 134.0]
        qbk_teco_qti_en_digest_src = f"QBK:teco:QtiEnvelope:{len(qbk_teco_qti_en_obs)}:{len(qbk_teco_qti_en_breaches)}"
        qbk_teco_qti_en_digest = hashlib.sha256(qbk_teco_qti_en_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_teco_qti_en_ratio = round(len(qbk_teco_qti_en_breaches) / float(len(qbk_teco_qti_en_obs)), 4) if qbk_teco_qti_en_obs else 0.0
        return {
            "entity": "QtiEnvelope",
            "total": len(qbk_teco_qti_en_obs),
            "breaches": len(qbk_teco_qti_en_breaches),
            "breach_ratio": qbk_teco_qti_en_ratio,
            "digest": qbk_teco_qti_en_digest,
        }

    def filter_qti_envelope_above_teco(self, min_discrimination: float = 20.5) -> List[QuestionBankTelemetryCollectorQtiEnvelopeRecord]:
        """Return QtiEnvelope records in telemetry_collector where discrimination_teco >= threshold."""
        return [r for r in self._qbk_teco_qti_en_registry.values() if r.discrimination_teco >= min_discrimination]

    def export_qti_envelope_snapshot_teco(self) -> str:
        """Serialize QtiEnvelope telemetry_collector registry state as JSON snapshot."""
        qbk_teco_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_teco_stage,
                "discrimination": r.discrimination_teco,
                "score": r.compute_qti_envelope_score_teco(),
            }
            for r in self._qbk_teco_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "telemetry_collector", "entity": "QtiEnvelope", "rows": qbk_teco_qti_en_rows}, indent=2)

@dataclass
class QuestionBankTelemetryCollectorAikenBlockRecord:
    """Performance Telemetry Collector record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_teco_stage: str = "ACTIVE"
    guess_param_teco: float = 6.6
    qbk_teco_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "teco", "aiken_block"])
    qbk_teco_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_teco(self, weight: float = 1.49) -> float:
        """Evaluate teco weighted guess_param score for AikenBlock."""
        qbk_teco_aiken__raw = (self.guess_param_teco * weight) + 3.6
        qbk_teco_aiken__clamped = max(3.0, min(163.0, qbk_teco_aiken__raw))
        return round(qbk_teco_aiken__clamped, 4)

    def validate_aiken_block_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock telemetry_collector invariants and guess_param bounds [3.0, 163.0]."""
        qbk_teco_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_teco_aiken__issues.append("QBK-teco-03: missing aiken_block_id")
        if self.guess_param_teco < 3.0 or self.guess_param_teco > 163.0:
            qbk_teco_aiken__issues.append(f"QBK-teco-03: guess_param={self.guess_param_teco} outside [3.0, 163.0]")
        if self.question_bank_teco_stage not in QBK_TELEMETRY_COLLECTOR_STATES:
            qbk_teco_aiken__issues.append(f"QBK-teco-03: invalid stage {self.question_bank_teco_stage}")
        return len(qbk_teco_aiken__issues) == 0, qbk_teco_aiken__issues


class QuestionBankTelemetryCollectorAikenBlockProcessor:
    """Performance Telemetry Collector processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 163
    QBK_AIKEN_BLOCK_FACTOR = 1.49

    def __init__(self):
        self._qbk_teco_aiken__registry: Dict[str, QuestionBankTelemetryCollectorAikenBlockRecord] = {}
        self._qbk_teco_aiken__audit: List[str] = []

    def upsert_aiken_block_teco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankTelemetryCollectorAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in telemetry_collector."""
        qbk_teco_aiken__rec = QuestionBankTelemetryCollectorAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_teco_stage=stage,
            guess_param_teco=float(value),
        )
        self._qbk_teco_aiken__registry[rec_id] = qbk_teco_aiken__rec
        self._qbk_teco_aiken__audit.append(f"QBK:teco:AikenBlock:{rec_id}={value:.2f}")
        return qbk_teco_aiken__rec

    def entropy_aiken_block_buckets(self, qbk_teco_aiken__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for AikenBlock."""
        if not qbk_teco_aiken__points:
            return {"entity": "AikenBlock", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        qbk_teco_aiken__lo, qbk_teco_aiken__hi = min(qbk_teco_aiken__points), max(qbk_teco_aiken__points)
        qbk_teco_aiken__span = (qbk_teco_aiken__hi - qbk_teco_aiken__lo) or 1.0
        qbk_teco_aiken__hist = [0] * bins
        for qbk_teco_aiken__p in qbk_teco_aiken__points:
            qbk_teco_aiken__bi = min(bins - 1, int(((qbk_teco_aiken__p - qbk_teco_aiken__lo) / qbk_teco_aiken__span) * bins))
            qbk_teco_aiken__hist[qbk_teco_aiken__bi] += 1
        qbk_teco_aiken__tot = float(len(qbk_teco_aiken__points))
        qbk_teco_aiken__ent = -sum((c / qbk_teco_aiken__tot) * math.log2(c / qbk_teco_aiken__tot) for c in qbk_teco_aiken__hist if c > 0)
        return {
            "entity": "AikenBlock",
            "bins": qbk_teco_aiken__hist,
            "entropy": round(qbk_teco_aiken__ent, 4),
        }

    def filter_aiken_block_above_teco(self, min_guess_param: float = 10.0) -> List[QuestionBankTelemetryCollectorAikenBlockRecord]:
        """Return AikenBlock records in telemetry_collector where guess_param_teco >= threshold."""
        return [r for r in self._qbk_teco_aiken__registry.values() if r.guess_param_teco >= min_guess_param]

    def export_aiken_block_snapshot_teco(self) -> str:
        """Serialize AikenBlock telemetry_collector registry state as JSON snapshot."""
        qbk_teco_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_teco_stage,
                "guess_param": r.guess_param_teco,
                "score": r.compute_aiken_block_score_teco(),
            }
            for r in self._qbk_teco_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "telemetry_collector", "entity": "AikenBlock", "rows": qbk_teco_aiken__rows}, indent=2)

@dataclass
class QuestionBankTelemetryCollectorBloomTagRecord:
    """Performance Telemetry Collector record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_teco_stage: str = "RETIRED"
    exposure_cnt_teco: float = 15.5
    qbk_teco_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "teco", "bloom_tag"])
    qbk_teco_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_teco(self, weight: float = 1.66) -> float:
        """Evaluate teco weighted exposure_cnt score for BloomTag."""
        qbk_teco_bloom__raw = (self.exposure_cnt_teco * weight) + 1.5
        qbk_teco_bloom__clamped = max(14.0, min(192.0, qbk_teco_bloom__raw))
        return round(qbk_teco_bloom__clamped, 4)

    def validate_bloom_tag_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag telemetry_collector invariants and exposure_cnt bounds [14.0, 192.0]."""
        qbk_teco_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_teco_bloom__issues.append("QBK-teco-04: missing bloom_tag_id")
        if self.exposure_cnt_teco < 14.0 or self.exposure_cnt_teco > 192.0:
            qbk_teco_bloom__issues.append(f"QBK-teco-04: exposure_cnt={self.exposure_cnt_teco} outside [14.0, 192.0]")
        if self.question_bank_teco_stage not in QBK_TELEMETRY_COLLECTOR_STATES:
            qbk_teco_bloom__issues.append(f"QBK-teco-04: invalid stage {self.question_bank_teco_stage}")
        return len(qbk_teco_bloom__issues) == 0, qbk_teco_bloom__issues


class QuestionBankTelemetryCollectorBloomTagProcessor:
    """Performance Telemetry Collector processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 192
    QBK_BLOOM_TAG_FACTOR = 1.66

    def __init__(self):
        self._qbk_teco_bloom__registry: Dict[str, QuestionBankTelemetryCollectorBloomTagRecord] = {}
        self._qbk_teco_bloom__audit: List[str] = []

    def upsert_bloom_tag_teco(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankTelemetryCollectorBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in telemetry_collector."""
        qbk_teco_bloom__rec = QuestionBankTelemetryCollectorBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_teco_stage=stage,
            exposure_cnt_teco=float(value),
        )
        self._qbk_teco_bloom__registry[rec_id] = qbk_teco_bloom__rec
        self._qbk_teco_bloom__audit.append(f"QBK:teco:BloomTag:{rec_id}={value:.2f}")
        return qbk_teco_bloom__rec

    def evaluate_bloom_tag_cohort(self, qbk_teco_bloom__samples: List[float]) -> Dict[str, Any]:
        """Compute BloomTag cohort dispersion and z-score outlier count."""
        if not qbk_teco_bloom__samples:
            return {"entity": "BloomTag", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_teco_bloom__scaled = [round((v * self.QBK_BLOOM_TAG_FACTOR) + 1.5, 4) for v in qbk_teco_bloom__samples]
        qbk_teco_bloom__n = len(qbk_teco_bloom__scaled)
        qbk_teco_bloom__mean = sum(qbk_teco_bloom__scaled) / float(qbk_teco_bloom__n)
        qbk_teco_bloom__var = sum((x - qbk_teco_bloom__mean) ** 2 for x in qbk_teco_bloom__scaled) / float(qbk_teco_bloom__n)
        qbk_teco_bloom__std = math.sqrt(qbk_teco_bloom__var) or 1e-6
        qbk_teco_bloom__outliers = sum(1 for x in qbk_teco_bloom__scaled if abs(x - qbk_teco_bloom__mean) > 2.0 * qbk_teco_bloom__std)
        return {
            "entity": "BloomTag",
            "metric": "exposure_cnt",
            "count": qbk_teco_bloom__n,
            "mean": round(qbk_teco_bloom__mean, 4),
            "std_dev": round(qbk_teco_bloom__std, 4),
            "outliers": qbk_teco_bloom__outliers,
        }

    def filter_bloom_tag_above_teco(self, min_exposure_cnt: float = 24.5) -> List[QuestionBankTelemetryCollectorBloomTagRecord]:
        """Return BloomTag records in telemetry_collector where exposure_cnt_teco >= threshold."""
        return [r for r in self._qbk_teco_bloom__registry.values() if r.exposure_cnt_teco >= min_exposure_cnt]

    def export_bloom_tag_snapshot_teco(self) -> str:
        """Serialize BloomTag telemetry_collector registry state as JSON snapshot."""
        qbk_teco_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_teco_stage,
                "exposure_cnt": r.exposure_cnt_teco,
                "score": r.compute_bloom_tag_score_teco(),
            }
            for r in self._qbk_teco_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "telemetry_collector", "entity": "BloomTag", "rows": qbk_teco_bloom__rows}, indent=2)

@dataclass
class QuestionBankTelemetryCollectorDistractorStatRecord:
    """Performance Telemetry Collector record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_teco_stage: str = "AUTHORED"
    p_value_teco: float = 29.1
    qbk_teco_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "teco", "distractor_stat"])
    qbk_teco_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_teco(self, weight: float = 1.83) -> float:
        """Evaluate teco weighted p_value score for DistractorStat."""
        qbk_teco_distra_raw = (self.p_value_teco * weight) + 4.1
        qbk_teco_distra_clamped = max(25.0, min(71.0, qbk_teco_distra_raw))
        return round(qbk_teco_distra_clamped, 4)

    def validate_distractor_stat_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat telemetry_collector invariants and p_value bounds [25.0, 71.0]."""
        qbk_teco_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_teco_distra_issues.append("QBK-teco-05: missing distractor_stat_id")
        if self.p_value_teco < 25.0 or self.p_value_teco > 71.0:
            qbk_teco_distra_issues.append(f"QBK-teco-05: p_value={self.p_value_teco} outside [25.0, 71.0]")
        if self.question_bank_teco_stage not in QBK_TELEMETRY_COLLECTOR_STATES:
            qbk_teco_distra_issues.append(f"QBK-teco-05: invalid stage {self.question_bank_teco_stage}")
        return len(qbk_teco_distra_issues) == 0, qbk_teco_distra_issues


class QuestionBankTelemetryCollectorDistractorStatProcessor:
    """Performance Telemetry Collector processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 71
    QBK_DISTRACTOR_STAT_FACTOR = 1.83

    def __init__(self):
        self._qbk_teco_distra_registry: Dict[str, QuestionBankTelemetryCollectorDistractorStatRecord] = {}
        self._qbk_teco_distra_audit: List[str] = []

    def upsert_distractor_stat_teco(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankTelemetryCollectorDistractorStatRecord:
        """Create or update DistractorStat record with p_value in telemetry_collector."""
        qbk_teco_distra_rec = QuestionBankTelemetryCollectorDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_teco_stage=stage,
            p_value_teco=float(value),
        )
        self._qbk_teco_distra_registry[rec_id] = qbk_teco_distra_rec
        self._qbk_teco_distra_audit.append(f"QBK:teco:DistractorStat:{rec_id}={value:.2f}")
        return qbk_teco_distra_rec

    def smooth_distractor_stat_series(self, qbk_teco_distra_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over DistractorStat p_value time series."""
        if not qbk_teco_distra_series:
            return {"entity": "DistractorStat", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        qbk_teco_distra_ema = qbk_teco_distra_series[0] * self.QBK_DISTRACTOR_STAT_FACTOR
        qbk_teco_distra_prev = qbk_teco_distra_ema
        for qbk_teco_distra_pt in qbk_teco_distra_series[1:]:
            qbk_teco_distra_prev = qbk_teco_distra_ema
            qbk_teco_distra_adj = (qbk_teco_distra_pt * self.QBK_DISTRACTOR_STAT_FACTOR) + 4.1
            qbk_teco_distra_ema = (alpha * qbk_teco_distra_adj) + ((1.0 - alpha) * qbk_teco_distra_ema)
        return {
            "entity": "DistractorStat",
            "metric": "p_value",
            "ema": round(qbk_teco_distra_ema, 4),
            "slope": round(qbk_teco_distra_ema - qbk_teco_distra_prev, 4),
        }

    def filter_distractor_stat_above_teco(self, min_p_value: float = 39.0) -> List[QuestionBankTelemetryCollectorDistractorStatRecord]:
        """Return DistractorStat records in telemetry_collector where p_value_teco >= threshold."""
        return [r for r in self._qbk_teco_distra_registry.values() if r.p_value_teco >= min_p_value]

    def export_distractor_stat_snapshot_teco(self) -> str:
        """Serialize DistractorStat telemetry_collector registry state as JSON snapshot."""
        qbk_teco_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_teco_stage,
                "p_value": r.p_value_teco,
                "score": r.compute_distractor_stat_score_teco(),
            }
            for r in self._qbk_teco_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "telemetry_collector", "entity": "DistractorStat", "rows": qbk_teco_distra_rows}, indent=2)

@dataclass
class QuestionBankTelemetryCollectorDifficultyParamRecord:
    """Performance Telemetry Collector record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_teco_stage: str = "CALIBRATED"
    discrimination_teco: float = 13.0
    qbk_teco_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "teco", "difficulty_param"])
    qbk_teco_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_teco(self, weight: float = 1.15) -> float:
        """Evaluate teco weighted discrimination score for DifficultyParam."""
        qbk_teco_diffic_raw = (self.discrimination_teco * weight) + 2.0
        qbk_teco_diffic_clamped = max(11.0, min(100.0, qbk_teco_diffic_raw))
        return round(qbk_teco_diffic_clamped, 4)

    def validate_difficulty_param_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam telemetry_collector invariants and discrimination bounds [11.0, 100.0]."""
        qbk_teco_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_teco_diffic_issues.append("QBK-teco-06: missing difficulty_param_id")
        if self.discrimination_teco < 11.0 or self.discrimination_teco > 100.0:
            qbk_teco_diffic_issues.append(f"QBK-teco-06: discrimination={self.discrimination_teco} outside [11.0, 100.0]")
        if self.question_bank_teco_stage not in QBK_TELEMETRY_COLLECTOR_STATES:
            qbk_teco_diffic_issues.append(f"QBK-teco-06: invalid stage {self.question_bank_teco_stage}")
        return len(qbk_teco_diffic_issues) == 0, qbk_teco_diffic_issues


class QuestionBankTelemetryCollectorDifficultyParamProcessor:
    """Performance Telemetry Collector processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 100
    QBK_DIFFICULTY_PARAM_FACTOR = 1.15

    def __init__(self):
        self._qbk_teco_diffic_registry: Dict[str, QuestionBankTelemetryCollectorDifficultyParamRecord] = {}
        self._qbk_teco_diffic_audit: List[str] = []

    def upsert_difficulty_param_teco(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankTelemetryCollectorDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in telemetry_collector."""
        qbk_teco_diffic_rec = QuestionBankTelemetryCollectorDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_teco_stage=stage,
            discrimination_teco=float(value),
        )
        self._qbk_teco_diffic_registry[rec_id] = qbk_teco_diffic_rec
        self._qbk_teco_diffic_audit.append(f"QBK:teco:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_teco_diffic_rec

    def quantiles_difficulty_param_band(self, qbk_teco_diffic_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DifficultyParam discrimination."""
        if not qbk_teco_diffic_values:
            return {"entity": "DifficultyParam", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_teco_diffic_sorted = sorted(round(v * self.QBK_DIFFICULTY_PARAM_FACTOR + 2.0, 4) for v in qbk_teco_diffic_values)
        qbk_teco_diffic_k = len(qbk_teco_diffic_sorted) - 1
        qbk_teco_diffic_p25 = qbk_teco_diffic_sorted[int(0.25 * qbk_teco_diffic_k)]
        qbk_teco_diffic_p50 = qbk_teco_diffic_sorted[int(0.50 * qbk_teco_diffic_k)]
        qbk_teco_diffic_p90 = qbk_teco_diffic_sorted[int(0.90 * qbk_teco_diffic_k)]
        return {
            "entity": "DifficultyParam",
            "metric": "discrimination",
            "p25": qbk_teco_diffic_p25,
            "p50": qbk_teco_diffic_p50,
            "p90": qbk_teco_diffic_p90,
        }

    def filter_difficulty_param_above_teco(self, min_discrimination: float = 28.5) -> List[QuestionBankTelemetryCollectorDifficultyParamRecord]:
        """Return DifficultyParam records in telemetry_collector where discrimination_teco >= threshold."""
        return [r for r in self._qbk_teco_diffic_registry.values() if r.discrimination_teco >= min_discrimination]

    def export_difficulty_param_snapshot_teco(self) -> str:
        """Serialize DifficultyParam telemetry_collector registry state as JSON snapshot."""
        qbk_teco_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_teco_stage,
                "discrimination": r.discrimination_teco,
                "score": r.compute_difficulty_param_score_teco(),
            }
            for r in self._qbk_teco_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "telemetry_collector", "entity": "DifficultyParam", "rows": qbk_teco_diffic_rows}, indent=2)
