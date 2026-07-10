"""Enterprise LMS Question Bank: Distributed Cache Adapter.

Domain Code: QBK | Module: question_bank.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_CACHE_LAYER_VERSION = "2.6.0"
QBK_CACHE_LAYER_SEED = 320
QBK_CACHE_LAYER_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_CACHE_LAYER_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankCacheLayerDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.45
    discrimination: float = 2.0
    guess_param: float = 60.0
    exposure_cnt: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_cache_layer_320"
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

class QuestionBankCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Question Bank (QBK)."""

    def __init__(self, max_entries: int = 576, default_ttl: float = 260.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._question_bank_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_item_stem(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store ItemStem payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._question_bank_store:
            self._question_bank_store.move_to_end(key)
        self._question_bank_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._question_bank_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._question_bank_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_item_stem(self, key: str, default: Any = None) -> Any:
        """Fetch cached ItemStem entry if present and unexpired."""
        entry = self._question_bank_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._question_bank_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._question_bank_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_qti_envelope_tag(self, tag: str) -> int:
        """Invalidate all QtiEnvelope keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._question_bank_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_qbk(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "question_bank",
            "entries": len(self._question_bank_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class QuestionBankCacheLayerItemStemRecord:
    """Distributed Cache Adapter record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_cala_stage: str = "AUTHORED"
    p_value_cala: float = 23.0
    qbk_cala_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "cala", "item_stem"])
    qbk_cala_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_cala(self, weight: float = 1.65) -> float:
        """Evaluate cala weighted p_value score for ItemStem."""
        qbk_cala_item_s_raw = (self.p_value_cala * weight) + 2.0
        qbk_cala_item_s_clamped = max(21.0, min(70.0, qbk_cala_item_s_raw))
        return round(qbk_cala_item_s_clamped, 4)

    def validate_item_stem_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem cache_layer invariants and p_value bounds [21.0, 70.0]."""
        qbk_cala_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_cala_item_s_issues.append("QBK-cala-01: missing item_stem_id")
        if self.p_value_cala < 21.0 or self.p_value_cala > 70.0:
            qbk_cala_item_s_issues.append(f"QBK-cala-01: p_value={self.p_value_cala} outside [21.0, 70.0]")
        if self.question_bank_cala_stage not in QBK_CACHE_LAYER_STATES:
            qbk_cala_item_s_issues.append(f"QBK-cala-01: invalid stage {self.question_bank_cala_stage}")
        return len(qbk_cala_item_s_issues) == 0, qbk_cala_item_s_issues


class QuestionBankCacheLayerItemStemProcessor:
    """Distributed Cache Adapter processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 70
    QBK_ITEM_STEM_FACTOR = 1.65

    def __init__(self):
        self._qbk_cala_item_s_registry: Dict[str, QuestionBankCacheLayerItemStemRecord] = {}
        self._qbk_cala_item_s_audit: List[str] = []

    def upsert_item_stem_cala(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankCacheLayerItemStemRecord:
        """Create or update ItemStem record with p_value in cache_layer."""
        qbk_cala_item_s_rec = QuestionBankCacheLayerItemStemRecord(
            item_stem_id=rec_id,
            question_bank_cala_stage=stage,
            p_value_cala=float(value),
        )
        self._qbk_cala_item_s_registry[rec_id] = qbk_cala_item_s_rec
        self._qbk_cala_item_s_audit.append(f"QBK:cala:ItemStem:{rec_id}={value:.2f}")
        return qbk_cala_item_s_rec

    def quantiles_item_stem_band(self, qbk_cala_item_s_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ItemStem p_value."""
        if not qbk_cala_item_s_values:
            return {"entity": "ItemStem", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_cala_item_s_sorted = sorted(round(v * self.QBK_ITEM_STEM_FACTOR + 2.0, 4) for v in qbk_cala_item_s_values)
        qbk_cala_item_s_k = len(qbk_cala_item_s_sorted) - 1
        qbk_cala_item_s_p25 = qbk_cala_item_s_sorted[int(0.25 * qbk_cala_item_s_k)]
        qbk_cala_item_s_p50 = qbk_cala_item_s_sorted[int(0.50 * qbk_cala_item_s_k)]
        qbk_cala_item_s_p90 = qbk_cala_item_s_sorted[int(0.90 * qbk_cala_item_s_k)]
        return {
            "entity": "ItemStem",
            "metric": "p_value",
            "p25": qbk_cala_item_s_p25,
            "p50": qbk_cala_item_s_p50,
            "p90": qbk_cala_item_s_p90,
        }

    def filter_item_stem_above_cala(self, min_p_value: float = 21.0) -> List[QuestionBankCacheLayerItemStemRecord]:
        """Return ItemStem records in cache_layer where p_value_cala >= threshold."""
        return [r for r in self._qbk_cala_item_s_registry.values() if r.p_value_cala >= min_p_value]

    def export_item_stem_snapshot_cala(self) -> str:
        """Serialize ItemStem cache_layer registry state as JSON snapshot."""
        qbk_cala_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_cala_stage,
                "p_value": r.p_value_cala,
                "score": r.compute_item_stem_score_cala(),
            }
            for r in self._qbk_cala_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "cache_layer", "entity": "ItemStem", "rows": qbk_cala_item_s_rows}, indent=2)

@dataclass
class QuestionBankCacheLayerQtiEnvelopeRecord:
    """Distributed Cache Adapter record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_cala_stage: str = "CALIBRATED"
    discrimination_cala: float = 8.1
    qbk_cala_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "cala", "qti_envelope"])
    qbk_cala_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_cala(self, weight: float = 1.82) -> float:
        """Evaluate cala weighted discrimination score for QtiEnvelope."""
        qbk_cala_qti_en_raw = (self.discrimination_cala * weight) + 1.1
        qbk_cala_qti_en_clamped = max(7.0, min(99.0, qbk_cala_qti_en_raw))
        return round(qbk_cala_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope cache_layer invariants and discrimination bounds [7.0, 99.0]."""
        qbk_cala_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_cala_qti_en_issues.append("QBK-cala-02: missing qti_envelope_id")
        if self.discrimination_cala < 7.0 or self.discrimination_cala > 99.0:
            qbk_cala_qti_en_issues.append(f"QBK-cala-02: discrimination={self.discrimination_cala} outside [7.0, 99.0]")
        if self.question_bank_cala_stage not in QBK_CACHE_LAYER_STATES:
            qbk_cala_qti_en_issues.append(f"QBK-cala-02: invalid stage {self.question_bank_cala_stage}")
        return len(qbk_cala_qti_en_issues) == 0, qbk_cala_qti_en_issues


class QuestionBankCacheLayerQtiEnvelopeProcessor:
    """Distributed Cache Adapter processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 99
    QBK_QTI_ENVELOPE_FACTOR = 1.82

    def __init__(self):
        self._qbk_cala_qti_en_registry: Dict[str, QuestionBankCacheLayerQtiEnvelopeRecord] = {}
        self._qbk_cala_qti_en_audit: List[str] = []

    def upsert_qti_envelope_cala(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankCacheLayerQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in cache_layer."""
        qbk_cala_qti_en_rec = QuestionBankCacheLayerQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_cala_stage=stage,
            discrimination_cala=float(value),
        )
        self._qbk_cala_qti_en_registry[rec_id] = qbk_cala_qti_en_rec
        self._qbk_cala_qti_en_audit.append(f"QBK:cala:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_cala_qti_en_rec

    def audit_qti_envelope_drift(self, qbk_cala_qti_en_obs: List[float]) -> Dict[str, Any]:
        """Evaluate QtiEnvelope threshold drift and integrity digest."""
        qbk_cala_qti_en_breaches = [x for x in qbk_cala_qti_en_obs if x < 7.0 or x > 99.0]
        qbk_cala_qti_en_digest_src = f"QBK:cala:QtiEnvelope:{len(qbk_cala_qti_en_obs)}:{len(qbk_cala_qti_en_breaches)}"
        qbk_cala_qti_en_digest = hashlib.sha256(qbk_cala_qti_en_digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_cala_qti_en_ratio = round(len(qbk_cala_qti_en_breaches) / float(len(qbk_cala_qti_en_obs)), 4) if qbk_cala_qti_en_obs else 0.0
        return {
            "entity": "QtiEnvelope",
            "total": len(qbk_cala_qti_en_obs),
            "breaches": len(qbk_cala_qti_en_breaches),
            "breach_ratio": qbk_cala_qti_en_ratio,
            "digest": qbk_cala_qti_en_digest,
        }

    def filter_qti_envelope_above_cala(self, min_discrimination: float = 10.5) -> List[QuestionBankCacheLayerQtiEnvelopeRecord]:
        """Return QtiEnvelope records in cache_layer where discrimination_cala >= threshold."""
        return [r for r in self._qbk_cala_qti_en_registry.values() if r.discrimination_cala >= min_discrimination]

    def export_qti_envelope_snapshot_cala(self) -> str:
        """Serialize QtiEnvelope cache_layer registry state as JSON snapshot."""
        qbk_cala_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_cala_stage,
                "discrimination": r.discrimination_cala,
                "score": r.compute_qti_envelope_score_cala(),
            }
            for r in self._qbk_cala_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "cache_layer", "entity": "QtiEnvelope", "rows": qbk_cala_qti_en_rows}, indent=2)

@dataclass
class QuestionBankCacheLayerAikenBlockRecord:
    """Distributed Cache Adapter record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_cala_stage: str = "ACTIVE"
    guess_param_cala: float = 18.2
    qbk_cala_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "cala", "aiken_block"])
    qbk_cala_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_cala(self, weight: float = 1.14) -> float:
        """Evaluate cala weighted guess_param score for AikenBlock."""
        qbk_cala_aiken__raw = (self.guess_param_cala * weight) + 0.2
        qbk_cala_aiken__clamped = max(18.0, min(128.0, qbk_cala_aiken__raw))
        return round(qbk_cala_aiken__clamped, 4)

    def validate_aiken_block_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock cache_layer invariants and guess_param bounds [18.0, 128.0]."""
        qbk_cala_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_cala_aiken__issues.append("QBK-cala-03: missing aiken_block_id")
        if self.guess_param_cala < 18.0 or self.guess_param_cala > 128.0:
            qbk_cala_aiken__issues.append(f"QBK-cala-03: guess_param={self.guess_param_cala} outside [18.0, 128.0]")
        if self.question_bank_cala_stage not in QBK_CACHE_LAYER_STATES:
            qbk_cala_aiken__issues.append(f"QBK-cala-03: invalid stage {self.question_bank_cala_stage}")
        return len(qbk_cala_aiken__issues) == 0, qbk_cala_aiken__issues


class QuestionBankCacheLayerAikenBlockProcessor:
    """Distributed Cache Adapter processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 128
    QBK_AIKEN_BLOCK_FACTOR = 1.14

    def __init__(self):
        self._qbk_cala_aiken__registry: Dict[str, QuestionBankCacheLayerAikenBlockRecord] = {}
        self._qbk_cala_aiken__audit: List[str] = []

    def upsert_aiken_block_cala(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankCacheLayerAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in cache_layer."""
        qbk_cala_aiken__rec = QuestionBankCacheLayerAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_cala_stage=stage,
            guess_param_cala=float(value),
        )
        self._qbk_cala_aiken__registry[rec_id] = qbk_cala_aiken__rec
        self._qbk_cala_aiken__audit.append(f"QBK:cala:AikenBlock:{rec_id}={value:.2f}")
        return qbk_cala_aiken__rec

    def entropy_aiken_block_buckets(self, qbk_cala_aiken__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for AikenBlock."""
        if not qbk_cala_aiken__points:
            return {"entity": "AikenBlock", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        qbk_cala_aiken__lo, qbk_cala_aiken__hi = min(qbk_cala_aiken__points), max(qbk_cala_aiken__points)
        qbk_cala_aiken__span = (qbk_cala_aiken__hi - qbk_cala_aiken__lo) or 1.0
        qbk_cala_aiken__hist = [0] * bins
        for qbk_cala_aiken__p in qbk_cala_aiken__points:
            qbk_cala_aiken__bi = min(bins - 1, int(((qbk_cala_aiken__p - qbk_cala_aiken__lo) / qbk_cala_aiken__span) * bins))
            qbk_cala_aiken__hist[qbk_cala_aiken__bi] += 1
        qbk_cala_aiken__tot = float(len(qbk_cala_aiken__points))
        qbk_cala_aiken__ent = -sum((c / qbk_cala_aiken__tot) * math.log2(c / qbk_cala_aiken__tot) for c in qbk_cala_aiken__hist if c > 0)
        return {
            "entity": "AikenBlock",
            "bins": qbk_cala_aiken__hist,
            "entropy": round(qbk_cala_aiken__ent, 4),
        }

    def filter_aiken_block_above_cala(self, min_guess_param: float = 25.0) -> List[QuestionBankCacheLayerAikenBlockRecord]:
        """Return AikenBlock records in cache_layer where guess_param_cala >= threshold."""
        return [r for r in self._qbk_cala_aiken__registry.values() if r.guess_param_cala >= min_guess_param]

    def export_aiken_block_snapshot_cala(self) -> str:
        """Serialize AikenBlock cache_layer registry state as JSON snapshot."""
        qbk_cala_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_cala_stage,
                "guess_param": r.guess_param_cala,
                "score": r.compute_aiken_block_score_cala(),
            }
            for r in self._qbk_cala_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "cache_layer", "entity": "AikenBlock", "rows": qbk_cala_aiken__rows}, indent=2)

@dataclass
class QuestionBankCacheLayerBloomTagRecord:
    """Distributed Cache Adapter record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_cala_stage: str = "RETIRED"
    exposure_cnt_cala: float = 8.0
    qbk_cala_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "cala", "bloom_tag"])
    qbk_cala_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_cala(self, weight: float = 1.31) -> float:
        """Evaluate cala weighted exposure_cnt score for BloomTag."""
        qbk_cala_bloom__raw = (self.exposure_cnt_cala * weight) + 4.0
        qbk_cala_bloom__clamped = max(4.0, min(157.0, qbk_cala_bloom__raw))
        return round(qbk_cala_bloom__clamped, 4)

    def validate_bloom_tag_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag cache_layer invariants and exposure_cnt bounds [4.0, 157.0]."""
        qbk_cala_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_cala_bloom__issues.append("QBK-cala-04: missing bloom_tag_id")
        if self.exposure_cnt_cala < 4.0 or self.exposure_cnt_cala > 157.0:
            qbk_cala_bloom__issues.append(f"QBK-cala-04: exposure_cnt={self.exposure_cnt_cala} outside [4.0, 157.0]")
        if self.question_bank_cala_stage not in QBK_CACHE_LAYER_STATES:
            qbk_cala_bloom__issues.append(f"QBK-cala-04: invalid stage {self.question_bank_cala_stage}")
        return len(qbk_cala_bloom__issues) == 0, qbk_cala_bloom__issues


class QuestionBankCacheLayerBloomTagProcessor:
    """Distributed Cache Adapter processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 157
    QBK_BLOOM_TAG_FACTOR = 1.31

    def __init__(self):
        self._qbk_cala_bloom__registry: Dict[str, QuestionBankCacheLayerBloomTagRecord] = {}
        self._qbk_cala_bloom__audit: List[str] = []

    def upsert_bloom_tag_cala(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankCacheLayerBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in cache_layer."""
        qbk_cala_bloom__rec = QuestionBankCacheLayerBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_cala_stage=stage,
            exposure_cnt_cala=float(value),
        )
        self._qbk_cala_bloom__registry[rec_id] = qbk_cala_bloom__rec
        self._qbk_cala_bloom__audit.append(f"QBK:cala:BloomTag:{rec_id}={value:.2f}")
        return qbk_cala_bloom__rec

    def evaluate_bloom_tag_cohort(self, qbk_cala_bloom__samples: List[float]) -> Dict[str, Any]:
        """Compute BloomTag cohort dispersion and z-score outlier count."""
        if not qbk_cala_bloom__samples:
            return {"entity": "BloomTag", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_cala_bloom__scaled = [round((v * self.QBK_BLOOM_TAG_FACTOR) + 4.0, 4) for v in qbk_cala_bloom__samples]
        qbk_cala_bloom__n = len(qbk_cala_bloom__scaled)
        qbk_cala_bloom__mean = sum(qbk_cala_bloom__scaled) / float(qbk_cala_bloom__n)
        qbk_cala_bloom__var = sum((x - qbk_cala_bloom__mean) ** 2 for x in qbk_cala_bloom__scaled) / float(qbk_cala_bloom__n)
        qbk_cala_bloom__std = math.sqrt(qbk_cala_bloom__var) or 1e-6
        qbk_cala_bloom__outliers = sum(1 for x in qbk_cala_bloom__scaled if abs(x - qbk_cala_bloom__mean) > 2.0 * qbk_cala_bloom__std)
        return {
            "entity": "BloomTag",
            "metric": "exposure_cnt",
            "count": qbk_cala_bloom__n,
            "mean": round(qbk_cala_bloom__mean, 4),
            "std_dev": round(qbk_cala_bloom__std, 4),
            "outliers": qbk_cala_bloom__outliers,
        }

    def filter_bloom_tag_above_cala(self, min_exposure_cnt: float = 14.5) -> List[QuestionBankCacheLayerBloomTagRecord]:
        """Return BloomTag records in cache_layer where exposure_cnt_cala >= threshold."""
        return [r for r in self._qbk_cala_bloom__registry.values() if r.exposure_cnt_cala >= min_exposure_cnt]

    def export_bloom_tag_snapshot_cala(self) -> str:
        """Serialize BloomTag cache_layer registry state as JSON snapshot."""
        qbk_cala_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_cala_stage,
                "exposure_cnt": r.exposure_cnt_cala,
                "score": r.compute_bloom_tag_score_cala(),
            }
            for r in self._qbk_cala_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "cache_layer", "entity": "BloomTag", "rows": qbk_cala_bloom__rows}, indent=2)

@dataclass
class QuestionBankCacheLayerDistractorStatRecord:
    """Distributed Cache Adapter record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_cala_stage: str = "AUTHORED"
    p_value_cala: float = 18.1
    qbk_cala_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "cala", "distractor_stat"])
    qbk_cala_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_cala(self, weight: float = 1.48) -> float:
        """Evaluate cala weighted p_value score for DistractorStat."""
        qbk_cala_distra_raw = (self.p_value_cala * weight) + 3.1
        qbk_cala_distra_clamped = max(15.0, min(186.0, qbk_cala_distra_raw))
        return round(qbk_cala_distra_clamped, 4)

    def validate_distractor_stat_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat cache_layer invariants and p_value bounds [15.0, 186.0]."""
        qbk_cala_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_cala_distra_issues.append("QBK-cala-05: missing distractor_stat_id")
        if self.p_value_cala < 15.0 or self.p_value_cala > 186.0:
            qbk_cala_distra_issues.append(f"QBK-cala-05: p_value={self.p_value_cala} outside [15.0, 186.0]")
        if self.question_bank_cala_stage not in QBK_CACHE_LAYER_STATES:
            qbk_cala_distra_issues.append(f"QBK-cala-05: invalid stage {self.question_bank_cala_stage}")
        return len(qbk_cala_distra_issues) == 0, qbk_cala_distra_issues


class QuestionBankCacheLayerDistractorStatProcessor:
    """Distributed Cache Adapter processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 186
    QBK_DISTRACTOR_STAT_FACTOR = 1.48

    def __init__(self):
        self._qbk_cala_distra_registry: Dict[str, QuestionBankCacheLayerDistractorStatRecord] = {}
        self._qbk_cala_distra_audit: List[str] = []

    def upsert_distractor_stat_cala(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankCacheLayerDistractorStatRecord:
        """Create or update DistractorStat record with p_value in cache_layer."""
        qbk_cala_distra_rec = QuestionBankCacheLayerDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_cala_stage=stage,
            p_value_cala=float(value),
        )
        self._qbk_cala_distra_registry[rec_id] = qbk_cala_distra_rec
        self._qbk_cala_distra_audit.append(f"QBK:cala:DistractorStat:{rec_id}={value:.2f}")
        return qbk_cala_distra_rec

    def smooth_distractor_stat_series(self, qbk_cala_distra_series: List[float], alpha: float = 0.39) -> Dict[str, Any]:
        """Apply exponential smoothing over DistractorStat p_value time series."""
        if not qbk_cala_distra_series:
            return {"entity": "DistractorStat", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        qbk_cala_distra_ema = qbk_cala_distra_series[0] * self.QBK_DISTRACTOR_STAT_FACTOR
        qbk_cala_distra_prev = qbk_cala_distra_ema
        for qbk_cala_distra_pt in qbk_cala_distra_series[1:]:
            qbk_cala_distra_prev = qbk_cala_distra_ema
            qbk_cala_distra_adj = (qbk_cala_distra_pt * self.QBK_DISTRACTOR_STAT_FACTOR) + 3.1
            qbk_cala_distra_ema = (alpha * qbk_cala_distra_adj) + ((1.0 - alpha) * qbk_cala_distra_ema)
        return {
            "entity": "DistractorStat",
            "metric": "p_value",
            "ema": round(qbk_cala_distra_ema, 4),
            "slope": round(qbk_cala_distra_ema - qbk_cala_distra_prev, 4),
        }

    def filter_distractor_stat_above_cala(self, min_p_value: float = 29.0) -> List[QuestionBankCacheLayerDistractorStatRecord]:
        """Return DistractorStat records in cache_layer where p_value_cala >= threshold."""
        return [r for r in self._qbk_cala_distra_registry.values() if r.p_value_cala >= min_p_value]

    def export_distractor_stat_snapshot_cala(self) -> str:
        """Serialize DistractorStat cache_layer registry state as JSON snapshot."""
        qbk_cala_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_cala_stage,
                "p_value": r.p_value_cala,
                "score": r.compute_distractor_stat_score_cala(),
            }
            for r in self._qbk_cala_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "cache_layer", "entity": "DistractorStat", "rows": qbk_cala_distra_rows}, indent=2)

@dataclass
class QuestionBankCacheLayerDifficultyParamRecord:
    """Distributed Cache Adapter record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_cala_stage: str = "CALIBRATED"
    discrimination_cala: float = 3.2
    qbk_cala_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "cala", "difficulty_param"])
    qbk_cala_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_cala(self, weight: float = 1.65) -> float:
        """Evaluate cala weighted discrimination score for DifficultyParam."""
        qbk_cala_diffic_raw = (self.discrimination_cala * weight) + 2.2
        qbk_cala_diffic_clamped = max(1.0, min(65.0, qbk_cala_diffic_raw))
        return round(qbk_cala_diffic_clamped, 4)

    def validate_difficulty_param_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam cache_layer invariants and discrimination bounds [1.0, 65.0]."""
        qbk_cala_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_cala_diffic_issues.append("QBK-cala-06: missing difficulty_param_id")
        if self.discrimination_cala < 1.0 or self.discrimination_cala > 65.0:
            qbk_cala_diffic_issues.append(f"QBK-cala-06: discrimination={self.discrimination_cala} outside [1.0, 65.0]")
        if self.question_bank_cala_stage not in QBK_CACHE_LAYER_STATES:
            qbk_cala_diffic_issues.append(f"QBK-cala-06: invalid stage {self.question_bank_cala_stage}")
        return len(qbk_cala_diffic_issues) == 0, qbk_cala_diffic_issues


class QuestionBankCacheLayerDifficultyParamProcessor:
    """Distributed Cache Adapter processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 65
    QBK_DIFFICULTY_PARAM_FACTOR = 1.65

    def __init__(self):
        self._qbk_cala_diffic_registry: Dict[str, QuestionBankCacheLayerDifficultyParamRecord] = {}
        self._qbk_cala_diffic_audit: List[str] = []

    def upsert_difficulty_param_cala(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankCacheLayerDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in cache_layer."""
        qbk_cala_diffic_rec = QuestionBankCacheLayerDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_cala_stage=stage,
            discrimination_cala=float(value),
        )
        self._qbk_cala_diffic_registry[rec_id] = qbk_cala_diffic_rec
        self._qbk_cala_diffic_audit.append(f"QBK:cala:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_cala_diffic_rec

    def quantiles_difficulty_param_band(self, qbk_cala_diffic_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DifficultyParam discrimination."""
        if not qbk_cala_diffic_values:
            return {"entity": "DifficultyParam", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_cala_diffic_sorted = sorted(round(v * self.QBK_DIFFICULTY_PARAM_FACTOR + 2.2, 4) for v in qbk_cala_diffic_values)
        qbk_cala_diffic_k = len(qbk_cala_diffic_sorted) - 1
        qbk_cala_diffic_p25 = qbk_cala_diffic_sorted[int(0.25 * qbk_cala_diffic_k)]
        qbk_cala_diffic_p50 = qbk_cala_diffic_sorted[int(0.50 * qbk_cala_diffic_k)]
        qbk_cala_diffic_p90 = qbk_cala_diffic_sorted[int(0.90 * qbk_cala_diffic_k)]
        return {
            "entity": "DifficultyParam",
            "metric": "discrimination",
            "p25": qbk_cala_diffic_p25,
            "p50": qbk_cala_diffic_p50,
            "p90": qbk_cala_diffic_p90,
        }

    def filter_difficulty_param_above_cala(self, min_discrimination: float = 18.5) -> List[QuestionBankCacheLayerDifficultyParamRecord]:
        """Return DifficultyParam records in cache_layer where discrimination_cala >= threshold."""
        return [r for r in self._qbk_cala_diffic_registry.values() if r.discrimination_cala >= min_discrimination]

    def export_difficulty_param_snapshot_cala(self) -> str:
        """Serialize DifficultyParam cache_layer registry state as JSON snapshot."""
        qbk_cala_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_cala_stage,
                "discrimination": r.discrimination_cala,
                "score": r.compute_difficulty_param_score_cala(),
            }
            for r in self._qbk_cala_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "cache_layer", "entity": "DifficultyParam", "rows": qbk_cala_diffic_rows}, indent=2)
