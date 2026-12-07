"""Enterprise LMS Audit: Distributed Cache Adapter.

Domain Code: AUD | Module: audit.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_CACHE_LAYER_VERSION = "2.6.6"
AUD_CACHE_LAYER_SEED = 176
AUD_CACHE_LAYER_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_CACHE_LAYER_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditCacheLayerDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.51
    verify_latency: float = 2.3
    anomaly_weight: float = 96.0
    event_volume: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_cache_layer_176"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_aud_map(self) -> Dict[str, Any]:
        """Convert ForensicEntry descriptor to canonical dictionary."""
        return {
            "audit_uid": self.audit_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "chain_depth": self.chain_depth,
            "verify_latency": self.verify_latency,
            "anomaly_weight": self.anomaly_weight,
            "event_volume": self.event_volume,
            "signature": self.signature_aud(),
        }

class AuditCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Audit (AUD)."""

    def __init__(self, max_entries: int = 432, default_ttl: float = 296.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._audit_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_forensic_entry(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store ForensicEntry payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._audit_store:
            self._audit_store.move_to_end(key)
        self._audit_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._audit_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._audit_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_forensic_entry(self, key: str, default: Any = None) -> Any:
        """Fetch cached ForensicEntry entry if present and unexpired."""
        entry = self._audit_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._audit_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._audit_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_hash_chain_link_tag(self, tag: str) -> int:
        """Invalidate all HashChainLink keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._audit_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_aud(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "audit",
            "entries": len(self._audit_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class AuditCacheLayerForensicEntryRecord:
    """Distributed Cache Adapter record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_cala_stage: str = "RECORDED"
    chain_depth_cala: float = 3.1
    aud_cala_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "cala", "forensic_entry"])
    aud_cala_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_cala(self, weight: float = 1.06) -> float:
        """Evaluate cala weighted chain_depth score for ForensicEntry."""
        aud_cala_forens_raw = (self.chain_depth_cala * weight) + 1.1
        aud_cala_forens_clamped = max(2.0, min(76.0, aud_cala_forens_raw))
        return round(aud_cala_forens_clamped, 4)

    def validate_forensic_entry_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry cache_layer invariants and chain_depth bounds [2.0, 76.0]."""
        aud_cala_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_cala_forens_issues.append("AUD-cala-01: missing forensic_entry_id")
        if self.chain_depth_cala < 2.0 or self.chain_depth_cala > 76.0:
            aud_cala_forens_issues.append(f"AUD-cala-01: chain_depth={self.chain_depth_cala} outside [2.0, 76.0]")
        if self.audit_cala_stage not in AUD_CACHE_LAYER_STATES:
            aud_cala_forens_issues.append(f"AUD-cala-01: invalid stage {self.audit_cala_stage}")
        return len(aud_cala_forens_issues) == 0, aud_cala_forens_issues


class AuditCacheLayerForensicEntryProcessor:
    """Distributed Cache Adapter processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 76
    AUD_FORENSIC_ENTRY_FACTOR = 1.06

    def __init__(self):
        self._aud_cala_forens_registry: Dict[str, AuditCacheLayerForensicEntryRecord] = {}
        self._aud_cala_forens_audit: List[str] = []

    def upsert_forensic_entry_cala(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditCacheLayerForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in cache_layer."""
        aud_cala_forens_rec = AuditCacheLayerForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_cala_stage=stage,
            chain_depth_cala=float(value),
        )
        self._aud_cala_forens_registry[rec_id] = aud_cala_forens_rec
        self._aud_cala_forens_audit.append(f"AUD:cala:ForensicEntry:{rec_id}={value:.2f}")
        return aud_cala_forens_rec

    def quantiles_forensic_entry_band(self, aud_cala_forens_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ForensicEntry chain_depth."""
        if not aud_cala_forens_values:
            return {"entity": "ForensicEntry", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_cala_forens_sorted = sorted(round(v * self.AUD_FORENSIC_ENTRY_FACTOR + 1.1, 4) for v in aud_cala_forens_values)
        aud_cala_forens_k = len(aud_cala_forens_sorted) - 1
        aud_cala_forens_p25 = aud_cala_forens_sorted[int(0.25 * aud_cala_forens_k)]
        aud_cala_forens_p50 = aud_cala_forens_sorted[int(0.50 * aud_cala_forens_k)]
        aud_cala_forens_p90 = aud_cala_forens_sorted[int(0.90 * aud_cala_forens_k)]
        return {
            "entity": "ForensicEntry",
            "metric": "chain_depth",
            "p25": aud_cala_forens_p25,
            "p50": aud_cala_forens_p50,
            "p90": aud_cala_forens_p90,
        }

    def filter_forensic_entry_above_cala(self, min_chain_depth: float = 2.0) -> List[AuditCacheLayerForensicEntryRecord]:
        """Return ForensicEntry records in cache_layer where chain_depth_cala >= threshold."""
        return [r for r in self._aud_cala_forens_registry.values() if r.chain_depth_cala >= min_chain_depth]

    def export_forensic_entry_snapshot_cala(self) -> str:
        """Serialize ForensicEntry cache_layer registry state as JSON snapshot."""
        aud_cala_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_cala_stage,
                "chain_depth": r.chain_depth_cala,
                "score": r.compute_forensic_entry_score_cala(),
            }
            for r in self._aud_cala_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "cache_layer", "entity": "ForensicEntry", "rows": aud_cala_forens_rows}, indent=2)

@dataclass
class AuditCacheLayerHashChainLinkRecord:
    """Distributed Cache Adapter record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_cala_stage: str = "HASHED"
    verify_latency_cala: float = 17.6
    aud_cala_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "cala", "hash_chain_link"])
    aud_cala_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_cala(self, weight: float = 1.23) -> float:
        """Evaluate cala weighted verify_latency score for HashChainLink."""
        aud_cala_hash_c_raw = (self.verify_latency_cala * weight) + 4.6
        aud_cala_hash_c_clamped = max(13.0, min(105.0, aud_cala_hash_c_raw))
        return round(aud_cala_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink cache_layer invariants and verify_latency bounds [13.0, 105.0]."""
        aud_cala_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_cala_hash_c_issues.append("AUD-cala-02: missing hash_chain_link_id")
        if self.verify_latency_cala < 13.0 or self.verify_latency_cala > 105.0:
            aud_cala_hash_c_issues.append(f"AUD-cala-02: verify_latency={self.verify_latency_cala} outside [13.0, 105.0]")
        if self.audit_cala_stage not in AUD_CACHE_LAYER_STATES:
            aud_cala_hash_c_issues.append(f"AUD-cala-02: invalid stage {self.audit_cala_stage}")
        return len(aud_cala_hash_c_issues) == 0, aud_cala_hash_c_issues


class AuditCacheLayerHashChainLinkProcessor:
    """Distributed Cache Adapter processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 105
    AUD_HASH_CHAIN_LINK_FACTOR = 1.23

    def __init__(self):
        self._aud_cala_hash_c_registry: Dict[str, AuditCacheLayerHashChainLinkRecord] = {}
        self._aud_cala_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_cala(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditCacheLayerHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in cache_layer."""
        aud_cala_hash_c_rec = AuditCacheLayerHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_cala_stage=stage,
            verify_latency_cala=float(value),
        )
        self._aud_cala_hash_c_registry[rec_id] = aud_cala_hash_c_rec
        self._aud_cala_hash_c_audit.append(f"AUD:cala:HashChainLink:{rec_id}={value:.2f}")
        return aud_cala_hash_c_rec

    def audit_hash_chain_link_drift(self, aud_cala_hash_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HashChainLink threshold drift and integrity digest."""
        aud_cala_hash_c_breaches = [x for x in aud_cala_hash_c_obs if x < 13.0 or x > 105.0]
        aud_cala_hash_c_digest_src = f"AUD:cala:HashChainLink:{len(aud_cala_hash_c_obs)}:{len(aud_cala_hash_c_breaches)}"
        aud_cala_hash_c_digest = hashlib.sha256(aud_cala_hash_c_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_cala_hash_c_ratio = round(len(aud_cala_hash_c_breaches) / float(len(aud_cala_hash_c_obs)), 4) if aud_cala_hash_c_obs else 0.0
        return {
            "entity": "HashChainLink",
            "total": len(aud_cala_hash_c_obs),
            "breaches": len(aud_cala_hash_c_breaches),
            "breach_ratio": aud_cala_hash_c_ratio,
            "digest": aud_cala_hash_c_digest,
        }

    def filter_hash_chain_link_above_cala(self, min_verify_latency: float = 16.5) -> List[AuditCacheLayerHashChainLinkRecord]:
        """Return HashChainLink records in cache_layer where verify_latency_cala >= threshold."""
        return [r for r in self._aud_cala_hash_c_registry.values() if r.verify_latency_cala >= min_verify_latency]

    def export_hash_chain_link_snapshot_cala(self) -> str:
        """Serialize HashChainLink cache_layer registry state as JSON snapshot."""
        aud_cala_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_cala_stage,
                "verify_latency": r.verify_latency_cala,
                "score": r.compute_hash_chain_link_score_cala(),
            }
            for r in self._aud_cala_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "cache_layer", "entity": "HashChainLink", "rows": aud_cala_hash_c_rows}, indent=2)

@dataclass
class AuditCacheLayerAccessSnapshotRecord:
    """Distributed Cache Adapter record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_cala_stage: str = "VERIFIED"
    anomaly_weight_cala: float = 27.4
    aud_cala_access_tags: List[str] = field(default_factory=lambda: ["AUD", "cala", "access_snapshot"])
    aud_cala_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_cala(self, weight: float = 1.4) -> float:
        """Evaluate cala weighted anomaly_weight score for AccessSnapshot."""
        aud_cala_access_raw = (self.anomaly_weight_cala * weight) + 3.4
        aud_cala_access_clamped = max(24.0, min(134.0, aud_cala_access_raw))
        return round(aud_cala_access_clamped, 4)

    def validate_access_snapshot_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot cache_layer invariants and anomaly_weight bounds [24.0, 134.0]."""
        aud_cala_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_cala_access_issues.append("AUD-cala-03: missing access_snapshot_id")
        if self.anomaly_weight_cala < 24.0 or self.anomaly_weight_cala > 134.0:
            aud_cala_access_issues.append(f"AUD-cala-03: anomaly_weight={self.anomaly_weight_cala} outside [24.0, 134.0]")
        if self.audit_cala_stage not in AUD_CACHE_LAYER_STATES:
            aud_cala_access_issues.append(f"AUD-cala-03: invalid stage {self.audit_cala_stage}")
        return len(aud_cala_access_issues) == 0, aud_cala_access_issues


class AuditCacheLayerAccessSnapshotProcessor:
    """Distributed Cache Adapter processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 134
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.4

    def __init__(self):
        self._aud_cala_access_registry: Dict[str, AuditCacheLayerAccessSnapshotRecord] = {}
        self._aud_cala_access_audit: List[str] = []

    def upsert_access_snapshot_cala(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditCacheLayerAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in cache_layer."""
        aud_cala_access_rec = AuditCacheLayerAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_cala_stage=stage,
            anomaly_weight_cala=float(value),
        )
        self._aud_cala_access_registry[rec_id] = aud_cala_access_rec
        self._aud_cala_access_audit.append(f"AUD:cala:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_cala_access_rec

    def entropy_access_snapshot_buckets(self, aud_cala_access_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for AccessSnapshot."""
        if not aud_cala_access_points:
            return {"entity": "AccessSnapshot", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        aud_cala_access_lo, aud_cala_access_hi = min(aud_cala_access_points), max(aud_cala_access_points)
        aud_cala_access_span = (aud_cala_access_hi - aud_cala_access_lo) or 1.0
        aud_cala_access_hist = [0] * bins
        for aud_cala_access_p in aud_cala_access_points:
            aud_cala_access_bi = min(bins - 1, int(((aud_cala_access_p - aud_cala_access_lo) / aud_cala_access_span) * bins))
            aud_cala_access_hist[aud_cala_access_bi] += 1
        aud_cala_access_tot = float(len(aud_cala_access_points))
        aud_cala_access_ent = -sum((c / aud_cala_access_tot) * math.log2(c / aud_cala_access_tot) for c in aud_cala_access_hist if c > 0)
        return {
            "entity": "AccessSnapshot",
            "bins": aud_cala_access_hist,
            "entropy": round(aud_cala_access_ent, 4),
        }

    def filter_access_snapshot_above_cala(self, min_anomaly_weight: float = 31.0) -> List[AuditCacheLayerAccessSnapshotRecord]:
        """Return AccessSnapshot records in cache_layer where anomaly_weight_cala >= threshold."""
        return [r for r in self._aud_cala_access_registry.values() if r.anomaly_weight_cala >= min_anomaly_weight]

    def export_access_snapshot_snapshot_cala(self) -> str:
        """Serialize AccessSnapshot cache_layer registry state as JSON snapshot."""
        aud_cala_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_cala_stage,
                "anomaly_weight": r.anomaly_weight_cala,
                "score": r.compute_access_snapshot_score_cala(),
            }
            for r in self._aud_cala_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "cache_layer", "entity": "AccessSnapshot", "rows": aud_cala_access_rows}, indent=2)

@dataclass
class AuditCacheLayerRetentionRuleRecord:
    """Distributed Cache Adapter record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_cala_stage: str = "SEALED"
    event_volume_cala: float = 12.2
    aud_cala_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "cala", "retention_rule"])
    aud_cala_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_cala(self, weight: float = 1.57) -> float:
        """Evaluate cala weighted event_volume score for RetentionRule."""
        aud_cala_retent_raw = (self.event_volume_cala * weight) + 2.2
        aud_cala_retent_clamped = max(10.0, min(163.0, aud_cala_retent_raw))
        return round(aud_cala_retent_clamped, 4)

    def validate_retention_rule_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule cache_layer invariants and event_volume bounds [10.0, 163.0]."""
        aud_cala_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_cala_retent_issues.append("AUD-cala-04: missing retention_rule_id")
        if self.event_volume_cala < 10.0 or self.event_volume_cala > 163.0:
            aud_cala_retent_issues.append(f"AUD-cala-04: event_volume={self.event_volume_cala} outside [10.0, 163.0]")
        if self.audit_cala_stage not in AUD_CACHE_LAYER_STATES:
            aud_cala_retent_issues.append(f"AUD-cala-04: invalid stage {self.audit_cala_stage}")
        return len(aud_cala_retent_issues) == 0, aud_cala_retent_issues


class AuditCacheLayerRetentionRuleProcessor:
    """Distributed Cache Adapter processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 163
    AUD_RETENTION_RULE_FACTOR = 1.57

    def __init__(self):
        self._aud_cala_retent_registry: Dict[str, AuditCacheLayerRetentionRuleRecord] = {}
        self._aud_cala_retent_audit: List[str] = []

    def upsert_retention_rule_cala(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditCacheLayerRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in cache_layer."""
        aud_cala_retent_rec = AuditCacheLayerRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_cala_stage=stage,
            event_volume_cala=float(value),
        )
        self._aud_cala_retent_registry[rec_id] = aud_cala_retent_rec
        self._aud_cala_retent_audit.append(f"AUD:cala:RetentionRule:{rec_id}={value:.2f}")
        return aud_cala_retent_rec

    def evaluate_retention_rule_cohort(self, aud_cala_retent_samples: List[float]) -> Dict[str, Any]:
        """Compute RetentionRule cohort dispersion and z-score outlier count."""
        if not aud_cala_retent_samples:
            return {"entity": "RetentionRule", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        aud_cala_retent_scaled = [round((v * self.AUD_RETENTION_RULE_FACTOR) + 2.2, 4) for v in aud_cala_retent_samples]
        aud_cala_retent_n = len(aud_cala_retent_scaled)
        aud_cala_retent_mean = sum(aud_cala_retent_scaled) / float(aud_cala_retent_n)
        aud_cala_retent_var = sum((x - aud_cala_retent_mean) ** 2 for x in aud_cala_retent_scaled) / float(aud_cala_retent_n)
        aud_cala_retent_std = math.sqrt(aud_cala_retent_var) or 1e-6
        aud_cala_retent_outliers = sum(1 for x in aud_cala_retent_scaled if abs(x - aud_cala_retent_mean) > 2.0 * aud_cala_retent_std)
        return {
            "entity": "RetentionRule",
            "metric": "event_volume",
            "count": aud_cala_retent_n,
            "mean": round(aud_cala_retent_mean, 4),
            "std_dev": round(aud_cala_retent_std, 4),
            "outliers": aud_cala_retent_outliers,
        }

    def filter_retention_rule_above_cala(self, min_event_volume: float = 20.5) -> List[AuditCacheLayerRetentionRuleRecord]:
        """Return RetentionRule records in cache_layer where event_volume_cala >= threshold."""
        return [r for r in self._aud_cala_retent_registry.values() if r.event_volume_cala >= min_event_volume]

    def export_retention_rule_snapshot_cala(self) -> str:
        """Serialize RetentionRule cache_layer registry state as JSON snapshot."""
        aud_cala_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_cala_stage,
                "event_volume": r.event_volume_cala,
                "score": r.compute_retention_rule_score_cala(),
            }
            for r in self._aud_cala_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "cache_layer", "entity": "RetentionRule", "rows": aud_cala_retent_rows}, indent=2)

@dataclass
class AuditCacheLayerTamperProbeRecord:
    """Distributed Cache Adapter record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_cala_stage: str = "RECORDED"
    chain_depth_cala: float = 22.0
    aud_cala_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "cala", "tamper_probe"])
    aud_cala_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_cala(self, weight: float = 1.74) -> float:
        """Evaluate cala weighted chain_depth score for TamperProbe."""
        aud_cala_tamper_raw = (self.chain_depth_cala * weight) + 1.0
        aud_cala_tamper_clamped = max(21.0, min(192.0, aud_cala_tamper_raw))
        return round(aud_cala_tamper_clamped, 4)

    def validate_tamper_probe_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe cache_layer invariants and chain_depth bounds [21.0, 192.0]."""
        aud_cala_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_cala_tamper_issues.append("AUD-cala-05: missing tamper_probe_id")
        if self.chain_depth_cala < 21.0 or self.chain_depth_cala > 192.0:
            aud_cala_tamper_issues.append(f"AUD-cala-05: chain_depth={self.chain_depth_cala} outside [21.0, 192.0]")
        if self.audit_cala_stage not in AUD_CACHE_LAYER_STATES:
            aud_cala_tamper_issues.append(f"AUD-cala-05: invalid stage {self.audit_cala_stage}")
        return len(aud_cala_tamper_issues) == 0, aud_cala_tamper_issues


class AuditCacheLayerTamperProbeProcessor:
    """Distributed Cache Adapter processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 192
    AUD_TAMPER_PROBE_FACTOR = 1.74

    def __init__(self):
        self._aud_cala_tamper_registry: Dict[str, AuditCacheLayerTamperProbeRecord] = {}
        self._aud_cala_tamper_audit: List[str] = []

    def upsert_tamper_probe_cala(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditCacheLayerTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in cache_layer."""
        aud_cala_tamper_rec = AuditCacheLayerTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_cala_stage=stage,
            chain_depth_cala=float(value),
        )
        self._aud_cala_tamper_registry[rec_id] = aud_cala_tamper_rec
        self._aud_cala_tamper_audit.append(f"AUD:cala:TamperProbe:{rec_id}={value:.2f}")
        return aud_cala_tamper_rec

    def smooth_tamper_probe_series(self, aud_cala_tamper_series: List[float], alpha: float = 0.15) -> Dict[str, Any]:
        """Apply exponential smoothing over TamperProbe chain_depth time series."""
        if not aud_cala_tamper_series:
            return {"entity": "TamperProbe", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        aud_cala_tamper_ema = aud_cala_tamper_series[0] * self.AUD_TAMPER_PROBE_FACTOR
        aud_cala_tamper_prev = aud_cala_tamper_ema
        for aud_cala_tamper_pt in aud_cala_tamper_series[1:]:
            aud_cala_tamper_prev = aud_cala_tamper_ema
            aud_cala_tamper_adj = (aud_cala_tamper_pt * self.AUD_TAMPER_PROBE_FACTOR) + 1.0
            aud_cala_tamper_ema = (alpha * aud_cala_tamper_adj) + ((1.0 - alpha) * aud_cala_tamper_ema)
        return {
            "entity": "TamperProbe",
            "metric": "chain_depth",
            "ema": round(aud_cala_tamper_ema, 4),
            "slope": round(aud_cala_tamper_ema - aud_cala_tamper_prev, 4),
        }

    def filter_tamper_probe_above_cala(self, min_chain_depth: float = 35.0) -> List[AuditCacheLayerTamperProbeRecord]:
        """Return TamperProbe records in cache_layer where chain_depth_cala >= threshold."""
        return [r for r in self._aud_cala_tamper_registry.values() if r.chain_depth_cala >= min_chain_depth]

    def export_tamper_probe_snapshot_cala(self) -> str:
        """Serialize TamperProbe cache_layer registry state as JSON snapshot."""
        aud_cala_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_cala_stage,
                "chain_depth": r.chain_depth_cala,
                "score": r.compute_tamper_probe_score_cala(),
            }
            for r in self._aud_cala_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "cache_layer", "entity": "TamperProbe", "rows": aud_cala_tamper_rows}, indent=2)

@dataclass
class AuditCacheLayerComplianceDigestRecord:
    """Distributed Cache Adapter record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_cala_stage: str = "HASHED"
    verify_latency_cala: float = 11.5
    aud_cala_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "cala", "compliance_digest"])
    aud_cala_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_cala(self, weight: float = 1.06) -> float:
        """Evaluate cala weighted verify_latency score for ComplianceDigest."""
        aud_cala_compli_raw = (self.verify_latency_cala * weight) + 4.5
        aud_cala_compli_clamped = max(7.0, min(71.0, aud_cala_compli_raw))
        return round(aud_cala_compli_clamped, 4)

    def validate_compliance_digest_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest cache_layer invariants and verify_latency bounds [7.0, 71.0]."""
        aud_cala_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_cala_compli_issues.append("AUD-cala-06: missing compliance_digest_id")
        if self.verify_latency_cala < 7.0 or self.verify_latency_cala > 71.0:
            aud_cala_compli_issues.append(f"AUD-cala-06: verify_latency={self.verify_latency_cala} outside [7.0, 71.0]")
        if self.audit_cala_stage not in AUD_CACHE_LAYER_STATES:
            aud_cala_compli_issues.append(f"AUD-cala-06: invalid stage {self.audit_cala_stage}")
        return len(aud_cala_compli_issues) == 0, aud_cala_compli_issues


class AuditCacheLayerComplianceDigestProcessor:
    """Distributed Cache Adapter processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 71
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.06

    def __init__(self):
        self._aud_cala_compli_registry: Dict[str, AuditCacheLayerComplianceDigestRecord] = {}
        self._aud_cala_compli_audit: List[str] = []

    def upsert_compliance_digest_cala(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditCacheLayerComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in cache_layer."""
        aud_cala_compli_rec = AuditCacheLayerComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_cala_stage=stage,
            verify_latency_cala=float(value),
        )
        self._aud_cala_compli_registry[rec_id] = aud_cala_compli_rec
        self._aud_cala_compli_audit.append(f"AUD:cala:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_cala_compli_rec

    def quantiles_compliance_digest_band(self, aud_cala_compli_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ComplianceDigest verify_latency."""
        if not aud_cala_compli_values:
            return {"entity": "ComplianceDigest", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_cala_compli_sorted = sorted(round(v * self.AUD_COMPLIANCE_DIGEST_FACTOR + 4.5, 4) for v in aud_cala_compli_values)
        aud_cala_compli_k = len(aud_cala_compli_sorted) - 1
        aud_cala_compli_p25 = aud_cala_compli_sorted[int(0.25 * aud_cala_compli_k)]
        aud_cala_compli_p50 = aud_cala_compli_sorted[int(0.50 * aud_cala_compli_k)]
        aud_cala_compli_p90 = aud_cala_compli_sorted[int(0.90 * aud_cala_compli_k)]
        return {
            "entity": "ComplianceDigest",
            "metric": "verify_latency",
            "p25": aud_cala_compli_p25,
            "p50": aud_cala_compli_p50,
            "p90": aud_cala_compli_p90,
        }

    def filter_compliance_digest_above_cala(self, min_verify_latency: float = 24.5) -> List[AuditCacheLayerComplianceDigestRecord]:
        """Return ComplianceDigest records in cache_layer where verify_latency_cala >= threshold."""
        return [r for r in self._aud_cala_compli_registry.values() if r.verify_latency_cala >= min_verify_latency]

    def export_compliance_digest_snapshot_cala(self) -> str:
        """Serialize ComplianceDigest cache_layer registry state as JSON snapshot."""
        aud_cala_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_cala_stage,
                "verify_latency": r.verify_latency_cala,
                "score": r.compute_compliance_digest_score_cala(),
            }
            for r in self._aud_cala_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "cache_layer", "entity": "ComplianceDigest", "rows": aud_cala_compli_rows}, indent=2)
