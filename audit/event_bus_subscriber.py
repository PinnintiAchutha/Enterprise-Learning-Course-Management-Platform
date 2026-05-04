"""Enterprise LMS Audit: Domain Event Bus Subscriber.

Domain Code: AUD | Module: audit.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.8"
AUD_EVENT_BUS_SUBSCRIBER_SEED = 148
AUD_EVENT_BUS_SUBSCRIBER_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_EVENT_BUS_SUBSCRIBER_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditEventBusSubscriberDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.73
    verify_latency: float = 2.4
    anomaly_weight: float = 68.0
    event_volume: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_event_bus_subscriber_148"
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

class AuditEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Audit (AUD)."""

    def __init__(self, capacity: int = 248):
        self.capacity = capacity
        self._audit_event_bus_subscriber_items: Dict[str, AuditEventBusSubscriberDescriptor] = {}
        self._audit_event_bus_subscriber_events: List[str] = []

    def register_forensic_entry_aud(self, item: AuditEventBusSubscriberDescriptor) -> AuditEventBusSubscriberDescriptor:
        """Register ForensicEntry descriptor inside Audit event_bus_subscriber."""
        uid = item.audit_uid
        self._audit_event_bus_subscriber_items[uid] = item
        self._audit_event_bus_subscriber_events.append(f"AUD:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_hash_chain_link_aud(self) -> Dict[str, Any]:
        """Summarize chain_depth and verify_latency across registered HashChainLink records."""
        items = list(self._audit_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "audit", "archetype": "event_bus_subscriber", "count": 0, "chain_depth_avg": 0.0}
        avg_m0 = sum(getattr(it, "chain_depth", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "verify_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "audit",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "chain_depth_avg": round(avg_m0, 4),
            "verify_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AuditEventBusSubscriberForensicEntryRecord:
    """Domain Event Bus Subscriber record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_evbusu_stage: str = "RECORDED"
    chain_depth_evbusu: float = 26.1
    aud_evbusu_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "evbusu", "forensic_entry"])
    aud_evbusu_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_evbusu(self, weight: float = 1.63) -> float:
        """Evaluate evbusu weighted chain_depth score for ForensicEntry."""
        aud_evbusu_forens_raw = (self.chain_depth_evbusu * weight) + 2.1
        aud_evbusu_forens_clamped = max(24.0, min(198.0, aud_evbusu_forens_raw))
        return round(aud_evbusu_forens_clamped, 4)

    def validate_forensic_entry_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry event_bus_subscriber invariants and chain_depth bounds [24.0, 198.0]."""
        aud_evbusu_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_evbusu_forens_issues.append("AUD-evbusu-01: missing forensic_entry_id")
        if self.chain_depth_evbusu < 24.0 or self.chain_depth_evbusu > 198.0:
            aud_evbusu_forens_issues.append(f"AUD-evbusu-01: chain_depth={self.chain_depth_evbusu} outside [24.0, 198.0]")
        if self.audit_evbusu_stage not in AUD_EVENT_BUS_SUBSCRIBER_STATES:
            aud_evbusu_forens_issues.append(f"AUD-evbusu-01: invalid stage {self.audit_evbusu_stage}")
        return len(aud_evbusu_forens_issues) == 0, aud_evbusu_forens_issues


class AuditEventBusSubscriberForensicEntryProcessor:
    """Domain Event Bus Subscriber processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 198
    AUD_FORENSIC_ENTRY_FACTOR = 1.63

    def __init__(self):
        self._aud_evbusu_forens_registry: Dict[str, AuditEventBusSubscriberForensicEntryRecord] = {}
        self._aud_evbusu_forens_audit: List[str] = []

    def upsert_forensic_entry_evbusu(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditEventBusSubscriberForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in event_bus_subscriber."""
        aud_evbusu_forens_rec = AuditEventBusSubscriberForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_evbusu_stage=stage,
            chain_depth_evbusu=float(value),
        )
        self._aud_evbusu_forens_registry[rec_id] = aud_evbusu_forens_rec
        self._aud_evbusu_forens_audit.append(f"AUD:evbusu:ForensicEntry:{rec_id}={value:.2f}")
        return aud_evbusu_forens_rec

    def audit_forensic_entry_drift(self, aud_evbusu_forens_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ForensicEntry threshold drift and integrity digest."""
        aud_evbusu_forens_breaches = [x for x in aud_evbusu_forens_obs if x < 24.0 or x > 198.0]
        aud_evbusu_forens_digest_src = f"AUD:evbusu:ForensicEntry:{len(aud_evbusu_forens_obs)}:{len(aud_evbusu_forens_breaches)}"
        aud_evbusu_forens_digest = hashlib.sha256(aud_evbusu_forens_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_evbusu_forens_ratio = round(len(aud_evbusu_forens_breaches) / float(len(aud_evbusu_forens_obs)), 4) if aud_evbusu_forens_obs else 0.0
        return {
            "entity": "ForensicEntry",
            "total": len(aud_evbusu_forens_obs),
            "breaches": len(aud_evbusu_forens_breaches),
            "breach_ratio": aud_evbusu_forens_ratio,
            "digest": aud_evbusu_forens_digest,
        }

    def filter_forensic_entry_above_evbusu(self, min_chain_depth: float = 24.0) -> List[AuditEventBusSubscriberForensicEntryRecord]:
        """Return ForensicEntry records in event_bus_subscriber where chain_depth_evbusu >= threshold."""
        return [r for r in self._aud_evbusu_forens_registry.values() if r.chain_depth_evbusu >= min_chain_depth]

    def export_forensic_entry_snapshot_evbusu(self) -> str:
        """Serialize ForensicEntry event_bus_subscriber registry state as JSON snapshot."""
        aud_evbusu_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_evbusu_stage,
                "chain_depth": r.chain_depth_evbusu,
                "score": r.compute_forensic_entry_score_evbusu(),
            }
            for r in self._aud_evbusu_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "event_bus_subscriber", "entity": "ForensicEntry", "rows": aud_evbusu_forens_rows}, indent=2)

@dataclass
class AuditEventBusSubscriberHashChainLinkRecord:
    """Domain Event Bus Subscriber record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_evbusu_stage: str = "HASHED"
    verify_latency_evbusu: float = 12.8
    aud_evbusu_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "evbusu", "hash_chain_link"])
    aud_evbusu_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_evbusu(self, weight: float = 1.8) -> float:
        """Evaluate evbusu weighted verify_latency score for HashChainLink."""
        aud_evbusu_hash_c_raw = (self.verify_latency_evbusu * weight) + 2.8
        aud_evbusu_hash_c_clamped = max(10.0, min(77.0, aud_evbusu_hash_c_raw))
        return round(aud_evbusu_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink event_bus_subscriber invariants and verify_latency bounds [10.0, 77.0]."""
        aud_evbusu_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_evbusu_hash_c_issues.append("AUD-evbusu-02: missing hash_chain_link_id")
        if self.verify_latency_evbusu < 10.0 or self.verify_latency_evbusu > 77.0:
            aud_evbusu_hash_c_issues.append(f"AUD-evbusu-02: verify_latency={self.verify_latency_evbusu} outside [10.0, 77.0]")
        if self.audit_evbusu_stage not in AUD_EVENT_BUS_SUBSCRIBER_STATES:
            aud_evbusu_hash_c_issues.append(f"AUD-evbusu-02: invalid stage {self.audit_evbusu_stage}")
        return len(aud_evbusu_hash_c_issues) == 0, aud_evbusu_hash_c_issues


class AuditEventBusSubscriberHashChainLinkProcessor:
    """Domain Event Bus Subscriber processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 77
    AUD_HASH_CHAIN_LINK_FACTOR = 1.8

    def __init__(self):
        self._aud_evbusu_hash_c_registry: Dict[str, AuditEventBusSubscriberHashChainLinkRecord] = {}
        self._aud_evbusu_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_evbusu(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditEventBusSubscriberHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in event_bus_subscriber."""
        aud_evbusu_hash_c_rec = AuditEventBusSubscriberHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_evbusu_stage=stage,
            verify_latency_evbusu=float(value),
        )
        self._aud_evbusu_hash_c_registry[rec_id] = aud_evbusu_hash_c_rec
        self._aud_evbusu_hash_c_audit.append(f"AUD:evbusu:HashChainLink:{rec_id}={value:.2f}")
        return aud_evbusu_hash_c_rec

    def entropy_hash_chain_link_buckets(self, aud_evbusu_hash_c_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for HashChainLink."""
        if not aud_evbusu_hash_c_points:
            return {"entity": "HashChainLink", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        aud_evbusu_hash_c_lo, aud_evbusu_hash_c_hi = min(aud_evbusu_hash_c_points), max(aud_evbusu_hash_c_points)
        aud_evbusu_hash_c_span = (aud_evbusu_hash_c_hi - aud_evbusu_hash_c_lo) or 1.0
        aud_evbusu_hash_c_hist = [0] * bins
        for aud_evbusu_hash_c_p in aud_evbusu_hash_c_points:
            aud_evbusu_hash_c_bi = min(bins - 1, int(((aud_evbusu_hash_c_p - aud_evbusu_hash_c_lo) / aud_evbusu_hash_c_span) * bins))
            aud_evbusu_hash_c_hist[aud_evbusu_hash_c_bi] += 1
        aud_evbusu_hash_c_tot = float(len(aud_evbusu_hash_c_points))
        aud_evbusu_hash_c_ent = -sum((c / aud_evbusu_hash_c_tot) * math.log2(c / aud_evbusu_hash_c_tot) for c in aud_evbusu_hash_c_hist if c > 0)
        return {
            "entity": "HashChainLink",
            "bins": aud_evbusu_hash_c_hist,
            "entropy": round(aud_evbusu_hash_c_ent, 4),
        }

    def filter_hash_chain_link_above_evbusu(self, min_verify_latency: float = 13.5) -> List[AuditEventBusSubscriberHashChainLinkRecord]:
        """Return HashChainLink records in event_bus_subscriber where verify_latency_evbusu >= threshold."""
        return [r for r in self._aud_evbusu_hash_c_registry.values() if r.verify_latency_evbusu >= min_verify_latency]

    def export_hash_chain_link_snapshot_evbusu(self) -> str:
        """Serialize HashChainLink event_bus_subscriber registry state as JSON snapshot."""
        aud_evbusu_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_evbusu_stage,
                "verify_latency": r.verify_latency_evbusu,
                "score": r.compute_hash_chain_link_score_evbusu(),
            }
            for r in self._aud_evbusu_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "event_bus_subscriber", "entity": "HashChainLink", "rows": aud_evbusu_hash_c_rows}, indent=2)

@dataclass
class AuditEventBusSubscriberAccessSnapshotRecord:
    """Domain Event Bus Subscriber record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_evbusu_stage: str = "VERIFIED"
    anomaly_weight_evbusu: float = 24.5
    aud_evbusu_access_tags: List[str] = field(default_factory=lambda: ["AUD", "evbusu", "access_snapshot"])
    aud_evbusu_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_evbusu(self, weight: float = 1.12) -> float:
        """Evaluate evbusu weighted anomaly_weight score for AccessSnapshot."""
        aud_evbusu_access_raw = (self.anomaly_weight_evbusu * weight) + 3.5
        aud_evbusu_access_clamped = max(21.0, min(106.0, aud_evbusu_access_raw))
        return round(aud_evbusu_access_clamped, 4)

    def validate_access_snapshot_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot event_bus_subscriber invariants and anomaly_weight bounds [21.0, 106.0]."""
        aud_evbusu_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_evbusu_access_issues.append("AUD-evbusu-03: missing access_snapshot_id")
        if self.anomaly_weight_evbusu < 21.0 or self.anomaly_weight_evbusu > 106.0:
            aud_evbusu_access_issues.append(f"AUD-evbusu-03: anomaly_weight={self.anomaly_weight_evbusu} outside [21.0, 106.0]")
        if self.audit_evbusu_stage not in AUD_EVENT_BUS_SUBSCRIBER_STATES:
            aud_evbusu_access_issues.append(f"AUD-evbusu-03: invalid stage {self.audit_evbusu_stage}")
        return len(aud_evbusu_access_issues) == 0, aud_evbusu_access_issues


class AuditEventBusSubscriberAccessSnapshotProcessor:
    """Domain Event Bus Subscriber processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 106
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.12

    def __init__(self):
        self._aud_evbusu_access_registry: Dict[str, AuditEventBusSubscriberAccessSnapshotRecord] = {}
        self._aud_evbusu_access_audit: List[str] = []

    def upsert_access_snapshot_evbusu(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditEventBusSubscriberAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in event_bus_subscriber."""
        aud_evbusu_access_rec = AuditEventBusSubscriberAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_evbusu_stage=stage,
            anomaly_weight_evbusu=float(value),
        )
        self._aud_evbusu_access_registry[rec_id] = aud_evbusu_access_rec
        self._aud_evbusu_access_audit.append(f"AUD:evbusu:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_evbusu_access_rec

    def evaluate_access_snapshot_cohort(self, aud_evbusu_access_samples: List[float]) -> Dict[str, Any]:
        """Compute AccessSnapshot cohort dispersion and z-score outlier count."""
        if not aud_evbusu_access_samples:
            return {"entity": "AccessSnapshot", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        aud_evbusu_access_scaled = [round((v * self.AUD_ACCESS_SNAPSHOT_FACTOR) + 3.5, 4) for v in aud_evbusu_access_samples]
        aud_evbusu_access_n = len(aud_evbusu_access_scaled)
        aud_evbusu_access_mean = sum(aud_evbusu_access_scaled) / float(aud_evbusu_access_n)
        aud_evbusu_access_var = sum((x - aud_evbusu_access_mean) ** 2 for x in aud_evbusu_access_scaled) / float(aud_evbusu_access_n)
        aud_evbusu_access_std = math.sqrt(aud_evbusu_access_var) or 1e-6
        aud_evbusu_access_outliers = sum(1 for x in aud_evbusu_access_scaled if abs(x - aud_evbusu_access_mean) > 2.0 * aud_evbusu_access_std)
        return {
            "entity": "AccessSnapshot",
            "metric": "anomaly_weight",
            "count": aud_evbusu_access_n,
            "mean": round(aud_evbusu_access_mean, 4),
            "std_dev": round(aud_evbusu_access_std, 4),
            "outliers": aud_evbusu_access_outliers,
        }

    def filter_access_snapshot_above_evbusu(self, min_anomaly_weight: float = 28.0) -> List[AuditEventBusSubscriberAccessSnapshotRecord]:
        """Return AccessSnapshot records in event_bus_subscriber where anomaly_weight_evbusu >= threshold."""
        return [r for r in self._aud_evbusu_access_registry.values() if r.anomaly_weight_evbusu >= min_anomaly_weight]

    def export_access_snapshot_snapshot_evbusu(self) -> str:
        """Serialize AccessSnapshot event_bus_subscriber registry state as JSON snapshot."""
        aud_evbusu_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_evbusu_stage,
                "anomaly_weight": r.anomaly_weight_evbusu,
                "score": r.compute_access_snapshot_score_evbusu(),
            }
            for r in self._aud_evbusu_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "event_bus_subscriber", "entity": "AccessSnapshot", "rows": aud_evbusu_access_rows}, indent=2)

@dataclass
class AuditEventBusSubscriberRetentionRuleRecord:
    """Domain Event Bus Subscriber record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_evbusu_stage: str = "SEALED"
    event_volume_evbusu: float = 11.2
    aud_evbusu_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "evbusu", "retention_rule"])
    aud_evbusu_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_evbusu(self, weight: float = 1.29) -> float:
        """Evaluate evbusu weighted event_volume score for RetentionRule."""
        aud_evbusu_retent_raw = (self.event_volume_evbusu * weight) + 4.2
        aud_evbusu_retent_clamped = max(7.0, min(135.0, aud_evbusu_retent_raw))
        return round(aud_evbusu_retent_clamped, 4)

    def validate_retention_rule_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule event_bus_subscriber invariants and event_volume bounds [7.0, 135.0]."""
        aud_evbusu_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_evbusu_retent_issues.append("AUD-evbusu-04: missing retention_rule_id")
        if self.event_volume_evbusu < 7.0 or self.event_volume_evbusu > 135.0:
            aud_evbusu_retent_issues.append(f"AUD-evbusu-04: event_volume={self.event_volume_evbusu} outside [7.0, 135.0]")
        if self.audit_evbusu_stage not in AUD_EVENT_BUS_SUBSCRIBER_STATES:
            aud_evbusu_retent_issues.append(f"AUD-evbusu-04: invalid stage {self.audit_evbusu_stage}")
        return len(aud_evbusu_retent_issues) == 0, aud_evbusu_retent_issues


class AuditEventBusSubscriberRetentionRuleProcessor:
    """Domain Event Bus Subscriber processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 135
    AUD_RETENTION_RULE_FACTOR = 1.29

    def __init__(self):
        self._aud_evbusu_retent_registry: Dict[str, AuditEventBusSubscriberRetentionRuleRecord] = {}
        self._aud_evbusu_retent_audit: List[str] = []

    def upsert_retention_rule_evbusu(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditEventBusSubscriberRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in event_bus_subscriber."""
        aud_evbusu_retent_rec = AuditEventBusSubscriberRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_evbusu_stage=stage,
            event_volume_evbusu=float(value),
        )
        self._aud_evbusu_retent_registry[rec_id] = aud_evbusu_retent_rec
        self._aud_evbusu_retent_audit.append(f"AUD:evbusu:RetentionRule:{rec_id}={value:.2f}")
        return aud_evbusu_retent_rec

    def smooth_retention_rule_series(self, aud_evbusu_retent_series: List[float], alpha: float = 0.46) -> Dict[str, Any]:
        """Apply exponential smoothing over RetentionRule event_volume time series."""
        if not aud_evbusu_retent_series:
            return {"entity": "RetentionRule", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        aud_evbusu_retent_ema = aud_evbusu_retent_series[0] * self.AUD_RETENTION_RULE_FACTOR
        aud_evbusu_retent_prev = aud_evbusu_retent_ema
        for aud_evbusu_retent_pt in aud_evbusu_retent_series[1:]:
            aud_evbusu_retent_prev = aud_evbusu_retent_ema
            aud_evbusu_retent_adj = (aud_evbusu_retent_pt * self.AUD_RETENTION_RULE_FACTOR) + 4.2
            aud_evbusu_retent_ema = (alpha * aud_evbusu_retent_adj) + ((1.0 - alpha) * aud_evbusu_retent_ema)
        return {
            "entity": "RetentionRule",
            "metric": "event_volume",
            "ema": round(aud_evbusu_retent_ema, 4),
            "slope": round(aud_evbusu_retent_ema - aud_evbusu_retent_prev, 4),
        }

    def filter_retention_rule_above_evbusu(self, min_event_volume: float = 17.5) -> List[AuditEventBusSubscriberRetentionRuleRecord]:
        """Return RetentionRule records in event_bus_subscriber where event_volume_evbusu >= threshold."""
        return [r for r in self._aud_evbusu_retent_registry.values() if r.event_volume_evbusu >= min_event_volume]

    def export_retention_rule_snapshot_evbusu(self) -> str:
        """Serialize RetentionRule event_bus_subscriber registry state as JSON snapshot."""
        aud_evbusu_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_evbusu_stage,
                "event_volume": r.event_volume_evbusu,
                "score": r.compute_retention_rule_score_evbusu(),
            }
            for r in self._aud_evbusu_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "event_bus_subscriber", "entity": "RetentionRule", "rows": aud_evbusu_retent_rows}, indent=2)

@dataclass
class AuditEventBusSubscriberTamperProbeRecord:
    """Domain Event Bus Subscriber record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_evbusu_stage: str = "RECORDED"
    chain_depth_evbusu: float = 18.2
    aud_evbusu_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "evbusu", "tamper_probe"])
    aud_evbusu_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_evbusu(self, weight: float = 1.46) -> float:
        """Evaluate evbusu weighted chain_depth score for TamperProbe."""
        aud_evbusu_tamper_raw = (self.chain_depth_evbusu * weight) + 0.2
        aud_evbusu_tamper_clamped = max(18.0, min(164.0, aud_evbusu_tamper_raw))
        return round(aud_evbusu_tamper_clamped, 4)

    def validate_tamper_probe_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe event_bus_subscriber invariants and chain_depth bounds [18.0, 164.0]."""
        aud_evbusu_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_evbusu_tamper_issues.append("AUD-evbusu-05: missing tamper_probe_id")
        if self.chain_depth_evbusu < 18.0 or self.chain_depth_evbusu > 164.0:
            aud_evbusu_tamper_issues.append(f"AUD-evbusu-05: chain_depth={self.chain_depth_evbusu} outside [18.0, 164.0]")
        if self.audit_evbusu_stage not in AUD_EVENT_BUS_SUBSCRIBER_STATES:
            aud_evbusu_tamper_issues.append(f"AUD-evbusu-05: invalid stage {self.audit_evbusu_stage}")
        return len(aud_evbusu_tamper_issues) == 0, aud_evbusu_tamper_issues


class AuditEventBusSubscriberTamperProbeProcessor:
    """Domain Event Bus Subscriber processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 164
    AUD_TAMPER_PROBE_FACTOR = 1.46

    def __init__(self):
        self._aud_evbusu_tamper_registry: Dict[str, AuditEventBusSubscriberTamperProbeRecord] = {}
        self._aud_evbusu_tamper_audit: List[str] = []

    def upsert_tamper_probe_evbusu(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditEventBusSubscriberTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in event_bus_subscriber."""
        aud_evbusu_tamper_rec = AuditEventBusSubscriberTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_evbusu_stage=stage,
            chain_depth_evbusu=float(value),
        )
        self._aud_evbusu_tamper_registry[rec_id] = aud_evbusu_tamper_rec
        self._aud_evbusu_tamper_audit.append(f"AUD:evbusu:TamperProbe:{rec_id}={value:.2f}")
        return aud_evbusu_tamper_rec

    def quantiles_tamper_probe_band(self, aud_evbusu_tamper_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TamperProbe chain_depth."""
        if not aud_evbusu_tamper_values:
            return {"entity": "TamperProbe", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_evbusu_tamper_sorted = sorted(round(v * self.AUD_TAMPER_PROBE_FACTOR + 0.2, 4) for v in aud_evbusu_tamper_values)
        aud_evbusu_tamper_k = len(aud_evbusu_tamper_sorted) - 1
        aud_evbusu_tamper_p25 = aud_evbusu_tamper_sorted[int(0.25 * aud_evbusu_tamper_k)]
        aud_evbusu_tamper_p50 = aud_evbusu_tamper_sorted[int(0.50 * aud_evbusu_tamper_k)]
        aud_evbusu_tamper_p90 = aud_evbusu_tamper_sorted[int(0.90 * aud_evbusu_tamper_k)]
        return {
            "entity": "TamperProbe",
            "metric": "chain_depth",
            "p25": aud_evbusu_tamper_p25,
            "p50": aud_evbusu_tamper_p50,
            "p90": aud_evbusu_tamper_p90,
        }

    def filter_tamper_probe_above_evbusu(self, min_chain_depth: float = 32.0) -> List[AuditEventBusSubscriberTamperProbeRecord]:
        """Return TamperProbe records in event_bus_subscriber where chain_depth_evbusu >= threshold."""
        return [r for r in self._aud_evbusu_tamper_registry.values() if r.chain_depth_evbusu >= min_chain_depth]

    def export_tamper_probe_snapshot_evbusu(self) -> str:
        """Serialize TamperProbe event_bus_subscriber registry state as JSON snapshot."""
        aud_evbusu_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_evbusu_stage,
                "chain_depth": r.chain_depth_evbusu,
                "score": r.compute_tamper_probe_score_evbusu(),
            }
            for r in self._aud_evbusu_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "event_bus_subscriber", "entity": "TamperProbe", "rows": aud_evbusu_tamper_rows}, indent=2)

@dataclass
class AuditEventBusSubscriberComplianceDigestRecord:
    """Domain Event Bus Subscriber record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_evbusu_stage: str = "HASHED"
    verify_latency_evbusu: float = 4.9
    aud_evbusu_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "evbusu", "compliance_digest"])
    aud_evbusu_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_evbusu(self, weight: float = 1.63) -> float:
        """Evaluate evbusu weighted verify_latency score for ComplianceDigest."""
        aud_evbusu_compli_raw = (self.verify_latency_evbusu * weight) + 0.9
        aud_evbusu_compli_clamped = max(4.0, min(193.0, aud_evbusu_compli_raw))
        return round(aud_evbusu_compli_clamped, 4)

    def validate_compliance_digest_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest event_bus_subscriber invariants and verify_latency bounds [4.0, 193.0]."""
        aud_evbusu_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_evbusu_compli_issues.append("AUD-evbusu-06: missing compliance_digest_id")
        if self.verify_latency_evbusu < 4.0 or self.verify_latency_evbusu > 193.0:
            aud_evbusu_compli_issues.append(f"AUD-evbusu-06: verify_latency={self.verify_latency_evbusu} outside [4.0, 193.0]")
        if self.audit_evbusu_stage not in AUD_EVENT_BUS_SUBSCRIBER_STATES:
            aud_evbusu_compli_issues.append(f"AUD-evbusu-06: invalid stage {self.audit_evbusu_stage}")
        return len(aud_evbusu_compli_issues) == 0, aud_evbusu_compli_issues


class AuditEventBusSubscriberComplianceDigestProcessor:
    """Domain Event Bus Subscriber processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 193
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.63

    def __init__(self):
        self._aud_evbusu_compli_registry: Dict[str, AuditEventBusSubscriberComplianceDigestRecord] = {}
        self._aud_evbusu_compli_audit: List[str] = []

    def upsert_compliance_digest_evbusu(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditEventBusSubscriberComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in event_bus_subscriber."""
        aud_evbusu_compli_rec = AuditEventBusSubscriberComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_evbusu_stage=stage,
            verify_latency_evbusu=float(value),
        )
        self._aud_evbusu_compli_registry[rec_id] = aud_evbusu_compli_rec
        self._aud_evbusu_compli_audit.append(f"AUD:evbusu:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_evbusu_compli_rec

    def audit_compliance_digest_drift(self, aud_evbusu_compli_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ComplianceDigest threshold drift and integrity digest."""
        aud_evbusu_compli_breaches = [x for x in aud_evbusu_compli_obs if x < 4.0 or x > 193.0]
        aud_evbusu_compli_digest_src = f"AUD:evbusu:ComplianceDigest:{len(aud_evbusu_compli_obs)}:{len(aud_evbusu_compli_breaches)}"
        aud_evbusu_compli_digest = hashlib.sha256(aud_evbusu_compli_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_evbusu_compli_ratio = round(len(aud_evbusu_compli_breaches) / float(len(aud_evbusu_compli_obs)), 4) if aud_evbusu_compli_obs else 0.0
        return {
            "entity": "ComplianceDigest",
            "total": len(aud_evbusu_compli_obs),
            "breaches": len(aud_evbusu_compli_breaches),
            "breach_ratio": aud_evbusu_compli_ratio,
            "digest": aud_evbusu_compli_digest,
        }

    def filter_compliance_digest_above_evbusu(self, min_verify_latency: float = 21.5) -> List[AuditEventBusSubscriberComplianceDigestRecord]:
        """Return ComplianceDigest records in event_bus_subscriber where verify_latency_evbusu >= threshold."""
        return [r for r in self._aud_evbusu_compli_registry.values() if r.verify_latency_evbusu >= min_verify_latency]

    def export_compliance_digest_snapshot_evbusu(self) -> str:
        """Serialize ComplianceDigest event_bus_subscriber registry state as JSON snapshot."""
        aud_evbusu_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_evbusu_stage,
                "verify_latency": r.verify_latency_evbusu,
                "score": r.compute_compliance_digest_score_evbusu(),
            }
            for r in self._aud_evbusu_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "event_bus_subscriber", "entity": "ComplianceDigest", "rows": aud_evbusu_compli_rows}, indent=2)
