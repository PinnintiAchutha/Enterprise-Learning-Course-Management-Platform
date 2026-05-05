"""Enterprise LMS Audit: Alert & Notification Dispatcher.

Domain Code: AUD | Module: audit.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_NOTIFICATION_DISPATCHER_VERSION = "2.6.6"
AUD_NOTIFICATION_DISPATCHER_SEED = 246
AUD_NOTIFICATION_DISPATCHER_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_NOTIFICATION_DISPATCHER_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditNotificationDispatcherDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.71
    verify_latency: float = 1.3
    anomaly_weight: float = 76.0
    event_volume: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_notification_dispatcher_246"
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

class AuditNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Audit (AUD)."""

    def __init__(self, capacity: int = 346):
        self.capacity = capacity
        self._audit_notification_dispatcher_items: Dict[str, AuditNotificationDispatcherDescriptor] = {}
        self._audit_notification_dispatcher_events: List[str] = []

    def register_forensic_entry_aud(self, item: AuditNotificationDispatcherDescriptor) -> AuditNotificationDispatcherDescriptor:
        """Register ForensicEntry descriptor inside Audit notification_dispatcher."""
        uid = item.audit_uid
        self._audit_notification_dispatcher_items[uid] = item
        self._audit_notification_dispatcher_events.append(f"AUD:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_hash_chain_link_aud(self) -> Dict[str, Any]:
        """Summarize chain_depth and verify_latency across registered HashChainLink records."""
        items = list(self._audit_notification_dispatcher_items.values())
        if not items:
            return {"domain": "audit", "archetype": "notification_dispatcher", "count": 0, "chain_depth_avg": 0.0}
        avg_m0 = sum(getattr(it, "chain_depth", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "verify_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "audit",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "chain_depth_avg": round(avg_m0, 4),
            "verify_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AuditNotificationDispatcherForensicEntryRecord:
    """Alert & Notification Dispatcher record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_nodi_stage: str = "RECORDED"
    chain_depth_nodi: float = 25.3
    aud_nodi_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "nodi", "forensic_entry"])
    aud_nodi_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_nodi(self, weight: float = 1.76) -> float:
        """Evaluate nodi weighted chain_depth score for ForensicEntry."""
        aud_nodi_forens_raw = (self.chain_depth_nodi * weight) + 3.3
        aud_nodi_forens_clamped = max(22.0, min(146.0, aud_nodi_forens_raw))
        return round(aud_nodi_forens_clamped, 4)

    def validate_forensic_entry_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry notification_dispatcher invariants and chain_depth bounds [22.0, 146.0]."""
        aud_nodi_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_nodi_forens_issues.append("AUD-nodi-01: missing forensic_entry_id")
        if self.chain_depth_nodi < 22.0 or self.chain_depth_nodi > 146.0:
            aud_nodi_forens_issues.append(f"AUD-nodi-01: chain_depth={self.chain_depth_nodi} outside [22.0, 146.0]")
        if self.audit_nodi_stage not in AUD_NOTIFICATION_DISPATCHER_STATES:
            aud_nodi_forens_issues.append(f"AUD-nodi-01: invalid stage {self.audit_nodi_stage}")
        return len(aud_nodi_forens_issues) == 0, aud_nodi_forens_issues


class AuditNotificationDispatcherForensicEntryProcessor:
    """Alert & Notification Dispatcher processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 146
    AUD_FORENSIC_ENTRY_FACTOR = 1.76

    def __init__(self):
        self._aud_nodi_forens_registry: Dict[str, AuditNotificationDispatcherForensicEntryRecord] = {}
        self._aud_nodi_forens_audit: List[str] = []

    def upsert_forensic_entry_nodi(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditNotificationDispatcherForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in notification_dispatcher."""
        aud_nodi_forens_rec = AuditNotificationDispatcherForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_nodi_stage=stage,
            chain_depth_nodi=float(value),
        )
        self._aud_nodi_forens_registry[rec_id] = aud_nodi_forens_rec
        self._aud_nodi_forens_audit.append(f"AUD:nodi:ForensicEntry:{rec_id}={value:.2f}")
        return aud_nodi_forens_rec

    def quantiles_forensic_entry_band(self, aud_nodi_forens_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ForensicEntry chain_depth."""
        if not aud_nodi_forens_values:
            return {"entity": "ForensicEntry", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_nodi_forens_sorted = sorted(round(v * self.AUD_FORENSIC_ENTRY_FACTOR + 3.3, 4) for v in aud_nodi_forens_values)
        aud_nodi_forens_k = len(aud_nodi_forens_sorted) - 1
        aud_nodi_forens_p25 = aud_nodi_forens_sorted[int(0.25 * aud_nodi_forens_k)]
        aud_nodi_forens_p50 = aud_nodi_forens_sorted[int(0.50 * aud_nodi_forens_k)]
        aud_nodi_forens_p90 = aud_nodi_forens_sorted[int(0.90 * aud_nodi_forens_k)]
        return {
            "entity": "ForensicEntry",
            "metric": "chain_depth",
            "p25": aud_nodi_forens_p25,
            "p50": aud_nodi_forens_p50,
            "p90": aud_nodi_forens_p90,
        }

    def filter_forensic_entry_above_nodi(self, min_chain_depth: float = 22.0) -> List[AuditNotificationDispatcherForensicEntryRecord]:
        """Return ForensicEntry records in notification_dispatcher where chain_depth_nodi >= threshold."""
        return [r for r in self._aud_nodi_forens_registry.values() if r.chain_depth_nodi >= min_chain_depth]

    def export_forensic_entry_snapshot_nodi(self) -> str:
        """Serialize ForensicEntry notification_dispatcher registry state as JSON snapshot."""
        aud_nodi_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_nodi_stage,
                "chain_depth": r.chain_depth_nodi,
                "score": r.compute_forensic_entry_score_nodi(),
            }
            for r in self._aud_nodi_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "notification_dispatcher", "entity": "ForensicEntry", "rows": aud_nodi_forens_rows}, indent=2)

@dataclass
class AuditNotificationDispatcherHashChainLinkRecord:
    """Alert & Notification Dispatcher record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_nodi_stage: str = "HASHED"
    verify_latency_nodi: float = 12.4
    aud_nodi_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "nodi", "hash_chain_link"])
    aud_nodi_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_nodi(self, weight: float = 1.08) -> float:
        """Evaluate nodi weighted verify_latency score for HashChainLink."""
        aud_nodi_hash_c_raw = (self.verify_latency_nodi * weight) + 4.4
        aud_nodi_hash_c_clamped = max(8.0, min(175.0, aud_nodi_hash_c_raw))
        return round(aud_nodi_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink notification_dispatcher invariants and verify_latency bounds [8.0, 175.0]."""
        aud_nodi_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_nodi_hash_c_issues.append("AUD-nodi-02: missing hash_chain_link_id")
        if self.verify_latency_nodi < 8.0 or self.verify_latency_nodi > 175.0:
            aud_nodi_hash_c_issues.append(f"AUD-nodi-02: verify_latency={self.verify_latency_nodi} outside [8.0, 175.0]")
        if self.audit_nodi_stage not in AUD_NOTIFICATION_DISPATCHER_STATES:
            aud_nodi_hash_c_issues.append(f"AUD-nodi-02: invalid stage {self.audit_nodi_stage}")
        return len(aud_nodi_hash_c_issues) == 0, aud_nodi_hash_c_issues


class AuditNotificationDispatcherHashChainLinkProcessor:
    """Alert & Notification Dispatcher processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 175
    AUD_HASH_CHAIN_LINK_FACTOR = 1.08

    def __init__(self):
        self._aud_nodi_hash_c_registry: Dict[str, AuditNotificationDispatcherHashChainLinkRecord] = {}
        self._aud_nodi_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_nodi(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditNotificationDispatcherHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in notification_dispatcher."""
        aud_nodi_hash_c_rec = AuditNotificationDispatcherHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_nodi_stage=stage,
            verify_latency_nodi=float(value),
        )
        self._aud_nodi_hash_c_registry[rec_id] = aud_nodi_hash_c_rec
        self._aud_nodi_hash_c_audit.append(f"AUD:nodi:HashChainLink:{rec_id}={value:.2f}")
        return aud_nodi_hash_c_rec

    def audit_hash_chain_link_drift(self, aud_nodi_hash_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HashChainLink threshold drift and integrity digest."""
        aud_nodi_hash_c_breaches = [x for x in aud_nodi_hash_c_obs if x < 8.0 or x > 175.0]
        aud_nodi_hash_c_digest_src = f"AUD:nodi:HashChainLink:{len(aud_nodi_hash_c_obs)}:{len(aud_nodi_hash_c_breaches)}"
        aud_nodi_hash_c_digest = hashlib.sha256(aud_nodi_hash_c_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_nodi_hash_c_ratio = round(len(aud_nodi_hash_c_breaches) / float(len(aud_nodi_hash_c_obs)), 4) if aud_nodi_hash_c_obs else 0.0
        return {
            "entity": "HashChainLink",
            "total": len(aud_nodi_hash_c_obs),
            "breaches": len(aud_nodi_hash_c_breaches),
            "breach_ratio": aud_nodi_hash_c_ratio,
            "digest": aud_nodi_hash_c_digest,
        }

    def filter_hash_chain_link_above_nodi(self, min_verify_latency: float = 11.5) -> List[AuditNotificationDispatcherHashChainLinkRecord]:
        """Return HashChainLink records in notification_dispatcher where verify_latency_nodi >= threshold."""
        return [r for r in self._aud_nodi_hash_c_registry.values() if r.verify_latency_nodi >= min_verify_latency]

    def export_hash_chain_link_snapshot_nodi(self) -> str:
        """Serialize HashChainLink notification_dispatcher registry state as JSON snapshot."""
        aud_nodi_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_nodi_stage,
                "verify_latency": r.verify_latency_nodi,
                "score": r.compute_hash_chain_link_score_nodi(),
            }
            for r in self._aud_nodi_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "notification_dispatcher", "entity": "HashChainLink", "rows": aud_nodi_hash_c_rows}, indent=2)

@dataclass
class AuditNotificationDispatcherAccessSnapshotRecord:
    """Alert & Notification Dispatcher record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_nodi_stage: str = "VERIFIED"
    anomaly_weight_nodi: float = 19.8
    aud_nodi_access_tags: List[str] = field(default_factory=lambda: ["AUD", "nodi", "access_snapshot"])
    aud_nodi_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_nodi(self, weight: float = 1.25) -> float:
        """Evaluate nodi weighted anomaly_weight score for AccessSnapshot."""
        aud_nodi_access_raw = (self.anomaly_weight_nodi * weight) + 0.8
        aud_nodi_access_clamped = max(19.0, min(54.0, aud_nodi_access_raw))
        return round(aud_nodi_access_clamped, 4)

    def validate_access_snapshot_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot notification_dispatcher invariants and anomaly_weight bounds [19.0, 54.0]."""
        aud_nodi_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_nodi_access_issues.append("AUD-nodi-03: missing access_snapshot_id")
        if self.anomaly_weight_nodi < 19.0 or self.anomaly_weight_nodi > 54.0:
            aud_nodi_access_issues.append(f"AUD-nodi-03: anomaly_weight={self.anomaly_weight_nodi} outside [19.0, 54.0]")
        if self.audit_nodi_stage not in AUD_NOTIFICATION_DISPATCHER_STATES:
            aud_nodi_access_issues.append(f"AUD-nodi-03: invalid stage {self.audit_nodi_stage}")
        return len(aud_nodi_access_issues) == 0, aud_nodi_access_issues


class AuditNotificationDispatcherAccessSnapshotProcessor:
    """Alert & Notification Dispatcher processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 54
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.25

    def __init__(self):
        self._aud_nodi_access_registry: Dict[str, AuditNotificationDispatcherAccessSnapshotRecord] = {}
        self._aud_nodi_access_audit: List[str] = []

    def upsert_access_snapshot_nodi(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditNotificationDispatcherAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in notification_dispatcher."""
        aud_nodi_access_rec = AuditNotificationDispatcherAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_nodi_stage=stage,
            anomaly_weight_nodi=float(value),
        )
        self._aud_nodi_access_registry[rec_id] = aud_nodi_access_rec
        self._aud_nodi_access_audit.append(f"AUD:nodi:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_nodi_access_rec

    def entropy_access_snapshot_buckets(self, aud_nodi_access_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for AccessSnapshot."""
        if not aud_nodi_access_points:
            return {"entity": "AccessSnapshot", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        aud_nodi_access_lo, aud_nodi_access_hi = min(aud_nodi_access_points), max(aud_nodi_access_points)
        aud_nodi_access_span = (aud_nodi_access_hi - aud_nodi_access_lo) or 1.0
        aud_nodi_access_hist = [0] * bins
        for aud_nodi_access_p in aud_nodi_access_points:
            aud_nodi_access_bi = min(bins - 1, int(((aud_nodi_access_p - aud_nodi_access_lo) / aud_nodi_access_span) * bins))
            aud_nodi_access_hist[aud_nodi_access_bi] += 1
        aud_nodi_access_tot = float(len(aud_nodi_access_points))
        aud_nodi_access_ent = -sum((c / aud_nodi_access_tot) * math.log2(c / aud_nodi_access_tot) for c in aud_nodi_access_hist if c > 0)
        return {
            "entity": "AccessSnapshot",
            "bins": aud_nodi_access_hist,
            "entropy": round(aud_nodi_access_ent, 4),
        }

    def filter_access_snapshot_above_nodi(self, min_anomaly_weight: float = 26.0) -> List[AuditNotificationDispatcherAccessSnapshotRecord]:
        """Return AccessSnapshot records in notification_dispatcher where anomaly_weight_nodi >= threshold."""
        return [r for r in self._aud_nodi_access_registry.values() if r.anomaly_weight_nodi >= min_anomaly_weight]

    def export_access_snapshot_snapshot_nodi(self) -> str:
        """Serialize AccessSnapshot notification_dispatcher registry state as JSON snapshot."""
        aud_nodi_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_nodi_stage,
                "anomaly_weight": r.anomaly_weight_nodi,
                "score": r.compute_access_snapshot_score_nodi(),
            }
            for r in self._aud_nodi_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "notification_dispatcher", "entity": "AccessSnapshot", "rows": aud_nodi_access_rows}, indent=2)

@dataclass
class AuditNotificationDispatcherRetentionRuleRecord:
    """Alert & Notification Dispatcher record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_nodi_stage: str = "SEALED"
    event_volume_nodi: float = 6.9
    aud_nodi_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "nodi", "retention_rule"])
    aud_nodi_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_nodi(self, weight: float = 1.42) -> float:
        """Evaluate nodi weighted event_volume score for RetentionRule."""
        aud_nodi_retent_raw = (self.event_volume_nodi * weight) + 1.9
        aud_nodi_retent_clamped = max(5.0, min(83.0, aud_nodi_retent_raw))
        return round(aud_nodi_retent_clamped, 4)

    def validate_retention_rule_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule notification_dispatcher invariants and event_volume bounds [5.0, 83.0]."""
        aud_nodi_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_nodi_retent_issues.append("AUD-nodi-04: missing retention_rule_id")
        if self.event_volume_nodi < 5.0 or self.event_volume_nodi > 83.0:
            aud_nodi_retent_issues.append(f"AUD-nodi-04: event_volume={self.event_volume_nodi} outside [5.0, 83.0]")
        if self.audit_nodi_stage not in AUD_NOTIFICATION_DISPATCHER_STATES:
            aud_nodi_retent_issues.append(f"AUD-nodi-04: invalid stage {self.audit_nodi_stage}")
        return len(aud_nodi_retent_issues) == 0, aud_nodi_retent_issues


class AuditNotificationDispatcherRetentionRuleProcessor:
    """Alert & Notification Dispatcher processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 83
    AUD_RETENTION_RULE_FACTOR = 1.42

    def __init__(self):
        self._aud_nodi_retent_registry: Dict[str, AuditNotificationDispatcherRetentionRuleRecord] = {}
        self._aud_nodi_retent_audit: List[str] = []

    def upsert_retention_rule_nodi(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditNotificationDispatcherRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in notification_dispatcher."""
        aud_nodi_retent_rec = AuditNotificationDispatcherRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_nodi_stage=stage,
            event_volume_nodi=float(value),
        )
        self._aud_nodi_retent_registry[rec_id] = aud_nodi_retent_rec
        self._aud_nodi_retent_audit.append(f"AUD:nodi:RetentionRule:{rec_id}={value:.2f}")
        return aud_nodi_retent_rec

    def evaluate_retention_rule_cohort(self, aud_nodi_retent_samples: List[float]) -> Dict[str, Any]:
        """Compute RetentionRule cohort dispersion and z-score outlier count."""
        if not aud_nodi_retent_samples:
            return {"entity": "RetentionRule", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        aud_nodi_retent_scaled = [round((v * self.AUD_RETENTION_RULE_FACTOR) + 1.9, 4) for v in aud_nodi_retent_samples]
        aud_nodi_retent_n = len(aud_nodi_retent_scaled)
        aud_nodi_retent_mean = sum(aud_nodi_retent_scaled) / float(aud_nodi_retent_n)
        aud_nodi_retent_var = sum((x - aud_nodi_retent_mean) ** 2 for x in aud_nodi_retent_scaled) / float(aud_nodi_retent_n)
        aud_nodi_retent_std = math.sqrt(aud_nodi_retent_var) or 1e-6
        aud_nodi_retent_outliers = sum(1 for x in aud_nodi_retent_scaled if abs(x - aud_nodi_retent_mean) > 2.0 * aud_nodi_retent_std)
        return {
            "entity": "RetentionRule",
            "metric": "event_volume",
            "count": aud_nodi_retent_n,
            "mean": round(aud_nodi_retent_mean, 4),
            "std_dev": round(aud_nodi_retent_std, 4),
            "outliers": aud_nodi_retent_outliers,
        }

    def filter_retention_rule_above_nodi(self, min_event_volume: float = 15.5) -> List[AuditNotificationDispatcherRetentionRuleRecord]:
        """Return RetentionRule records in notification_dispatcher where event_volume_nodi >= threshold."""
        return [r for r in self._aud_nodi_retent_registry.values() if r.event_volume_nodi >= min_event_volume]

    def export_retention_rule_snapshot_nodi(self) -> str:
        """Serialize RetentionRule notification_dispatcher registry state as JSON snapshot."""
        aud_nodi_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_nodi_stage,
                "event_volume": r.event_volume_nodi,
                "score": r.compute_retention_rule_score_nodi(),
            }
            for r in self._aud_nodi_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "notification_dispatcher", "entity": "RetentionRule", "rows": aud_nodi_retent_rows}, indent=2)

@dataclass
class AuditNotificationDispatcherTamperProbeRecord:
    """Alert & Notification Dispatcher record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_nodi_stage: str = "RECORDED"
    chain_depth_nodi: float = 19.0
    aud_nodi_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "nodi", "tamper_probe"])
    aud_nodi_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_nodi(self, weight: float = 1.59) -> float:
        """Evaluate nodi weighted chain_depth score for TamperProbe."""
        aud_nodi_tamper_raw = (self.chain_depth_nodi * weight) + 3.0
        aud_nodi_tamper_clamped = max(16.0, min(112.0, aud_nodi_tamper_raw))
        return round(aud_nodi_tamper_clamped, 4)

    def validate_tamper_probe_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe notification_dispatcher invariants and chain_depth bounds [16.0, 112.0]."""
        aud_nodi_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_nodi_tamper_issues.append("AUD-nodi-05: missing tamper_probe_id")
        if self.chain_depth_nodi < 16.0 or self.chain_depth_nodi > 112.0:
            aud_nodi_tamper_issues.append(f"AUD-nodi-05: chain_depth={self.chain_depth_nodi} outside [16.0, 112.0]")
        if self.audit_nodi_stage not in AUD_NOTIFICATION_DISPATCHER_STATES:
            aud_nodi_tamper_issues.append(f"AUD-nodi-05: invalid stage {self.audit_nodi_stage}")
        return len(aud_nodi_tamper_issues) == 0, aud_nodi_tamper_issues


class AuditNotificationDispatcherTamperProbeProcessor:
    """Alert & Notification Dispatcher processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 112
    AUD_TAMPER_PROBE_FACTOR = 1.59

    def __init__(self):
        self._aud_nodi_tamper_registry: Dict[str, AuditNotificationDispatcherTamperProbeRecord] = {}
        self._aud_nodi_tamper_audit: List[str] = []

    def upsert_tamper_probe_nodi(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditNotificationDispatcherTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in notification_dispatcher."""
        aud_nodi_tamper_rec = AuditNotificationDispatcherTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_nodi_stage=stage,
            chain_depth_nodi=float(value),
        )
        self._aud_nodi_tamper_registry[rec_id] = aud_nodi_tamper_rec
        self._aud_nodi_tamper_audit.append(f"AUD:nodi:TamperProbe:{rec_id}={value:.2f}")
        return aud_nodi_tamper_rec

    def smooth_tamper_probe_series(self, aud_nodi_tamper_series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over TamperProbe chain_depth time series."""
        if not aud_nodi_tamper_series:
            return {"entity": "TamperProbe", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        aud_nodi_tamper_ema = aud_nodi_tamper_series[0] * self.AUD_TAMPER_PROBE_FACTOR
        aud_nodi_tamper_prev = aud_nodi_tamper_ema
        for aud_nodi_tamper_pt in aud_nodi_tamper_series[1:]:
            aud_nodi_tamper_prev = aud_nodi_tamper_ema
            aud_nodi_tamper_adj = (aud_nodi_tamper_pt * self.AUD_TAMPER_PROBE_FACTOR) + 3.0
            aud_nodi_tamper_ema = (alpha * aud_nodi_tamper_adj) + ((1.0 - alpha) * aud_nodi_tamper_ema)
        return {
            "entity": "TamperProbe",
            "metric": "chain_depth",
            "ema": round(aud_nodi_tamper_ema, 4),
            "slope": round(aud_nodi_tamper_ema - aud_nodi_tamper_prev, 4),
        }

    def filter_tamper_probe_above_nodi(self, min_chain_depth: float = 30.0) -> List[AuditNotificationDispatcherTamperProbeRecord]:
        """Return TamperProbe records in notification_dispatcher where chain_depth_nodi >= threshold."""
        return [r for r in self._aud_nodi_tamper_registry.values() if r.chain_depth_nodi >= min_chain_depth]

    def export_tamper_probe_snapshot_nodi(self) -> str:
        """Serialize TamperProbe notification_dispatcher registry state as JSON snapshot."""
        aud_nodi_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_nodi_stage,
                "chain_depth": r.chain_depth_nodi,
                "score": r.compute_tamper_probe_score_nodi(),
            }
            for r in self._aud_nodi_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "notification_dispatcher", "entity": "TamperProbe", "rows": aud_nodi_tamper_rows}, indent=2)

@dataclass
class AuditNotificationDispatcherComplianceDigestRecord:
    """Alert & Notification Dispatcher record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_nodi_stage: str = "HASHED"
    verify_latency_nodi: float = 6.1
    aud_nodi_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "nodi", "compliance_digest"])
    aud_nodi_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_nodi(self, weight: float = 1.76) -> float:
        """Evaluate nodi weighted verify_latency score for ComplianceDigest."""
        aud_nodi_compli_raw = (self.verify_latency_nodi * weight) + 4.1
        aud_nodi_compli_clamped = max(2.0, min(141.0, aud_nodi_compli_raw))
        return round(aud_nodi_compli_clamped, 4)

    def validate_compliance_digest_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest notification_dispatcher invariants and verify_latency bounds [2.0, 141.0]."""
        aud_nodi_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_nodi_compli_issues.append("AUD-nodi-06: missing compliance_digest_id")
        if self.verify_latency_nodi < 2.0 or self.verify_latency_nodi > 141.0:
            aud_nodi_compli_issues.append(f"AUD-nodi-06: verify_latency={self.verify_latency_nodi} outside [2.0, 141.0]")
        if self.audit_nodi_stage not in AUD_NOTIFICATION_DISPATCHER_STATES:
            aud_nodi_compli_issues.append(f"AUD-nodi-06: invalid stage {self.audit_nodi_stage}")
        return len(aud_nodi_compli_issues) == 0, aud_nodi_compli_issues


class AuditNotificationDispatcherComplianceDigestProcessor:
    """Alert & Notification Dispatcher processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 141
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.76

    def __init__(self):
        self._aud_nodi_compli_registry: Dict[str, AuditNotificationDispatcherComplianceDigestRecord] = {}
        self._aud_nodi_compli_audit: List[str] = []

    def upsert_compliance_digest_nodi(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditNotificationDispatcherComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in notification_dispatcher."""
        aud_nodi_compli_rec = AuditNotificationDispatcherComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_nodi_stage=stage,
            verify_latency_nodi=float(value),
        )
        self._aud_nodi_compli_registry[rec_id] = aud_nodi_compli_rec
        self._aud_nodi_compli_audit.append(f"AUD:nodi:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_nodi_compli_rec

    def quantiles_compliance_digest_band(self, aud_nodi_compli_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ComplianceDigest verify_latency."""
        if not aud_nodi_compli_values:
            return {"entity": "ComplianceDigest", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_nodi_compli_sorted = sorted(round(v * self.AUD_COMPLIANCE_DIGEST_FACTOR + 4.1, 4) for v in aud_nodi_compli_values)
        aud_nodi_compli_k = len(aud_nodi_compli_sorted) - 1
        aud_nodi_compli_p25 = aud_nodi_compli_sorted[int(0.25 * aud_nodi_compli_k)]
        aud_nodi_compli_p50 = aud_nodi_compli_sorted[int(0.50 * aud_nodi_compli_k)]
        aud_nodi_compli_p90 = aud_nodi_compli_sorted[int(0.90 * aud_nodi_compli_k)]
        return {
            "entity": "ComplianceDigest",
            "metric": "verify_latency",
            "p25": aud_nodi_compli_p25,
            "p50": aud_nodi_compli_p50,
            "p90": aud_nodi_compli_p90,
        }

    def filter_compliance_digest_above_nodi(self, min_verify_latency: float = 19.5) -> List[AuditNotificationDispatcherComplianceDigestRecord]:
        """Return ComplianceDigest records in notification_dispatcher where verify_latency_nodi >= threshold."""
        return [r for r in self._aud_nodi_compli_registry.values() if r.verify_latency_nodi >= min_verify_latency]

    def export_compliance_digest_snapshot_nodi(self) -> str:
        """Serialize ComplianceDigest notification_dispatcher registry state as JSON snapshot."""
        aud_nodi_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_nodi_stage,
                "verify_latency": r.verify_latency_nodi,
                "score": r.compute_compliance_digest_score_nodi(),
            }
            for r in self._aud_nodi_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "notification_dispatcher", "entity": "ComplianceDigest", "rows": aud_nodi_compli_rows}, indent=2)
