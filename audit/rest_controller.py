"""Enterprise LMS Audit: REST API Endpoint Controller.

Domain Code: AUD | Module: audit.rest_controller
Implements request validation, route dispatch, and structured response envelopes for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_REST_CONTROLLER_VERSION = "2.6.0"
AUD_REST_CONTROLLER_SEED = 190
AUD_REST_CONTROLLER_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_REST_CONTROLLER_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditRestControllerDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.65
    verify_latency: float = 1.5
    anomaly_weight: float = 20.0
    event_volume: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_rest_controller_190"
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

class AuditRestControllerService:
    """Specialized REST API Endpoint Controller controller for Audit (AUD)."""

    def __init__(self, capacity: int = 290):
        self.capacity = capacity
        self._audit_rest_controller_items: Dict[str, AuditRestControllerDescriptor] = {}
        self._audit_rest_controller_events: List[str] = []

    def register_forensic_entry_aud(self, item: AuditRestControllerDescriptor) -> AuditRestControllerDescriptor:
        """Register ForensicEntry descriptor inside Audit rest_controller."""
        uid = item.audit_uid
        self._audit_rest_controller_items[uid] = item
        self._audit_rest_controller_events.append(f"AUD:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_hash_chain_link_aud(self) -> Dict[str, Any]:
        """Summarize chain_depth and verify_latency across registered HashChainLink records."""
        items = list(self._audit_rest_controller_items.values())
        if not items:
            return {"domain": "audit", "archetype": "rest_controller", "count": 0, "chain_depth_avg": 0.0}
        avg_m0 = sum(getattr(it, "chain_depth", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "verify_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "audit",
            "archetype": "rest_controller",
            "count": len(items),
            "chain_depth_avg": round(avg_m0, 4),
            "verify_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AuditRestControllerForensicEntryRecord:
    """REST API Endpoint Controller record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_reco_stage: str = "RECORDED"
    chain_depth_reco: float = 16.6
    aud_reco_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "reco", "forensic_entry"])
    aud_reco_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_reco(self, weight: float = 1.2) -> float:
        """Evaluate reco weighted chain_depth score for ForensicEntry."""
        aud_reco_forens_raw = (self.chain_depth_reco * weight) + 0.6
        aud_reco_forens_clamped = max(16.0, min(90.0, aud_reco_forens_raw))
        return round(aud_reco_forens_clamped, 4)

    def validate_forensic_entry_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry rest_controller invariants and chain_depth bounds [16.0, 90.0]."""
        aud_reco_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_reco_forens_issues.append("AUD-reco-01: missing forensic_entry_id")
        if self.chain_depth_reco < 16.0 or self.chain_depth_reco > 90.0:
            aud_reco_forens_issues.append(f"AUD-reco-01: chain_depth={self.chain_depth_reco} outside [16.0, 90.0]")
        if self.audit_reco_stage not in AUD_REST_CONTROLLER_STATES:
            aud_reco_forens_issues.append(f"AUD-reco-01: invalid stage {self.audit_reco_stage}")
        return len(aud_reco_forens_issues) == 0, aud_reco_forens_issues


class AuditRestControllerForensicEntryProcessor:
    """REST API Endpoint Controller processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 90
    AUD_FORENSIC_ENTRY_FACTOR = 1.2

    def __init__(self):
        self._aud_reco_forens_registry: Dict[str, AuditRestControllerForensicEntryRecord] = {}
        self._aud_reco_forens_audit: List[str] = []

    def upsert_forensic_entry_reco(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditRestControllerForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in rest_controller."""
        aud_reco_forens_rec = AuditRestControllerForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_reco_stage=stage,
            chain_depth_reco=float(value),
        )
        self._aud_reco_forens_registry[rec_id] = aud_reco_forens_rec
        self._aud_reco_forens_audit.append(f"AUD:reco:ForensicEntry:{rec_id}={value:.2f}")
        return aud_reco_forens_rec

    def entropy_forensic_entry_buckets(self, aud_reco_forens_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ForensicEntry."""
        if not aud_reco_forens_points:
            return {"entity": "ForensicEntry", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        aud_reco_forens_lo, aud_reco_forens_hi = min(aud_reco_forens_points), max(aud_reco_forens_points)
        aud_reco_forens_span = (aud_reco_forens_hi - aud_reco_forens_lo) or 1.0
        aud_reco_forens_hist = [0] * bins
        for aud_reco_forens_p in aud_reco_forens_points:
            aud_reco_forens_bi = min(bins - 1, int(((aud_reco_forens_p - aud_reco_forens_lo) / aud_reco_forens_span) * bins))
            aud_reco_forens_hist[aud_reco_forens_bi] += 1
        aud_reco_forens_tot = float(len(aud_reco_forens_points))
        aud_reco_forens_ent = -sum((c / aud_reco_forens_tot) * math.log2(c / aud_reco_forens_tot) for c in aud_reco_forens_hist if c > 0)
        return {
            "entity": "ForensicEntry",
            "bins": aud_reco_forens_hist,
            "entropy": round(aud_reco_forens_ent, 4),
        }

    def filter_forensic_entry_above_reco(self, min_chain_depth: float = 16.0) -> List[AuditRestControllerForensicEntryRecord]:
        """Return ForensicEntry records in rest_controller where chain_depth_reco >= threshold."""
        return [r for r in self._aud_reco_forens_registry.values() if r.chain_depth_reco >= min_chain_depth]

    def export_forensic_entry_snapshot_reco(self) -> str:
        """Serialize ForensicEntry rest_controller registry state as JSON snapshot."""
        aud_reco_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_reco_stage,
                "chain_depth": r.chain_depth_reco,
                "score": r.compute_forensic_entry_score_reco(),
            }
            for r in self._aud_reco_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "rest_controller", "entity": "ForensicEntry", "rows": aud_reco_forens_rows}, indent=2)

@dataclass
class AuditRestControllerHashChainLinkRecord:
    """REST API Endpoint Controller record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_reco_stage: str = "HASHED"
    verify_latency_reco: float = 2.8
    aud_reco_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "reco", "hash_chain_link"])
    aud_reco_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_reco(self, weight: float = 1.37) -> float:
        """Evaluate reco weighted verify_latency score for HashChainLink."""
        aud_reco_hash_c_raw = (self.verify_latency_reco * weight) + 0.8
        aud_reco_hash_c_clamped = max(2.0, min(119.0, aud_reco_hash_c_raw))
        return round(aud_reco_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink rest_controller invariants and verify_latency bounds [2.0, 119.0]."""
        aud_reco_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_reco_hash_c_issues.append("AUD-reco-02: missing hash_chain_link_id")
        if self.verify_latency_reco < 2.0 or self.verify_latency_reco > 119.0:
            aud_reco_hash_c_issues.append(f"AUD-reco-02: verify_latency={self.verify_latency_reco} outside [2.0, 119.0]")
        if self.audit_reco_stage not in AUD_REST_CONTROLLER_STATES:
            aud_reco_hash_c_issues.append(f"AUD-reco-02: invalid stage {self.audit_reco_stage}")
        return len(aud_reco_hash_c_issues) == 0, aud_reco_hash_c_issues


class AuditRestControllerHashChainLinkProcessor:
    """REST API Endpoint Controller processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 119
    AUD_HASH_CHAIN_LINK_FACTOR = 1.37

    def __init__(self):
        self._aud_reco_hash_c_registry: Dict[str, AuditRestControllerHashChainLinkRecord] = {}
        self._aud_reco_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_reco(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditRestControllerHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in rest_controller."""
        aud_reco_hash_c_rec = AuditRestControllerHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_reco_stage=stage,
            verify_latency_reco=float(value),
        )
        self._aud_reco_hash_c_registry[rec_id] = aud_reco_hash_c_rec
        self._aud_reco_hash_c_audit.append(f"AUD:reco:HashChainLink:{rec_id}={value:.2f}")
        return aud_reco_hash_c_rec

    def evaluate_hash_chain_link_cohort(self, aud_reco_hash_c_samples: List[float]) -> Dict[str, Any]:
        """Compute HashChainLink cohort dispersion and z-score outlier count."""
        if not aud_reco_hash_c_samples:
            return {"entity": "HashChainLink", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        aud_reco_hash_c_scaled = [round((v * self.AUD_HASH_CHAIN_LINK_FACTOR) + 0.8, 4) for v in aud_reco_hash_c_samples]
        aud_reco_hash_c_n = len(aud_reco_hash_c_scaled)
        aud_reco_hash_c_mean = sum(aud_reco_hash_c_scaled) / float(aud_reco_hash_c_n)
        aud_reco_hash_c_var = sum((x - aud_reco_hash_c_mean) ** 2 for x in aud_reco_hash_c_scaled) / float(aud_reco_hash_c_n)
        aud_reco_hash_c_std = math.sqrt(aud_reco_hash_c_var) or 1e-6
        aud_reco_hash_c_outliers = sum(1 for x in aud_reco_hash_c_scaled if abs(x - aud_reco_hash_c_mean) > 2.0 * aud_reco_hash_c_std)
        return {
            "entity": "HashChainLink",
            "metric": "verify_latency",
            "count": aud_reco_hash_c_n,
            "mean": round(aud_reco_hash_c_mean, 4),
            "std_dev": round(aud_reco_hash_c_std, 4),
            "outliers": aud_reco_hash_c_outliers,
        }

    def filter_hash_chain_link_above_reco(self, min_verify_latency: float = 5.5) -> List[AuditRestControllerHashChainLinkRecord]:
        """Return HashChainLink records in rest_controller where verify_latency_reco >= threshold."""
        return [r for r in self._aud_reco_hash_c_registry.values() if r.verify_latency_reco >= min_verify_latency]

    def export_hash_chain_link_snapshot_reco(self) -> str:
        """Serialize HashChainLink rest_controller registry state as JSON snapshot."""
        aud_reco_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_reco_stage,
                "verify_latency": r.verify_latency_reco,
                "score": r.compute_hash_chain_link_score_reco(),
            }
            for r in self._aud_reco_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "rest_controller", "entity": "HashChainLink", "rows": aud_reco_hash_c_rows}, indent=2)

@dataclass
class AuditRestControllerAccessSnapshotRecord:
    """REST API Endpoint Controller record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_reco_stage: str = "VERIFIED"
    anomaly_weight_reco: float = 14.0
    aud_reco_access_tags: List[str] = field(default_factory=lambda: ["AUD", "reco", "access_snapshot"])
    aud_reco_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_reco(self, weight: float = 1.54) -> float:
        """Evaluate reco weighted anomaly_weight score for AccessSnapshot."""
        aud_reco_access_raw = (self.anomaly_weight_reco * weight) + 1.0
        aud_reco_access_clamped = max(13.0, min(148.0, aud_reco_access_raw))
        return round(aud_reco_access_clamped, 4)

    def validate_access_snapshot_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot rest_controller invariants and anomaly_weight bounds [13.0, 148.0]."""
        aud_reco_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_reco_access_issues.append("AUD-reco-03: missing access_snapshot_id")
        if self.anomaly_weight_reco < 13.0 or self.anomaly_weight_reco > 148.0:
            aud_reco_access_issues.append(f"AUD-reco-03: anomaly_weight={self.anomaly_weight_reco} outside [13.0, 148.0]")
        if self.audit_reco_stage not in AUD_REST_CONTROLLER_STATES:
            aud_reco_access_issues.append(f"AUD-reco-03: invalid stage {self.audit_reco_stage}")
        return len(aud_reco_access_issues) == 0, aud_reco_access_issues


class AuditRestControllerAccessSnapshotProcessor:
    """REST API Endpoint Controller processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 148
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.54

    def __init__(self):
        self._aud_reco_access_registry: Dict[str, AuditRestControllerAccessSnapshotRecord] = {}
        self._aud_reco_access_audit: List[str] = []

    def upsert_access_snapshot_reco(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditRestControllerAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in rest_controller."""
        aud_reco_access_rec = AuditRestControllerAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_reco_stage=stage,
            anomaly_weight_reco=float(value),
        )
        self._aud_reco_access_registry[rec_id] = aud_reco_access_rec
        self._aud_reco_access_audit.append(f"AUD:reco:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_reco_access_rec

    def smooth_access_snapshot_series(self, aud_reco_access_series: List[float], alpha: float = 0.27) -> Dict[str, Any]:
        """Apply exponential smoothing over AccessSnapshot anomaly_weight time series."""
        if not aud_reco_access_series:
            return {"entity": "AccessSnapshot", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        aud_reco_access_ema = aud_reco_access_series[0] * self.AUD_ACCESS_SNAPSHOT_FACTOR
        aud_reco_access_prev = aud_reco_access_ema
        for aud_reco_access_pt in aud_reco_access_series[1:]:
            aud_reco_access_prev = aud_reco_access_ema
            aud_reco_access_adj = (aud_reco_access_pt * self.AUD_ACCESS_SNAPSHOT_FACTOR) + 1.0
            aud_reco_access_ema = (alpha * aud_reco_access_adj) + ((1.0 - alpha) * aud_reco_access_ema)
        return {
            "entity": "AccessSnapshot",
            "metric": "anomaly_weight",
            "ema": round(aud_reco_access_ema, 4),
            "slope": round(aud_reco_access_ema - aud_reco_access_prev, 4),
        }

    def filter_access_snapshot_above_reco(self, min_anomaly_weight: float = 20.0) -> List[AuditRestControllerAccessSnapshotRecord]:
        """Return AccessSnapshot records in rest_controller where anomaly_weight_reco >= threshold."""
        return [r for r in self._aud_reco_access_registry.values() if r.anomaly_weight_reco >= min_anomaly_weight]

    def export_access_snapshot_snapshot_reco(self) -> str:
        """Serialize AccessSnapshot rest_controller registry state as JSON snapshot."""
        aud_reco_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_reco_stage,
                "anomaly_weight": r.anomaly_weight_reco,
                "score": r.compute_access_snapshot_score_reco(),
            }
            for r in self._aud_reco_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "rest_controller", "entity": "AccessSnapshot", "rows": aud_reco_access_rows}, indent=2)

@dataclass
class AuditRestControllerRetentionRuleRecord:
    """REST API Endpoint Controller record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_reco_stage: str = "SEALED"
    event_volume_reco: float = 25.2
    aud_reco_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "reco", "retention_rule"])
    aud_reco_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_reco(self, weight: float = 1.71) -> float:
        """Evaluate reco weighted event_volume score for RetentionRule."""
        aud_reco_retent_raw = (self.event_volume_reco * weight) + 1.2
        aud_reco_retent_clamped = max(24.0, min(177.0, aud_reco_retent_raw))
        return round(aud_reco_retent_clamped, 4)

    def validate_retention_rule_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule rest_controller invariants and event_volume bounds [24.0, 177.0]."""
        aud_reco_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_reco_retent_issues.append("AUD-reco-04: missing retention_rule_id")
        if self.event_volume_reco < 24.0 or self.event_volume_reco > 177.0:
            aud_reco_retent_issues.append(f"AUD-reco-04: event_volume={self.event_volume_reco} outside [24.0, 177.0]")
        if self.audit_reco_stage not in AUD_REST_CONTROLLER_STATES:
            aud_reco_retent_issues.append(f"AUD-reco-04: invalid stage {self.audit_reco_stage}")
        return len(aud_reco_retent_issues) == 0, aud_reco_retent_issues


class AuditRestControllerRetentionRuleProcessor:
    """REST API Endpoint Controller processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 177
    AUD_RETENTION_RULE_FACTOR = 1.71

    def __init__(self):
        self._aud_reco_retent_registry: Dict[str, AuditRestControllerRetentionRuleRecord] = {}
        self._aud_reco_retent_audit: List[str] = []

    def upsert_retention_rule_reco(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditRestControllerRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in rest_controller."""
        aud_reco_retent_rec = AuditRestControllerRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_reco_stage=stage,
            event_volume_reco=float(value),
        )
        self._aud_reco_retent_registry[rec_id] = aud_reco_retent_rec
        self._aud_reco_retent_audit.append(f"AUD:reco:RetentionRule:{rec_id}={value:.2f}")
        return aud_reco_retent_rec

    def quantiles_retention_rule_band(self, aud_reco_retent_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RetentionRule event_volume."""
        if not aud_reco_retent_values:
            return {"entity": "RetentionRule", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_reco_retent_sorted = sorted(round(v * self.AUD_RETENTION_RULE_FACTOR + 1.2, 4) for v in aud_reco_retent_values)
        aud_reco_retent_k = len(aud_reco_retent_sorted) - 1
        aud_reco_retent_p25 = aud_reco_retent_sorted[int(0.25 * aud_reco_retent_k)]
        aud_reco_retent_p50 = aud_reco_retent_sorted[int(0.50 * aud_reco_retent_k)]
        aud_reco_retent_p90 = aud_reco_retent_sorted[int(0.90 * aud_reco_retent_k)]
        return {
            "entity": "RetentionRule",
            "metric": "event_volume",
            "p25": aud_reco_retent_p25,
            "p50": aud_reco_retent_p50,
            "p90": aud_reco_retent_p90,
        }

    def filter_retention_rule_above_reco(self, min_event_volume: float = 34.5) -> List[AuditRestControllerRetentionRuleRecord]:
        """Return RetentionRule records in rest_controller where event_volume_reco >= threshold."""
        return [r for r in self._aud_reco_retent_registry.values() if r.event_volume_reco >= min_event_volume]

    def export_retention_rule_snapshot_reco(self) -> str:
        """Serialize RetentionRule rest_controller registry state as JSON snapshot."""
        aud_reco_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_reco_stage,
                "event_volume": r.event_volume_reco,
                "score": r.compute_retention_rule_score_reco(),
            }
            for r in self._aud_reco_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "rest_controller", "entity": "RetentionRule", "rows": aud_reco_retent_rows}, indent=2)

@dataclass
class AuditRestControllerTamperProbeRecord:
    """REST API Endpoint Controller record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_reco_stage: str = "RECORDED"
    chain_depth_reco: float = 11.4
    aud_reco_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "reco", "tamper_probe"])
    aud_reco_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_reco(self, weight: float = 1.03) -> float:
        """Evaluate reco weighted chain_depth score for TamperProbe."""
        aud_reco_tamper_raw = (self.chain_depth_reco * weight) + 1.4
        aud_reco_tamper_clamped = max(10.0, min(56.0, aud_reco_tamper_raw))
        return round(aud_reco_tamper_clamped, 4)

    def validate_tamper_probe_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe rest_controller invariants and chain_depth bounds [10.0, 56.0]."""
        aud_reco_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_reco_tamper_issues.append("AUD-reco-05: missing tamper_probe_id")
        if self.chain_depth_reco < 10.0 or self.chain_depth_reco > 56.0:
            aud_reco_tamper_issues.append(f"AUD-reco-05: chain_depth={self.chain_depth_reco} outside [10.0, 56.0]")
        if self.audit_reco_stage not in AUD_REST_CONTROLLER_STATES:
            aud_reco_tamper_issues.append(f"AUD-reco-05: invalid stage {self.audit_reco_stage}")
        return len(aud_reco_tamper_issues) == 0, aud_reco_tamper_issues


class AuditRestControllerTamperProbeProcessor:
    """REST API Endpoint Controller processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 56
    AUD_TAMPER_PROBE_FACTOR = 1.03

    def __init__(self):
        self._aud_reco_tamper_registry: Dict[str, AuditRestControllerTamperProbeRecord] = {}
        self._aud_reco_tamper_audit: List[str] = []

    def upsert_tamper_probe_reco(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditRestControllerTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in rest_controller."""
        aud_reco_tamper_rec = AuditRestControllerTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_reco_stage=stage,
            chain_depth_reco=float(value),
        )
        self._aud_reco_tamper_registry[rec_id] = aud_reco_tamper_rec
        self._aud_reco_tamper_audit.append(f"AUD:reco:TamperProbe:{rec_id}={value:.2f}")
        return aud_reco_tamper_rec

    def audit_tamper_probe_drift(self, aud_reco_tamper_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TamperProbe threshold drift and integrity digest."""
        aud_reco_tamper_breaches = [x for x in aud_reco_tamper_obs if x < 10.0 or x > 56.0]
        aud_reco_tamper_digest_src = f"AUD:reco:TamperProbe:{len(aud_reco_tamper_obs)}:{len(aud_reco_tamper_breaches)}"
        aud_reco_tamper_digest = hashlib.sha256(aud_reco_tamper_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_reco_tamper_ratio = round(len(aud_reco_tamper_breaches) / float(len(aud_reco_tamper_obs)), 4) if aud_reco_tamper_obs else 0.0
        return {
            "entity": "TamperProbe",
            "total": len(aud_reco_tamper_obs),
            "breaches": len(aud_reco_tamper_breaches),
            "breach_ratio": aud_reco_tamper_ratio,
            "digest": aud_reco_tamper_digest,
        }

    def filter_tamper_probe_above_reco(self, min_chain_depth: float = 24.0) -> List[AuditRestControllerTamperProbeRecord]:
        """Return TamperProbe records in rest_controller where chain_depth_reco >= threshold."""
        return [r for r in self._aud_reco_tamper_registry.values() if r.chain_depth_reco >= min_chain_depth]

    def export_tamper_probe_snapshot_reco(self) -> str:
        """Serialize TamperProbe rest_controller registry state as JSON snapshot."""
        aud_reco_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_reco_stage,
                "chain_depth": r.chain_depth_reco,
                "score": r.compute_tamper_probe_score_reco(),
            }
            for r in self._aud_reco_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "rest_controller", "entity": "TamperProbe", "rows": aud_reco_tamper_rows}, indent=2)

@dataclass
class AuditRestControllerComplianceDigestRecord:
    """REST API Endpoint Controller record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_reco_stage: str = "HASHED"
    verify_latency_reco: float = 22.6
    aud_reco_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "reco", "compliance_digest"])
    aud_reco_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_reco(self, weight: float = 1.2) -> float:
        """Evaluate reco weighted verify_latency score for ComplianceDigest."""
        aud_reco_compli_raw = (self.verify_latency_reco * weight) + 1.6
        aud_reco_compli_clamped = max(21.0, min(85.0, aud_reco_compli_raw))
        return round(aud_reco_compli_clamped, 4)

    def validate_compliance_digest_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest rest_controller invariants and verify_latency bounds [21.0, 85.0]."""
        aud_reco_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_reco_compli_issues.append("AUD-reco-06: missing compliance_digest_id")
        if self.verify_latency_reco < 21.0 or self.verify_latency_reco > 85.0:
            aud_reco_compli_issues.append(f"AUD-reco-06: verify_latency={self.verify_latency_reco} outside [21.0, 85.0]")
        if self.audit_reco_stage not in AUD_REST_CONTROLLER_STATES:
            aud_reco_compli_issues.append(f"AUD-reco-06: invalid stage {self.audit_reco_stage}")
        return len(aud_reco_compli_issues) == 0, aud_reco_compli_issues


class AuditRestControllerComplianceDigestProcessor:
    """REST API Endpoint Controller processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 85
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.2

    def __init__(self):
        self._aud_reco_compli_registry: Dict[str, AuditRestControllerComplianceDigestRecord] = {}
        self._aud_reco_compli_audit: List[str] = []

    def upsert_compliance_digest_reco(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditRestControllerComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in rest_controller."""
        aud_reco_compli_rec = AuditRestControllerComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_reco_stage=stage,
            verify_latency_reco=float(value),
        )
        self._aud_reco_compli_registry[rec_id] = aud_reco_compli_rec
        self._aud_reco_compli_audit.append(f"AUD:reco:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_reco_compli_rec

    def entropy_compliance_digest_buckets(self, aud_reco_compli_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ComplianceDigest."""
        if not aud_reco_compli_points:
            return {"entity": "ComplianceDigest", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        aud_reco_compli_lo, aud_reco_compli_hi = min(aud_reco_compli_points), max(aud_reco_compli_points)
        aud_reco_compli_span = (aud_reco_compli_hi - aud_reco_compli_lo) or 1.0
        aud_reco_compli_hist = [0] * bins
        for aud_reco_compli_p in aud_reco_compli_points:
            aud_reco_compli_bi = min(bins - 1, int(((aud_reco_compli_p - aud_reco_compli_lo) / aud_reco_compli_span) * bins))
            aud_reco_compli_hist[aud_reco_compli_bi] += 1
        aud_reco_compli_tot = float(len(aud_reco_compli_points))
        aud_reco_compli_ent = -sum((c / aud_reco_compli_tot) * math.log2(c / aud_reco_compli_tot) for c in aud_reco_compli_hist if c > 0)
        return {
            "entity": "ComplianceDigest",
            "bins": aud_reco_compli_hist,
            "entropy": round(aud_reco_compli_ent, 4),
        }

    def filter_compliance_digest_above_reco(self, min_verify_latency: float = 38.5) -> List[AuditRestControllerComplianceDigestRecord]:
        """Return ComplianceDigest records in rest_controller where verify_latency_reco >= threshold."""
        return [r for r in self._aud_reco_compli_registry.values() if r.verify_latency_reco >= min_verify_latency]

    def export_compliance_digest_snapshot_reco(self) -> str:
        """Serialize ComplianceDigest rest_controller registry state as JSON snapshot."""
        aud_reco_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_reco_stage,
                "verify_latency": r.verify_latency_reco,
                "score": r.compute_compliance_digest_score_reco(),
            }
            for r in self._aud_reco_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "rest_controller", "entity": "ComplianceDigest", "rows": aud_reco_compli_rows}, indent=2)
