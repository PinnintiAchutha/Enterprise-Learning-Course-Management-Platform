"""Enterprise LMS Audit: Business Invariant Validator.

Domain Code: AUD | Module: audit.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_VALIDATION_PIPELINE_VERSION = "2.6.5"
AUD_VALIDATION_PIPELINE_SEED = 155
AUD_VALIDATION_PIPELINE_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_VALIDATION_PIPELINE_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditValidationPipelineDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.3
    verify_latency: float = 1.25
    anomaly_weight: float = 75.0
    event_volume: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_validation_pipeline_155"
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

class AuditValidationPipelineService:
    """Specialized Business Invariant Validator controller for Audit (AUD)."""

    def __init__(self, capacity: int = 255):
        self.capacity = capacity
        self._audit_validation_pipeline_items: Dict[str, AuditValidationPipelineDescriptor] = {}
        self._audit_validation_pipeline_events: List[str] = []

    def register_forensic_entry_aud(self, item: AuditValidationPipelineDescriptor) -> AuditValidationPipelineDescriptor:
        """Register ForensicEntry descriptor inside Audit validation_pipeline."""
        uid = item.audit_uid
        self._audit_validation_pipeline_items[uid] = item
        self._audit_validation_pipeline_events.append(f"AUD:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_hash_chain_link_aud(self) -> Dict[str, Any]:
        """Summarize chain_depth and verify_latency across registered HashChainLink records."""
        items = list(self._audit_validation_pipeline_items.values())
        if not items:
            return {"domain": "audit", "archetype": "validation_pipeline", "count": 0, "chain_depth_avg": 0.0}
        avg_m0 = sum(getattr(it, "chain_depth", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "verify_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "audit",
            "archetype": "validation_pipeline",
            "count": len(items),
            "chain_depth_avg": round(avg_m0, 4),
            "verify_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AuditValidationPipelineForensicEntryRecord:
    """Business Invariant Validator record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_vapi_stage: str = "RECORDED"
    chain_depth_vapi: float = 10.2
    aud_vapi_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "vapi", "forensic_entry"])
    aud_vapi_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_vapi(self, weight: float = 1.7) -> float:
        """Evaluate vapi weighted chain_depth score for ForensicEntry."""
        aud_vapi_forens_raw = (self.chain_depth_vapi * weight) + 4.2
        aud_vapi_forens_clamped = max(6.0, min(55.0, aud_vapi_forens_raw))
        return round(aud_vapi_forens_clamped, 4)

    def validate_forensic_entry_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry validation_pipeline invariants and chain_depth bounds [6.0, 55.0]."""
        aud_vapi_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_vapi_forens_issues.append("AUD-vapi-01: missing forensic_entry_id")
        if self.chain_depth_vapi < 6.0 or self.chain_depth_vapi > 55.0:
            aud_vapi_forens_issues.append(f"AUD-vapi-01: chain_depth={self.chain_depth_vapi} outside [6.0, 55.0]")
        if self.audit_vapi_stage not in AUD_VALIDATION_PIPELINE_STATES:
            aud_vapi_forens_issues.append(f"AUD-vapi-01: invalid stage {self.audit_vapi_stage}")
        return len(aud_vapi_forens_issues) == 0, aud_vapi_forens_issues


class AuditValidationPipelineForensicEntryProcessor:
    """Business Invariant Validator processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 55
    AUD_FORENSIC_ENTRY_FACTOR = 1.7

    def __init__(self):
        self._aud_vapi_forens_registry: Dict[str, AuditValidationPipelineForensicEntryRecord] = {}
        self._aud_vapi_forens_audit: List[str] = []

    def upsert_forensic_entry_vapi(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditValidationPipelineForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in validation_pipeline."""
        aud_vapi_forens_rec = AuditValidationPipelineForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_vapi_stage=stage,
            chain_depth_vapi=float(value),
        )
        self._aud_vapi_forens_registry[rec_id] = aud_vapi_forens_rec
        self._aud_vapi_forens_audit.append(f"AUD:vapi:ForensicEntry:{rec_id}={value:.2f}")
        return aud_vapi_forens_rec

    def entropy_forensic_entry_buckets(self, aud_vapi_forens_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ForensicEntry."""
        if not aud_vapi_forens_points:
            return {"entity": "ForensicEntry", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        aud_vapi_forens_lo, aud_vapi_forens_hi = min(aud_vapi_forens_points), max(aud_vapi_forens_points)
        aud_vapi_forens_span = (aud_vapi_forens_hi - aud_vapi_forens_lo) or 1.0
        aud_vapi_forens_hist = [0] * bins
        for aud_vapi_forens_p in aud_vapi_forens_points:
            aud_vapi_forens_bi = min(bins - 1, int(((aud_vapi_forens_p - aud_vapi_forens_lo) / aud_vapi_forens_span) * bins))
            aud_vapi_forens_hist[aud_vapi_forens_bi] += 1
        aud_vapi_forens_tot = float(len(aud_vapi_forens_points))
        aud_vapi_forens_ent = -sum((c / aud_vapi_forens_tot) * math.log2(c / aud_vapi_forens_tot) for c in aud_vapi_forens_hist if c > 0)
        return {
            "entity": "ForensicEntry",
            "bins": aud_vapi_forens_hist,
            "entropy": round(aud_vapi_forens_ent, 4),
        }

    def filter_forensic_entry_above_vapi(self, min_chain_depth: float = 6.0) -> List[AuditValidationPipelineForensicEntryRecord]:
        """Return ForensicEntry records in validation_pipeline where chain_depth_vapi >= threshold."""
        return [r for r in self._aud_vapi_forens_registry.values() if r.chain_depth_vapi >= min_chain_depth]

    def export_forensic_entry_snapshot_vapi(self) -> str:
        """Serialize ForensicEntry validation_pipeline registry state as JSON snapshot."""
        aud_vapi_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_vapi_stage,
                "chain_depth": r.chain_depth_vapi,
                "score": r.compute_forensic_entry_score_vapi(),
            }
            for r in self._aud_vapi_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "validation_pipeline", "entity": "ForensicEntry", "rows": aud_vapi_forens_rows}, indent=2)

@dataclass
class AuditValidationPipelineHashChainLinkRecord:
    """Business Invariant Validator record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_vapi_stage: str = "HASHED"
    verify_latency_vapi: float = 17.9
    aud_vapi_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "vapi", "hash_chain_link"])
    aud_vapi_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_vapi(self, weight: float = 1.02) -> float:
        """Evaluate vapi weighted verify_latency score for HashChainLink."""
        aud_vapi_hash_c_raw = (self.verify_latency_vapi * weight) + 0.9
        aud_vapi_hash_c_clamped = max(17.0, min(84.0, aud_vapi_hash_c_raw))
        return round(aud_vapi_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink validation_pipeline invariants and verify_latency bounds [17.0, 84.0]."""
        aud_vapi_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_vapi_hash_c_issues.append("AUD-vapi-02: missing hash_chain_link_id")
        if self.verify_latency_vapi < 17.0 or self.verify_latency_vapi > 84.0:
            aud_vapi_hash_c_issues.append(f"AUD-vapi-02: verify_latency={self.verify_latency_vapi} outside [17.0, 84.0]")
        if self.audit_vapi_stage not in AUD_VALIDATION_PIPELINE_STATES:
            aud_vapi_hash_c_issues.append(f"AUD-vapi-02: invalid stage {self.audit_vapi_stage}")
        return len(aud_vapi_hash_c_issues) == 0, aud_vapi_hash_c_issues


class AuditValidationPipelineHashChainLinkProcessor:
    """Business Invariant Validator processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 84
    AUD_HASH_CHAIN_LINK_FACTOR = 1.02

    def __init__(self):
        self._aud_vapi_hash_c_registry: Dict[str, AuditValidationPipelineHashChainLinkRecord] = {}
        self._aud_vapi_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_vapi(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditValidationPipelineHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in validation_pipeline."""
        aud_vapi_hash_c_rec = AuditValidationPipelineHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_vapi_stage=stage,
            verify_latency_vapi=float(value),
        )
        self._aud_vapi_hash_c_registry[rec_id] = aud_vapi_hash_c_rec
        self._aud_vapi_hash_c_audit.append(f"AUD:vapi:HashChainLink:{rec_id}={value:.2f}")
        return aud_vapi_hash_c_rec

    def evaluate_hash_chain_link_cohort(self, aud_vapi_hash_c_samples: List[float]) -> Dict[str, Any]:
        """Compute HashChainLink cohort dispersion and z-score outlier count."""
        if not aud_vapi_hash_c_samples:
            return {"entity": "HashChainLink", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        aud_vapi_hash_c_scaled = [round((v * self.AUD_HASH_CHAIN_LINK_FACTOR) + 0.9, 4) for v in aud_vapi_hash_c_samples]
        aud_vapi_hash_c_n = len(aud_vapi_hash_c_scaled)
        aud_vapi_hash_c_mean = sum(aud_vapi_hash_c_scaled) / float(aud_vapi_hash_c_n)
        aud_vapi_hash_c_var = sum((x - aud_vapi_hash_c_mean) ** 2 for x in aud_vapi_hash_c_scaled) / float(aud_vapi_hash_c_n)
        aud_vapi_hash_c_std = math.sqrt(aud_vapi_hash_c_var) or 1e-6
        aud_vapi_hash_c_outliers = sum(1 for x in aud_vapi_hash_c_scaled if abs(x - aud_vapi_hash_c_mean) > 2.0 * aud_vapi_hash_c_std)
        return {
            "entity": "HashChainLink",
            "metric": "verify_latency",
            "count": aud_vapi_hash_c_n,
            "mean": round(aud_vapi_hash_c_mean, 4),
            "std_dev": round(aud_vapi_hash_c_std, 4),
            "outliers": aud_vapi_hash_c_outliers,
        }

    def filter_hash_chain_link_above_vapi(self, min_verify_latency: float = 20.5) -> List[AuditValidationPipelineHashChainLinkRecord]:
        """Return HashChainLink records in validation_pipeline where verify_latency_vapi >= threshold."""
        return [r for r in self._aud_vapi_hash_c_registry.values() if r.verify_latency_vapi >= min_verify_latency]

    def export_hash_chain_link_snapshot_vapi(self) -> str:
        """Serialize HashChainLink validation_pipeline registry state as JSON snapshot."""
        aud_vapi_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_vapi_stage,
                "verify_latency": r.verify_latency_vapi,
                "score": r.compute_hash_chain_link_score_vapi(),
            }
            for r in self._aud_vapi_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "validation_pipeline", "entity": "HashChainLink", "rows": aud_vapi_hash_c_rows}, indent=2)

@dataclass
class AuditValidationPipelineAccessSnapshotRecord:
    """Business Invariant Validator record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_vapi_stage: str = "VERIFIED"
    anomaly_weight_vapi: float = 5.3
    aud_vapi_access_tags: List[str] = field(default_factory=lambda: ["AUD", "vapi", "access_snapshot"])
    aud_vapi_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_vapi(self, weight: float = 1.19) -> float:
        """Evaluate vapi weighted anomaly_weight score for AccessSnapshot."""
        aud_vapi_access_raw = (self.anomaly_weight_vapi * weight) + 2.3
        aud_vapi_access_clamped = max(3.0, min(113.0, aud_vapi_access_raw))
        return round(aud_vapi_access_clamped, 4)

    def validate_access_snapshot_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot validation_pipeline invariants and anomaly_weight bounds [3.0, 113.0]."""
        aud_vapi_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_vapi_access_issues.append("AUD-vapi-03: missing access_snapshot_id")
        if self.anomaly_weight_vapi < 3.0 or self.anomaly_weight_vapi > 113.0:
            aud_vapi_access_issues.append(f"AUD-vapi-03: anomaly_weight={self.anomaly_weight_vapi} outside [3.0, 113.0]")
        if self.audit_vapi_stage not in AUD_VALIDATION_PIPELINE_STATES:
            aud_vapi_access_issues.append(f"AUD-vapi-03: invalid stage {self.audit_vapi_stage}")
        return len(aud_vapi_access_issues) == 0, aud_vapi_access_issues


class AuditValidationPipelineAccessSnapshotProcessor:
    """Business Invariant Validator processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 113
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.19

    def __init__(self):
        self._aud_vapi_access_registry: Dict[str, AuditValidationPipelineAccessSnapshotRecord] = {}
        self._aud_vapi_access_audit: List[str] = []

    def upsert_access_snapshot_vapi(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditValidationPipelineAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in validation_pipeline."""
        aud_vapi_access_rec = AuditValidationPipelineAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_vapi_stage=stage,
            anomaly_weight_vapi=float(value),
        )
        self._aud_vapi_access_registry[rec_id] = aud_vapi_access_rec
        self._aud_vapi_access_audit.append(f"AUD:vapi:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_vapi_access_rec

    def smooth_access_snapshot_series(self, aud_vapi_access_series: List[float], alpha: float = 0.52) -> Dict[str, Any]:
        """Apply exponential smoothing over AccessSnapshot anomaly_weight time series."""
        if not aud_vapi_access_series:
            return {"entity": "AccessSnapshot", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        aud_vapi_access_ema = aud_vapi_access_series[0] * self.AUD_ACCESS_SNAPSHOT_FACTOR
        aud_vapi_access_prev = aud_vapi_access_ema
        for aud_vapi_access_pt in aud_vapi_access_series[1:]:
            aud_vapi_access_prev = aud_vapi_access_ema
            aud_vapi_access_adj = (aud_vapi_access_pt * self.AUD_ACCESS_SNAPSHOT_FACTOR) + 2.3
            aud_vapi_access_ema = (alpha * aud_vapi_access_adj) + ((1.0 - alpha) * aud_vapi_access_ema)
        return {
            "entity": "AccessSnapshot",
            "metric": "anomaly_weight",
            "ema": round(aud_vapi_access_ema, 4),
            "slope": round(aud_vapi_access_ema - aud_vapi_access_prev, 4),
        }

    def filter_access_snapshot_above_vapi(self, min_anomaly_weight: float = 10.0) -> List[AuditValidationPipelineAccessSnapshotRecord]:
        """Return AccessSnapshot records in validation_pipeline where anomaly_weight_vapi >= threshold."""
        return [r for r in self._aud_vapi_access_registry.values() if r.anomaly_weight_vapi >= min_anomaly_weight]

    def export_access_snapshot_snapshot_vapi(self) -> str:
        """Serialize AccessSnapshot validation_pipeline registry state as JSON snapshot."""
        aud_vapi_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_vapi_stage,
                "anomaly_weight": r.anomaly_weight_vapi,
                "score": r.compute_access_snapshot_score_vapi(),
            }
            for r in self._aud_vapi_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "validation_pipeline", "entity": "AccessSnapshot", "rows": aud_vapi_access_rows}, indent=2)

@dataclass
class AuditValidationPipelineRetentionRuleRecord:
    """Business Invariant Validator record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_vapi_stage: str = "SEALED"
    event_volume_vapi: float = 17.7
    aud_vapi_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "vapi", "retention_rule"])
    aud_vapi_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_vapi(self, weight: float = 1.36) -> float:
        """Evaluate vapi weighted event_volume score for RetentionRule."""
        aud_vapi_retent_raw = (self.event_volume_vapi * weight) + 3.7
        aud_vapi_retent_clamped = max(14.0, min(142.0, aud_vapi_retent_raw))
        return round(aud_vapi_retent_clamped, 4)

    def validate_retention_rule_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule validation_pipeline invariants and event_volume bounds [14.0, 142.0]."""
        aud_vapi_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_vapi_retent_issues.append("AUD-vapi-04: missing retention_rule_id")
        if self.event_volume_vapi < 14.0 or self.event_volume_vapi > 142.0:
            aud_vapi_retent_issues.append(f"AUD-vapi-04: event_volume={self.event_volume_vapi} outside [14.0, 142.0]")
        if self.audit_vapi_stage not in AUD_VALIDATION_PIPELINE_STATES:
            aud_vapi_retent_issues.append(f"AUD-vapi-04: invalid stage {self.audit_vapi_stage}")
        return len(aud_vapi_retent_issues) == 0, aud_vapi_retent_issues


class AuditValidationPipelineRetentionRuleProcessor:
    """Business Invariant Validator processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 142
    AUD_RETENTION_RULE_FACTOR = 1.36

    def __init__(self):
        self._aud_vapi_retent_registry: Dict[str, AuditValidationPipelineRetentionRuleRecord] = {}
        self._aud_vapi_retent_audit: List[str] = []

    def upsert_retention_rule_vapi(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditValidationPipelineRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in validation_pipeline."""
        aud_vapi_retent_rec = AuditValidationPipelineRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_vapi_stage=stage,
            event_volume_vapi=float(value),
        )
        self._aud_vapi_retent_registry[rec_id] = aud_vapi_retent_rec
        self._aud_vapi_retent_audit.append(f"AUD:vapi:RetentionRule:{rec_id}={value:.2f}")
        return aud_vapi_retent_rec

    def quantiles_retention_rule_band(self, aud_vapi_retent_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RetentionRule event_volume."""
        if not aud_vapi_retent_values:
            return {"entity": "RetentionRule", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_vapi_retent_sorted = sorted(round(v * self.AUD_RETENTION_RULE_FACTOR + 3.7, 4) for v in aud_vapi_retent_values)
        aud_vapi_retent_k = len(aud_vapi_retent_sorted) - 1
        aud_vapi_retent_p25 = aud_vapi_retent_sorted[int(0.25 * aud_vapi_retent_k)]
        aud_vapi_retent_p50 = aud_vapi_retent_sorted[int(0.50 * aud_vapi_retent_k)]
        aud_vapi_retent_p90 = aud_vapi_retent_sorted[int(0.90 * aud_vapi_retent_k)]
        return {
            "entity": "RetentionRule",
            "metric": "event_volume",
            "p25": aud_vapi_retent_p25,
            "p50": aud_vapi_retent_p50,
            "p90": aud_vapi_retent_p90,
        }

    def filter_retention_rule_above_vapi(self, min_event_volume: float = 24.5) -> List[AuditValidationPipelineRetentionRuleRecord]:
        """Return RetentionRule records in validation_pipeline where event_volume_vapi >= threshold."""
        return [r for r in self._aud_vapi_retent_registry.values() if r.event_volume_vapi >= min_event_volume]

    def export_retention_rule_snapshot_vapi(self) -> str:
        """Serialize RetentionRule validation_pipeline registry state as JSON snapshot."""
        aud_vapi_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_vapi_stage,
                "event_volume": r.event_volume_vapi,
                "score": r.compute_retention_rule_score_vapi(),
            }
            for r in self._aud_vapi_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "validation_pipeline", "entity": "RetentionRule", "rows": aud_vapi_retent_rows}, indent=2)

@dataclass
class AuditValidationPipelineTamperProbeRecord:
    """Business Invariant Validator record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_vapi_stage: str = "RECORDED"
    chain_depth_vapi: float = 25.4
    aud_vapi_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "vapi", "tamper_probe"])
    aud_vapi_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_vapi(self, weight: float = 1.53) -> float:
        """Evaluate vapi weighted chain_depth score for TamperProbe."""
        aud_vapi_tamper_raw = (self.chain_depth_vapi * weight) + 0.4
        aud_vapi_tamper_clamped = max(25.0, min(171.0, aud_vapi_tamper_raw))
        return round(aud_vapi_tamper_clamped, 4)

    def validate_tamper_probe_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe validation_pipeline invariants and chain_depth bounds [25.0, 171.0]."""
        aud_vapi_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_vapi_tamper_issues.append("AUD-vapi-05: missing tamper_probe_id")
        if self.chain_depth_vapi < 25.0 or self.chain_depth_vapi > 171.0:
            aud_vapi_tamper_issues.append(f"AUD-vapi-05: chain_depth={self.chain_depth_vapi} outside [25.0, 171.0]")
        if self.audit_vapi_stage not in AUD_VALIDATION_PIPELINE_STATES:
            aud_vapi_tamper_issues.append(f"AUD-vapi-05: invalid stage {self.audit_vapi_stage}")
        return len(aud_vapi_tamper_issues) == 0, aud_vapi_tamper_issues


class AuditValidationPipelineTamperProbeProcessor:
    """Business Invariant Validator processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 171
    AUD_TAMPER_PROBE_FACTOR = 1.53

    def __init__(self):
        self._aud_vapi_tamper_registry: Dict[str, AuditValidationPipelineTamperProbeRecord] = {}
        self._aud_vapi_tamper_audit: List[str] = []

    def upsert_tamper_probe_vapi(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditValidationPipelineTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in validation_pipeline."""
        aud_vapi_tamper_rec = AuditValidationPipelineTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_vapi_stage=stage,
            chain_depth_vapi=float(value),
        )
        self._aud_vapi_tamper_registry[rec_id] = aud_vapi_tamper_rec
        self._aud_vapi_tamper_audit.append(f"AUD:vapi:TamperProbe:{rec_id}={value:.2f}")
        return aud_vapi_tamper_rec

    def audit_tamper_probe_drift(self, aud_vapi_tamper_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TamperProbe threshold drift and integrity digest."""
        aud_vapi_tamper_breaches = [x for x in aud_vapi_tamper_obs if x < 25.0 or x > 171.0]
        aud_vapi_tamper_digest_src = f"AUD:vapi:TamperProbe:{len(aud_vapi_tamper_obs)}:{len(aud_vapi_tamper_breaches)}"
        aud_vapi_tamper_digest = hashlib.sha256(aud_vapi_tamper_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_vapi_tamper_ratio = round(len(aud_vapi_tamper_breaches) / float(len(aud_vapi_tamper_obs)), 4) if aud_vapi_tamper_obs else 0.0
        return {
            "entity": "TamperProbe",
            "total": len(aud_vapi_tamper_obs),
            "breaches": len(aud_vapi_tamper_breaches),
            "breach_ratio": aud_vapi_tamper_ratio,
            "digest": aud_vapi_tamper_digest,
        }

    def filter_tamper_probe_above_vapi(self, min_chain_depth: float = 39.0) -> List[AuditValidationPipelineTamperProbeRecord]:
        """Return TamperProbe records in validation_pipeline where chain_depth_vapi >= threshold."""
        return [r for r in self._aud_vapi_tamper_registry.values() if r.chain_depth_vapi >= min_chain_depth]

    def export_tamper_probe_snapshot_vapi(self) -> str:
        """Serialize TamperProbe validation_pipeline registry state as JSON snapshot."""
        aud_vapi_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_vapi_stage,
                "chain_depth": r.chain_depth_vapi,
                "score": r.compute_tamper_probe_score_vapi(),
            }
            for r in self._aud_vapi_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "validation_pipeline", "entity": "TamperProbe", "rows": aud_vapi_tamper_rows}, indent=2)

@dataclass
class AuditValidationPipelineComplianceDigestRecord:
    """Business Invariant Validator record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_vapi_stage: str = "HASHED"
    verify_latency_vapi: float = 12.8
    aud_vapi_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "vapi", "compliance_digest"])
    aud_vapi_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_vapi(self, weight: float = 1.7) -> float:
        """Evaluate vapi weighted verify_latency score for ComplianceDigest."""
        aud_vapi_compli_raw = (self.verify_latency_vapi * weight) + 1.8
        aud_vapi_compli_clamped = max(11.0, min(50.0, aud_vapi_compli_raw))
        return round(aud_vapi_compli_clamped, 4)

    def validate_compliance_digest_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest validation_pipeline invariants and verify_latency bounds [11.0, 50.0]."""
        aud_vapi_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_vapi_compli_issues.append("AUD-vapi-06: missing compliance_digest_id")
        if self.verify_latency_vapi < 11.0 or self.verify_latency_vapi > 50.0:
            aud_vapi_compli_issues.append(f"AUD-vapi-06: verify_latency={self.verify_latency_vapi} outside [11.0, 50.0]")
        if self.audit_vapi_stage not in AUD_VALIDATION_PIPELINE_STATES:
            aud_vapi_compli_issues.append(f"AUD-vapi-06: invalid stage {self.audit_vapi_stage}")
        return len(aud_vapi_compli_issues) == 0, aud_vapi_compli_issues


class AuditValidationPipelineComplianceDigestProcessor:
    """Business Invariant Validator processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 50
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.7

    def __init__(self):
        self._aud_vapi_compli_registry: Dict[str, AuditValidationPipelineComplianceDigestRecord] = {}
        self._aud_vapi_compli_audit: List[str] = []

    def upsert_compliance_digest_vapi(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditValidationPipelineComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in validation_pipeline."""
        aud_vapi_compli_rec = AuditValidationPipelineComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_vapi_stage=stage,
            verify_latency_vapi=float(value),
        )
        self._aud_vapi_compli_registry[rec_id] = aud_vapi_compli_rec
        self._aud_vapi_compli_audit.append(f"AUD:vapi:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_vapi_compli_rec

    def entropy_compliance_digest_buckets(self, aud_vapi_compli_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ComplianceDigest."""
        if not aud_vapi_compli_points:
            return {"entity": "ComplianceDigest", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        aud_vapi_compli_lo, aud_vapi_compli_hi = min(aud_vapi_compli_points), max(aud_vapi_compli_points)
        aud_vapi_compli_span = (aud_vapi_compli_hi - aud_vapi_compli_lo) or 1.0
        aud_vapi_compli_hist = [0] * bins
        for aud_vapi_compli_p in aud_vapi_compli_points:
            aud_vapi_compli_bi = min(bins - 1, int(((aud_vapi_compli_p - aud_vapi_compli_lo) / aud_vapi_compli_span) * bins))
            aud_vapi_compli_hist[aud_vapi_compli_bi] += 1
        aud_vapi_compli_tot = float(len(aud_vapi_compli_points))
        aud_vapi_compli_ent = -sum((c / aud_vapi_compli_tot) * math.log2(c / aud_vapi_compli_tot) for c in aud_vapi_compli_hist if c > 0)
        return {
            "entity": "ComplianceDigest",
            "bins": aud_vapi_compli_hist,
            "entropy": round(aud_vapi_compli_ent, 4),
        }

    def filter_compliance_digest_above_vapi(self, min_verify_latency: float = 28.5) -> List[AuditValidationPipelineComplianceDigestRecord]:
        """Return ComplianceDigest records in validation_pipeline where verify_latency_vapi >= threshold."""
        return [r for r in self._aud_vapi_compli_registry.values() if r.verify_latency_vapi >= min_verify_latency]

    def export_compliance_digest_snapshot_vapi(self) -> str:
        """Serialize ComplianceDigest validation_pipeline registry state as JSON snapshot."""
        aud_vapi_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_vapi_stage,
                "verify_latency": r.verify_latency_vapi,
                "score": r.compute_compliance_digest_score_vapi(),
            }
            for r in self._aud_vapi_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "validation_pipeline", "entity": "ComplianceDigest", "rows": aud_vapi_compli_rows}, indent=2)
