"""Enterprise LMS Audit: Business Intelligence Data Connector.

Domain Code: AUD | Module: audit.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_BI_CONNECTOR_VERSION = "2.6.3"
AUD_BI_CONNECTOR_SEED = 253
AUD_BI_CONNECTOR_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_BI_CONNECTOR_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditBiConnectorDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.28
    verify_latency: float = 1.65
    anomaly_weight: float = 83.0
    event_volume: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_bi_connector_253"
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

class AuditBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Audit (AUD)."""

    def __init__(self, capacity: int = 353):
        self.capacity = capacity
        self._audit_bi_connector_items: Dict[str, AuditBiConnectorDescriptor] = {}
        self._audit_bi_connector_events: List[str] = []

    def register_forensic_entry_aud(self, item: AuditBiConnectorDescriptor) -> AuditBiConnectorDescriptor:
        """Register ForensicEntry descriptor inside Audit bi_connector."""
        uid = item.audit_uid
        self._audit_bi_connector_items[uid] = item
        self._audit_bi_connector_events.append(f"AUD:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_hash_chain_link_aud(self) -> Dict[str, Any]:
        """Summarize chain_depth and verify_latency across registered HashChainLink records."""
        items = list(self._audit_bi_connector_items.values())
        if not items:
            return {"domain": "audit", "archetype": "bi_connector", "count": 0, "chain_depth_avg": 0.0}
        avg_m0 = sum(getattr(it, "chain_depth", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "verify_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "audit",
            "archetype": "bi_connector",
            "count": len(items),
            "chain_depth_avg": round(avg_m0, 4),
            "verify_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AuditBiConnectorForensicEntryRecord:
    """Business Intelligence Data Connector record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_bico_stage: str = "RECORDED"
    chain_depth_bico: float = 4.7
    aud_bico_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "bico", "forensic_entry"])
    aud_bico_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_bico(self, weight: float = 1.83) -> float:
        """Evaluate bico weighted chain_depth score for ForensicEntry."""
        aud_bico_forens_raw = (self.chain_depth_bico * weight) + 0.7
        aud_bico_forens_clamped = max(4.0, min(153.0, aud_bico_forens_raw))
        return round(aud_bico_forens_clamped, 4)

    def validate_forensic_entry_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry bi_connector invariants and chain_depth bounds [4.0, 153.0]."""
        aud_bico_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_bico_forens_issues.append("AUD-bico-01: missing forensic_entry_id")
        if self.chain_depth_bico < 4.0 or self.chain_depth_bico > 153.0:
            aud_bico_forens_issues.append(f"AUD-bico-01: chain_depth={self.chain_depth_bico} outside [4.0, 153.0]")
        if self.audit_bico_stage not in AUD_BI_CONNECTOR_STATES:
            aud_bico_forens_issues.append(f"AUD-bico-01: invalid stage {self.audit_bico_stage}")
        return len(aud_bico_forens_issues) == 0, aud_bico_forens_issues


class AuditBiConnectorForensicEntryProcessor:
    """Business Intelligence Data Connector processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 153
    AUD_FORENSIC_ENTRY_FACTOR = 1.83

    def __init__(self):
        self._aud_bico_forens_registry: Dict[str, AuditBiConnectorForensicEntryRecord] = {}
        self._aud_bico_forens_audit: List[str] = []

    def upsert_forensic_entry_bico(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditBiConnectorForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in bi_connector."""
        aud_bico_forens_rec = AuditBiConnectorForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_bico_stage=stage,
            chain_depth_bico=float(value),
        )
        self._aud_bico_forens_registry[rec_id] = aud_bico_forens_rec
        self._aud_bico_forens_audit.append(f"AUD:bico:ForensicEntry:{rec_id}={value:.2f}")
        return aud_bico_forens_rec

    def audit_forensic_entry_drift(self, aud_bico_forens_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ForensicEntry threshold drift and integrity digest."""
        aud_bico_forens_breaches = [x for x in aud_bico_forens_obs if x < 4.0 or x > 153.0]
        aud_bico_forens_digest_src = f"AUD:bico:ForensicEntry:{len(aud_bico_forens_obs)}:{len(aud_bico_forens_breaches)}"
        aud_bico_forens_digest = hashlib.sha256(aud_bico_forens_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_bico_forens_ratio = round(len(aud_bico_forens_breaches) / float(len(aud_bico_forens_obs)), 4) if aud_bico_forens_obs else 0.0
        return {
            "entity": "ForensicEntry",
            "total": len(aud_bico_forens_obs),
            "breaches": len(aud_bico_forens_breaches),
            "breach_ratio": aud_bico_forens_ratio,
            "digest": aud_bico_forens_digest,
        }

    def filter_forensic_entry_above_bico(self, min_chain_depth: float = 4.0) -> List[AuditBiConnectorForensicEntryRecord]:
        """Return ForensicEntry records in bi_connector where chain_depth_bico >= threshold."""
        return [r for r in self._aud_bico_forens_registry.values() if r.chain_depth_bico >= min_chain_depth]

    def export_forensic_entry_snapshot_bico(self) -> str:
        """Serialize ForensicEntry bi_connector registry state as JSON snapshot."""
        aud_bico_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_bico_stage,
                "chain_depth": r.chain_depth_bico,
                "score": r.compute_forensic_entry_score_bico(),
            }
            for r in self._aud_bico_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "bi_connector", "entity": "ForensicEntry", "rows": aud_bico_forens_rows}, indent=2)

@dataclass
class AuditBiConnectorHashChainLinkRecord:
    """Business Intelligence Data Connector record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_bico_stage: str = "HASHED"
    verify_latency_bico: float = 17.5
    aud_bico_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "bico", "hash_chain_link"])
    aud_bico_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_bico(self, weight: float = 1.15) -> float:
        """Evaluate bico weighted verify_latency score for HashChainLink."""
        aud_bico_hash_c_raw = (self.verify_latency_bico * weight) + 2.5
        aud_bico_hash_c_clamped = max(15.0, min(182.0, aud_bico_hash_c_raw))
        return round(aud_bico_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink bi_connector invariants and verify_latency bounds [15.0, 182.0]."""
        aud_bico_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_bico_hash_c_issues.append("AUD-bico-02: missing hash_chain_link_id")
        if self.verify_latency_bico < 15.0 or self.verify_latency_bico > 182.0:
            aud_bico_hash_c_issues.append(f"AUD-bico-02: verify_latency={self.verify_latency_bico} outside [15.0, 182.0]")
        if self.audit_bico_stage not in AUD_BI_CONNECTOR_STATES:
            aud_bico_hash_c_issues.append(f"AUD-bico-02: invalid stage {self.audit_bico_stage}")
        return len(aud_bico_hash_c_issues) == 0, aud_bico_hash_c_issues


class AuditBiConnectorHashChainLinkProcessor:
    """Business Intelligence Data Connector processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 182
    AUD_HASH_CHAIN_LINK_FACTOR = 1.15

    def __init__(self):
        self._aud_bico_hash_c_registry: Dict[str, AuditBiConnectorHashChainLinkRecord] = {}
        self._aud_bico_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_bico(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditBiConnectorHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in bi_connector."""
        aud_bico_hash_c_rec = AuditBiConnectorHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_bico_stage=stage,
            verify_latency_bico=float(value),
        )
        self._aud_bico_hash_c_registry[rec_id] = aud_bico_hash_c_rec
        self._aud_bico_hash_c_audit.append(f"AUD:bico:HashChainLink:{rec_id}={value:.2f}")
        return aud_bico_hash_c_rec

    def entropy_hash_chain_link_buckets(self, aud_bico_hash_c_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for HashChainLink."""
        if not aud_bico_hash_c_points:
            return {"entity": "HashChainLink", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        aud_bico_hash_c_lo, aud_bico_hash_c_hi = min(aud_bico_hash_c_points), max(aud_bico_hash_c_points)
        aud_bico_hash_c_span = (aud_bico_hash_c_hi - aud_bico_hash_c_lo) or 1.0
        aud_bico_hash_c_hist = [0] * bins
        for aud_bico_hash_c_p in aud_bico_hash_c_points:
            aud_bico_hash_c_bi = min(bins - 1, int(((aud_bico_hash_c_p - aud_bico_hash_c_lo) / aud_bico_hash_c_span) * bins))
            aud_bico_hash_c_hist[aud_bico_hash_c_bi] += 1
        aud_bico_hash_c_tot = float(len(aud_bico_hash_c_points))
        aud_bico_hash_c_ent = -sum((c / aud_bico_hash_c_tot) * math.log2(c / aud_bico_hash_c_tot) for c in aud_bico_hash_c_hist if c > 0)
        return {
            "entity": "HashChainLink",
            "bins": aud_bico_hash_c_hist,
            "entropy": round(aud_bico_hash_c_ent, 4),
        }

    def filter_hash_chain_link_above_bico(self, min_verify_latency: float = 18.5) -> List[AuditBiConnectorHashChainLinkRecord]:
        """Return HashChainLink records in bi_connector where verify_latency_bico >= threshold."""
        return [r for r in self._aud_bico_hash_c_registry.values() if r.verify_latency_bico >= min_verify_latency]

    def export_hash_chain_link_snapshot_bico(self) -> str:
        """Serialize HashChainLink bi_connector registry state as JSON snapshot."""
        aud_bico_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_bico_stage,
                "verify_latency": r.verify_latency_bico,
                "score": r.compute_hash_chain_link_score_bico(),
            }
            for r in self._aud_bico_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "bi_connector", "entity": "HashChainLink", "rows": aud_bico_hash_c_rows}, indent=2)

@dataclass
class AuditBiConnectorAccessSnapshotRecord:
    """Business Intelligence Data Connector record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_bico_stage: str = "VERIFIED"
    anomaly_weight_bico: float = 5.3
    aud_bico_access_tags: List[str] = field(default_factory=lambda: ["AUD", "bico", "access_snapshot"])
    aud_bico_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_bico(self, weight: float = 1.32) -> float:
        """Evaluate bico weighted anomaly_weight score for AccessSnapshot."""
        aud_bico_access_raw = (self.anomaly_weight_bico * weight) + 4.3
        aud_bico_access_clamped = max(1.0, min(61.0, aud_bico_access_raw))
        return round(aud_bico_access_clamped, 4)

    def validate_access_snapshot_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot bi_connector invariants and anomaly_weight bounds [1.0, 61.0]."""
        aud_bico_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_bico_access_issues.append("AUD-bico-03: missing access_snapshot_id")
        if self.anomaly_weight_bico < 1.0 or self.anomaly_weight_bico > 61.0:
            aud_bico_access_issues.append(f"AUD-bico-03: anomaly_weight={self.anomaly_weight_bico} outside [1.0, 61.0]")
        if self.audit_bico_stage not in AUD_BI_CONNECTOR_STATES:
            aud_bico_access_issues.append(f"AUD-bico-03: invalid stage {self.audit_bico_stage}")
        return len(aud_bico_access_issues) == 0, aud_bico_access_issues


class AuditBiConnectorAccessSnapshotProcessor:
    """Business Intelligence Data Connector processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 61
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.32

    def __init__(self):
        self._aud_bico_access_registry: Dict[str, AuditBiConnectorAccessSnapshotRecord] = {}
        self._aud_bico_access_audit: List[str] = []

    def upsert_access_snapshot_bico(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditBiConnectorAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in bi_connector."""
        aud_bico_access_rec = AuditBiConnectorAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_bico_stage=stage,
            anomaly_weight_bico=float(value),
        )
        self._aud_bico_access_registry[rec_id] = aud_bico_access_rec
        self._aud_bico_access_audit.append(f"AUD:bico:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_bico_access_rec

    def evaluate_access_snapshot_cohort(self, aud_bico_access_samples: List[float]) -> Dict[str, Any]:
        """Compute AccessSnapshot cohort dispersion and z-score outlier count."""
        if not aud_bico_access_samples:
            return {"entity": "AccessSnapshot", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        aud_bico_access_scaled = [round((v * self.AUD_ACCESS_SNAPSHOT_FACTOR) + 4.3, 4) for v in aud_bico_access_samples]
        aud_bico_access_n = len(aud_bico_access_scaled)
        aud_bico_access_mean = sum(aud_bico_access_scaled) / float(aud_bico_access_n)
        aud_bico_access_var = sum((x - aud_bico_access_mean) ** 2 for x in aud_bico_access_scaled) / float(aud_bico_access_n)
        aud_bico_access_std = math.sqrt(aud_bico_access_var) or 1e-6
        aud_bico_access_outliers = sum(1 for x in aud_bico_access_scaled if abs(x - aud_bico_access_mean) > 2.0 * aud_bico_access_std)
        return {
            "entity": "AccessSnapshot",
            "metric": "anomaly_weight",
            "count": aud_bico_access_n,
            "mean": round(aud_bico_access_mean, 4),
            "std_dev": round(aud_bico_access_std, 4),
            "outliers": aud_bico_access_outliers,
        }

    def filter_access_snapshot_above_bico(self, min_anomaly_weight: float = 8.0) -> List[AuditBiConnectorAccessSnapshotRecord]:
        """Return AccessSnapshot records in bi_connector where anomaly_weight_bico >= threshold."""
        return [r for r in self._aud_bico_access_registry.values() if r.anomaly_weight_bico >= min_anomaly_weight]

    def export_access_snapshot_snapshot_bico(self) -> str:
        """Serialize AccessSnapshot bi_connector registry state as JSON snapshot."""
        aud_bico_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_bico_stage,
                "anomaly_weight": r.anomaly_weight_bico,
                "score": r.compute_access_snapshot_score_bico(),
            }
            for r in self._aud_bico_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "bi_connector", "entity": "AccessSnapshot", "rows": aud_bico_access_rows}, indent=2)

@dataclass
class AuditBiConnectorRetentionRuleRecord:
    """Business Intelligence Data Connector record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_bico_stage: str = "SEALED"
    event_volume_bico: float = 13.4
    aud_bico_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "bico", "retention_rule"])
    aud_bico_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_bico(self, weight: float = 1.49) -> float:
        """Evaluate bico weighted event_volume score for RetentionRule."""
        aud_bico_retent_raw = (self.event_volume_bico * weight) + 1.4
        aud_bico_retent_clamped = max(12.0, min(90.0, aud_bico_retent_raw))
        return round(aud_bico_retent_clamped, 4)

    def validate_retention_rule_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule bi_connector invariants and event_volume bounds [12.0, 90.0]."""
        aud_bico_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_bico_retent_issues.append("AUD-bico-04: missing retention_rule_id")
        if self.event_volume_bico < 12.0 or self.event_volume_bico > 90.0:
            aud_bico_retent_issues.append(f"AUD-bico-04: event_volume={self.event_volume_bico} outside [12.0, 90.0]")
        if self.audit_bico_stage not in AUD_BI_CONNECTOR_STATES:
            aud_bico_retent_issues.append(f"AUD-bico-04: invalid stage {self.audit_bico_stage}")
        return len(aud_bico_retent_issues) == 0, aud_bico_retent_issues


class AuditBiConnectorRetentionRuleProcessor:
    """Business Intelligence Data Connector processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 90
    AUD_RETENTION_RULE_FACTOR = 1.49

    def __init__(self):
        self._aud_bico_retent_registry: Dict[str, AuditBiConnectorRetentionRuleRecord] = {}
        self._aud_bico_retent_audit: List[str] = []

    def upsert_retention_rule_bico(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditBiConnectorRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in bi_connector."""
        aud_bico_retent_rec = AuditBiConnectorRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_bico_stage=stage,
            event_volume_bico=float(value),
        )
        self._aud_bico_retent_registry[rec_id] = aud_bico_retent_rec
        self._aud_bico_retent_audit.append(f"AUD:bico:RetentionRule:{rec_id}={value:.2f}")
        return aud_bico_retent_rec

    def smooth_retention_rule_series(self, aud_bico_retent_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over RetentionRule event_volume time series."""
        if not aud_bico_retent_series:
            return {"entity": "RetentionRule", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        aud_bico_retent_ema = aud_bico_retent_series[0] * self.AUD_RETENTION_RULE_FACTOR
        aud_bico_retent_prev = aud_bico_retent_ema
        for aud_bico_retent_pt in aud_bico_retent_series[1:]:
            aud_bico_retent_prev = aud_bico_retent_ema
            aud_bico_retent_adj = (aud_bico_retent_pt * self.AUD_RETENTION_RULE_FACTOR) + 1.4
            aud_bico_retent_ema = (alpha * aud_bico_retent_adj) + ((1.0 - alpha) * aud_bico_retent_ema)
        return {
            "entity": "RetentionRule",
            "metric": "event_volume",
            "ema": round(aud_bico_retent_ema, 4),
            "slope": round(aud_bico_retent_ema - aud_bico_retent_prev, 4),
        }

    def filter_retention_rule_above_bico(self, min_event_volume: float = 22.5) -> List[AuditBiConnectorRetentionRuleRecord]:
        """Return RetentionRule records in bi_connector where event_volume_bico >= threshold."""
        return [r for r in self._aud_bico_retent_registry.values() if r.event_volume_bico >= min_event_volume]

    def export_retention_rule_snapshot_bico(self) -> str:
        """Serialize RetentionRule bi_connector registry state as JSON snapshot."""
        aud_bico_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_bico_stage,
                "event_volume": r.event_volume_bico,
                "score": r.compute_retention_rule_score_bico(),
            }
            for r in self._aud_bico_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "bi_connector", "entity": "RetentionRule", "rows": aud_bico_retent_rows}, indent=2)

@dataclass
class AuditBiConnectorTamperProbeRecord:
    """Business Intelligence Data Connector record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_bico_stage: str = "RECORDED"
    chain_depth_bico: float = 26.2
    aud_bico_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "bico", "tamper_probe"])
    aud_bico_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_bico(self, weight: float = 1.66) -> float:
        """Evaluate bico weighted chain_depth score for TamperProbe."""
        aud_bico_tamper_raw = (self.chain_depth_bico * weight) + 3.2
        aud_bico_tamper_clamped = max(23.0, min(119.0, aud_bico_tamper_raw))
        return round(aud_bico_tamper_clamped, 4)

    def validate_tamper_probe_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe bi_connector invariants and chain_depth bounds [23.0, 119.0]."""
        aud_bico_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_bico_tamper_issues.append("AUD-bico-05: missing tamper_probe_id")
        if self.chain_depth_bico < 23.0 or self.chain_depth_bico > 119.0:
            aud_bico_tamper_issues.append(f"AUD-bico-05: chain_depth={self.chain_depth_bico} outside [23.0, 119.0]")
        if self.audit_bico_stage not in AUD_BI_CONNECTOR_STATES:
            aud_bico_tamper_issues.append(f"AUD-bico-05: invalid stage {self.audit_bico_stage}")
        return len(aud_bico_tamper_issues) == 0, aud_bico_tamper_issues


class AuditBiConnectorTamperProbeProcessor:
    """Business Intelligence Data Connector processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 119
    AUD_TAMPER_PROBE_FACTOR = 1.66

    def __init__(self):
        self._aud_bico_tamper_registry: Dict[str, AuditBiConnectorTamperProbeRecord] = {}
        self._aud_bico_tamper_audit: List[str] = []

    def upsert_tamper_probe_bico(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditBiConnectorTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in bi_connector."""
        aud_bico_tamper_rec = AuditBiConnectorTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_bico_stage=stage,
            chain_depth_bico=float(value),
        )
        self._aud_bico_tamper_registry[rec_id] = aud_bico_tamper_rec
        self._aud_bico_tamper_audit.append(f"AUD:bico:TamperProbe:{rec_id}={value:.2f}")
        return aud_bico_tamper_rec

    def quantiles_tamper_probe_band(self, aud_bico_tamper_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TamperProbe chain_depth."""
        if not aud_bico_tamper_values:
            return {"entity": "TamperProbe", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_bico_tamper_sorted = sorted(round(v * self.AUD_TAMPER_PROBE_FACTOR + 3.2, 4) for v in aud_bico_tamper_values)
        aud_bico_tamper_k = len(aud_bico_tamper_sorted) - 1
        aud_bico_tamper_p25 = aud_bico_tamper_sorted[int(0.25 * aud_bico_tamper_k)]
        aud_bico_tamper_p50 = aud_bico_tamper_sorted[int(0.50 * aud_bico_tamper_k)]
        aud_bico_tamper_p90 = aud_bico_tamper_sorted[int(0.90 * aud_bico_tamper_k)]
        return {
            "entity": "TamperProbe",
            "metric": "chain_depth",
            "p25": aud_bico_tamper_p25,
            "p50": aud_bico_tamper_p50,
            "p90": aud_bico_tamper_p90,
        }

    def filter_tamper_probe_above_bico(self, min_chain_depth: float = 37.0) -> List[AuditBiConnectorTamperProbeRecord]:
        """Return TamperProbe records in bi_connector where chain_depth_bico >= threshold."""
        return [r for r in self._aud_bico_tamper_registry.values() if r.chain_depth_bico >= min_chain_depth]

    def export_tamper_probe_snapshot_bico(self) -> str:
        """Serialize TamperProbe bi_connector registry state as JSON snapshot."""
        aud_bico_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_bico_stage,
                "chain_depth": r.chain_depth_bico,
                "score": r.compute_tamper_probe_score_bico(),
            }
            for r in self._aud_bico_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "bi_connector", "entity": "TamperProbe", "rows": aud_bico_tamper_rows}, indent=2)

@dataclass
class AuditBiConnectorComplianceDigestRecord:
    """Business Intelligence Data Connector record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_bico_stage: str = "HASHED"
    verify_latency_bico: float = 9.3
    aud_bico_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "bico", "compliance_digest"])
    aud_bico_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_bico(self, weight: float = 1.83) -> float:
        """Evaluate bico weighted verify_latency score for ComplianceDigest."""
        aud_bico_compli_raw = (self.verify_latency_bico * weight) + 0.3
        aud_bico_compli_clamped = max(9.0, min(148.0, aud_bico_compli_raw))
        return round(aud_bico_compli_clamped, 4)

    def validate_compliance_digest_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest bi_connector invariants and verify_latency bounds [9.0, 148.0]."""
        aud_bico_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_bico_compli_issues.append("AUD-bico-06: missing compliance_digest_id")
        if self.verify_latency_bico < 9.0 or self.verify_latency_bico > 148.0:
            aud_bico_compli_issues.append(f"AUD-bico-06: verify_latency={self.verify_latency_bico} outside [9.0, 148.0]")
        if self.audit_bico_stage not in AUD_BI_CONNECTOR_STATES:
            aud_bico_compli_issues.append(f"AUD-bico-06: invalid stage {self.audit_bico_stage}")
        return len(aud_bico_compli_issues) == 0, aud_bico_compli_issues


class AuditBiConnectorComplianceDigestProcessor:
    """Business Intelligence Data Connector processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 148
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.83

    def __init__(self):
        self._aud_bico_compli_registry: Dict[str, AuditBiConnectorComplianceDigestRecord] = {}
        self._aud_bico_compli_audit: List[str] = []

    def upsert_compliance_digest_bico(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditBiConnectorComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in bi_connector."""
        aud_bico_compli_rec = AuditBiConnectorComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_bico_stage=stage,
            verify_latency_bico=float(value),
        )
        self._aud_bico_compli_registry[rec_id] = aud_bico_compli_rec
        self._aud_bico_compli_audit.append(f"AUD:bico:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_bico_compli_rec

    def audit_compliance_digest_drift(self, aud_bico_compli_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ComplianceDigest threshold drift and integrity digest."""
        aud_bico_compli_breaches = [x for x in aud_bico_compli_obs if x < 9.0 or x > 148.0]
        aud_bico_compli_digest_src = f"AUD:bico:ComplianceDigest:{len(aud_bico_compli_obs)}:{len(aud_bico_compli_breaches)}"
        aud_bico_compli_digest = hashlib.sha256(aud_bico_compli_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_bico_compli_ratio = round(len(aud_bico_compli_breaches) / float(len(aud_bico_compli_obs)), 4) if aud_bico_compli_obs else 0.0
        return {
            "entity": "ComplianceDigest",
            "total": len(aud_bico_compli_obs),
            "breaches": len(aud_bico_compli_breaches),
            "breach_ratio": aud_bico_compli_ratio,
            "digest": aud_bico_compli_digest,
        }

    def filter_compliance_digest_above_bico(self, min_verify_latency: float = 26.5) -> List[AuditBiConnectorComplianceDigestRecord]:
        """Return ComplianceDigest records in bi_connector where verify_latency_bico >= threshold."""
        return [r for r in self._aud_bico_compli_registry.values() if r.verify_latency_bico >= min_verify_latency]

    def export_compliance_digest_snapshot_bico(self) -> str:
        """Serialize ComplianceDigest bi_connector registry state as JSON snapshot."""
        aud_bico_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_bico_stage,
                "verify_latency": r.verify_latency_bico,
                "score": r.compute_compliance_digest_score_bico(),
            }
            for r in self._aud_bico_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "bi_connector", "entity": "ComplianceDigest", "rows": aud_bico_compli_rows}, indent=2)
