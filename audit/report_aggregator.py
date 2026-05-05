"""Enterprise LMS Audit: Analytical Report Aggregator.

Domain Code: AUD | Module: audit.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_REPORT_AGGREGATOR_VERSION = "2.6.9"
AUD_REPORT_AGGREGATOR_SEED = 169
AUD_REPORT_AGGREGATOR_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_REPORT_AGGREGATOR_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditReportAggregatorDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.44
    verify_latency: float = 1.95
    anomaly_weight: float = 89.0
    event_volume: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_report_aggregator_169"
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

class AuditReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Audit (AUD)."""

    def __init__(self, capacity: int = 269):
        self.capacity = capacity
        self._audit_report_aggregator_items: Dict[str, AuditReportAggregatorDescriptor] = {}
        self._audit_report_aggregator_events: List[str] = []

    def register_forensic_entry_aud(self, item: AuditReportAggregatorDescriptor) -> AuditReportAggregatorDescriptor:
        """Register ForensicEntry descriptor inside Audit report_aggregator."""
        uid = item.audit_uid
        self._audit_report_aggregator_items[uid] = item
        self._audit_report_aggregator_events.append(f"AUD:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_hash_chain_link_aud(self) -> Dict[str, Any]:
        """Summarize chain_depth and verify_latency across registered HashChainLink records."""
        items = list(self._audit_report_aggregator_items.values())
        if not items:
            return {"domain": "audit", "archetype": "report_aggregator", "count": 0, "chain_depth_avg": 0.0}
        avg_m0 = sum(getattr(it, "chain_depth", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "verify_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "audit",
            "archetype": "report_aggregator",
            "count": len(items),
            "chain_depth_avg": round(avg_m0, 4),
            "verify_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AuditReportAggregatorForensicEntryRecord:
    """Analytical Report Aggregator record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_reag_stage: str = "RECORDED"
    chain_depth_reag: float = 23.7
    aud_reag_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "reag", "forensic_entry"])
    aud_reag_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_reag(self, weight: float = 1.84) -> float:
        """Evaluate reag weighted chain_depth score for ForensicEntry."""
        aud_reag_forens_raw = (self.chain_depth_reag * weight) + 3.7
        aud_reag_forens_clamped = max(20.0, min(69.0, aud_reag_forens_raw))
        return round(aud_reag_forens_clamped, 4)

    def validate_forensic_entry_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry report_aggregator invariants and chain_depth bounds [20.0, 69.0]."""
        aud_reag_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_reag_forens_issues.append("AUD-reag-01: missing forensic_entry_id")
        if self.chain_depth_reag < 20.0 or self.chain_depth_reag > 69.0:
            aud_reag_forens_issues.append(f"AUD-reag-01: chain_depth={self.chain_depth_reag} outside [20.0, 69.0]")
        if self.audit_reag_stage not in AUD_REPORT_AGGREGATOR_STATES:
            aud_reag_forens_issues.append(f"AUD-reag-01: invalid stage {self.audit_reag_stage}")
        return len(aud_reag_forens_issues) == 0, aud_reag_forens_issues


class AuditReportAggregatorForensicEntryProcessor:
    """Analytical Report Aggregator processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 69
    AUD_FORENSIC_ENTRY_FACTOR = 1.84

    def __init__(self):
        self._aud_reag_forens_registry: Dict[str, AuditReportAggregatorForensicEntryRecord] = {}
        self._aud_reag_forens_audit: List[str] = []

    def upsert_forensic_entry_reag(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditReportAggregatorForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in report_aggregator."""
        aud_reag_forens_rec = AuditReportAggregatorForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_reag_stage=stage,
            chain_depth_reag=float(value),
        )
        self._aud_reag_forens_registry[rec_id] = aud_reag_forens_rec
        self._aud_reag_forens_audit.append(f"AUD:reag:ForensicEntry:{rec_id}={value:.2f}")
        return aud_reag_forens_rec

    def smooth_forensic_entry_series(self, aud_reag_forens_series: List[float], alpha: float = 0.64) -> Dict[str, Any]:
        """Apply exponential smoothing over ForensicEntry chain_depth time series."""
        if not aud_reag_forens_series:
            return {"entity": "ForensicEntry", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        aud_reag_forens_ema = aud_reag_forens_series[0] * self.AUD_FORENSIC_ENTRY_FACTOR
        aud_reag_forens_prev = aud_reag_forens_ema
        for aud_reag_forens_pt in aud_reag_forens_series[1:]:
            aud_reag_forens_prev = aud_reag_forens_ema
            aud_reag_forens_adj = (aud_reag_forens_pt * self.AUD_FORENSIC_ENTRY_FACTOR) + 3.7
            aud_reag_forens_ema = (alpha * aud_reag_forens_adj) + ((1.0 - alpha) * aud_reag_forens_ema)
        return {
            "entity": "ForensicEntry",
            "metric": "chain_depth",
            "ema": round(aud_reag_forens_ema, 4),
            "slope": round(aud_reag_forens_ema - aud_reag_forens_prev, 4),
        }

    def filter_forensic_entry_above_reag(self, min_chain_depth: float = 20.0) -> List[AuditReportAggregatorForensicEntryRecord]:
        """Return ForensicEntry records in report_aggregator where chain_depth_reag >= threshold."""
        return [r for r in self._aud_reag_forens_registry.values() if r.chain_depth_reag >= min_chain_depth]

    def export_forensic_entry_snapshot_reag(self) -> str:
        """Serialize ForensicEntry report_aggregator registry state as JSON snapshot."""
        aud_reag_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_reag_stage,
                "chain_depth": r.chain_depth_reag,
                "score": r.compute_forensic_entry_score_reag(),
            }
            for r in self._aud_reag_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "report_aggregator", "entity": "ForensicEntry", "rows": aud_reag_forens_rows}, indent=2)

@dataclass
class AuditReportAggregatorHashChainLinkRecord:
    """Analytical Report Aggregator record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_reag_stage: str = "HASHED"
    verify_latency_reag: float = 7.8
    aud_reag_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "reag", "hash_chain_link"])
    aud_reag_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_reag(self, weight: float = 1.16) -> float:
        """Evaluate reag weighted verify_latency score for HashChainLink."""
        aud_reag_hash_c_raw = (self.verify_latency_reag * weight) + 1.8
        aud_reag_hash_c_clamped = max(6.0, min(98.0, aud_reag_hash_c_raw))
        return round(aud_reag_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink report_aggregator invariants and verify_latency bounds [6.0, 98.0]."""
        aud_reag_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_reag_hash_c_issues.append("AUD-reag-02: missing hash_chain_link_id")
        if self.verify_latency_reag < 6.0 or self.verify_latency_reag > 98.0:
            aud_reag_hash_c_issues.append(f"AUD-reag-02: verify_latency={self.verify_latency_reag} outside [6.0, 98.0]")
        if self.audit_reag_stage not in AUD_REPORT_AGGREGATOR_STATES:
            aud_reag_hash_c_issues.append(f"AUD-reag-02: invalid stage {self.audit_reag_stage}")
        return len(aud_reag_hash_c_issues) == 0, aud_reag_hash_c_issues


class AuditReportAggregatorHashChainLinkProcessor:
    """Analytical Report Aggregator processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 98
    AUD_HASH_CHAIN_LINK_FACTOR = 1.16

    def __init__(self):
        self._aud_reag_hash_c_registry: Dict[str, AuditReportAggregatorHashChainLinkRecord] = {}
        self._aud_reag_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_reag(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditReportAggregatorHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in report_aggregator."""
        aud_reag_hash_c_rec = AuditReportAggregatorHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_reag_stage=stage,
            verify_latency_reag=float(value),
        )
        self._aud_reag_hash_c_registry[rec_id] = aud_reag_hash_c_rec
        self._aud_reag_hash_c_audit.append(f"AUD:reag:HashChainLink:{rec_id}={value:.2f}")
        return aud_reag_hash_c_rec

    def quantiles_hash_chain_link_band(self, aud_reag_hash_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for HashChainLink verify_latency."""
        if not aud_reag_hash_c_values:
            return {"entity": "HashChainLink", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_reag_hash_c_sorted = sorted(round(v * self.AUD_HASH_CHAIN_LINK_FACTOR + 1.8, 4) for v in aud_reag_hash_c_values)
        aud_reag_hash_c_k = len(aud_reag_hash_c_sorted) - 1
        aud_reag_hash_c_p25 = aud_reag_hash_c_sorted[int(0.25 * aud_reag_hash_c_k)]
        aud_reag_hash_c_p50 = aud_reag_hash_c_sorted[int(0.50 * aud_reag_hash_c_k)]
        aud_reag_hash_c_p90 = aud_reag_hash_c_sorted[int(0.90 * aud_reag_hash_c_k)]
        return {
            "entity": "HashChainLink",
            "metric": "verify_latency",
            "p25": aud_reag_hash_c_p25,
            "p50": aud_reag_hash_c_p50,
            "p90": aud_reag_hash_c_p90,
        }

    def filter_hash_chain_link_above_reag(self, min_verify_latency: float = 9.5) -> List[AuditReportAggregatorHashChainLinkRecord]:
        """Return HashChainLink records in report_aggregator where verify_latency_reag >= threshold."""
        return [r for r in self._aud_reag_hash_c_registry.values() if r.verify_latency_reag >= min_verify_latency]

    def export_hash_chain_link_snapshot_reag(self) -> str:
        """Serialize HashChainLink report_aggregator registry state as JSON snapshot."""
        aud_reag_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_reag_stage,
                "verify_latency": r.verify_latency_reag,
                "score": r.compute_hash_chain_link_score_reag(),
            }
            for r in self._aud_reag_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "report_aggregator", "entity": "HashChainLink", "rows": aud_reag_hash_c_rows}, indent=2)

@dataclass
class AuditReportAggregatorAccessSnapshotRecord:
    """Analytical Report Aggregator record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_reag_stage: str = "VERIFIED"
    anomaly_weight_reag: float = 21.6
    aud_reag_access_tags: List[str] = field(default_factory=lambda: ["AUD", "reag", "access_snapshot"])
    aud_reag_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_reag(self, weight: float = 1.33) -> float:
        """Evaluate reag weighted anomaly_weight score for AccessSnapshot."""
        aud_reag_access_raw = (self.anomaly_weight_reag * weight) + 4.6
        aud_reag_access_clamped = max(17.0, min(127.0, aud_reag_access_raw))
        return round(aud_reag_access_clamped, 4)

    def validate_access_snapshot_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot report_aggregator invariants and anomaly_weight bounds [17.0, 127.0]."""
        aud_reag_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_reag_access_issues.append("AUD-reag-03: missing access_snapshot_id")
        if self.anomaly_weight_reag < 17.0 or self.anomaly_weight_reag > 127.0:
            aud_reag_access_issues.append(f"AUD-reag-03: anomaly_weight={self.anomaly_weight_reag} outside [17.0, 127.0]")
        if self.audit_reag_stage not in AUD_REPORT_AGGREGATOR_STATES:
            aud_reag_access_issues.append(f"AUD-reag-03: invalid stage {self.audit_reag_stage}")
        return len(aud_reag_access_issues) == 0, aud_reag_access_issues


class AuditReportAggregatorAccessSnapshotProcessor:
    """Analytical Report Aggregator processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 127
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.33

    def __init__(self):
        self._aud_reag_access_registry: Dict[str, AuditReportAggregatorAccessSnapshotRecord] = {}
        self._aud_reag_access_audit: List[str] = []

    def upsert_access_snapshot_reag(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditReportAggregatorAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in report_aggregator."""
        aud_reag_access_rec = AuditReportAggregatorAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_reag_stage=stage,
            anomaly_weight_reag=float(value),
        )
        self._aud_reag_access_registry[rec_id] = aud_reag_access_rec
        self._aud_reag_access_audit.append(f"AUD:reag:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_reag_access_rec

    def audit_access_snapshot_drift(self, aud_reag_access_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AccessSnapshot threshold drift and integrity digest."""
        aud_reag_access_breaches = [x for x in aud_reag_access_obs if x < 17.0 or x > 127.0]
        aud_reag_access_digest_src = f"AUD:reag:AccessSnapshot:{len(aud_reag_access_obs)}:{len(aud_reag_access_breaches)}"
        aud_reag_access_digest = hashlib.sha256(aud_reag_access_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_reag_access_ratio = round(len(aud_reag_access_breaches) / float(len(aud_reag_access_obs)), 4) if aud_reag_access_obs else 0.0
        return {
            "entity": "AccessSnapshot",
            "total": len(aud_reag_access_obs),
            "breaches": len(aud_reag_access_breaches),
            "breach_ratio": aud_reag_access_ratio,
            "digest": aud_reag_access_digest,
        }

    def filter_access_snapshot_above_reag(self, min_anomaly_weight: float = 24.0) -> List[AuditReportAggregatorAccessSnapshotRecord]:
        """Return AccessSnapshot records in report_aggregator where anomaly_weight_reag >= threshold."""
        return [r for r in self._aud_reag_access_registry.values() if r.anomaly_weight_reag >= min_anomaly_weight]

    def export_access_snapshot_snapshot_reag(self) -> str:
        """Serialize AccessSnapshot report_aggregator registry state as JSON snapshot."""
        aud_reag_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_reag_stage,
                "anomaly_weight": r.anomaly_weight_reag,
                "score": r.compute_access_snapshot_score_reag(),
            }
            for r in self._aud_reag_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "report_aggregator", "entity": "AccessSnapshot", "rows": aud_reag_access_rows}, indent=2)

@dataclass
class AuditReportAggregatorRetentionRuleRecord:
    """Analytical Report Aggregator record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_reag_stage: str = "SEALED"
    event_volume_reag: float = 5.7
    aud_reag_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "reag", "retention_rule"])
    aud_reag_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_reag(self, weight: float = 1.5) -> float:
        """Evaluate reag weighted event_volume score for RetentionRule."""
        aud_reag_retent_raw = (self.event_volume_reag * weight) + 2.7
        aud_reag_retent_clamped = max(3.0, min(156.0, aud_reag_retent_raw))
        return round(aud_reag_retent_clamped, 4)

    def validate_retention_rule_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule report_aggregator invariants and event_volume bounds [3.0, 156.0]."""
        aud_reag_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_reag_retent_issues.append("AUD-reag-04: missing retention_rule_id")
        if self.event_volume_reag < 3.0 or self.event_volume_reag > 156.0:
            aud_reag_retent_issues.append(f"AUD-reag-04: event_volume={self.event_volume_reag} outside [3.0, 156.0]")
        if self.audit_reag_stage not in AUD_REPORT_AGGREGATOR_STATES:
            aud_reag_retent_issues.append(f"AUD-reag-04: invalid stage {self.audit_reag_stage}")
        return len(aud_reag_retent_issues) == 0, aud_reag_retent_issues


class AuditReportAggregatorRetentionRuleProcessor:
    """Analytical Report Aggregator processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 156
    AUD_RETENTION_RULE_FACTOR = 1.5

    def __init__(self):
        self._aud_reag_retent_registry: Dict[str, AuditReportAggregatorRetentionRuleRecord] = {}
        self._aud_reag_retent_audit: List[str] = []

    def upsert_retention_rule_reag(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditReportAggregatorRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in report_aggregator."""
        aud_reag_retent_rec = AuditReportAggregatorRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_reag_stage=stage,
            event_volume_reag=float(value),
        )
        self._aud_reag_retent_registry[rec_id] = aud_reag_retent_rec
        self._aud_reag_retent_audit.append(f"AUD:reag:RetentionRule:{rec_id}={value:.2f}")
        return aud_reag_retent_rec

    def entropy_retention_rule_buckets(self, aud_reag_retent_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for RetentionRule."""
        if not aud_reag_retent_points:
            return {"entity": "RetentionRule", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        aud_reag_retent_lo, aud_reag_retent_hi = min(aud_reag_retent_points), max(aud_reag_retent_points)
        aud_reag_retent_span = (aud_reag_retent_hi - aud_reag_retent_lo) or 1.0
        aud_reag_retent_hist = [0] * bins
        for aud_reag_retent_p in aud_reag_retent_points:
            aud_reag_retent_bi = min(bins - 1, int(((aud_reag_retent_p - aud_reag_retent_lo) / aud_reag_retent_span) * bins))
            aud_reag_retent_hist[aud_reag_retent_bi] += 1
        aud_reag_retent_tot = float(len(aud_reag_retent_points))
        aud_reag_retent_ent = -sum((c / aud_reag_retent_tot) * math.log2(c / aud_reag_retent_tot) for c in aud_reag_retent_hist if c > 0)
        return {
            "entity": "RetentionRule",
            "bins": aud_reag_retent_hist,
            "entropy": round(aud_reag_retent_ent, 4),
        }

    def filter_retention_rule_above_reag(self, min_event_volume: float = 13.5) -> List[AuditReportAggregatorRetentionRuleRecord]:
        """Return RetentionRule records in report_aggregator where event_volume_reag >= threshold."""
        return [r for r in self._aud_reag_retent_registry.values() if r.event_volume_reag >= min_event_volume]

    def export_retention_rule_snapshot_reag(self) -> str:
        """Serialize RetentionRule report_aggregator registry state as JSON snapshot."""
        aud_reag_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_reag_stage,
                "event_volume": r.event_volume_reag,
                "score": r.compute_retention_rule_score_reag(),
            }
            for r in self._aud_reag_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "report_aggregator", "entity": "RetentionRule", "rows": aud_reag_retent_rows}, indent=2)

@dataclass
class AuditReportAggregatorTamperProbeRecord:
    """Analytical Report Aggregator record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_reag_stage: str = "RECORDED"
    chain_depth_reag: float = 14.8
    aud_reag_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "reag", "tamper_probe"])
    aud_reag_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_reag(self, weight: float = 1.67) -> float:
        """Evaluate reag weighted chain_depth score for TamperProbe."""
        aud_reag_tamper_raw = (self.chain_depth_reag * weight) + 0.8
        aud_reag_tamper_clamped = max(14.0, min(185.0, aud_reag_tamper_raw))
        return round(aud_reag_tamper_clamped, 4)

    def validate_tamper_probe_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe report_aggregator invariants and chain_depth bounds [14.0, 185.0]."""
        aud_reag_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_reag_tamper_issues.append("AUD-reag-05: missing tamper_probe_id")
        if self.chain_depth_reag < 14.0 or self.chain_depth_reag > 185.0:
            aud_reag_tamper_issues.append(f"AUD-reag-05: chain_depth={self.chain_depth_reag} outside [14.0, 185.0]")
        if self.audit_reag_stage not in AUD_REPORT_AGGREGATOR_STATES:
            aud_reag_tamper_issues.append(f"AUD-reag-05: invalid stage {self.audit_reag_stage}")
        return len(aud_reag_tamper_issues) == 0, aud_reag_tamper_issues


class AuditReportAggregatorTamperProbeProcessor:
    """Analytical Report Aggregator processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 185
    AUD_TAMPER_PROBE_FACTOR = 1.67

    def __init__(self):
        self._aud_reag_tamper_registry: Dict[str, AuditReportAggregatorTamperProbeRecord] = {}
        self._aud_reag_tamper_audit: List[str] = []

    def upsert_tamper_probe_reag(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditReportAggregatorTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in report_aggregator."""
        aud_reag_tamper_rec = AuditReportAggregatorTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_reag_stage=stage,
            chain_depth_reag=float(value),
        )
        self._aud_reag_tamper_registry[rec_id] = aud_reag_tamper_rec
        self._aud_reag_tamper_audit.append(f"AUD:reag:TamperProbe:{rec_id}={value:.2f}")
        return aud_reag_tamper_rec

    def evaluate_tamper_probe_cohort(self, aud_reag_tamper_samples: List[float]) -> Dict[str, Any]:
        """Compute TamperProbe cohort dispersion and z-score outlier count."""
        if not aud_reag_tamper_samples:
            return {"entity": "TamperProbe", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        aud_reag_tamper_scaled = [round((v * self.AUD_TAMPER_PROBE_FACTOR) + 0.8, 4) for v in aud_reag_tamper_samples]
        aud_reag_tamper_n = len(aud_reag_tamper_scaled)
        aud_reag_tamper_mean = sum(aud_reag_tamper_scaled) / float(aud_reag_tamper_n)
        aud_reag_tamper_var = sum((x - aud_reag_tamper_mean) ** 2 for x in aud_reag_tamper_scaled) / float(aud_reag_tamper_n)
        aud_reag_tamper_std = math.sqrt(aud_reag_tamper_var) or 1e-6
        aud_reag_tamper_outliers = sum(1 for x in aud_reag_tamper_scaled if abs(x - aud_reag_tamper_mean) > 2.0 * aud_reag_tamper_std)
        return {
            "entity": "TamperProbe",
            "metric": "chain_depth",
            "count": aud_reag_tamper_n,
            "mean": round(aud_reag_tamper_mean, 4),
            "std_dev": round(aud_reag_tamper_std, 4),
            "outliers": aud_reag_tamper_outliers,
        }

    def filter_tamper_probe_above_reag(self, min_chain_depth: float = 28.0) -> List[AuditReportAggregatorTamperProbeRecord]:
        """Return TamperProbe records in report_aggregator where chain_depth_reag >= threshold."""
        return [r for r in self._aud_reag_tamper_registry.values() if r.chain_depth_reag >= min_chain_depth]

    def export_tamper_probe_snapshot_reag(self) -> str:
        """Serialize TamperProbe report_aggregator registry state as JSON snapshot."""
        aud_reag_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_reag_stage,
                "chain_depth": r.chain_depth_reag,
                "score": r.compute_tamper_probe_score_reag(),
            }
            for r in self._aud_reag_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "report_aggregator", "entity": "TamperProbe", "rows": aud_reag_tamper_rows}, indent=2)

@dataclass
class AuditReportAggregatorComplianceDigestRecord:
    """Analytical Report Aggregator record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_reag_stage: str = "HASHED"
    verify_latency_reag: float = 28.6
    aud_reag_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "reag", "compliance_digest"])
    aud_reag_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_reag(self, weight: float = 1.84) -> float:
        """Evaluate reag weighted verify_latency score for ComplianceDigest."""
        aud_reag_compli_raw = (self.verify_latency_reag * weight) + 3.6
        aud_reag_compli_clamped = max(25.0, min(64.0, aud_reag_compli_raw))
        return round(aud_reag_compli_clamped, 4)

    def validate_compliance_digest_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest report_aggregator invariants and verify_latency bounds [25.0, 64.0]."""
        aud_reag_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_reag_compli_issues.append("AUD-reag-06: missing compliance_digest_id")
        if self.verify_latency_reag < 25.0 or self.verify_latency_reag > 64.0:
            aud_reag_compli_issues.append(f"AUD-reag-06: verify_latency={self.verify_latency_reag} outside [25.0, 64.0]")
        if self.audit_reag_stage not in AUD_REPORT_AGGREGATOR_STATES:
            aud_reag_compli_issues.append(f"AUD-reag-06: invalid stage {self.audit_reag_stage}")
        return len(aud_reag_compli_issues) == 0, aud_reag_compli_issues


class AuditReportAggregatorComplianceDigestProcessor:
    """Analytical Report Aggregator processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 64
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.84

    def __init__(self):
        self._aud_reag_compli_registry: Dict[str, AuditReportAggregatorComplianceDigestRecord] = {}
        self._aud_reag_compli_audit: List[str] = []

    def upsert_compliance_digest_reag(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditReportAggregatorComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in report_aggregator."""
        aud_reag_compli_rec = AuditReportAggregatorComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_reag_stage=stage,
            verify_latency_reag=float(value),
        )
        self._aud_reag_compli_registry[rec_id] = aud_reag_compli_rec
        self._aud_reag_compli_audit.append(f"AUD:reag:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_reag_compli_rec

    def smooth_compliance_digest_series(self, aud_reag_compli_series: List[float], alpha: float = 0.69) -> Dict[str, Any]:
        """Apply exponential smoothing over ComplianceDigest verify_latency time series."""
        if not aud_reag_compli_series:
            return {"entity": "ComplianceDigest", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        aud_reag_compli_ema = aud_reag_compli_series[0] * self.AUD_COMPLIANCE_DIGEST_FACTOR
        aud_reag_compli_prev = aud_reag_compli_ema
        for aud_reag_compli_pt in aud_reag_compli_series[1:]:
            aud_reag_compli_prev = aud_reag_compli_ema
            aud_reag_compli_adj = (aud_reag_compli_pt * self.AUD_COMPLIANCE_DIGEST_FACTOR) + 3.6
            aud_reag_compli_ema = (alpha * aud_reag_compli_adj) + ((1.0 - alpha) * aud_reag_compli_ema)
        return {
            "entity": "ComplianceDigest",
            "metric": "verify_latency",
            "ema": round(aud_reag_compli_ema, 4),
            "slope": round(aud_reag_compli_ema - aud_reag_compli_prev, 4),
        }

    def filter_compliance_digest_above_reag(self, min_verify_latency: float = 42.5) -> List[AuditReportAggregatorComplianceDigestRecord]:
        """Return ComplianceDigest records in report_aggregator where verify_latency_reag >= threshold."""
        return [r for r in self._aud_reag_compli_registry.values() if r.verify_latency_reag >= min_verify_latency]

    def export_compliance_digest_snapshot_reag(self) -> str:
        """Serialize ComplianceDigest report_aggregator registry state as JSON snapshot."""
        aud_reag_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_reag_stage,
                "verify_latency": r.verify_latency_reag,
                "score": r.compute_compliance_digest_score_reag(),
            }
            for r in self._aud_reag_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "report_aggregator", "entity": "ComplianceDigest", "rows": aud_reag_compli_rows}, indent=2)
