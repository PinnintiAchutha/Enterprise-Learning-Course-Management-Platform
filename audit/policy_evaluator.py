"""Enterprise LMS Audit: Institutional Policy Evaluator.

Domain Code: AUD | Module: audit.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_POLICY_EVALUATOR_VERSION = "2.6.4"
AUD_POLICY_EVALUATOR_SEED = 204
AUD_POLICY_EVALUATOR_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_POLICY_EVALUATOR_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditPolicyEvaluatorDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.29
    verify_latency: float = 2.2
    anomaly_weight: float = 34.0
    event_volume: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_policy_evaluator_204"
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

class AuditPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Audit (AUD)."""

    def __init__(self, capacity: int = 304):
        self.capacity = capacity
        self._audit_policy_evaluator_items: Dict[str, AuditPolicyEvaluatorDescriptor] = {}
        self._audit_policy_evaluator_events: List[str] = []

    def register_forensic_entry_aud(self, item: AuditPolicyEvaluatorDescriptor) -> AuditPolicyEvaluatorDescriptor:
        """Register ForensicEntry descriptor inside Audit policy_evaluator."""
        uid = item.audit_uid
        self._audit_policy_evaluator_items[uid] = item
        self._audit_policy_evaluator_events.append(f"AUD:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_hash_chain_link_aud(self) -> Dict[str, Any]:
        """Summarize chain_depth and verify_latency across registered HashChainLink records."""
        items = list(self._audit_policy_evaluator_items.values())
        if not items:
            return {"domain": "audit", "archetype": "policy_evaluator", "count": 0, "chain_depth_avg": 0.0}
        avg_m0 = sum(getattr(it, "chain_depth", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "verify_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "audit",
            "archetype": "policy_evaluator",
            "count": len(items),
            "chain_depth_avg": round(avg_m0, 4),
            "verify_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AuditPolicyEvaluatorForensicEntryRecord:
    """Institutional Policy Evaluator record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_poev_stage: str = "RECORDED"
    chain_depth_poev: float = 5.1
    aud_poev_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "poev", "forensic_entry"])
    aud_poev_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_poev(self, weight: float = 1.34) -> float:
        """Evaluate poev weighted chain_depth score for ForensicEntry."""
        aud_poev_forens_raw = (self.chain_depth_poev * weight) + 0.1
        aud_poev_forens_clamped = max(5.0, min(104.0, aud_poev_forens_raw))
        return round(aud_poev_forens_clamped, 4)

    def validate_forensic_entry_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry policy_evaluator invariants and chain_depth bounds [5.0, 104.0]."""
        aud_poev_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_poev_forens_issues.append("AUD-poev-01: missing forensic_entry_id")
        if self.chain_depth_poev < 5.0 or self.chain_depth_poev > 104.0:
            aud_poev_forens_issues.append(f"AUD-poev-01: chain_depth={self.chain_depth_poev} outside [5.0, 104.0]")
        if self.audit_poev_stage not in AUD_POLICY_EVALUATOR_STATES:
            aud_poev_forens_issues.append(f"AUD-poev-01: invalid stage {self.audit_poev_stage}")
        return len(aud_poev_forens_issues) == 0, aud_poev_forens_issues


class AuditPolicyEvaluatorForensicEntryProcessor:
    """Institutional Policy Evaluator processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 104
    AUD_FORENSIC_ENTRY_FACTOR = 1.34

    def __init__(self):
        self._aud_poev_forens_registry: Dict[str, AuditPolicyEvaluatorForensicEntryRecord] = {}
        self._aud_poev_forens_audit: List[str] = []

    def upsert_forensic_entry_poev(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditPolicyEvaluatorForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in policy_evaluator."""
        aud_poev_forens_rec = AuditPolicyEvaluatorForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_poev_stage=stage,
            chain_depth_poev=float(value),
        )
        self._aud_poev_forens_registry[rec_id] = aud_poev_forens_rec
        self._aud_poev_forens_audit.append(f"AUD:poev:ForensicEntry:{rec_id}={value:.2f}")
        return aud_poev_forens_rec

    def smooth_forensic_entry_series(self, aud_poev_forens_series: List[float], alpha: float = 0.39) -> Dict[str, Any]:
        """Apply exponential smoothing over ForensicEntry chain_depth time series."""
        if not aud_poev_forens_series:
            return {"entity": "ForensicEntry", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        aud_poev_forens_ema = aud_poev_forens_series[0] * self.AUD_FORENSIC_ENTRY_FACTOR
        aud_poev_forens_prev = aud_poev_forens_ema
        for aud_poev_forens_pt in aud_poev_forens_series[1:]:
            aud_poev_forens_prev = aud_poev_forens_ema
            aud_poev_forens_adj = (aud_poev_forens_pt * self.AUD_FORENSIC_ENTRY_FACTOR) + 0.1
            aud_poev_forens_ema = (alpha * aud_poev_forens_adj) + ((1.0 - alpha) * aud_poev_forens_ema)
        return {
            "entity": "ForensicEntry",
            "metric": "chain_depth",
            "ema": round(aud_poev_forens_ema, 4),
            "slope": round(aud_poev_forens_ema - aud_poev_forens_prev, 4),
        }

    def filter_forensic_entry_above_poev(self, min_chain_depth: float = 5.0) -> List[AuditPolicyEvaluatorForensicEntryRecord]:
        """Return ForensicEntry records in policy_evaluator where chain_depth_poev >= threshold."""
        return [r for r in self._aud_poev_forens_registry.values() if r.chain_depth_poev >= min_chain_depth]

    def export_forensic_entry_snapshot_poev(self) -> str:
        """Serialize ForensicEntry policy_evaluator registry state as JSON snapshot."""
        aud_poev_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_poev_stage,
                "chain_depth": r.chain_depth_poev,
                "score": r.compute_forensic_entry_score_poev(),
            }
            for r in self._aud_poev_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "policy_evaluator", "entity": "ForensicEntry", "rows": aud_poev_forens_rows}, indent=2)

@dataclass
class AuditPolicyEvaluatorHashChainLinkRecord:
    """Institutional Policy Evaluator record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_poev_stage: str = "HASHED"
    verify_latency_poev: float = 17.7
    aud_poev_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "poev", "hash_chain_link"])
    aud_poev_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_poev(self, weight: float = 1.51) -> float:
        """Evaluate poev weighted verify_latency score for HashChainLink."""
        aud_poev_hash_c_raw = (self.verify_latency_poev * weight) + 1.7
        aud_poev_hash_c_clamped = max(16.0, min(133.0, aud_poev_hash_c_raw))
        return round(aud_poev_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink policy_evaluator invariants and verify_latency bounds [16.0, 133.0]."""
        aud_poev_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_poev_hash_c_issues.append("AUD-poev-02: missing hash_chain_link_id")
        if self.verify_latency_poev < 16.0 or self.verify_latency_poev > 133.0:
            aud_poev_hash_c_issues.append(f"AUD-poev-02: verify_latency={self.verify_latency_poev} outside [16.0, 133.0]")
        if self.audit_poev_stage not in AUD_POLICY_EVALUATOR_STATES:
            aud_poev_hash_c_issues.append(f"AUD-poev-02: invalid stage {self.audit_poev_stage}")
        return len(aud_poev_hash_c_issues) == 0, aud_poev_hash_c_issues


class AuditPolicyEvaluatorHashChainLinkProcessor:
    """Institutional Policy Evaluator processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 133
    AUD_HASH_CHAIN_LINK_FACTOR = 1.51

    def __init__(self):
        self._aud_poev_hash_c_registry: Dict[str, AuditPolicyEvaluatorHashChainLinkRecord] = {}
        self._aud_poev_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_poev(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditPolicyEvaluatorHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in policy_evaluator."""
        aud_poev_hash_c_rec = AuditPolicyEvaluatorHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_poev_stage=stage,
            verify_latency_poev=float(value),
        )
        self._aud_poev_hash_c_registry[rec_id] = aud_poev_hash_c_rec
        self._aud_poev_hash_c_audit.append(f"AUD:poev:HashChainLink:{rec_id}={value:.2f}")
        return aud_poev_hash_c_rec

    def quantiles_hash_chain_link_band(self, aud_poev_hash_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for HashChainLink verify_latency."""
        if not aud_poev_hash_c_values:
            return {"entity": "HashChainLink", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_poev_hash_c_sorted = sorted(round(v * self.AUD_HASH_CHAIN_LINK_FACTOR + 1.7, 4) for v in aud_poev_hash_c_values)
        aud_poev_hash_c_k = len(aud_poev_hash_c_sorted) - 1
        aud_poev_hash_c_p25 = aud_poev_hash_c_sorted[int(0.25 * aud_poev_hash_c_k)]
        aud_poev_hash_c_p50 = aud_poev_hash_c_sorted[int(0.50 * aud_poev_hash_c_k)]
        aud_poev_hash_c_p90 = aud_poev_hash_c_sorted[int(0.90 * aud_poev_hash_c_k)]
        return {
            "entity": "HashChainLink",
            "metric": "verify_latency",
            "p25": aud_poev_hash_c_p25,
            "p50": aud_poev_hash_c_p50,
            "p90": aud_poev_hash_c_p90,
        }

    def filter_hash_chain_link_above_poev(self, min_verify_latency: float = 19.5) -> List[AuditPolicyEvaluatorHashChainLinkRecord]:
        """Return HashChainLink records in policy_evaluator where verify_latency_poev >= threshold."""
        return [r for r in self._aud_poev_hash_c_registry.values() if r.verify_latency_poev >= min_verify_latency]

    def export_hash_chain_link_snapshot_poev(self) -> str:
        """Serialize HashChainLink policy_evaluator registry state as JSON snapshot."""
        aud_poev_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_poev_stage,
                "verify_latency": r.verify_latency_poev,
                "score": r.compute_hash_chain_link_score_poev(),
            }
            for r in self._aud_poev_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "policy_evaluator", "entity": "HashChainLink", "rows": aud_poev_hash_c_rows}, indent=2)

@dataclass
class AuditPolicyEvaluatorAccessSnapshotRecord:
    """Institutional Policy Evaluator record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_poev_stage: str = "VERIFIED"
    anomaly_weight_poev: float = 5.3
    aud_poev_access_tags: List[str] = field(default_factory=lambda: ["AUD", "poev", "access_snapshot"])
    aud_poev_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_poev(self, weight: float = 1.68) -> float:
        """Evaluate poev weighted anomaly_weight score for AccessSnapshot."""
        aud_poev_access_raw = (self.anomaly_weight_poev * weight) + 3.3
        aud_poev_access_clamped = max(2.0, min(162.0, aud_poev_access_raw))
        return round(aud_poev_access_clamped, 4)

    def validate_access_snapshot_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot policy_evaluator invariants and anomaly_weight bounds [2.0, 162.0]."""
        aud_poev_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_poev_access_issues.append("AUD-poev-03: missing access_snapshot_id")
        if self.anomaly_weight_poev < 2.0 or self.anomaly_weight_poev > 162.0:
            aud_poev_access_issues.append(f"AUD-poev-03: anomaly_weight={self.anomaly_weight_poev} outside [2.0, 162.0]")
        if self.audit_poev_stage not in AUD_POLICY_EVALUATOR_STATES:
            aud_poev_access_issues.append(f"AUD-poev-03: invalid stage {self.audit_poev_stage}")
        return len(aud_poev_access_issues) == 0, aud_poev_access_issues


class AuditPolicyEvaluatorAccessSnapshotProcessor:
    """Institutional Policy Evaluator processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 162
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.68

    def __init__(self):
        self._aud_poev_access_registry: Dict[str, AuditPolicyEvaluatorAccessSnapshotRecord] = {}
        self._aud_poev_access_audit: List[str] = []

    def upsert_access_snapshot_poev(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditPolicyEvaluatorAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in policy_evaluator."""
        aud_poev_access_rec = AuditPolicyEvaluatorAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_poev_stage=stage,
            anomaly_weight_poev=float(value),
        )
        self._aud_poev_access_registry[rec_id] = aud_poev_access_rec
        self._aud_poev_access_audit.append(f"AUD:poev:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_poev_access_rec

    def audit_access_snapshot_drift(self, aud_poev_access_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AccessSnapshot threshold drift and integrity digest."""
        aud_poev_access_breaches = [x for x in aud_poev_access_obs if x < 2.0 or x > 162.0]
        aud_poev_access_digest_src = f"AUD:poev:AccessSnapshot:{len(aud_poev_access_obs)}:{len(aud_poev_access_breaches)}"
        aud_poev_access_digest = hashlib.sha256(aud_poev_access_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_poev_access_ratio = round(len(aud_poev_access_breaches) / float(len(aud_poev_access_obs)), 4) if aud_poev_access_obs else 0.0
        return {
            "entity": "AccessSnapshot",
            "total": len(aud_poev_access_obs),
            "breaches": len(aud_poev_access_breaches),
            "breach_ratio": aud_poev_access_ratio,
            "digest": aud_poev_access_digest,
        }

    def filter_access_snapshot_above_poev(self, min_anomaly_weight: float = 9.0) -> List[AuditPolicyEvaluatorAccessSnapshotRecord]:
        """Return AccessSnapshot records in policy_evaluator where anomaly_weight_poev >= threshold."""
        return [r for r in self._aud_poev_access_registry.values() if r.anomaly_weight_poev >= min_anomaly_weight]

    def export_access_snapshot_snapshot_poev(self) -> str:
        """Serialize AccessSnapshot policy_evaluator registry state as JSON snapshot."""
        aud_poev_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_poev_stage,
                "anomaly_weight": r.anomaly_weight_poev,
                "score": r.compute_access_snapshot_score_poev(),
            }
            for r in self._aud_poev_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "policy_evaluator", "entity": "AccessSnapshot", "rows": aud_poev_access_rows}, indent=2)

@dataclass
class AuditPolicyEvaluatorRetentionRuleRecord:
    """Institutional Policy Evaluator record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_poev_stage: str = "SEALED"
    event_volume_poev: float = 13.2
    aud_poev_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "poev", "retention_rule"])
    aud_poev_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_poev(self, weight: float = 1.0) -> float:
        """Evaluate poev weighted event_volume score for RetentionRule."""
        aud_poev_retent_raw = (self.event_volume_poev * weight) + 0.2
        aud_poev_retent_clamped = max(13.0, min(191.0, aud_poev_retent_raw))
        return round(aud_poev_retent_clamped, 4)

    def validate_retention_rule_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule policy_evaluator invariants and event_volume bounds [13.0, 191.0]."""
        aud_poev_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_poev_retent_issues.append("AUD-poev-04: missing retention_rule_id")
        if self.event_volume_poev < 13.0 or self.event_volume_poev > 191.0:
            aud_poev_retent_issues.append(f"AUD-poev-04: event_volume={self.event_volume_poev} outside [13.0, 191.0]")
        if self.audit_poev_stage not in AUD_POLICY_EVALUATOR_STATES:
            aud_poev_retent_issues.append(f"AUD-poev-04: invalid stage {self.audit_poev_stage}")
        return len(aud_poev_retent_issues) == 0, aud_poev_retent_issues


class AuditPolicyEvaluatorRetentionRuleProcessor:
    """Institutional Policy Evaluator processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 191
    AUD_RETENTION_RULE_FACTOR = 1.0

    def __init__(self):
        self._aud_poev_retent_registry: Dict[str, AuditPolicyEvaluatorRetentionRuleRecord] = {}
        self._aud_poev_retent_audit: List[str] = []

    def upsert_retention_rule_poev(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditPolicyEvaluatorRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in policy_evaluator."""
        aud_poev_retent_rec = AuditPolicyEvaluatorRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_poev_stage=stage,
            event_volume_poev=float(value),
        )
        self._aud_poev_retent_registry[rec_id] = aud_poev_retent_rec
        self._aud_poev_retent_audit.append(f"AUD:poev:RetentionRule:{rec_id}={value:.2f}")
        return aud_poev_retent_rec

    def entropy_retention_rule_buckets(self, aud_poev_retent_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for RetentionRule."""
        if not aud_poev_retent_points:
            return {"entity": "RetentionRule", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        aud_poev_retent_lo, aud_poev_retent_hi = min(aud_poev_retent_points), max(aud_poev_retent_points)
        aud_poev_retent_span = (aud_poev_retent_hi - aud_poev_retent_lo) or 1.0
        aud_poev_retent_hist = [0] * bins
        for aud_poev_retent_p in aud_poev_retent_points:
            aud_poev_retent_bi = min(bins - 1, int(((aud_poev_retent_p - aud_poev_retent_lo) / aud_poev_retent_span) * bins))
            aud_poev_retent_hist[aud_poev_retent_bi] += 1
        aud_poev_retent_tot = float(len(aud_poev_retent_points))
        aud_poev_retent_ent = -sum((c / aud_poev_retent_tot) * math.log2(c / aud_poev_retent_tot) for c in aud_poev_retent_hist if c > 0)
        return {
            "entity": "RetentionRule",
            "bins": aud_poev_retent_hist,
            "entropy": round(aud_poev_retent_ent, 4),
        }

    def filter_retention_rule_above_poev(self, min_event_volume: float = 23.5) -> List[AuditPolicyEvaluatorRetentionRuleRecord]:
        """Return RetentionRule records in policy_evaluator where event_volume_poev >= threshold."""
        return [r for r in self._aud_poev_retent_registry.values() if r.event_volume_poev >= min_event_volume]

    def export_retention_rule_snapshot_poev(self) -> str:
        """Serialize RetentionRule policy_evaluator registry state as JSON snapshot."""
        aud_poev_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_poev_stage,
                "event_volume": r.event_volume_poev,
                "score": r.compute_retention_rule_score_poev(),
            }
            for r in self._aud_poev_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "policy_evaluator", "entity": "RetentionRule", "rows": aud_poev_retent_rows}, indent=2)

@dataclass
class AuditPolicyEvaluatorTamperProbeRecord:
    """Institutional Policy Evaluator record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_poev_stage: str = "RECORDED"
    chain_depth_poev: float = 25.8
    aud_poev_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "poev", "tamper_probe"])
    aud_poev_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_poev(self, weight: float = 1.17) -> float:
        """Evaluate poev weighted chain_depth score for TamperProbe."""
        aud_poev_tamper_raw = (self.chain_depth_poev * weight) + 1.8
        aud_poev_tamper_clamped = max(24.0, min(70.0, aud_poev_tamper_raw))
        return round(aud_poev_tamper_clamped, 4)

    def validate_tamper_probe_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe policy_evaluator invariants and chain_depth bounds [24.0, 70.0]."""
        aud_poev_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_poev_tamper_issues.append("AUD-poev-05: missing tamper_probe_id")
        if self.chain_depth_poev < 24.0 or self.chain_depth_poev > 70.0:
            aud_poev_tamper_issues.append(f"AUD-poev-05: chain_depth={self.chain_depth_poev} outside [24.0, 70.0]")
        if self.audit_poev_stage not in AUD_POLICY_EVALUATOR_STATES:
            aud_poev_tamper_issues.append(f"AUD-poev-05: invalid stage {self.audit_poev_stage}")
        return len(aud_poev_tamper_issues) == 0, aud_poev_tamper_issues


class AuditPolicyEvaluatorTamperProbeProcessor:
    """Institutional Policy Evaluator processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 70
    AUD_TAMPER_PROBE_FACTOR = 1.17

    def __init__(self):
        self._aud_poev_tamper_registry: Dict[str, AuditPolicyEvaluatorTamperProbeRecord] = {}
        self._aud_poev_tamper_audit: List[str] = []

    def upsert_tamper_probe_poev(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditPolicyEvaluatorTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in policy_evaluator."""
        aud_poev_tamper_rec = AuditPolicyEvaluatorTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_poev_stage=stage,
            chain_depth_poev=float(value),
        )
        self._aud_poev_tamper_registry[rec_id] = aud_poev_tamper_rec
        self._aud_poev_tamper_audit.append(f"AUD:poev:TamperProbe:{rec_id}={value:.2f}")
        return aud_poev_tamper_rec

    def evaluate_tamper_probe_cohort(self, aud_poev_tamper_samples: List[float]) -> Dict[str, Any]:
        """Compute TamperProbe cohort dispersion and z-score outlier count."""
        if not aud_poev_tamper_samples:
            return {"entity": "TamperProbe", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        aud_poev_tamper_scaled = [round((v * self.AUD_TAMPER_PROBE_FACTOR) + 1.8, 4) for v in aud_poev_tamper_samples]
        aud_poev_tamper_n = len(aud_poev_tamper_scaled)
        aud_poev_tamper_mean = sum(aud_poev_tamper_scaled) / float(aud_poev_tamper_n)
        aud_poev_tamper_var = sum((x - aud_poev_tamper_mean) ** 2 for x in aud_poev_tamper_scaled) / float(aud_poev_tamper_n)
        aud_poev_tamper_std = math.sqrt(aud_poev_tamper_var) or 1e-6
        aud_poev_tamper_outliers = sum(1 for x in aud_poev_tamper_scaled if abs(x - aud_poev_tamper_mean) > 2.0 * aud_poev_tamper_std)
        return {
            "entity": "TamperProbe",
            "metric": "chain_depth",
            "count": aud_poev_tamper_n,
            "mean": round(aud_poev_tamper_mean, 4),
            "std_dev": round(aud_poev_tamper_std, 4),
            "outliers": aud_poev_tamper_outliers,
        }

    def filter_tamper_probe_above_poev(self, min_chain_depth: float = 38.0) -> List[AuditPolicyEvaluatorTamperProbeRecord]:
        """Return TamperProbe records in policy_evaluator where chain_depth_poev >= threshold."""
        return [r for r in self._aud_poev_tamper_registry.values() if r.chain_depth_poev >= min_chain_depth]

    def export_tamper_probe_snapshot_poev(self) -> str:
        """Serialize TamperProbe policy_evaluator registry state as JSON snapshot."""
        aud_poev_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_poev_stage,
                "chain_depth": r.chain_depth_poev,
                "score": r.compute_tamper_probe_score_poev(),
            }
            for r in self._aud_poev_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "policy_evaluator", "entity": "TamperProbe", "rows": aud_poev_tamper_rows}, indent=2)

@dataclass
class AuditPolicyEvaluatorComplianceDigestRecord:
    """Institutional Policy Evaluator record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_poev_stage: str = "HASHED"
    verify_latency_poev: float = 13.4
    aud_poev_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "poev", "compliance_digest"])
    aud_poev_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_poev(self, weight: float = 1.34) -> float:
        """Evaluate poev weighted verify_latency score for ComplianceDigest."""
        aud_poev_compli_raw = (self.verify_latency_poev * weight) + 3.4
        aud_poev_compli_clamped = max(10.0, min(99.0, aud_poev_compli_raw))
        return round(aud_poev_compli_clamped, 4)

    def validate_compliance_digest_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest policy_evaluator invariants and verify_latency bounds [10.0, 99.0]."""
        aud_poev_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_poev_compli_issues.append("AUD-poev-06: missing compliance_digest_id")
        if self.verify_latency_poev < 10.0 or self.verify_latency_poev > 99.0:
            aud_poev_compli_issues.append(f"AUD-poev-06: verify_latency={self.verify_latency_poev} outside [10.0, 99.0]")
        if self.audit_poev_stage not in AUD_POLICY_EVALUATOR_STATES:
            aud_poev_compli_issues.append(f"AUD-poev-06: invalid stage {self.audit_poev_stage}")
        return len(aud_poev_compli_issues) == 0, aud_poev_compli_issues


class AuditPolicyEvaluatorComplianceDigestProcessor:
    """Institutional Policy Evaluator processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 99
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.34

    def __init__(self):
        self._aud_poev_compli_registry: Dict[str, AuditPolicyEvaluatorComplianceDigestRecord] = {}
        self._aud_poev_compli_audit: List[str] = []

    def upsert_compliance_digest_poev(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditPolicyEvaluatorComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in policy_evaluator."""
        aud_poev_compli_rec = AuditPolicyEvaluatorComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_poev_stage=stage,
            verify_latency_poev=float(value),
        )
        self._aud_poev_compli_registry[rec_id] = aud_poev_compli_rec
        self._aud_poev_compli_audit.append(f"AUD:poev:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_poev_compli_rec

    def smooth_compliance_digest_series(self, aud_poev_compli_series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over ComplianceDigest verify_latency time series."""
        if not aud_poev_compli_series:
            return {"entity": "ComplianceDigest", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        aud_poev_compli_ema = aud_poev_compli_series[0] * self.AUD_COMPLIANCE_DIGEST_FACTOR
        aud_poev_compli_prev = aud_poev_compli_ema
        for aud_poev_compli_pt in aud_poev_compli_series[1:]:
            aud_poev_compli_prev = aud_poev_compli_ema
            aud_poev_compli_adj = (aud_poev_compli_pt * self.AUD_COMPLIANCE_DIGEST_FACTOR) + 3.4
            aud_poev_compli_ema = (alpha * aud_poev_compli_adj) + ((1.0 - alpha) * aud_poev_compli_ema)
        return {
            "entity": "ComplianceDigest",
            "metric": "verify_latency",
            "ema": round(aud_poev_compli_ema, 4),
            "slope": round(aud_poev_compli_ema - aud_poev_compli_prev, 4),
        }

    def filter_compliance_digest_above_poev(self, min_verify_latency: float = 27.5) -> List[AuditPolicyEvaluatorComplianceDigestRecord]:
        """Return ComplianceDigest records in policy_evaluator where verify_latency_poev >= threshold."""
        return [r for r in self._aud_poev_compli_registry.values() if r.verify_latency_poev >= min_verify_latency]

    def export_compliance_digest_snapshot_poev(self) -> str:
        """Serialize ComplianceDigest policy_evaluator registry state as JSON snapshot."""
        aud_poev_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_poev_stage,
                "verify_latency": r.verify_latency_poev,
                "score": r.compute_compliance_digest_score_poev(),
            }
            for r in self._aud_poev_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "policy_evaluator", "entity": "ComplianceDigest", "rows": aud_poev_compli_rows}, indent=2)
