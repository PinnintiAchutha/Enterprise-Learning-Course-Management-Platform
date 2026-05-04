"""Enterprise LMS Audit: API Integration Contract.

Domain Code: AUD | Module: audit.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_INTEGRATION_CONTRACT_VERSION = "2.6.0"
AUD_INTEGRATION_CONTRACT_SEED = 260
AUD_INTEGRATION_CONTRACT_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_INTEGRATION_CONTRACT_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditIntegrationContractDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.35
    verify_latency: float = 2.0
    anomaly_weight: float = 90.0
    event_volume: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_integration_contract_260"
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

class AuditIntegrationContractService:
    """Specialized API Integration Contract controller for Audit (AUD)."""

    def __init__(self, capacity: int = 360):
        self.capacity = capacity
        self._audit_integration_contract_items: Dict[str, AuditIntegrationContractDescriptor] = {}
        self._audit_integration_contract_events: List[str] = []

    def register_forensic_entry_aud(self, item: AuditIntegrationContractDescriptor) -> AuditIntegrationContractDescriptor:
        """Register ForensicEntry descriptor inside Audit integration_contract."""
        uid = item.audit_uid
        self._audit_integration_contract_items[uid] = item
        self._audit_integration_contract_events.append(f"AUD:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_hash_chain_link_aud(self) -> Dict[str, Any]:
        """Summarize chain_depth and verify_latency across registered HashChainLink records."""
        items = list(self._audit_integration_contract_items.values())
        if not items:
            return {"domain": "audit", "archetype": "integration_contract", "count": 0, "chain_depth_avg": 0.0}
        avg_m0 = sum(getattr(it, "chain_depth", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "verify_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "audit",
            "archetype": "integration_contract",
            "count": len(items),
            "chain_depth_avg": round(avg_m0, 4),
            "verify_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AuditIntegrationContractForensicEntryRecord:
    """API Integration Contract record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_inco_stage: str = "RECORDED"
    chain_depth_inco: float = 13.8
    aud_inco_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "inco", "forensic_entry"])
    aud_inco_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_inco(self, weight: float = 1.05) -> float:
        """Evaluate inco weighted chain_depth score for ForensicEntry."""
        aud_inco_forens_raw = (self.chain_depth_inco * weight) + 2.8
        aud_inco_forens_clamped = max(11.0, min(160.0, aud_inco_forens_raw))
        return round(aud_inco_forens_clamped, 4)

    def validate_forensic_entry_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry integration_contract invariants and chain_depth bounds [11.0, 160.0]."""
        aud_inco_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_inco_forens_issues.append("AUD-inco-01: missing forensic_entry_id")
        if self.chain_depth_inco < 11.0 or self.chain_depth_inco > 160.0:
            aud_inco_forens_issues.append(f"AUD-inco-01: chain_depth={self.chain_depth_inco} outside [11.0, 160.0]")
        if self.audit_inco_stage not in AUD_INTEGRATION_CONTRACT_STATES:
            aud_inco_forens_issues.append(f"AUD-inco-01: invalid stage {self.audit_inco_stage}")
        return len(aud_inco_forens_issues) == 0, aud_inco_forens_issues


class AuditIntegrationContractForensicEntryProcessor:
    """API Integration Contract processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 160
    AUD_FORENSIC_ENTRY_FACTOR = 1.05

    def __init__(self):
        self._aud_inco_forens_registry: Dict[str, AuditIntegrationContractForensicEntryRecord] = {}
        self._aud_inco_forens_audit: List[str] = []

    def upsert_forensic_entry_inco(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditIntegrationContractForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in integration_contract."""
        aud_inco_forens_rec = AuditIntegrationContractForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_inco_stage=stage,
            chain_depth_inco=float(value),
        )
        self._aud_inco_forens_registry[rec_id] = aud_inco_forens_rec
        self._aud_inco_forens_audit.append(f"AUD:inco:ForensicEntry:{rec_id}={value:.2f}")
        return aud_inco_forens_rec

    def entropy_forensic_entry_buckets(self, aud_inco_forens_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ForensicEntry."""
        if not aud_inco_forens_points:
            return {"entity": "ForensicEntry", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        aud_inco_forens_lo, aud_inco_forens_hi = min(aud_inco_forens_points), max(aud_inco_forens_points)
        aud_inco_forens_span = (aud_inco_forens_hi - aud_inco_forens_lo) or 1.0
        aud_inco_forens_hist = [0] * bins
        for aud_inco_forens_p in aud_inco_forens_points:
            aud_inco_forens_bi = min(bins - 1, int(((aud_inco_forens_p - aud_inco_forens_lo) / aud_inco_forens_span) * bins))
            aud_inco_forens_hist[aud_inco_forens_bi] += 1
        aud_inco_forens_tot = float(len(aud_inco_forens_points))
        aud_inco_forens_ent = -sum((c / aud_inco_forens_tot) * math.log2(c / aud_inco_forens_tot) for c in aud_inco_forens_hist if c > 0)
        return {
            "entity": "ForensicEntry",
            "bins": aud_inco_forens_hist,
            "entropy": round(aud_inco_forens_ent, 4),
        }

    def filter_forensic_entry_above_inco(self, min_chain_depth: float = 11.0) -> List[AuditIntegrationContractForensicEntryRecord]:
        """Return ForensicEntry records in integration_contract where chain_depth_inco >= threshold."""
        return [r for r in self._aud_inco_forens_registry.values() if r.chain_depth_inco >= min_chain_depth]

    def export_forensic_entry_snapshot_inco(self) -> str:
        """Serialize ForensicEntry integration_contract registry state as JSON snapshot."""
        aud_inco_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_inco_stage,
                "chain_depth": r.chain_depth_inco,
                "score": r.compute_forensic_entry_score_inco(),
            }
            for r in self._aud_inco_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "integration_contract", "entity": "ForensicEntry", "rows": aud_inco_forens_rows}, indent=2)

@dataclass
class AuditIntegrationContractHashChainLinkRecord:
    """API Integration Contract record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_inco_stage: str = "HASHED"
    verify_latency_inco: float = 22.6
    aud_inco_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "inco", "hash_chain_link"])
    aud_inco_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_inco(self, weight: float = 1.22) -> float:
        """Evaluate inco weighted verify_latency score for HashChainLink."""
        aud_inco_hash_c_raw = (self.verify_latency_inco * weight) + 0.6
        aud_inco_hash_c_clamped = max(22.0, min(189.0, aud_inco_hash_c_raw))
        return round(aud_inco_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink integration_contract invariants and verify_latency bounds [22.0, 189.0]."""
        aud_inco_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_inco_hash_c_issues.append("AUD-inco-02: missing hash_chain_link_id")
        if self.verify_latency_inco < 22.0 or self.verify_latency_inco > 189.0:
            aud_inco_hash_c_issues.append(f"AUD-inco-02: verify_latency={self.verify_latency_inco} outside [22.0, 189.0]")
        if self.audit_inco_stage not in AUD_INTEGRATION_CONTRACT_STATES:
            aud_inco_hash_c_issues.append(f"AUD-inco-02: invalid stage {self.audit_inco_stage}")
        return len(aud_inco_hash_c_issues) == 0, aud_inco_hash_c_issues


class AuditIntegrationContractHashChainLinkProcessor:
    """API Integration Contract processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 189
    AUD_HASH_CHAIN_LINK_FACTOR = 1.22

    def __init__(self):
        self._aud_inco_hash_c_registry: Dict[str, AuditIntegrationContractHashChainLinkRecord] = {}
        self._aud_inco_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_inco(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditIntegrationContractHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in integration_contract."""
        aud_inco_hash_c_rec = AuditIntegrationContractHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_inco_stage=stage,
            verify_latency_inco=float(value),
        )
        self._aud_inco_hash_c_registry[rec_id] = aud_inco_hash_c_rec
        self._aud_inco_hash_c_audit.append(f"AUD:inco:HashChainLink:{rec_id}={value:.2f}")
        return aud_inco_hash_c_rec

    def evaluate_hash_chain_link_cohort(self, aud_inco_hash_c_samples: List[float]) -> Dict[str, Any]:
        """Compute HashChainLink cohort dispersion and z-score outlier count."""
        if not aud_inco_hash_c_samples:
            return {"entity": "HashChainLink", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        aud_inco_hash_c_scaled = [round((v * self.AUD_HASH_CHAIN_LINK_FACTOR) + 0.6, 4) for v in aud_inco_hash_c_samples]
        aud_inco_hash_c_n = len(aud_inco_hash_c_scaled)
        aud_inco_hash_c_mean = sum(aud_inco_hash_c_scaled) / float(aud_inco_hash_c_n)
        aud_inco_hash_c_var = sum((x - aud_inco_hash_c_mean) ** 2 for x in aud_inco_hash_c_scaled) / float(aud_inco_hash_c_n)
        aud_inco_hash_c_std = math.sqrt(aud_inco_hash_c_var) or 1e-6
        aud_inco_hash_c_outliers = sum(1 for x in aud_inco_hash_c_scaled if abs(x - aud_inco_hash_c_mean) > 2.0 * aud_inco_hash_c_std)
        return {
            "entity": "HashChainLink",
            "metric": "verify_latency",
            "count": aud_inco_hash_c_n,
            "mean": round(aud_inco_hash_c_mean, 4),
            "std_dev": round(aud_inco_hash_c_std, 4),
            "outliers": aud_inco_hash_c_outliers,
        }

    def filter_hash_chain_link_above_inco(self, min_verify_latency: float = 25.5) -> List[AuditIntegrationContractHashChainLinkRecord]:
        """Return HashChainLink records in integration_contract where verify_latency_inco >= threshold."""
        return [r for r in self._aud_inco_hash_c_registry.values() if r.verify_latency_inco >= min_verify_latency]

    def export_hash_chain_link_snapshot_inco(self) -> str:
        """Serialize HashChainLink integration_contract registry state as JSON snapshot."""
        aud_inco_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_inco_stage,
                "verify_latency": r.verify_latency_inco,
                "score": r.compute_hash_chain_link_score_inco(),
            }
            for r in self._aud_inco_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "integration_contract", "entity": "HashChainLink", "rows": aud_inco_hash_c_rows}, indent=2)

@dataclass
class AuditIntegrationContractAccessSnapshotRecord:
    """API Integration Contract record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_inco_stage: str = "VERIFIED"
    anomaly_weight_inco: float = 11.1
    aud_inco_access_tags: List[str] = field(default_factory=lambda: ["AUD", "inco", "access_snapshot"])
    aud_inco_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_inco(self, weight: float = 1.39) -> float:
        """Evaluate inco weighted anomaly_weight score for AccessSnapshot."""
        aud_inco_access_raw = (self.anomaly_weight_inco * weight) + 3.1
        aud_inco_access_clamped = max(8.0, min(68.0, aud_inco_access_raw))
        return round(aud_inco_access_clamped, 4)

    def validate_access_snapshot_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot integration_contract invariants and anomaly_weight bounds [8.0, 68.0]."""
        aud_inco_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_inco_access_issues.append("AUD-inco-03: missing access_snapshot_id")
        if self.anomaly_weight_inco < 8.0 or self.anomaly_weight_inco > 68.0:
            aud_inco_access_issues.append(f"AUD-inco-03: anomaly_weight={self.anomaly_weight_inco} outside [8.0, 68.0]")
        if self.audit_inco_stage not in AUD_INTEGRATION_CONTRACT_STATES:
            aud_inco_access_issues.append(f"AUD-inco-03: invalid stage {self.audit_inco_stage}")
        return len(aud_inco_access_issues) == 0, aud_inco_access_issues


class AuditIntegrationContractAccessSnapshotProcessor:
    """API Integration Contract processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 68
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.39

    def __init__(self):
        self._aud_inco_access_registry: Dict[str, AuditIntegrationContractAccessSnapshotRecord] = {}
        self._aud_inco_access_audit: List[str] = []

    def upsert_access_snapshot_inco(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditIntegrationContractAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in integration_contract."""
        aud_inco_access_rec = AuditIntegrationContractAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_inco_stage=stage,
            anomaly_weight_inco=float(value),
        )
        self._aud_inco_access_registry[rec_id] = aud_inco_access_rec
        self._aud_inco_access_audit.append(f"AUD:inco:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_inco_access_rec

    def smooth_access_snapshot_series(self, aud_inco_access_series: List[float], alpha: float = 0.37) -> Dict[str, Any]:
        """Apply exponential smoothing over AccessSnapshot anomaly_weight time series."""
        if not aud_inco_access_series:
            return {"entity": "AccessSnapshot", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        aud_inco_access_ema = aud_inco_access_series[0] * self.AUD_ACCESS_SNAPSHOT_FACTOR
        aud_inco_access_prev = aud_inco_access_ema
        for aud_inco_access_pt in aud_inco_access_series[1:]:
            aud_inco_access_prev = aud_inco_access_ema
            aud_inco_access_adj = (aud_inco_access_pt * self.AUD_ACCESS_SNAPSHOT_FACTOR) + 3.1
            aud_inco_access_ema = (alpha * aud_inco_access_adj) + ((1.0 - alpha) * aud_inco_access_ema)
        return {
            "entity": "AccessSnapshot",
            "metric": "anomaly_weight",
            "ema": round(aud_inco_access_ema, 4),
            "slope": round(aud_inco_access_ema - aud_inco_access_prev, 4),
        }

    def filter_access_snapshot_above_inco(self, min_anomaly_weight: float = 15.0) -> List[AuditIntegrationContractAccessSnapshotRecord]:
        """Return AccessSnapshot records in integration_contract where anomaly_weight_inco >= threshold."""
        return [r for r in self._aud_inco_access_registry.values() if r.anomaly_weight_inco >= min_anomaly_weight]

    def export_access_snapshot_snapshot_inco(self) -> str:
        """Serialize AccessSnapshot integration_contract registry state as JSON snapshot."""
        aud_inco_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_inco_stage,
                "anomaly_weight": r.anomaly_weight_inco,
                "score": r.compute_access_snapshot_score_inco(),
            }
            for r in self._aud_inco_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "integration_contract", "entity": "AccessSnapshot", "rows": aud_inco_access_rows}, indent=2)

@dataclass
class AuditIntegrationContractRetentionRuleRecord:
    """API Integration Contract record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_inco_stage: str = "SEALED"
    event_volume_inco: float = 19.9
    aud_inco_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "inco", "retention_rule"])
    aud_inco_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_inco(self, weight: float = 1.56) -> float:
        """Evaluate inco weighted event_volume score for RetentionRule."""
        aud_inco_retent_raw = (self.event_volume_inco * weight) + 0.9
        aud_inco_retent_clamped = max(19.0, min(97.0, aud_inco_retent_raw))
        return round(aud_inco_retent_clamped, 4)

    def validate_retention_rule_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule integration_contract invariants and event_volume bounds [19.0, 97.0]."""
        aud_inco_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_inco_retent_issues.append("AUD-inco-04: missing retention_rule_id")
        if self.event_volume_inco < 19.0 or self.event_volume_inco > 97.0:
            aud_inco_retent_issues.append(f"AUD-inco-04: event_volume={self.event_volume_inco} outside [19.0, 97.0]")
        if self.audit_inco_stage not in AUD_INTEGRATION_CONTRACT_STATES:
            aud_inco_retent_issues.append(f"AUD-inco-04: invalid stage {self.audit_inco_stage}")
        return len(aud_inco_retent_issues) == 0, aud_inco_retent_issues


class AuditIntegrationContractRetentionRuleProcessor:
    """API Integration Contract processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 97
    AUD_RETENTION_RULE_FACTOR = 1.56

    def __init__(self):
        self._aud_inco_retent_registry: Dict[str, AuditIntegrationContractRetentionRuleRecord] = {}
        self._aud_inco_retent_audit: List[str] = []

    def upsert_retention_rule_inco(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditIntegrationContractRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in integration_contract."""
        aud_inco_retent_rec = AuditIntegrationContractRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_inco_stage=stage,
            event_volume_inco=float(value),
        )
        self._aud_inco_retent_registry[rec_id] = aud_inco_retent_rec
        self._aud_inco_retent_audit.append(f"AUD:inco:RetentionRule:{rec_id}={value:.2f}")
        return aud_inco_retent_rec

    def quantiles_retention_rule_band(self, aud_inco_retent_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RetentionRule event_volume."""
        if not aud_inco_retent_values:
            return {"entity": "RetentionRule", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_inco_retent_sorted = sorted(round(v * self.AUD_RETENTION_RULE_FACTOR + 0.9, 4) for v in aud_inco_retent_values)
        aud_inco_retent_k = len(aud_inco_retent_sorted) - 1
        aud_inco_retent_p25 = aud_inco_retent_sorted[int(0.25 * aud_inco_retent_k)]
        aud_inco_retent_p50 = aud_inco_retent_sorted[int(0.50 * aud_inco_retent_k)]
        aud_inco_retent_p90 = aud_inco_retent_sorted[int(0.90 * aud_inco_retent_k)]
        return {
            "entity": "RetentionRule",
            "metric": "event_volume",
            "p25": aud_inco_retent_p25,
            "p50": aud_inco_retent_p50,
            "p90": aud_inco_retent_p90,
        }

    def filter_retention_rule_above_inco(self, min_event_volume: float = 29.5) -> List[AuditIntegrationContractRetentionRuleRecord]:
        """Return RetentionRule records in integration_contract where event_volume_inco >= threshold."""
        return [r for r in self._aud_inco_retent_registry.values() if r.event_volume_inco >= min_event_volume]

    def export_retention_rule_snapshot_inco(self) -> str:
        """Serialize RetentionRule integration_contract registry state as JSON snapshot."""
        aud_inco_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_inco_stage,
                "event_volume": r.event_volume_inco,
                "score": r.compute_retention_rule_score_inco(),
            }
            for r in self._aud_inco_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "integration_contract", "entity": "RetentionRule", "rows": aud_inco_retent_rows}, indent=2)

@dataclass
class AuditIntegrationContractTamperProbeRecord:
    """API Integration Contract record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_inco_stage: str = "RECORDED"
    chain_depth_inco: float = 8.4
    aud_inco_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "inco", "tamper_probe"])
    aud_inco_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_inco(self, weight: float = 1.73) -> float:
        """Evaluate inco weighted chain_depth score for TamperProbe."""
        aud_inco_tamper_raw = (self.chain_depth_inco * weight) + 3.4
        aud_inco_tamper_clamped = max(5.0, min(126.0, aud_inco_tamper_raw))
        return round(aud_inco_tamper_clamped, 4)

    def validate_tamper_probe_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe integration_contract invariants and chain_depth bounds [5.0, 126.0]."""
        aud_inco_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_inco_tamper_issues.append("AUD-inco-05: missing tamper_probe_id")
        if self.chain_depth_inco < 5.0 or self.chain_depth_inco > 126.0:
            aud_inco_tamper_issues.append(f"AUD-inco-05: chain_depth={self.chain_depth_inco} outside [5.0, 126.0]")
        if self.audit_inco_stage not in AUD_INTEGRATION_CONTRACT_STATES:
            aud_inco_tamper_issues.append(f"AUD-inco-05: invalid stage {self.audit_inco_stage}")
        return len(aud_inco_tamper_issues) == 0, aud_inco_tamper_issues


class AuditIntegrationContractTamperProbeProcessor:
    """API Integration Contract processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 126
    AUD_TAMPER_PROBE_FACTOR = 1.73

    def __init__(self):
        self._aud_inco_tamper_registry: Dict[str, AuditIntegrationContractTamperProbeRecord] = {}
        self._aud_inco_tamper_audit: List[str] = []

    def upsert_tamper_probe_inco(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditIntegrationContractTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in integration_contract."""
        aud_inco_tamper_rec = AuditIntegrationContractTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_inco_stage=stage,
            chain_depth_inco=float(value),
        )
        self._aud_inco_tamper_registry[rec_id] = aud_inco_tamper_rec
        self._aud_inco_tamper_audit.append(f"AUD:inco:TamperProbe:{rec_id}={value:.2f}")
        return aud_inco_tamper_rec

    def audit_tamper_probe_drift(self, aud_inco_tamper_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TamperProbe threshold drift and integrity digest."""
        aud_inco_tamper_breaches = [x for x in aud_inco_tamper_obs if x < 5.0 or x > 126.0]
        aud_inco_tamper_digest_src = f"AUD:inco:TamperProbe:{len(aud_inco_tamper_obs)}:{len(aud_inco_tamper_breaches)}"
        aud_inco_tamper_digest = hashlib.sha256(aud_inco_tamper_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_inco_tamper_ratio = round(len(aud_inco_tamper_breaches) / float(len(aud_inco_tamper_obs)), 4) if aud_inco_tamper_obs else 0.0
        return {
            "entity": "TamperProbe",
            "total": len(aud_inco_tamper_obs),
            "breaches": len(aud_inco_tamper_breaches),
            "breach_ratio": aud_inco_tamper_ratio,
            "digest": aud_inco_tamper_digest,
        }

    def filter_tamper_probe_above_inco(self, min_chain_depth: float = 19.0) -> List[AuditIntegrationContractTamperProbeRecord]:
        """Return TamperProbe records in integration_contract where chain_depth_inco >= threshold."""
        return [r for r in self._aud_inco_tamper_registry.values() if r.chain_depth_inco >= min_chain_depth]

    def export_tamper_probe_snapshot_inco(self) -> str:
        """Serialize TamperProbe integration_contract registry state as JSON snapshot."""
        aud_inco_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_inco_stage,
                "chain_depth": r.chain_depth_inco,
                "score": r.compute_tamper_probe_score_inco(),
            }
            for r in self._aud_inco_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "integration_contract", "entity": "TamperProbe", "rows": aud_inco_tamper_rows}, indent=2)

@dataclass
class AuditIntegrationContractComplianceDigestRecord:
    """API Integration Contract record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_inco_stage: str = "HASHED"
    verify_latency_inco: float = 17.2
    aud_inco_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "inco", "compliance_digest"])
    aud_inco_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_inco(self, weight: float = 1.05) -> float:
        """Evaluate inco weighted verify_latency score for ComplianceDigest."""
        aud_inco_compli_raw = (self.verify_latency_inco * weight) + 1.2
        aud_inco_compli_clamped = max(16.0, min(155.0, aud_inco_compli_raw))
        return round(aud_inco_compli_clamped, 4)

    def validate_compliance_digest_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest integration_contract invariants and verify_latency bounds [16.0, 155.0]."""
        aud_inco_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_inco_compli_issues.append("AUD-inco-06: missing compliance_digest_id")
        if self.verify_latency_inco < 16.0 or self.verify_latency_inco > 155.0:
            aud_inco_compli_issues.append(f"AUD-inco-06: verify_latency={self.verify_latency_inco} outside [16.0, 155.0]")
        if self.audit_inco_stage not in AUD_INTEGRATION_CONTRACT_STATES:
            aud_inco_compli_issues.append(f"AUD-inco-06: invalid stage {self.audit_inco_stage}")
        return len(aud_inco_compli_issues) == 0, aud_inco_compli_issues


class AuditIntegrationContractComplianceDigestProcessor:
    """API Integration Contract processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 155
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.05

    def __init__(self):
        self._aud_inco_compli_registry: Dict[str, AuditIntegrationContractComplianceDigestRecord] = {}
        self._aud_inco_compli_audit: List[str] = []

    def upsert_compliance_digest_inco(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditIntegrationContractComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in integration_contract."""
        aud_inco_compli_rec = AuditIntegrationContractComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_inco_stage=stage,
            verify_latency_inco=float(value),
        )
        self._aud_inco_compli_registry[rec_id] = aud_inco_compli_rec
        self._aud_inco_compli_audit.append(f"AUD:inco:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_inco_compli_rec

    def entropy_compliance_digest_buckets(self, aud_inco_compli_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ComplianceDigest."""
        if not aud_inco_compli_points:
            return {"entity": "ComplianceDigest", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        aud_inco_compli_lo, aud_inco_compli_hi = min(aud_inco_compli_points), max(aud_inco_compli_points)
        aud_inco_compli_span = (aud_inco_compli_hi - aud_inco_compli_lo) or 1.0
        aud_inco_compli_hist = [0] * bins
        for aud_inco_compli_p in aud_inco_compli_points:
            aud_inco_compli_bi = min(bins - 1, int(((aud_inco_compli_p - aud_inco_compli_lo) / aud_inco_compli_span) * bins))
            aud_inco_compli_hist[aud_inco_compli_bi] += 1
        aud_inco_compli_tot = float(len(aud_inco_compli_points))
        aud_inco_compli_ent = -sum((c / aud_inco_compli_tot) * math.log2(c / aud_inco_compli_tot) for c in aud_inco_compli_hist if c > 0)
        return {
            "entity": "ComplianceDigest",
            "bins": aud_inco_compli_hist,
            "entropy": round(aud_inco_compli_ent, 4),
        }

    def filter_compliance_digest_above_inco(self, min_verify_latency: float = 33.5) -> List[AuditIntegrationContractComplianceDigestRecord]:
        """Return ComplianceDigest records in integration_contract where verify_latency_inco >= threshold."""
        return [r for r in self._aud_inco_compli_registry.values() if r.verify_latency_inco >= min_verify_latency]

    def export_compliance_digest_snapshot_inco(self) -> str:
        """Serialize ComplianceDigest integration_contract registry state as JSON snapshot."""
        aud_inco_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_inco_stage,
                "verify_latency": r.verify_latency_inco,
                "score": r.compute_compliance_digest_score_inco(),
            }
            for r in self._aud_inco_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "integration_contract", "entity": "ComplianceDigest", "rows": aud_inco_compli_rows}, indent=2)
