"""Enterprise LMS Audit: Transaction & Rollback Manager.

Domain Code: AUD | Module: audit.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_TRANSACTION_MANAGER_VERSION = "2.6.1"
AUD_TRANSACTION_MANAGER_SEED = 141
AUD_TRANSACTION_MANAGER_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_TRANSACTION_MANAGER_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditTransactionManagerDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.66
    verify_latency: float = 2.05
    anomaly_weight: float = 61.0
    event_volume: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_transaction_manager_141"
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

class AuditTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Audit (AUD)."""

    def __init__(self):
        self._audit_locks: Dict[str, str] = {}
        self._audit_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_forensic_entry_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on ForensicEntry resource_key for tx_id."""
        holder = self._audit_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._audit_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._audit_journal)
        return True

    def record_hash_chain_link_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._audit_journal.append((tx_id, key, dict(previous_state)))

    def rollback_hash_chain_link(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo HashChainLink mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._audit_journal) > mark:
            j_tx, j_key, prev = self._audit_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._audit_locks.items() if v == tx_id]:
            del self._audit_locks[rk]
        return reverted

@dataclass
class AuditTransactionManagerForensicEntryRecord:
    """Transaction & Rollback Manager record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_trma_stage: str = "RECORDED"
    chain_depth_trma: float = 17.0
    aud_trma_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "trma", "forensic_entry"])
    aud_trma_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_trma(self, weight: float = 1.56) -> float:
        """Evaluate trma weighted chain_depth score for ForensicEntry."""
        aud_trma_forens_raw = (self.chain_depth_trma * weight) + 0.0
        aud_trma_forens_clamped = max(17.0, min(191.0, aud_trma_forens_raw))
        return round(aud_trma_forens_clamped, 4)

    def validate_forensic_entry_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry transaction_manager invariants and chain_depth bounds [17.0, 191.0]."""
        aud_trma_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_trma_forens_issues.append("AUD-trma-01: missing forensic_entry_id")
        if self.chain_depth_trma < 17.0 or self.chain_depth_trma > 191.0:
            aud_trma_forens_issues.append(f"AUD-trma-01: chain_depth={self.chain_depth_trma} outside [17.0, 191.0]")
        if self.audit_trma_stage not in AUD_TRANSACTION_MANAGER_STATES:
            aud_trma_forens_issues.append(f"AUD-trma-01: invalid stage {self.audit_trma_stage}")
        return len(aud_trma_forens_issues) == 0, aud_trma_forens_issues


class AuditTransactionManagerForensicEntryProcessor:
    """Transaction & Rollback Manager processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 191
    AUD_FORENSIC_ENTRY_FACTOR = 1.56

    def __init__(self):
        self._aud_trma_forens_registry: Dict[str, AuditTransactionManagerForensicEntryRecord] = {}
        self._aud_trma_forens_audit: List[str] = []

    def upsert_forensic_entry_trma(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditTransactionManagerForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in transaction_manager."""
        aud_trma_forens_rec = AuditTransactionManagerForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_trma_stage=stage,
            chain_depth_trma=float(value),
        )
        self._aud_trma_forens_registry[rec_id] = aud_trma_forens_rec
        self._aud_trma_forens_audit.append(f"AUD:trma:ForensicEntry:{rec_id}={value:.2f}")
        return aud_trma_forens_rec

    def quantiles_forensic_entry_band(self, aud_trma_forens_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ForensicEntry chain_depth."""
        if not aud_trma_forens_values:
            return {"entity": "ForensicEntry", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_trma_forens_sorted = sorted(round(v * self.AUD_FORENSIC_ENTRY_FACTOR + 0.0, 4) for v in aud_trma_forens_values)
        aud_trma_forens_k = len(aud_trma_forens_sorted) - 1
        aud_trma_forens_p25 = aud_trma_forens_sorted[int(0.25 * aud_trma_forens_k)]
        aud_trma_forens_p50 = aud_trma_forens_sorted[int(0.50 * aud_trma_forens_k)]
        aud_trma_forens_p90 = aud_trma_forens_sorted[int(0.90 * aud_trma_forens_k)]
        return {
            "entity": "ForensicEntry",
            "metric": "chain_depth",
            "p25": aud_trma_forens_p25,
            "p50": aud_trma_forens_p50,
            "p90": aud_trma_forens_p90,
        }

    def filter_forensic_entry_above_trma(self, min_chain_depth: float = 17.0) -> List[AuditTransactionManagerForensicEntryRecord]:
        """Return ForensicEntry records in transaction_manager where chain_depth_trma >= threshold."""
        return [r for r in self._aud_trma_forens_registry.values() if r.chain_depth_trma >= min_chain_depth]

    def export_forensic_entry_snapshot_trma(self) -> str:
        """Serialize ForensicEntry transaction_manager registry state as JSON snapshot."""
        aud_trma_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_trma_stage,
                "chain_depth": r.chain_depth_trma,
                "score": r.compute_forensic_entry_score_trma(),
            }
            for r in self._aud_trma_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "transaction_manager", "entity": "ForensicEntry", "rows": aud_trma_forens_rows}, indent=2)

@dataclass
class AuditTransactionManagerHashChainLinkRecord:
    """Transaction & Rollback Manager record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_trma_stage: str = "HASHED"
    verify_latency_trma: float = 3.0
    aud_trma_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "trma", "hash_chain_link"])
    aud_trma_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_trma(self, weight: float = 1.73) -> float:
        """Evaluate trma weighted verify_latency score for HashChainLink."""
        aud_trma_hash_c_raw = (self.verify_latency_trma * weight) + 0.0
        aud_trma_hash_c_clamped = max(3.0, min(70.0, aud_trma_hash_c_raw))
        return round(aud_trma_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink transaction_manager invariants and verify_latency bounds [3.0, 70.0]."""
        aud_trma_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_trma_hash_c_issues.append("AUD-trma-02: missing hash_chain_link_id")
        if self.verify_latency_trma < 3.0 or self.verify_latency_trma > 70.0:
            aud_trma_hash_c_issues.append(f"AUD-trma-02: verify_latency={self.verify_latency_trma} outside [3.0, 70.0]")
        if self.audit_trma_stage not in AUD_TRANSACTION_MANAGER_STATES:
            aud_trma_hash_c_issues.append(f"AUD-trma-02: invalid stage {self.audit_trma_stage}")
        return len(aud_trma_hash_c_issues) == 0, aud_trma_hash_c_issues


class AuditTransactionManagerHashChainLinkProcessor:
    """Transaction & Rollback Manager processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 70
    AUD_HASH_CHAIN_LINK_FACTOR = 1.73

    def __init__(self):
        self._aud_trma_hash_c_registry: Dict[str, AuditTransactionManagerHashChainLinkRecord] = {}
        self._aud_trma_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_trma(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditTransactionManagerHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in transaction_manager."""
        aud_trma_hash_c_rec = AuditTransactionManagerHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_trma_stage=stage,
            verify_latency_trma=float(value),
        )
        self._aud_trma_hash_c_registry[rec_id] = aud_trma_hash_c_rec
        self._aud_trma_hash_c_audit.append(f"AUD:trma:HashChainLink:{rec_id}={value:.2f}")
        return aud_trma_hash_c_rec

    def audit_hash_chain_link_drift(self, aud_trma_hash_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HashChainLink threshold drift and integrity digest."""
        aud_trma_hash_c_breaches = [x for x in aud_trma_hash_c_obs if x < 3.0 or x > 70.0]
        aud_trma_hash_c_digest_src = f"AUD:trma:HashChainLink:{len(aud_trma_hash_c_obs)}:{len(aud_trma_hash_c_breaches)}"
        aud_trma_hash_c_digest = hashlib.sha256(aud_trma_hash_c_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_trma_hash_c_ratio = round(len(aud_trma_hash_c_breaches) / float(len(aud_trma_hash_c_obs)), 4) if aud_trma_hash_c_obs else 0.0
        return {
            "entity": "HashChainLink",
            "total": len(aud_trma_hash_c_obs),
            "breaches": len(aud_trma_hash_c_breaches),
            "breach_ratio": aud_trma_hash_c_ratio,
            "digest": aud_trma_hash_c_digest,
        }

    def filter_hash_chain_link_above_trma(self, min_verify_latency: float = 6.5) -> List[AuditTransactionManagerHashChainLinkRecord]:
        """Return HashChainLink records in transaction_manager where verify_latency_trma >= threshold."""
        return [r for r in self._aud_trma_hash_c_registry.values() if r.verify_latency_trma >= min_verify_latency]

    def export_hash_chain_link_snapshot_trma(self) -> str:
        """Serialize HashChainLink transaction_manager registry state as JSON snapshot."""
        aud_trma_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_trma_stage,
                "verify_latency": r.verify_latency_trma,
                "score": r.compute_hash_chain_link_score_trma(),
            }
            for r in self._aud_trma_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "transaction_manager", "entity": "HashChainLink", "rows": aud_trma_hash_c_rows}, indent=2)

@dataclass
class AuditTransactionManagerAccessSnapshotRecord:
    """Transaction & Rollback Manager record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_trma_stage: str = "VERIFIED"
    anomaly_weight_trma: float = 14.0
    aud_trma_access_tags: List[str] = field(default_factory=lambda: ["AUD", "trma", "access_snapshot"])
    aud_trma_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_trma(self, weight: float = 1.05) -> float:
        """Evaluate trma weighted anomaly_weight score for AccessSnapshot."""
        aud_trma_access_raw = (self.anomaly_weight_trma * weight) + 0.0
        aud_trma_access_clamped = max(14.0, min(99.0, aud_trma_access_raw))
        return round(aud_trma_access_clamped, 4)

    def validate_access_snapshot_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot transaction_manager invariants and anomaly_weight bounds [14.0, 99.0]."""
        aud_trma_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_trma_access_issues.append("AUD-trma-03: missing access_snapshot_id")
        if self.anomaly_weight_trma < 14.0 or self.anomaly_weight_trma > 99.0:
            aud_trma_access_issues.append(f"AUD-trma-03: anomaly_weight={self.anomaly_weight_trma} outside [14.0, 99.0]")
        if self.audit_trma_stage not in AUD_TRANSACTION_MANAGER_STATES:
            aud_trma_access_issues.append(f"AUD-trma-03: invalid stage {self.audit_trma_stage}")
        return len(aud_trma_access_issues) == 0, aud_trma_access_issues


class AuditTransactionManagerAccessSnapshotProcessor:
    """Transaction & Rollback Manager processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 99
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.05

    def __init__(self):
        self._aud_trma_access_registry: Dict[str, AuditTransactionManagerAccessSnapshotRecord] = {}
        self._aud_trma_access_audit: List[str] = []

    def upsert_access_snapshot_trma(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditTransactionManagerAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in transaction_manager."""
        aud_trma_access_rec = AuditTransactionManagerAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_trma_stage=stage,
            anomaly_weight_trma=float(value),
        )
        self._aud_trma_access_registry[rec_id] = aud_trma_access_rec
        self._aud_trma_access_audit.append(f"AUD:trma:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_trma_access_rec

    def entropy_access_snapshot_buckets(self, aud_trma_access_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for AccessSnapshot."""
        if not aud_trma_access_points:
            return {"entity": "AccessSnapshot", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        aud_trma_access_lo, aud_trma_access_hi = min(aud_trma_access_points), max(aud_trma_access_points)
        aud_trma_access_span = (aud_trma_access_hi - aud_trma_access_lo) or 1.0
        aud_trma_access_hist = [0] * bins
        for aud_trma_access_p in aud_trma_access_points:
            aud_trma_access_bi = min(bins - 1, int(((aud_trma_access_p - aud_trma_access_lo) / aud_trma_access_span) * bins))
            aud_trma_access_hist[aud_trma_access_bi] += 1
        aud_trma_access_tot = float(len(aud_trma_access_points))
        aud_trma_access_ent = -sum((c / aud_trma_access_tot) * math.log2(c / aud_trma_access_tot) for c in aud_trma_access_hist if c > 0)
        return {
            "entity": "AccessSnapshot",
            "bins": aud_trma_access_hist,
            "entropy": round(aud_trma_access_ent, 4),
        }

    def filter_access_snapshot_above_trma(self, min_anomaly_weight: float = 21.0) -> List[AuditTransactionManagerAccessSnapshotRecord]:
        """Return AccessSnapshot records in transaction_manager where anomaly_weight_trma >= threshold."""
        return [r for r in self._aud_trma_access_registry.values() if r.anomaly_weight_trma >= min_anomaly_weight]

    def export_access_snapshot_snapshot_trma(self) -> str:
        """Serialize AccessSnapshot transaction_manager registry state as JSON snapshot."""
        aud_trma_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_trma_stage,
                "anomaly_weight": r.anomaly_weight_trma,
                "score": r.compute_access_snapshot_score_trma(),
            }
            for r in self._aud_trma_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "transaction_manager", "entity": "AccessSnapshot", "rows": aud_trma_access_rows}, indent=2)

@dataclass
class AuditTransactionManagerRetentionRuleRecord:
    """Transaction & Rollback Manager record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_trma_stage: str = "SEALED"
    event_volume_trma: float = 25.0
    aud_trma_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "trma", "retention_rule"])
    aud_trma_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_trma(self, weight: float = 1.22) -> float:
        """Evaluate trma weighted event_volume score for RetentionRule."""
        aud_trma_retent_raw = (self.event_volume_trma * weight) + 0.0
        aud_trma_retent_clamped = max(25.0, min(128.0, aud_trma_retent_raw))
        return round(aud_trma_retent_clamped, 4)

    def validate_retention_rule_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule transaction_manager invariants and event_volume bounds [25.0, 128.0]."""
        aud_trma_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_trma_retent_issues.append("AUD-trma-04: missing retention_rule_id")
        if self.event_volume_trma < 25.0 or self.event_volume_trma > 128.0:
            aud_trma_retent_issues.append(f"AUD-trma-04: event_volume={self.event_volume_trma} outside [25.0, 128.0]")
        if self.audit_trma_stage not in AUD_TRANSACTION_MANAGER_STATES:
            aud_trma_retent_issues.append(f"AUD-trma-04: invalid stage {self.audit_trma_stage}")
        return len(aud_trma_retent_issues) == 0, aud_trma_retent_issues


class AuditTransactionManagerRetentionRuleProcessor:
    """Transaction & Rollback Manager processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 128
    AUD_RETENTION_RULE_FACTOR = 1.22

    def __init__(self):
        self._aud_trma_retent_registry: Dict[str, AuditTransactionManagerRetentionRuleRecord] = {}
        self._aud_trma_retent_audit: List[str] = []

    def upsert_retention_rule_trma(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditTransactionManagerRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in transaction_manager."""
        aud_trma_retent_rec = AuditTransactionManagerRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_trma_stage=stage,
            event_volume_trma=float(value),
        )
        self._aud_trma_retent_registry[rec_id] = aud_trma_retent_rec
        self._aud_trma_retent_audit.append(f"AUD:trma:RetentionRule:{rec_id}={value:.2f}")
        return aud_trma_retent_rec

    def evaluate_retention_rule_cohort(self, aud_trma_retent_samples: List[float]) -> Dict[str, Any]:
        """Compute RetentionRule cohort dispersion and z-score outlier count."""
        if not aud_trma_retent_samples:
            return {"entity": "RetentionRule", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        aud_trma_retent_scaled = [round((v * self.AUD_RETENTION_RULE_FACTOR) + 0.0, 4) for v in aud_trma_retent_samples]
        aud_trma_retent_n = len(aud_trma_retent_scaled)
        aud_trma_retent_mean = sum(aud_trma_retent_scaled) / float(aud_trma_retent_n)
        aud_trma_retent_var = sum((x - aud_trma_retent_mean) ** 2 for x in aud_trma_retent_scaled) / float(aud_trma_retent_n)
        aud_trma_retent_std = math.sqrt(aud_trma_retent_var) or 1e-6
        aud_trma_retent_outliers = sum(1 for x in aud_trma_retent_scaled if abs(x - aud_trma_retent_mean) > 2.0 * aud_trma_retent_std)
        return {
            "entity": "RetentionRule",
            "metric": "event_volume",
            "count": aud_trma_retent_n,
            "mean": round(aud_trma_retent_mean, 4),
            "std_dev": round(aud_trma_retent_std, 4),
            "outliers": aud_trma_retent_outliers,
        }

    def filter_retention_rule_above_trma(self, min_event_volume: float = 35.5) -> List[AuditTransactionManagerRetentionRuleRecord]:
        """Return RetentionRule records in transaction_manager where event_volume_trma >= threshold."""
        return [r for r in self._aud_trma_retent_registry.values() if r.event_volume_trma >= min_event_volume]

    def export_retention_rule_snapshot_trma(self) -> str:
        """Serialize RetentionRule transaction_manager registry state as JSON snapshot."""
        aud_trma_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_trma_stage,
                "event_volume": r.event_volume_trma,
                "score": r.compute_retention_rule_score_trma(),
            }
            for r in self._aud_trma_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "transaction_manager", "entity": "RetentionRule", "rows": aud_trma_retent_rows}, indent=2)

@dataclass
class AuditTransactionManagerTamperProbeRecord:
    """Transaction & Rollback Manager record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_trma_stage: str = "RECORDED"
    chain_depth_trma: float = 11.0
    aud_trma_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "trma", "tamper_probe"])
    aud_trma_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_trma(self, weight: float = 1.39) -> float:
        """Evaluate trma weighted chain_depth score for TamperProbe."""
        aud_trma_tamper_raw = (self.chain_depth_trma * weight) + 0.0
        aud_trma_tamper_clamped = max(11.0, min(157.0, aud_trma_tamper_raw))
        return round(aud_trma_tamper_clamped, 4)

    def validate_tamper_probe_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe transaction_manager invariants and chain_depth bounds [11.0, 157.0]."""
        aud_trma_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_trma_tamper_issues.append("AUD-trma-05: missing tamper_probe_id")
        if self.chain_depth_trma < 11.0 or self.chain_depth_trma > 157.0:
            aud_trma_tamper_issues.append(f"AUD-trma-05: chain_depth={self.chain_depth_trma} outside [11.0, 157.0]")
        if self.audit_trma_stage not in AUD_TRANSACTION_MANAGER_STATES:
            aud_trma_tamper_issues.append(f"AUD-trma-05: invalid stage {self.audit_trma_stage}")
        return len(aud_trma_tamper_issues) == 0, aud_trma_tamper_issues


class AuditTransactionManagerTamperProbeProcessor:
    """Transaction & Rollback Manager processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 157
    AUD_TAMPER_PROBE_FACTOR = 1.39

    def __init__(self):
        self._aud_trma_tamper_registry: Dict[str, AuditTransactionManagerTamperProbeRecord] = {}
        self._aud_trma_tamper_audit: List[str] = []

    def upsert_tamper_probe_trma(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditTransactionManagerTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in transaction_manager."""
        aud_trma_tamper_rec = AuditTransactionManagerTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_trma_stage=stage,
            chain_depth_trma=float(value),
        )
        self._aud_trma_tamper_registry[rec_id] = aud_trma_tamper_rec
        self._aud_trma_tamper_audit.append(f"AUD:trma:TamperProbe:{rec_id}={value:.2f}")
        return aud_trma_tamper_rec

    def smooth_tamper_probe_series(self, aud_trma_tamper_series: List[float], alpha: float = 0.4) -> Dict[str, Any]:
        """Apply exponential smoothing over TamperProbe chain_depth time series."""
        if not aud_trma_tamper_series:
            return {"entity": "TamperProbe", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        aud_trma_tamper_ema = aud_trma_tamper_series[0] * self.AUD_TAMPER_PROBE_FACTOR
        aud_trma_tamper_prev = aud_trma_tamper_ema
        for aud_trma_tamper_pt in aud_trma_tamper_series[1:]:
            aud_trma_tamper_prev = aud_trma_tamper_ema
            aud_trma_tamper_adj = (aud_trma_tamper_pt * self.AUD_TAMPER_PROBE_FACTOR) + 0.0
            aud_trma_tamper_ema = (alpha * aud_trma_tamper_adj) + ((1.0 - alpha) * aud_trma_tamper_ema)
        return {
            "entity": "TamperProbe",
            "metric": "chain_depth",
            "ema": round(aud_trma_tamper_ema, 4),
            "slope": round(aud_trma_tamper_ema - aud_trma_tamper_prev, 4),
        }

    def filter_tamper_probe_above_trma(self, min_chain_depth: float = 25.0) -> List[AuditTransactionManagerTamperProbeRecord]:
        """Return TamperProbe records in transaction_manager where chain_depth_trma >= threshold."""
        return [r for r in self._aud_trma_tamper_registry.values() if r.chain_depth_trma >= min_chain_depth]

    def export_tamper_probe_snapshot_trma(self) -> str:
        """Serialize TamperProbe transaction_manager registry state as JSON snapshot."""
        aud_trma_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_trma_stage,
                "chain_depth": r.chain_depth_trma,
                "score": r.compute_tamper_probe_score_trma(),
            }
            for r in self._aud_trma_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "transaction_manager", "entity": "TamperProbe", "rows": aud_trma_tamper_rows}, indent=2)

@dataclass
class AuditTransactionManagerComplianceDigestRecord:
    """Transaction & Rollback Manager record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_trma_stage: str = "HASHED"
    verify_latency_trma: float = 22.0
    aud_trma_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "trma", "compliance_digest"])
    aud_trma_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_trma(self, weight: float = 1.56) -> float:
        """Evaluate trma weighted verify_latency score for ComplianceDigest."""
        aud_trma_compli_raw = (self.verify_latency_trma * weight) + 0.0
        aud_trma_compli_clamped = max(22.0, min(186.0, aud_trma_compli_raw))
        return round(aud_trma_compli_clamped, 4)

    def validate_compliance_digest_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest transaction_manager invariants and verify_latency bounds [22.0, 186.0]."""
        aud_trma_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_trma_compli_issues.append("AUD-trma-06: missing compliance_digest_id")
        if self.verify_latency_trma < 22.0 or self.verify_latency_trma > 186.0:
            aud_trma_compli_issues.append(f"AUD-trma-06: verify_latency={self.verify_latency_trma} outside [22.0, 186.0]")
        if self.audit_trma_stage not in AUD_TRANSACTION_MANAGER_STATES:
            aud_trma_compli_issues.append(f"AUD-trma-06: invalid stage {self.audit_trma_stage}")
        return len(aud_trma_compli_issues) == 0, aud_trma_compli_issues


class AuditTransactionManagerComplianceDigestProcessor:
    """Transaction & Rollback Manager processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 186
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.56

    def __init__(self):
        self._aud_trma_compli_registry: Dict[str, AuditTransactionManagerComplianceDigestRecord] = {}
        self._aud_trma_compli_audit: List[str] = []

    def upsert_compliance_digest_trma(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditTransactionManagerComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in transaction_manager."""
        aud_trma_compli_rec = AuditTransactionManagerComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_trma_stage=stage,
            verify_latency_trma=float(value),
        )
        self._aud_trma_compli_registry[rec_id] = aud_trma_compli_rec
        self._aud_trma_compli_audit.append(f"AUD:trma:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_trma_compli_rec

    def quantiles_compliance_digest_band(self, aud_trma_compli_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ComplianceDigest verify_latency."""
        if not aud_trma_compli_values:
            return {"entity": "ComplianceDigest", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_trma_compli_sorted = sorted(round(v * self.AUD_COMPLIANCE_DIGEST_FACTOR + 0.0, 4) for v in aud_trma_compli_values)
        aud_trma_compli_k = len(aud_trma_compli_sorted) - 1
        aud_trma_compli_p25 = aud_trma_compli_sorted[int(0.25 * aud_trma_compli_k)]
        aud_trma_compli_p50 = aud_trma_compli_sorted[int(0.50 * aud_trma_compli_k)]
        aud_trma_compli_p90 = aud_trma_compli_sorted[int(0.90 * aud_trma_compli_k)]
        return {
            "entity": "ComplianceDigest",
            "metric": "verify_latency",
            "p25": aud_trma_compli_p25,
            "p50": aud_trma_compli_p50,
            "p90": aud_trma_compli_p90,
        }

    def filter_compliance_digest_above_trma(self, min_verify_latency: float = 39.5) -> List[AuditTransactionManagerComplianceDigestRecord]:
        """Return ComplianceDigest records in transaction_manager where verify_latency_trma >= threshold."""
        return [r for r in self._aud_trma_compli_registry.values() if r.verify_latency_trma >= min_verify_latency]

    def export_compliance_digest_snapshot_trma(self) -> str:
        """Serialize ComplianceDigest transaction_manager registry state as JSON snapshot."""
        aud_trma_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_trma_stage,
                "verify_latency": r.verify_latency_trma,
                "score": r.compute_compliance_digest_score_trma(),
            }
            for r in self._aud_trma_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "transaction_manager", "entity": "ComplianceDigest", "rows": aud_trma_compli_rows}, indent=2)
