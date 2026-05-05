"""Enterprise LMS Audit: Finite State Machine Engine.

Domain Code: AUD | Module: audit.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_WORKFLOW_STATE_MACHINE_VERSION = "2.6.9"
AUD_WORKFLOW_STATE_MACHINE_SEED = 239
AUD_WORKFLOW_STATE_MACHINE_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_WORKFLOW_STATE_MACHINE_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditWorkflowStateMachineDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.64
    verify_latency: float = 2.45
    anomaly_weight: float = 69.0
    event_volume: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_workflow_state_machine_239"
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

class AuditWorkflowStateMachineMachine:
    """Deterministic finite state machine for Audit (AUD)."""

    TRANSITIONS_AUD: Dict[str, Set[str]] = {
        "RECORDED": {"HASHED", "SEALED"},
        "HASHED": {"VERIFIED", "SEALED"},
        "VERIFIED": {"SEALED", "HASHED"},
        "SEALED": set(),
    }

    def __init__(self):
        self._audit_states: Dict[str, str] = {}
        self._audit_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_forensic_entry_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_hash_chain_link(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for HashChainLink to target_state."""
        current = self._audit_states.get(entity_id, "RECORDED")
        allowed = self.TRANSITIONS_AUD.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed audit transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked audit transition {current} -> {target_state}"
        self._audit_states[entity_id] = target_state
        self._audit_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class AuditWorkflowStateMachineForensicEntryRecord:
    """Finite State Machine Engine record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_wostma_stage: str = "RECORDED"
    chain_depth_wostma: float = 16.2
    aud_wostma_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "wostma", "forensic_entry"])
    aud_wostma_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_wostma(self, weight: float = 1.69) -> float:
        """Evaluate wostma weighted chain_depth score for ForensicEntry."""
        aud_wostma_forens_raw = (self.chain_depth_wostma * weight) + 1.2
        aud_wostma_forens_clamped = max(15.0, min(139.0, aud_wostma_forens_raw))
        return round(aud_wostma_forens_clamped, 4)

    def validate_forensic_entry_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry workflow_state_machine invariants and chain_depth bounds [15.0, 139.0]."""
        aud_wostma_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_wostma_forens_issues.append("AUD-wostma-01: missing forensic_entry_id")
        if self.chain_depth_wostma < 15.0 or self.chain_depth_wostma > 139.0:
            aud_wostma_forens_issues.append(f"AUD-wostma-01: chain_depth={self.chain_depth_wostma} outside [15.0, 139.0]")
        if self.audit_wostma_stage not in AUD_WORKFLOW_STATE_MACHINE_STATES:
            aud_wostma_forens_issues.append(f"AUD-wostma-01: invalid stage {self.audit_wostma_stage}")
        return len(aud_wostma_forens_issues) == 0, aud_wostma_forens_issues


class AuditWorkflowStateMachineForensicEntryProcessor:
    """Finite State Machine Engine processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 139
    AUD_FORENSIC_ENTRY_FACTOR = 1.69

    def __init__(self):
        self._aud_wostma_forens_registry: Dict[str, AuditWorkflowStateMachineForensicEntryRecord] = {}
        self._aud_wostma_forens_audit: List[str] = []

    def upsert_forensic_entry_wostma(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditWorkflowStateMachineForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in workflow_state_machine."""
        aud_wostma_forens_rec = AuditWorkflowStateMachineForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_wostma_stage=stage,
            chain_depth_wostma=float(value),
        )
        self._aud_wostma_forens_registry[rec_id] = aud_wostma_forens_rec
        self._aud_wostma_forens_audit.append(f"AUD:wostma:ForensicEntry:{rec_id}={value:.2f}")
        return aud_wostma_forens_rec

    def smooth_forensic_entry_series(self, aud_wostma_forens_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over ForensicEntry chain_depth time series."""
        if not aud_wostma_forens_series:
            return {"entity": "ForensicEntry", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        aud_wostma_forens_ema = aud_wostma_forens_series[0] * self.AUD_FORENSIC_ENTRY_FACTOR
        aud_wostma_forens_prev = aud_wostma_forens_ema
        for aud_wostma_forens_pt in aud_wostma_forens_series[1:]:
            aud_wostma_forens_prev = aud_wostma_forens_ema
            aud_wostma_forens_adj = (aud_wostma_forens_pt * self.AUD_FORENSIC_ENTRY_FACTOR) + 1.2
            aud_wostma_forens_ema = (alpha * aud_wostma_forens_adj) + ((1.0 - alpha) * aud_wostma_forens_ema)
        return {
            "entity": "ForensicEntry",
            "metric": "chain_depth",
            "ema": round(aud_wostma_forens_ema, 4),
            "slope": round(aud_wostma_forens_ema - aud_wostma_forens_prev, 4),
        }

    def filter_forensic_entry_above_wostma(self, min_chain_depth: float = 15.0) -> List[AuditWorkflowStateMachineForensicEntryRecord]:
        """Return ForensicEntry records in workflow_state_machine where chain_depth_wostma >= threshold."""
        return [r for r in self._aud_wostma_forens_registry.values() if r.chain_depth_wostma >= min_chain_depth]

    def export_forensic_entry_snapshot_wostma(self) -> str:
        """Serialize ForensicEntry workflow_state_machine registry state as JSON snapshot."""
        aud_wostma_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_wostma_stage,
                "chain_depth": r.chain_depth_wostma,
                "score": r.compute_forensic_entry_score_wostma(),
            }
            for r in self._aud_wostma_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "workflow_state_machine", "entity": "ForensicEntry", "rows": aud_wostma_forens_rows}, indent=2)

@dataclass
class AuditWorkflowStateMachineHashChainLinkRecord:
    """Finite State Machine Engine record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_wostma_stage: str = "HASHED"
    verify_latency_wostma: float = 2.6
    aud_wostma_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "wostma", "hash_chain_link"])
    aud_wostma_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_wostma(self, weight: float = 1.01) -> float:
        """Evaluate wostma weighted verify_latency score for HashChainLink."""
        aud_wostma_hash_c_raw = (self.verify_latency_wostma * weight) + 1.6
        aud_wostma_hash_c_clamped = max(1.0, min(168.0, aud_wostma_hash_c_raw))
        return round(aud_wostma_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink workflow_state_machine invariants and verify_latency bounds [1.0, 168.0]."""
        aud_wostma_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_wostma_hash_c_issues.append("AUD-wostma-02: missing hash_chain_link_id")
        if self.verify_latency_wostma < 1.0 or self.verify_latency_wostma > 168.0:
            aud_wostma_hash_c_issues.append(f"AUD-wostma-02: verify_latency={self.verify_latency_wostma} outside [1.0, 168.0]")
        if self.audit_wostma_stage not in AUD_WORKFLOW_STATE_MACHINE_STATES:
            aud_wostma_hash_c_issues.append(f"AUD-wostma-02: invalid stage {self.audit_wostma_stage}")
        return len(aud_wostma_hash_c_issues) == 0, aud_wostma_hash_c_issues


class AuditWorkflowStateMachineHashChainLinkProcessor:
    """Finite State Machine Engine processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 168
    AUD_HASH_CHAIN_LINK_FACTOR = 1.01

    def __init__(self):
        self._aud_wostma_hash_c_registry: Dict[str, AuditWorkflowStateMachineHashChainLinkRecord] = {}
        self._aud_wostma_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_wostma(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditWorkflowStateMachineHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in workflow_state_machine."""
        aud_wostma_hash_c_rec = AuditWorkflowStateMachineHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_wostma_stage=stage,
            verify_latency_wostma=float(value),
        )
        self._aud_wostma_hash_c_registry[rec_id] = aud_wostma_hash_c_rec
        self._aud_wostma_hash_c_audit.append(f"AUD:wostma:HashChainLink:{rec_id}={value:.2f}")
        return aud_wostma_hash_c_rec

    def quantiles_hash_chain_link_band(self, aud_wostma_hash_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for HashChainLink verify_latency."""
        if not aud_wostma_hash_c_values:
            return {"entity": "HashChainLink", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_wostma_hash_c_sorted = sorted(round(v * self.AUD_HASH_CHAIN_LINK_FACTOR + 1.6, 4) for v in aud_wostma_hash_c_values)
        aud_wostma_hash_c_k = len(aud_wostma_hash_c_sorted) - 1
        aud_wostma_hash_c_p25 = aud_wostma_hash_c_sorted[int(0.25 * aud_wostma_hash_c_k)]
        aud_wostma_hash_c_p50 = aud_wostma_hash_c_sorted[int(0.50 * aud_wostma_hash_c_k)]
        aud_wostma_hash_c_p90 = aud_wostma_hash_c_sorted[int(0.90 * aud_wostma_hash_c_k)]
        return {
            "entity": "HashChainLink",
            "metric": "verify_latency",
            "p25": aud_wostma_hash_c_p25,
            "p50": aud_wostma_hash_c_p50,
            "p90": aud_wostma_hash_c_p90,
        }

    def filter_hash_chain_link_above_wostma(self, min_verify_latency: float = 4.5) -> List[AuditWorkflowStateMachineHashChainLinkRecord]:
        """Return HashChainLink records in workflow_state_machine where verify_latency_wostma >= threshold."""
        return [r for r in self._aud_wostma_hash_c_registry.values() if r.verify_latency_wostma >= min_verify_latency]

    def export_hash_chain_link_snapshot_wostma(self) -> str:
        """Serialize HashChainLink workflow_state_machine registry state as JSON snapshot."""
        aud_wostma_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_wostma_stage,
                "verify_latency": r.verify_latency_wostma,
                "score": r.compute_hash_chain_link_score_wostma(),
            }
            for r in self._aud_wostma_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "workflow_state_machine", "entity": "HashChainLink", "rows": aud_wostma_hash_c_rows}, indent=2)

@dataclass
class AuditWorkflowStateMachineAccessSnapshotRecord:
    """Finite State Machine Engine record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_wostma_stage: str = "VERIFIED"
    anomaly_weight_wostma: float = 14.0
    aud_wostma_access_tags: List[str] = field(default_factory=lambda: ["AUD", "wostma", "access_snapshot"])
    aud_wostma_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_wostma(self, weight: float = 1.18) -> float:
        """Evaluate wostma weighted anomaly_weight score for AccessSnapshot."""
        aud_wostma_access_raw = (self.anomaly_weight_wostma * weight) + 2.0
        aud_wostma_access_clamped = max(12.0, min(197.0, aud_wostma_access_raw))
        return round(aud_wostma_access_clamped, 4)

    def validate_access_snapshot_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot workflow_state_machine invariants and anomaly_weight bounds [12.0, 197.0]."""
        aud_wostma_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_wostma_access_issues.append("AUD-wostma-03: missing access_snapshot_id")
        if self.anomaly_weight_wostma < 12.0 or self.anomaly_weight_wostma > 197.0:
            aud_wostma_access_issues.append(f"AUD-wostma-03: anomaly_weight={self.anomaly_weight_wostma} outside [12.0, 197.0]")
        if self.audit_wostma_stage not in AUD_WORKFLOW_STATE_MACHINE_STATES:
            aud_wostma_access_issues.append(f"AUD-wostma-03: invalid stage {self.audit_wostma_stage}")
        return len(aud_wostma_access_issues) == 0, aud_wostma_access_issues


class AuditWorkflowStateMachineAccessSnapshotProcessor:
    """Finite State Machine Engine processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 197
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.18

    def __init__(self):
        self._aud_wostma_access_registry: Dict[str, AuditWorkflowStateMachineAccessSnapshotRecord] = {}
        self._aud_wostma_access_audit: List[str] = []

    def upsert_access_snapshot_wostma(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditWorkflowStateMachineAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in workflow_state_machine."""
        aud_wostma_access_rec = AuditWorkflowStateMachineAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_wostma_stage=stage,
            anomaly_weight_wostma=float(value),
        )
        self._aud_wostma_access_registry[rec_id] = aud_wostma_access_rec
        self._aud_wostma_access_audit.append(f"AUD:wostma:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_wostma_access_rec

    def audit_access_snapshot_drift(self, aud_wostma_access_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AccessSnapshot threshold drift and integrity digest."""
        aud_wostma_access_breaches = [x for x in aud_wostma_access_obs if x < 12.0 or x > 197.0]
        aud_wostma_access_digest_src = f"AUD:wostma:AccessSnapshot:{len(aud_wostma_access_obs)}:{len(aud_wostma_access_breaches)}"
        aud_wostma_access_digest = hashlib.sha256(aud_wostma_access_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_wostma_access_ratio = round(len(aud_wostma_access_breaches) / float(len(aud_wostma_access_obs)), 4) if aud_wostma_access_obs else 0.0
        return {
            "entity": "AccessSnapshot",
            "total": len(aud_wostma_access_obs),
            "breaches": len(aud_wostma_access_breaches),
            "breach_ratio": aud_wostma_access_ratio,
            "digest": aud_wostma_access_digest,
        }

    def filter_access_snapshot_above_wostma(self, min_anomaly_weight: float = 19.0) -> List[AuditWorkflowStateMachineAccessSnapshotRecord]:
        """Return AccessSnapshot records in workflow_state_machine where anomaly_weight_wostma >= threshold."""
        return [r for r in self._aud_wostma_access_registry.values() if r.anomaly_weight_wostma >= min_anomaly_weight]

    def export_access_snapshot_snapshot_wostma(self) -> str:
        """Serialize AccessSnapshot workflow_state_machine registry state as JSON snapshot."""
        aud_wostma_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_wostma_stage,
                "anomaly_weight": r.anomaly_weight_wostma,
                "score": r.compute_access_snapshot_score_wostma(),
            }
            for r in self._aud_wostma_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "workflow_state_machine", "entity": "AccessSnapshot", "rows": aud_wostma_access_rows}, indent=2)

@dataclass
class AuditWorkflowStateMachineRetentionRuleRecord:
    """Finite State Machine Engine record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_wostma_stage: str = "SEALED"
    event_volume_wostma: float = 25.4
    aud_wostma_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "wostma", "retention_rule"])
    aud_wostma_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_wostma(self, weight: float = 1.35) -> float:
        """Evaluate wostma weighted event_volume score for RetentionRule."""
        aud_wostma_retent_raw = (self.event_volume_wostma * weight) + 2.4
        aud_wostma_retent_clamped = max(23.0, min(76.0, aud_wostma_retent_raw))
        return round(aud_wostma_retent_clamped, 4)

    def validate_retention_rule_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule workflow_state_machine invariants and event_volume bounds [23.0, 76.0]."""
        aud_wostma_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_wostma_retent_issues.append("AUD-wostma-04: missing retention_rule_id")
        if self.event_volume_wostma < 23.0 or self.event_volume_wostma > 76.0:
            aud_wostma_retent_issues.append(f"AUD-wostma-04: event_volume={self.event_volume_wostma} outside [23.0, 76.0]")
        if self.audit_wostma_stage not in AUD_WORKFLOW_STATE_MACHINE_STATES:
            aud_wostma_retent_issues.append(f"AUD-wostma-04: invalid stage {self.audit_wostma_stage}")
        return len(aud_wostma_retent_issues) == 0, aud_wostma_retent_issues


class AuditWorkflowStateMachineRetentionRuleProcessor:
    """Finite State Machine Engine processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 76
    AUD_RETENTION_RULE_FACTOR = 1.35

    def __init__(self):
        self._aud_wostma_retent_registry: Dict[str, AuditWorkflowStateMachineRetentionRuleRecord] = {}
        self._aud_wostma_retent_audit: List[str] = []

    def upsert_retention_rule_wostma(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditWorkflowStateMachineRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in workflow_state_machine."""
        aud_wostma_retent_rec = AuditWorkflowStateMachineRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_wostma_stage=stage,
            event_volume_wostma=float(value),
        )
        self._aud_wostma_retent_registry[rec_id] = aud_wostma_retent_rec
        self._aud_wostma_retent_audit.append(f"AUD:wostma:RetentionRule:{rec_id}={value:.2f}")
        return aud_wostma_retent_rec

    def entropy_retention_rule_buckets(self, aud_wostma_retent_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for RetentionRule."""
        if not aud_wostma_retent_points:
            return {"entity": "RetentionRule", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        aud_wostma_retent_lo, aud_wostma_retent_hi = min(aud_wostma_retent_points), max(aud_wostma_retent_points)
        aud_wostma_retent_span = (aud_wostma_retent_hi - aud_wostma_retent_lo) or 1.0
        aud_wostma_retent_hist = [0] * bins
        for aud_wostma_retent_p in aud_wostma_retent_points:
            aud_wostma_retent_bi = min(bins - 1, int(((aud_wostma_retent_p - aud_wostma_retent_lo) / aud_wostma_retent_span) * bins))
            aud_wostma_retent_hist[aud_wostma_retent_bi] += 1
        aud_wostma_retent_tot = float(len(aud_wostma_retent_points))
        aud_wostma_retent_ent = -sum((c / aud_wostma_retent_tot) * math.log2(c / aud_wostma_retent_tot) for c in aud_wostma_retent_hist if c > 0)
        return {
            "entity": "RetentionRule",
            "bins": aud_wostma_retent_hist,
            "entropy": round(aud_wostma_retent_ent, 4),
        }

    def filter_retention_rule_above_wostma(self, min_event_volume: float = 33.5) -> List[AuditWorkflowStateMachineRetentionRuleRecord]:
        """Return RetentionRule records in workflow_state_machine where event_volume_wostma >= threshold."""
        return [r for r in self._aud_wostma_retent_registry.values() if r.event_volume_wostma >= min_event_volume]

    def export_retention_rule_snapshot_wostma(self) -> str:
        """Serialize RetentionRule workflow_state_machine registry state as JSON snapshot."""
        aud_wostma_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_wostma_stage,
                "event_volume": r.event_volume_wostma,
                "score": r.compute_retention_rule_score_wostma(),
            }
            for r in self._aud_wostma_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "workflow_state_machine", "entity": "RetentionRule", "rows": aud_wostma_retent_rows}, indent=2)

@dataclass
class AuditWorkflowStateMachineTamperProbeRecord:
    """Finite State Machine Engine record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_wostma_stage: str = "RECORDED"
    chain_depth_wostma: float = 11.8
    aud_wostma_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "wostma", "tamper_probe"])
    aud_wostma_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_wostma(self, weight: float = 1.52) -> float:
        """Evaluate wostma weighted chain_depth score for TamperProbe."""
        aud_wostma_tamper_raw = (self.chain_depth_wostma * weight) + 2.8
        aud_wostma_tamper_clamped = max(9.0, min(105.0, aud_wostma_tamper_raw))
        return round(aud_wostma_tamper_clamped, 4)

    def validate_tamper_probe_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe workflow_state_machine invariants and chain_depth bounds [9.0, 105.0]."""
        aud_wostma_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_wostma_tamper_issues.append("AUD-wostma-05: missing tamper_probe_id")
        if self.chain_depth_wostma < 9.0 or self.chain_depth_wostma > 105.0:
            aud_wostma_tamper_issues.append(f"AUD-wostma-05: chain_depth={self.chain_depth_wostma} outside [9.0, 105.0]")
        if self.audit_wostma_stage not in AUD_WORKFLOW_STATE_MACHINE_STATES:
            aud_wostma_tamper_issues.append(f"AUD-wostma-05: invalid stage {self.audit_wostma_stage}")
        return len(aud_wostma_tamper_issues) == 0, aud_wostma_tamper_issues


class AuditWorkflowStateMachineTamperProbeProcessor:
    """Finite State Machine Engine processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 105
    AUD_TAMPER_PROBE_FACTOR = 1.52

    def __init__(self):
        self._aud_wostma_tamper_registry: Dict[str, AuditWorkflowStateMachineTamperProbeRecord] = {}
        self._aud_wostma_tamper_audit: List[str] = []

    def upsert_tamper_probe_wostma(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditWorkflowStateMachineTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in workflow_state_machine."""
        aud_wostma_tamper_rec = AuditWorkflowStateMachineTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_wostma_stage=stage,
            chain_depth_wostma=float(value),
        )
        self._aud_wostma_tamper_registry[rec_id] = aud_wostma_tamper_rec
        self._aud_wostma_tamper_audit.append(f"AUD:wostma:TamperProbe:{rec_id}={value:.2f}")
        return aud_wostma_tamper_rec

    def evaluate_tamper_probe_cohort(self, aud_wostma_tamper_samples: List[float]) -> Dict[str, Any]:
        """Compute TamperProbe cohort dispersion and z-score outlier count."""
        if not aud_wostma_tamper_samples:
            return {"entity": "TamperProbe", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        aud_wostma_tamper_scaled = [round((v * self.AUD_TAMPER_PROBE_FACTOR) + 2.8, 4) for v in aud_wostma_tamper_samples]
        aud_wostma_tamper_n = len(aud_wostma_tamper_scaled)
        aud_wostma_tamper_mean = sum(aud_wostma_tamper_scaled) / float(aud_wostma_tamper_n)
        aud_wostma_tamper_var = sum((x - aud_wostma_tamper_mean) ** 2 for x in aud_wostma_tamper_scaled) / float(aud_wostma_tamper_n)
        aud_wostma_tamper_std = math.sqrt(aud_wostma_tamper_var) or 1e-6
        aud_wostma_tamper_outliers = sum(1 for x in aud_wostma_tamper_scaled if abs(x - aud_wostma_tamper_mean) > 2.0 * aud_wostma_tamper_std)
        return {
            "entity": "TamperProbe",
            "metric": "chain_depth",
            "count": aud_wostma_tamper_n,
            "mean": round(aud_wostma_tamper_mean, 4),
            "std_dev": round(aud_wostma_tamper_std, 4),
            "outliers": aud_wostma_tamper_outliers,
        }

    def filter_tamper_probe_above_wostma(self, min_chain_depth: float = 23.0) -> List[AuditWorkflowStateMachineTamperProbeRecord]:
        """Return TamperProbe records in workflow_state_machine where chain_depth_wostma >= threshold."""
        return [r for r in self._aud_wostma_tamper_registry.values() if r.chain_depth_wostma >= min_chain_depth]

    def export_tamper_probe_snapshot_wostma(self) -> str:
        """Serialize TamperProbe workflow_state_machine registry state as JSON snapshot."""
        aud_wostma_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_wostma_stage,
                "chain_depth": r.chain_depth_wostma,
                "score": r.compute_tamper_probe_score_wostma(),
            }
            for r in self._aud_wostma_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "workflow_state_machine", "entity": "TamperProbe", "rows": aud_wostma_tamper_rows}, indent=2)

@dataclass
class AuditWorkflowStateMachineComplianceDigestRecord:
    """Finite State Machine Engine record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_wostma_stage: str = "HASHED"
    verify_latency_wostma: float = 23.2
    aud_wostma_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "wostma", "compliance_digest"])
    aud_wostma_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_wostma(self, weight: float = 1.69) -> float:
        """Evaluate wostma weighted verify_latency score for ComplianceDigest."""
        aud_wostma_compli_raw = (self.verify_latency_wostma * weight) + 3.2
        aud_wostma_compli_clamped = max(20.0, min(134.0, aud_wostma_compli_raw))
        return round(aud_wostma_compli_clamped, 4)

    def validate_compliance_digest_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest workflow_state_machine invariants and verify_latency bounds [20.0, 134.0]."""
        aud_wostma_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_wostma_compli_issues.append("AUD-wostma-06: missing compliance_digest_id")
        if self.verify_latency_wostma < 20.0 or self.verify_latency_wostma > 134.0:
            aud_wostma_compli_issues.append(f"AUD-wostma-06: verify_latency={self.verify_latency_wostma} outside [20.0, 134.0]")
        if self.audit_wostma_stage not in AUD_WORKFLOW_STATE_MACHINE_STATES:
            aud_wostma_compli_issues.append(f"AUD-wostma-06: invalid stage {self.audit_wostma_stage}")
        return len(aud_wostma_compli_issues) == 0, aud_wostma_compli_issues


class AuditWorkflowStateMachineComplianceDigestProcessor:
    """Finite State Machine Engine processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 134
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.69

    def __init__(self):
        self._aud_wostma_compli_registry: Dict[str, AuditWorkflowStateMachineComplianceDigestRecord] = {}
        self._aud_wostma_compli_audit: List[str] = []

    def upsert_compliance_digest_wostma(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditWorkflowStateMachineComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in workflow_state_machine."""
        aud_wostma_compli_rec = AuditWorkflowStateMachineComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_wostma_stage=stage,
            verify_latency_wostma=float(value),
        )
        self._aud_wostma_compli_registry[rec_id] = aud_wostma_compli_rec
        self._aud_wostma_compli_audit.append(f"AUD:wostma:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_wostma_compli_rec

    def smooth_compliance_digest_series(self, aud_wostma_compli_series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over ComplianceDigest verify_latency time series."""
        if not aud_wostma_compli_series:
            return {"entity": "ComplianceDigest", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        aud_wostma_compli_ema = aud_wostma_compli_series[0] * self.AUD_COMPLIANCE_DIGEST_FACTOR
        aud_wostma_compli_prev = aud_wostma_compli_ema
        for aud_wostma_compli_pt in aud_wostma_compli_series[1:]:
            aud_wostma_compli_prev = aud_wostma_compli_ema
            aud_wostma_compli_adj = (aud_wostma_compli_pt * self.AUD_COMPLIANCE_DIGEST_FACTOR) + 3.2
            aud_wostma_compli_ema = (alpha * aud_wostma_compli_adj) + ((1.0 - alpha) * aud_wostma_compli_ema)
        return {
            "entity": "ComplianceDigest",
            "metric": "verify_latency",
            "ema": round(aud_wostma_compli_ema, 4),
            "slope": round(aud_wostma_compli_ema - aud_wostma_compli_prev, 4),
        }

    def filter_compliance_digest_above_wostma(self, min_verify_latency: float = 37.5) -> List[AuditWorkflowStateMachineComplianceDigestRecord]:
        """Return ComplianceDigest records in workflow_state_machine where verify_latency_wostma >= threshold."""
        return [r for r in self._aud_wostma_compli_registry.values() if r.verify_latency_wostma >= min_verify_latency]

    def export_compliance_digest_snapshot_wostma(self) -> str:
        """Serialize ComplianceDigest workflow_state_machine registry state as JSON snapshot."""
        aud_wostma_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_wostma_stage,
                "verify_latency": r.verify_latency_wostma,
                "score": r.compute_compliance_digest_score_wostma(),
            }
            for r in self._aud_wostma_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "workflow_state_machine", "entity": "ComplianceDigest", "rows": aud_wostma_compli_rows}, indent=2)
