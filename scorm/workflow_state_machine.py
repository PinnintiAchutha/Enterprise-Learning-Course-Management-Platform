"""Enterprise LMS Scorm: Finite State Machine Engine.

Domain Code: SCM | Module: scorm.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for ScoManifest, CmiDataTree, and SequencingRule.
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

SCM_WORKFLOW_STATE_MACHINE_VERSION = "2.6.3"
SCM_WORKFLOW_STATE_MACHINE_SEED = 423
SCM_WORKFLOW_STATE_MACHINE_STATES = ('INITIALIZED', 'BROWSED', 'COMPLETED', 'TERMINATED')
SCM_WORKFLOW_STATE_MACHINE_METRICS = ('session_sec', 'scaled_score', 'cmi_writes', 'rollup_weight')


@dataclass
class ScormWorkflowStateMachineDescriptor:
    """Typed descriptor for Scorm ScoManifest (SCM)."""
    scorm_uid: str = field(default_factory=lambda: f"SCM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScoManifest"
    lifecycle_state: str = "INITIALIZED"
    session_sec: float = 0.48
    scaled_score: float = 1.15
    cmi_writes: float = 73.0
    rollup_weight: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["scorm", "scm", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_scm(self) -> str:
        """Generate deterministic SHA-256 signature for ScoManifest."""
        raw_str = f"{self.scorm_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.session_sec:.4f}|scm_workflow_state_machine_423"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_scm_map(self) -> Dict[str, Any]:
        """Convert ScoManifest descriptor to canonical dictionary."""
        return {
            "scorm_uid": self.scorm_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "session_sec": self.session_sec,
            "scaled_score": self.scaled_score,
            "cmi_writes": self.cmi_writes,
            "rollup_weight": self.rollup_weight,
            "signature": self.signature_scm(),
        }

class ScormWorkflowStateMachineMachine:
    """Deterministic finite state machine for Scorm (SCM)."""

    TRANSITIONS_SCM: Dict[str, Set[str]] = {
        "INITIALIZED": {"BROWSED", "TERMINATED"},
        "BROWSED": {"COMPLETED", "TERMINATED"},
        "COMPLETED": {"TERMINATED", "BROWSED"},
        "TERMINATED": set(),
    }

    def __init__(self):
        self._scorm_states: Dict[str, str] = {}
        self._scorm_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_sco_manifest_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_cmi_data_tree(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for CmiDataTree to target_state."""
        current = self._scorm_states.get(entity_id, "INITIALIZED")
        allowed = self.TRANSITIONS_SCM.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed scorm transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked scorm transition {current} -> {target_state}"
        self._scorm_states[entity_id] = target_state
        self._scorm_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class ScormWorkflowStateMachineScoManifestRecord:
    """Finite State Machine Engine record for ScoManifest in Scorm (SCM)."""
    sco_manifest_id: str
    scorm_wostma_stage: str = "INITIALIZED"
    session_sec_wostma: float = 24.0
    scm_wostma_sco_ma_tags: List[str] = field(default_factory=lambda: ["SCM", "wostma", "sco_manifest"])
    scm_wostma_sco_ma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sco_manifest_score_wostma(self, weight: float = 1.83) -> float:
        """Evaluate wostma weighted session_sec score for ScoManifest."""
        scm_wostma_sco_ma_raw = (self.session_sec_wostma * weight) + 0.0
        scm_wostma_sco_ma_clamped = max(24.0, min(173.0, scm_wostma_sco_ma_raw))
        return round(scm_wostma_sco_ma_clamped, 4)

    def validate_sco_manifest_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ScoManifest workflow_state_machine invariants and session_sec bounds [24.0, 173.0]."""
        scm_wostma_sco_ma_issues: List[str] = []
        if not self.sco_manifest_id:
            scm_wostma_sco_ma_issues.append("SCM-wostma-01: missing sco_manifest_id")
        if self.session_sec_wostma < 24.0 or self.session_sec_wostma > 173.0:
            scm_wostma_sco_ma_issues.append(f"SCM-wostma-01: session_sec={self.session_sec_wostma} outside [24.0, 173.0]")
        if self.scorm_wostma_stage not in SCM_WORKFLOW_STATE_MACHINE_STATES:
            scm_wostma_sco_ma_issues.append(f"SCM-wostma-01: invalid stage {self.scorm_wostma_stage}")
        return len(scm_wostma_sco_ma_issues) == 0, scm_wostma_sco_ma_issues


class ScormWorkflowStateMachineScoManifestProcessor:
    """Finite State Machine Engine processor for ScoManifest within Scorm (SCM)."""

    SCM_SCO_MANIFEST_LIMIT = 173
    SCM_SCO_MANIFEST_FACTOR = 1.83

    def __init__(self):
        self._scm_wostma_sco_ma_registry: Dict[str, ScormWorkflowStateMachineScoManifestRecord] = {}
        self._scm_wostma_sco_ma_audit: List[str] = []

    def upsert_sco_manifest_wostma(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormWorkflowStateMachineScoManifestRecord:
        """Create or update ScoManifest record with session_sec in workflow_state_machine."""
        scm_wostma_sco_ma_rec = ScormWorkflowStateMachineScoManifestRecord(
            sco_manifest_id=rec_id,
            scorm_wostma_stage=stage,
            session_sec_wostma=float(value),
        )
        self._scm_wostma_sco_ma_registry[rec_id] = scm_wostma_sco_ma_rec
        self._scm_wostma_sco_ma_audit.append(f"SCM:wostma:ScoManifest:{rec_id}={value:.2f}")
        return scm_wostma_sco_ma_rec

    def smooth_sco_manifest_series(self, scm_wostma_sco_ma_series: List[float], alpha: float = 0.18) -> Dict[str, Any]:
        """Apply exponential smoothing over ScoManifest session_sec time series."""
        if not scm_wostma_sco_ma_series:
            return {"entity": "ScoManifest", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        scm_wostma_sco_ma_ema = scm_wostma_sco_ma_series[0] * self.SCM_SCO_MANIFEST_FACTOR
        scm_wostma_sco_ma_prev = scm_wostma_sco_ma_ema
        for scm_wostma_sco_ma_pt in scm_wostma_sco_ma_series[1:]:
            scm_wostma_sco_ma_prev = scm_wostma_sco_ma_ema
            scm_wostma_sco_ma_adj = (scm_wostma_sco_ma_pt * self.SCM_SCO_MANIFEST_FACTOR) + 0.0
            scm_wostma_sco_ma_ema = (alpha * scm_wostma_sco_ma_adj) + ((1.0 - alpha) * scm_wostma_sco_ma_ema)
        return {
            "entity": "ScoManifest",
            "metric": "session_sec",
            "ema": round(scm_wostma_sco_ma_ema, 4),
            "slope": round(scm_wostma_sco_ma_ema - scm_wostma_sco_ma_prev, 4),
        }

    def filter_sco_manifest_above_wostma(self, min_session_sec: float = 24.0) -> List[ScormWorkflowStateMachineScoManifestRecord]:
        """Return ScoManifest records in workflow_state_machine where session_sec_wostma >= threshold."""
        return [r for r in self._scm_wostma_sco_ma_registry.values() if r.session_sec_wostma >= min_session_sec]

    def export_sco_manifest_snapshot_wostma(self) -> str:
        """Serialize ScoManifest workflow_state_machine registry state as JSON snapshot."""
        scm_wostma_sco_ma_rows = [
            {
                "id": r.sco_manifest_id,
                "stage": r.scorm_wostma_stage,
                "session_sec": r.session_sec_wostma,
                "score": r.compute_sco_manifest_score_wostma(),
            }
            for r in self._scm_wostma_sco_ma_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "workflow_state_machine", "entity": "ScoManifest", "rows": scm_wostma_sco_ma_rows}, indent=2)

@dataclass
class ScormWorkflowStateMachineCmiDataTreeRecord:
    """Finite State Machine Engine record for CmiDataTree in Scorm (SCM)."""
    cmi_data_tree_id: str
    scorm_wostma_stage: str = "BROWSED"
    scaled_score_wostma: float = 10.0
    scm_wostma_cmi_da_tags: List[str] = field(default_factory=lambda: ["SCM", "wostma", "cmi_data_tree"])
    scm_wostma_cmi_da_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cmi_data_tree_score_wostma(self, weight: float = 1.15) -> float:
        """Evaluate wostma weighted scaled_score score for CmiDataTree."""
        scm_wostma_cmi_da_raw = (self.scaled_score_wostma * weight) + 0.0
        scm_wostma_cmi_da_clamped = max(10.0, min(52.0, scm_wostma_cmi_da_raw))
        return round(scm_wostma_cmi_da_clamped, 4)

    def validate_cmi_data_tree_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CmiDataTree workflow_state_machine invariants and scaled_score bounds [10.0, 52.0]."""
        scm_wostma_cmi_da_issues: List[str] = []
        if not self.cmi_data_tree_id:
            scm_wostma_cmi_da_issues.append("SCM-wostma-02: missing cmi_data_tree_id")
        if self.scaled_score_wostma < 10.0 or self.scaled_score_wostma > 52.0:
            scm_wostma_cmi_da_issues.append(f"SCM-wostma-02: scaled_score={self.scaled_score_wostma} outside [10.0, 52.0]")
        if self.scorm_wostma_stage not in SCM_WORKFLOW_STATE_MACHINE_STATES:
            scm_wostma_cmi_da_issues.append(f"SCM-wostma-02: invalid stage {self.scorm_wostma_stage}")
        return len(scm_wostma_cmi_da_issues) == 0, scm_wostma_cmi_da_issues


class ScormWorkflowStateMachineCmiDataTreeProcessor:
    """Finite State Machine Engine processor for CmiDataTree within Scorm (SCM)."""

    SCM_CMI_DATA_TREE_LIMIT = 52
    SCM_CMI_DATA_TREE_FACTOR = 1.15

    def __init__(self):
        self._scm_wostma_cmi_da_registry: Dict[str, ScormWorkflowStateMachineCmiDataTreeRecord] = {}
        self._scm_wostma_cmi_da_audit: List[str] = []

    def upsert_cmi_data_tree_wostma(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormWorkflowStateMachineCmiDataTreeRecord:
        """Create or update CmiDataTree record with scaled_score in workflow_state_machine."""
        scm_wostma_cmi_da_rec = ScormWorkflowStateMachineCmiDataTreeRecord(
            cmi_data_tree_id=rec_id,
            scorm_wostma_stage=stage,
            scaled_score_wostma=float(value),
        )
        self._scm_wostma_cmi_da_registry[rec_id] = scm_wostma_cmi_da_rec
        self._scm_wostma_cmi_da_audit.append(f"SCM:wostma:CmiDataTree:{rec_id}={value:.2f}")
        return scm_wostma_cmi_da_rec

    def quantiles_cmi_data_tree_band(self, scm_wostma_cmi_da_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CmiDataTree scaled_score."""
        if not scm_wostma_cmi_da_values:
            return {"entity": "CmiDataTree", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        scm_wostma_cmi_da_sorted = sorted(round(v * self.SCM_CMI_DATA_TREE_FACTOR + 0.0, 4) for v in scm_wostma_cmi_da_values)
        scm_wostma_cmi_da_k = len(scm_wostma_cmi_da_sorted) - 1
        scm_wostma_cmi_da_p25 = scm_wostma_cmi_da_sorted[int(0.25 * scm_wostma_cmi_da_k)]
        scm_wostma_cmi_da_p50 = scm_wostma_cmi_da_sorted[int(0.50 * scm_wostma_cmi_da_k)]
        scm_wostma_cmi_da_p90 = scm_wostma_cmi_da_sorted[int(0.90 * scm_wostma_cmi_da_k)]
        return {
            "entity": "CmiDataTree",
            "metric": "scaled_score",
            "p25": scm_wostma_cmi_da_p25,
            "p50": scm_wostma_cmi_da_p50,
            "p90": scm_wostma_cmi_da_p90,
        }

    def filter_cmi_data_tree_above_wostma(self, min_scaled_score: float = 13.5) -> List[ScormWorkflowStateMachineCmiDataTreeRecord]:
        """Return CmiDataTree records in workflow_state_machine where scaled_score_wostma >= threshold."""
        return [r for r in self._scm_wostma_cmi_da_registry.values() if r.scaled_score_wostma >= min_scaled_score]

    def export_cmi_data_tree_snapshot_wostma(self) -> str:
        """Serialize CmiDataTree workflow_state_machine registry state as JSON snapshot."""
        scm_wostma_cmi_da_rows = [
            {
                "id": r.cmi_data_tree_id,
                "stage": r.scorm_wostma_stage,
                "scaled_score": r.scaled_score_wostma,
                "score": r.compute_cmi_data_tree_score_wostma(),
            }
            for r in self._scm_wostma_cmi_da_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "workflow_state_machine", "entity": "CmiDataTree", "rows": scm_wostma_cmi_da_rows}, indent=2)

@dataclass
class ScormWorkflowStateMachineSequencingRuleRecord:
    """Finite State Machine Engine record for SequencingRule in Scorm (SCM)."""
    sequencing_rule_id: str
    scorm_wostma_stage: str = "COMPLETED"
    cmi_writes_wostma: float = 21.0
    scm_wostma_sequen_tags: List[str] = field(default_factory=lambda: ["SCM", "wostma", "sequencing_rule"])
    scm_wostma_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequencing_rule_score_wostma(self, weight: float = 1.32) -> float:
        """Evaluate wostma weighted cmi_writes score for SequencingRule."""
        scm_wostma_sequen_raw = (self.cmi_writes_wostma * weight) + 0.0
        scm_wostma_sequen_clamped = max(21.0, min(81.0, scm_wostma_sequen_raw))
        return round(scm_wostma_sequen_clamped, 4)

    def validate_sequencing_rule_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SequencingRule workflow_state_machine invariants and cmi_writes bounds [21.0, 81.0]."""
        scm_wostma_sequen_issues: List[str] = []
        if not self.sequencing_rule_id:
            scm_wostma_sequen_issues.append("SCM-wostma-03: missing sequencing_rule_id")
        if self.cmi_writes_wostma < 21.0 or self.cmi_writes_wostma > 81.0:
            scm_wostma_sequen_issues.append(f"SCM-wostma-03: cmi_writes={self.cmi_writes_wostma} outside [21.0, 81.0]")
        if self.scorm_wostma_stage not in SCM_WORKFLOW_STATE_MACHINE_STATES:
            scm_wostma_sequen_issues.append(f"SCM-wostma-03: invalid stage {self.scorm_wostma_stage}")
        return len(scm_wostma_sequen_issues) == 0, scm_wostma_sequen_issues


class ScormWorkflowStateMachineSequencingRuleProcessor:
    """Finite State Machine Engine processor for SequencingRule within Scorm (SCM)."""

    SCM_SEQUENCING_RULE_LIMIT = 81
    SCM_SEQUENCING_RULE_FACTOR = 1.32

    def __init__(self):
        self._scm_wostma_sequen_registry: Dict[str, ScormWorkflowStateMachineSequencingRuleRecord] = {}
        self._scm_wostma_sequen_audit: List[str] = []

    def upsert_sequencing_rule_wostma(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ScormWorkflowStateMachineSequencingRuleRecord:
        """Create or update SequencingRule record with cmi_writes in workflow_state_machine."""
        scm_wostma_sequen_rec = ScormWorkflowStateMachineSequencingRuleRecord(
            sequencing_rule_id=rec_id,
            scorm_wostma_stage=stage,
            cmi_writes_wostma=float(value),
        )
        self._scm_wostma_sequen_registry[rec_id] = scm_wostma_sequen_rec
        self._scm_wostma_sequen_audit.append(f"SCM:wostma:SequencingRule:{rec_id}={value:.2f}")
        return scm_wostma_sequen_rec

    def audit_sequencing_rule_drift(self, scm_wostma_sequen_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SequencingRule threshold drift and integrity digest."""
        scm_wostma_sequen_breaches = [x for x in scm_wostma_sequen_obs if x < 21.0 or x > 81.0]
        scm_wostma_sequen_digest_src = f"SCM:wostma:SequencingRule:{len(scm_wostma_sequen_obs)}:{len(scm_wostma_sequen_breaches)}"
        scm_wostma_sequen_digest = hashlib.sha256(scm_wostma_sequen_digest_src.encode("utf-8")).hexdigest()[:16]
        scm_wostma_sequen_ratio = round(len(scm_wostma_sequen_breaches) / float(len(scm_wostma_sequen_obs)), 4) if scm_wostma_sequen_obs else 0.0
        return {
            "entity": "SequencingRule",
            "total": len(scm_wostma_sequen_obs),
            "breaches": len(scm_wostma_sequen_breaches),
            "breach_ratio": scm_wostma_sequen_ratio,
            "digest": scm_wostma_sequen_digest,
        }

    def filter_sequencing_rule_above_wostma(self, min_cmi_writes: float = 28.0) -> List[ScormWorkflowStateMachineSequencingRuleRecord]:
        """Return SequencingRule records in workflow_state_machine where cmi_writes_wostma >= threshold."""
        return [r for r in self._scm_wostma_sequen_registry.values() if r.cmi_writes_wostma >= min_cmi_writes]

    def export_sequencing_rule_snapshot_wostma(self) -> str:
        """Serialize SequencingRule workflow_state_machine registry state as JSON snapshot."""
        scm_wostma_sequen_rows = [
            {
                "id": r.sequencing_rule_id,
                "stage": r.scorm_wostma_stage,
                "cmi_writes": r.cmi_writes_wostma,
                "score": r.compute_sequencing_rule_score_wostma(),
            }
            for r in self._scm_wostma_sequen_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "workflow_state_machine", "entity": "SequencingRule", "rows": scm_wostma_sequen_rows}, indent=2)

@dataclass
class ScormWorkflowStateMachineRollupClauseRecord:
    """Finite State Machine Engine record for RollupClause in Scorm (SCM)."""
    rollup_clause_id: str
    scorm_wostma_stage: str = "TERMINATED"
    rollup_weight_wostma: float = 7.0
    scm_wostma_rollup_tags: List[str] = field(default_factory=lambda: ["SCM", "wostma", "rollup_clause"])
    scm_wostma_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_clause_score_wostma(self, weight: float = 1.49) -> float:
        """Evaluate wostma weighted rollup_weight score for RollupClause."""
        scm_wostma_rollup_raw = (self.rollup_weight_wostma * weight) + 0.0
        scm_wostma_rollup_clamped = max(7.0, min(110.0, scm_wostma_rollup_raw))
        return round(scm_wostma_rollup_clamped, 4)

    def validate_rollup_clause_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RollupClause workflow_state_machine invariants and rollup_weight bounds [7.0, 110.0]."""
        scm_wostma_rollup_issues: List[str] = []
        if not self.rollup_clause_id:
            scm_wostma_rollup_issues.append("SCM-wostma-04: missing rollup_clause_id")
        if self.rollup_weight_wostma < 7.0 or self.rollup_weight_wostma > 110.0:
            scm_wostma_rollup_issues.append(f"SCM-wostma-04: rollup_weight={self.rollup_weight_wostma} outside [7.0, 110.0]")
        if self.scorm_wostma_stage not in SCM_WORKFLOW_STATE_MACHINE_STATES:
            scm_wostma_rollup_issues.append(f"SCM-wostma-04: invalid stage {self.scorm_wostma_stage}")
        return len(scm_wostma_rollup_issues) == 0, scm_wostma_rollup_issues


class ScormWorkflowStateMachineRollupClauseProcessor:
    """Finite State Machine Engine processor for RollupClause within Scorm (SCM)."""

    SCM_ROLLUP_CLAUSE_LIMIT = 110
    SCM_ROLLUP_CLAUSE_FACTOR = 1.49

    def __init__(self):
        self._scm_wostma_rollup_registry: Dict[str, ScormWorkflowStateMachineRollupClauseRecord] = {}
        self._scm_wostma_rollup_audit: List[str] = []

    def upsert_rollup_clause_wostma(self, rec_id: str, value: float, stage: str = "TERMINATED") -> ScormWorkflowStateMachineRollupClauseRecord:
        """Create or update RollupClause record with rollup_weight in workflow_state_machine."""
        scm_wostma_rollup_rec = ScormWorkflowStateMachineRollupClauseRecord(
            rollup_clause_id=rec_id,
            scorm_wostma_stage=stage,
            rollup_weight_wostma=float(value),
        )
        self._scm_wostma_rollup_registry[rec_id] = scm_wostma_rollup_rec
        self._scm_wostma_rollup_audit.append(f"SCM:wostma:RollupClause:{rec_id}={value:.2f}")
        return scm_wostma_rollup_rec

    def entropy_rollup_clause_buckets(self, scm_wostma_rollup_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for RollupClause."""
        if not scm_wostma_rollup_points:
            return {"entity": "RollupClause", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        scm_wostma_rollup_lo, scm_wostma_rollup_hi = min(scm_wostma_rollup_points), max(scm_wostma_rollup_points)
        scm_wostma_rollup_span = (scm_wostma_rollup_hi - scm_wostma_rollup_lo) or 1.0
        scm_wostma_rollup_hist = [0] * bins
        for scm_wostma_rollup_p in scm_wostma_rollup_points:
            scm_wostma_rollup_bi = min(bins - 1, int(((scm_wostma_rollup_p - scm_wostma_rollup_lo) / scm_wostma_rollup_span) * bins))
            scm_wostma_rollup_hist[scm_wostma_rollup_bi] += 1
        scm_wostma_rollup_tot = float(len(scm_wostma_rollup_points))
        scm_wostma_rollup_ent = -sum((c / scm_wostma_rollup_tot) * math.log2(c / scm_wostma_rollup_tot) for c in scm_wostma_rollup_hist if c > 0)
        return {
            "entity": "RollupClause",
            "bins": scm_wostma_rollup_hist,
            "entropy": round(scm_wostma_rollup_ent, 4),
        }

    def filter_rollup_clause_above_wostma(self, min_rollup_weight: float = 17.5) -> List[ScormWorkflowStateMachineRollupClauseRecord]:
        """Return RollupClause records in workflow_state_machine where rollup_weight_wostma >= threshold."""
        return [r for r in self._scm_wostma_rollup_registry.values() if r.rollup_weight_wostma >= min_rollup_weight]

    def export_rollup_clause_snapshot_wostma(self) -> str:
        """Serialize RollupClause workflow_state_machine registry state as JSON snapshot."""
        scm_wostma_rollup_rows = [
            {
                "id": r.rollup_clause_id,
                "stage": r.scorm_wostma_stage,
                "rollup_weight": r.rollup_weight_wostma,
                "score": r.compute_rollup_clause_score_wostma(),
            }
            for r in self._scm_wostma_rollup_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "workflow_state_machine", "entity": "RollupClause", "rows": scm_wostma_rollup_rows}, indent=2)

@dataclass
class ScormWorkflowStateMachineRteSessionRecord:
    """Finite State Machine Engine record for RteSession in Scorm (SCM)."""
    rte_session_id: str
    scorm_wostma_stage: str = "INITIALIZED"
    session_sec_wostma: float = 18.0
    scm_wostma_rte_se_tags: List[str] = field(default_factory=lambda: ["SCM", "wostma", "rte_session"])
    scm_wostma_rte_se_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rte_session_score_wostma(self, weight: float = 1.66) -> float:
        """Evaluate wostma weighted session_sec score for RteSession."""
        scm_wostma_rte_se_raw = (self.session_sec_wostma * weight) + 0.0
        scm_wostma_rte_se_clamped = max(18.0, min(139.0, scm_wostma_rte_se_raw))
        return round(scm_wostma_rte_se_clamped, 4)

    def validate_rte_session_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RteSession workflow_state_machine invariants and session_sec bounds [18.0, 139.0]."""
        scm_wostma_rte_se_issues: List[str] = []
        if not self.rte_session_id:
            scm_wostma_rte_se_issues.append("SCM-wostma-05: missing rte_session_id")
        if self.session_sec_wostma < 18.0 or self.session_sec_wostma > 139.0:
            scm_wostma_rte_se_issues.append(f"SCM-wostma-05: session_sec={self.session_sec_wostma} outside [18.0, 139.0]")
        if self.scorm_wostma_stage not in SCM_WORKFLOW_STATE_MACHINE_STATES:
            scm_wostma_rte_se_issues.append(f"SCM-wostma-05: invalid stage {self.scorm_wostma_stage}")
        return len(scm_wostma_rte_se_issues) == 0, scm_wostma_rte_se_issues


class ScormWorkflowStateMachineRteSessionProcessor:
    """Finite State Machine Engine processor for RteSession within Scorm (SCM)."""

    SCM_RTE_SESSION_LIMIT = 139
    SCM_RTE_SESSION_FACTOR = 1.66

    def __init__(self):
        self._scm_wostma_rte_se_registry: Dict[str, ScormWorkflowStateMachineRteSessionRecord] = {}
        self._scm_wostma_rte_se_audit: List[str] = []

    def upsert_rte_session_wostma(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormWorkflowStateMachineRteSessionRecord:
        """Create or update RteSession record with session_sec in workflow_state_machine."""
        scm_wostma_rte_se_rec = ScormWorkflowStateMachineRteSessionRecord(
            rte_session_id=rec_id,
            scorm_wostma_stage=stage,
            session_sec_wostma=float(value),
        )
        self._scm_wostma_rte_se_registry[rec_id] = scm_wostma_rte_se_rec
        self._scm_wostma_rte_se_audit.append(f"SCM:wostma:RteSession:{rec_id}={value:.2f}")
        return scm_wostma_rte_se_rec

    def evaluate_rte_session_cohort(self, scm_wostma_rte_se_samples: List[float]) -> Dict[str, Any]:
        """Compute RteSession cohort dispersion and z-score outlier count."""
        if not scm_wostma_rte_se_samples:
            return {"entity": "RteSession", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        scm_wostma_rte_se_scaled = [round((v * self.SCM_RTE_SESSION_FACTOR) + 0.0, 4) for v in scm_wostma_rte_se_samples]
        scm_wostma_rte_se_n = len(scm_wostma_rte_se_scaled)
        scm_wostma_rte_se_mean = sum(scm_wostma_rte_se_scaled) / float(scm_wostma_rte_se_n)
        scm_wostma_rte_se_var = sum((x - scm_wostma_rte_se_mean) ** 2 for x in scm_wostma_rte_se_scaled) / float(scm_wostma_rte_se_n)
        scm_wostma_rte_se_std = math.sqrt(scm_wostma_rte_se_var) or 1e-6
        scm_wostma_rte_se_outliers = sum(1 for x in scm_wostma_rte_se_scaled if abs(x - scm_wostma_rte_se_mean) > 2.0 * scm_wostma_rte_se_std)
        return {
            "entity": "RteSession",
            "metric": "session_sec",
            "count": scm_wostma_rte_se_n,
            "mean": round(scm_wostma_rte_se_mean, 4),
            "std_dev": round(scm_wostma_rte_se_std, 4),
            "outliers": scm_wostma_rte_se_outliers,
        }

    def filter_rte_session_above_wostma(self, min_session_sec: float = 32.0) -> List[ScormWorkflowStateMachineRteSessionRecord]:
        """Return RteSession records in workflow_state_machine where session_sec_wostma >= threshold."""
        return [r for r in self._scm_wostma_rte_se_registry.values() if r.session_sec_wostma >= min_session_sec]

    def export_rte_session_snapshot_wostma(self) -> str:
        """Serialize RteSession workflow_state_machine registry state as JSON snapshot."""
        scm_wostma_rte_se_rows = [
            {
                "id": r.rte_session_id,
                "stage": r.scorm_wostma_stage,
                "session_sec": r.session_sec_wostma,
                "score": r.compute_rte_session_score_wostma(),
            }
            for r in self._scm_wostma_rte_se_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "workflow_state_machine", "entity": "RteSession", "rows": scm_wostma_rte_se_rows}, indent=2)

@dataclass
class ScormWorkflowStateMachineObjectiveMapRecord:
    """Finite State Machine Engine record for ObjectiveMap in Scorm (SCM)."""
    objective_map_id: str
    scorm_wostma_stage: str = "BROWSED"
    scaled_score_wostma: float = 4.0
    scm_wostma_object_tags: List[str] = field(default_factory=lambda: ["SCM", "wostma", "objective_map"])
    scm_wostma_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_wostma(self, weight: float = 1.83) -> float:
        """Evaluate wostma weighted scaled_score score for ObjectiveMap."""
        scm_wostma_object_raw = (self.scaled_score_wostma * weight) + 0.0
        scm_wostma_object_clamped = max(4.0, min(168.0, scm_wostma_object_raw))
        return round(scm_wostma_object_clamped, 4)

    def validate_objective_map_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap workflow_state_machine invariants and scaled_score bounds [4.0, 168.0]."""
        scm_wostma_object_issues: List[str] = []
        if not self.objective_map_id:
            scm_wostma_object_issues.append("SCM-wostma-06: missing objective_map_id")
        if self.scaled_score_wostma < 4.0 or self.scaled_score_wostma > 168.0:
            scm_wostma_object_issues.append(f"SCM-wostma-06: scaled_score={self.scaled_score_wostma} outside [4.0, 168.0]")
        if self.scorm_wostma_stage not in SCM_WORKFLOW_STATE_MACHINE_STATES:
            scm_wostma_object_issues.append(f"SCM-wostma-06: invalid stage {self.scorm_wostma_stage}")
        return len(scm_wostma_object_issues) == 0, scm_wostma_object_issues


class ScormWorkflowStateMachineObjectiveMapProcessor:
    """Finite State Machine Engine processor for ObjectiveMap within Scorm (SCM)."""

    SCM_OBJECTIVE_MAP_LIMIT = 168
    SCM_OBJECTIVE_MAP_FACTOR = 1.83

    def __init__(self):
        self._scm_wostma_object_registry: Dict[str, ScormWorkflowStateMachineObjectiveMapRecord] = {}
        self._scm_wostma_object_audit: List[str] = []

    def upsert_objective_map_wostma(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormWorkflowStateMachineObjectiveMapRecord:
        """Create or update ObjectiveMap record with scaled_score in workflow_state_machine."""
        scm_wostma_object_rec = ScormWorkflowStateMachineObjectiveMapRecord(
            objective_map_id=rec_id,
            scorm_wostma_stage=stage,
            scaled_score_wostma=float(value),
        )
        self._scm_wostma_object_registry[rec_id] = scm_wostma_object_rec
        self._scm_wostma_object_audit.append(f"SCM:wostma:ObjectiveMap:{rec_id}={value:.2f}")
        return scm_wostma_object_rec

    def smooth_objective_map_series(self, scm_wostma_object_series: List[float], alpha: float = 0.23) -> Dict[str, Any]:
        """Apply exponential smoothing over ObjectiveMap scaled_score time series."""
        if not scm_wostma_object_series:
            return {"entity": "ObjectiveMap", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        scm_wostma_object_ema = scm_wostma_object_series[0] * self.SCM_OBJECTIVE_MAP_FACTOR
        scm_wostma_object_prev = scm_wostma_object_ema
        for scm_wostma_object_pt in scm_wostma_object_series[1:]:
            scm_wostma_object_prev = scm_wostma_object_ema
            scm_wostma_object_adj = (scm_wostma_object_pt * self.SCM_OBJECTIVE_MAP_FACTOR) + 0.0
            scm_wostma_object_ema = (alpha * scm_wostma_object_adj) + ((1.0 - alpha) * scm_wostma_object_ema)
        return {
            "entity": "ObjectiveMap",
            "metric": "scaled_score",
            "ema": round(scm_wostma_object_ema, 4),
            "slope": round(scm_wostma_object_ema - scm_wostma_object_prev, 4),
        }

    def filter_objective_map_above_wostma(self, min_scaled_score: float = 21.5) -> List[ScormWorkflowStateMachineObjectiveMapRecord]:
        """Return ObjectiveMap records in workflow_state_machine where scaled_score_wostma >= threshold."""
        return [r for r in self._scm_wostma_object_registry.values() if r.scaled_score_wostma >= min_scaled_score]

    def export_objective_map_snapshot_wostma(self) -> str:
        """Serialize ObjectiveMap workflow_state_machine registry state as JSON snapshot."""
        scm_wostma_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.scorm_wostma_stage,
                "scaled_score": r.scaled_score_wostma,
                "score": r.compute_objective_map_score_wostma(),
            }
            for r in self._scm_wostma_object_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "workflow_state_machine", "entity": "ObjectiveMap", "rows": scm_wostma_object_rows}, indent=2)
