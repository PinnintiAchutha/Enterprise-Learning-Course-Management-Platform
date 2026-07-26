"""Enterprise LMS Scorm: Alert & Notification Dispatcher.

Domain Code: SCM | Module: scorm.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for ScoManifest, CmiDataTree, and SequencingRule.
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

SCM_NOTIFICATION_DISPATCHER_VERSION = "2.6.0"
SCM_NOTIFICATION_DISPATCHER_SEED = 430
SCM_NOTIFICATION_DISPATCHER_STATES = ('INITIALIZED', 'BROWSED', 'COMPLETED', 'TERMINATED')
SCM_NOTIFICATION_DISPATCHER_METRICS = ('session_sec', 'scaled_score', 'cmi_writes', 'rollup_weight')


@dataclass
class ScormNotificationDispatcherDescriptor:
    """Typed descriptor for Scorm ScoManifest (SCM)."""
    scorm_uid: str = field(default_factory=lambda: f"SCM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScoManifest"
    lifecycle_state: str = "INITIALIZED"
    session_sec: float = 0.55
    scaled_score: float = 1.5
    cmi_writes: float = 80.0
    rollup_weight: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["scorm", "scm", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_scm(self) -> str:
        """Generate deterministic SHA-256 signature for ScoManifest."""
        raw_str = f"{self.scorm_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.session_sec:.4f}|scm_notification_dispatcher_430"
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

class ScormNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Scorm (SCM)."""

    def __init__(self, capacity: int = 130):
        self.capacity = capacity
        self._scorm_notification_dispatcher_items: Dict[str, ScormNotificationDispatcherDescriptor] = {}
        self._scorm_notification_dispatcher_events: List[str] = []

    def register_sco_manifest_scm(self, item: ScormNotificationDispatcherDescriptor) -> ScormNotificationDispatcherDescriptor:
        """Register ScoManifest descriptor inside Scorm notification_dispatcher."""
        uid = item.scorm_uid
        self._scorm_notification_dispatcher_items[uid] = item
        self._scorm_notification_dispatcher_events.append(f"SCM:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_cmi_data_tree_scm(self) -> Dict[str, Any]:
        """Summarize session_sec and scaled_score across registered CmiDataTree records."""
        items = list(self._scorm_notification_dispatcher_items.values())
        if not items:
            return {"domain": "scorm", "archetype": "notification_dispatcher", "count": 0, "session_sec_avg": 0.0}
        avg_m0 = sum(getattr(it, "session_sec", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scaled_score", 0.0) for it in items) / len(items)
        return {
            "domain": "scorm",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "session_sec_avg": round(avg_m0, 4),
            "scaled_score_avg": round(avg_m1, 4),
        }

@dataclass
class ScormNotificationDispatcherScoManifestRecord:
    """Alert & Notification Dispatcher record for ScoManifest in Scorm (SCM)."""
    sco_manifest_id: str
    scorm_nodi_stage: str = "INITIALIZED"
    session_sec_nodi: float = 8.1
    scm_nodi_sco_ma_tags: List[str] = field(default_factory=lambda: ["SCM", "nodi", "sco_manifest"])
    scm_nodi_sco_ma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sco_manifest_score_nodi(self, weight: float = 1.05) -> float:
        """Evaluate nodi weighted session_sec score for ScoManifest."""
        scm_nodi_sco_ma_raw = (self.session_sec_nodi * weight) + 2.1
        scm_nodi_sco_ma_clamped = max(6.0, min(180.0, scm_nodi_sco_ma_raw))
        return round(scm_nodi_sco_ma_clamped, 4)

    def validate_sco_manifest_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ScoManifest notification_dispatcher invariants and session_sec bounds [6.0, 180.0]."""
        scm_nodi_sco_ma_issues: List[str] = []
        if not self.sco_manifest_id:
            scm_nodi_sco_ma_issues.append("SCM-nodi-01: missing sco_manifest_id")
        if self.session_sec_nodi < 6.0 or self.session_sec_nodi > 180.0:
            scm_nodi_sco_ma_issues.append(f"SCM-nodi-01: session_sec={self.session_sec_nodi} outside [6.0, 180.0]")
        if self.scorm_nodi_stage not in SCM_NOTIFICATION_DISPATCHER_STATES:
            scm_nodi_sco_ma_issues.append(f"SCM-nodi-01: invalid stage {self.scorm_nodi_stage}")
        return len(scm_nodi_sco_ma_issues) == 0, scm_nodi_sco_ma_issues


class ScormNotificationDispatcherScoManifestProcessor:
    """Alert & Notification Dispatcher processor for ScoManifest within Scorm (SCM)."""

    SCM_SCO_MANIFEST_LIMIT = 180
    SCM_SCO_MANIFEST_FACTOR = 1.05

    def __init__(self):
        self._scm_nodi_sco_ma_registry: Dict[str, ScormNotificationDispatcherScoManifestRecord] = {}
        self._scm_nodi_sco_ma_audit: List[str] = []

    def upsert_sco_manifest_nodi(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormNotificationDispatcherScoManifestRecord:
        """Create or update ScoManifest record with session_sec in notification_dispatcher."""
        scm_nodi_sco_ma_rec = ScormNotificationDispatcherScoManifestRecord(
            sco_manifest_id=rec_id,
            scorm_nodi_stage=stage,
            session_sec_nodi=float(value),
        )
        self._scm_nodi_sco_ma_registry[rec_id] = scm_nodi_sco_ma_rec
        self._scm_nodi_sco_ma_audit.append(f"SCM:nodi:ScoManifest:{rec_id}={value:.2f}")
        return scm_nodi_sco_ma_rec

    def quantiles_sco_manifest_band(self, scm_nodi_sco_ma_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ScoManifest session_sec."""
        if not scm_nodi_sco_ma_values:
            return {"entity": "ScoManifest", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        scm_nodi_sco_ma_sorted = sorted(round(v * self.SCM_SCO_MANIFEST_FACTOR + 2.1, 4) for v in scm_nodi_sco_ma_values)
        scm_nodi_sco_ma_k = len(scm_nodi_sco_ma_sorted) - 1
        scm_nodi_sco_ma_p25 = scm_nodi_sco_ma_sorted[int(0.25 * scm_nodi_sco_ma_k)]
        scm_nodi_sco_ma_p50 = scm_nodi_sco_ma_sorted[int(0.50 * scm_nodi_sco_ma_k)]
        scm_nodi_sco_ma_p90 = scm_nodi_sco_ma_sorted[int(0.90 * scm_nodi_sco_ma_k)]
        return {
            "entity": "ScoManifest",
            "metric": "session_sec",
            "p25": scm_nodi_sco_ma_p25,
            "p50": scm_nodi_sco_ma_p50,
            "p90": scm_nodi_sco_ma_p90,
        }

    def filter_sco_manifest_above_nodi(self, min_session_sec: float = 6.0) -> List[ScormNotificationDispatcherScoManifestRecord]:
        """Return ScoManifest records in notification_dispatcher where session_sec_nodi >= threshold."""
        return [r for r in self._scm_nodi_sco_ma_registry.values() if r.session_sec_nodi >= min_session_sec]

    def export_sco_manifest_snapshot_nodi(self) -> str:
        """Serialize ScoManifest notification_dispatcher registry state as JSON snapshot."""
        scm_nodi_sco_ma_rows = [
            {
                "id": r.sco_manifest_id,
                "stage": r.scorm_nodi_stage,
                "session_sec": r.session_sec_nodi,
                "score": r.compute_sco_manifest_score_nodi(),
            }
            for r in self._scm_nodi_sco_ma_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "notification_dispatcher", "entity": "ScoManifest", "rows": scm_nodi_sco_ma_rows}, indent=2)

@dataclass
class ScormNotificationDispatcherCmiDataTreeRecord:
    """Alert & Notification Dispatcher record for CmiDataTree in Scorm (SCM)."""
    cmi_data_tree_id: str
    scorm_nodi_stage: str = "BROWSED"
    scaled_score_nodi: float = 19.8
    scm_nodi_cmi_da_tags: List[str] = field(default_factory=lambda: ["SCM", "nodi", "cmi_data_tree"])
    scm_nodi_cmi_da_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cmi_data_tree_score_nodi(self, weight: float = 1.22) -> float:
        """Evaluate nodi weighted scaled_score score for CmiDataTree."""
        scm_nodi_cmi_da_raw = (self.scaled_score_nodi * weight) + 2.8
        scm_nodi_cmi_da_clamped = max(17.0, min(59.0, scm_nodi_cmi_da_raw))
        return round(scm_nodi_cmi_da_clamped, 4)

    def validate_cmi_data_tree_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CmiDataTree notification_dispatcher invariants and scaled_score bounds [17.0, 59.0]."""
        scm_nodi_cmi_da_issues: List[str] = []
        if not self.cmi_data_tree_id:
            scm_nodi_cmi_da_issues.append("SCM-nodi-02: missing cmi_data_tree_id")
        if self.scaled_score_nodi < 17.0 or self.scaled_score_nodi > 59.0:
            scm_nodi_cmi_da_issues.append(f"SCM-nodi-02: scaled_score={self.scaled_score_nodi} outside [17.0, 59.0]")
        if self.scorm_nodi_stage not in SCM_NOTIFICATION_DISPATCHER_STATES:
            scm_nodi_cmi_da_issues.append(f"SCM-nodi-02: invalid stage {self.scorm_nodi_stage}")
        return len(scm_nodi_cmi_da_issues) == 0, scm_nodi_cmi_da_issues


class ScormNotificationDispatcherCmiDataTreeProcessor:
    """Alert & Notification Dispatcher processor for CmiDataTree within Scorm (SCM)."""

    SCM_CMI_DATA_TREE_LIMIT = 59
    SCM_CMI_DATA_TREE_FACTOR = 1.22

    def __init__(self):
        self._scm_nodi_cmi_da_registry: Dict[str, ScormNotificationDispatcherCmiDataTreeRecord] = {}
        self._scm_nodi_cmi_da_audit: List[str] = []

    def upsert_cmi_data_tree_nodi(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormNotificationDispatcherCmiDataTreeRecord:
        """Create or update CmiDataTree record with scaled_score in notification_dispatcher."""
        scm_nodi_cmi_da_rec = ScormNotificationDispatcherCmiDataTreeRecord(
            cmi_data_tree_id=rec_id,
            scorm_nodi_stage=stage,
            scaled_score_nodi=float(value),
        )
        self._scm_nodi_cmi_da_registry[rec_id] = scm_nodi_cmi_da_rec
        self._scm_nodi_cmi_da_audit.append(f"SCM:nodi:CmiDataTree:{rec_id}={value:.2f}")
        return scm_nodi_cmi_da_rec

    def audit_cmi_data_tree_drift(self, scm_nodi_cmi_da_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CmiDataTree threshold drift and integrity digest."""
        scm_nodi_cmi_da_breaches = [x for x in scm_nodi_cmi_da_obs if x < 17.0 or x > 59.0]
        scm_nodi_cmi_da_digest_src = f"SCM:nodi:CmiDataTree:{len(scm_nodi_cmi_da_obs)}:{len(scm_nodi_cmi_da_breaches)}"
        scm_nodi_cmi_da_digest = hashlib.sha256(scm_nodi_cmi_da_digest_src.encode("utf-8")).hexdigest()[:16]
        scm_nodi_cmi_da_ratio = round(len(scm_nodi_cmi_da_breaches) / float(len(scm_nodi_cmi_da_obs)), 4) if scm_nodi_cmi_da_obs else 0.0
        return {
            "entity": "CmiDataTree",
            "total": len(scm_nodi_cmi_da_obs),
            "breaches": len(scm_nodi_cmi_da_breaches),
            "breach_ratio": scm_nodi_cmi_da_ratio,
            "digest": scm_nodi_cmi_da_digest,
        }

    def filter_cmi_data_tree_above_nodi(self, min_scaled_score: float = 20.5) -> List[ScormNotificationDispatcherCmiDataTreeRecord]:
        """Return CmiDataTree records in notification_dispatcher where scaled_score_nodi >= threshold."""
        return [r for r in self._scm_nodi_cmi_da_registry.values() if r.scaled_score_nodi >= min_scaled_score]

    def export_cmi_data_tree_snapshot_nodi(self) -> str:
        """Serialize CmiDataTree notification_dispatcher registry state as JSON snapshot."""
        scm_nodi_cmi_da_rows = [
            {
                "id": r.cmi_data_tree_id,
                "stage": r.scorm_nodi_stage,
                "scaled_score": r.scaled_score_nodi,
                "score": r.compute_cmi_data_tree_score_nodi(),
            }
            for r in self._scm_nodi_cmi_da_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "notification_dispatcher", "entity": "CmiDataTree", "rows": scm_nodi_cmi_da_rows}, indent=2)

@dataclass
class ScormNotificationDispatcherSequencingRuleRecord:
    """Alert & Notification Dispatcher record for SequencingRule in Scorm (SCM)."""
    sequencing_rule_id: str
    scorm_nodi_stage: str = "COMPLETED"
    cmi_writes_nodi: float = 6.5
    scm_nodi_sequen_tags: List[str] = field(default_factory=lambda: ["SCM", "nodi", "sequencing_rule"])
    scm_nodi_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequencing_rule_score_nodi(self, weight: float = 1.39) -> float:
        """Evaluate nodi weighted cmi_writes score for SequencingRule."""
        scm_nodi_sequen_raw = (self.cmi_writes_nodi * weight) + 3.5
        scm_nodi_sequen_clamped = max(3.0, min(88.0, scm_nodi_sequen_raw))
        return round(scm_nodi_sequen_clamped, 4)

    def validate_sequencing_rule_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SequencingRule notification_dispatcher invariants and cmi_writes bounds [3.0, 88.0]."""
        scm_nodi_sequen_issues: List[str] = []
        if not self.sequencing_rule_id:
            scm_nodi_sequen_issues.append("SCM-nodi-03: missing sequencing_rule_id")
        if self.cmi_writes_nodi < 3.0 or self.cmi_writes_nodi > 88.0:
            scm_nodi_sequen_issues.append(f"SCM-nodi-03: cmi_writes={self.cmi_writes_nodi} outside [3.0, 88.0]")
        if self.scorm_nodi_stage not in SCM_NOTIFICATION_DISPATCHER_STATES:
            scm_nodi_sequen_issues.append(f"SCM-nodi-03: invalid stage {self.scorm_nodi_stage}")
        return len(scm_nodi_sequen_issues) == 0, scm_nodi_sequen_issues


class ScormNotificationDispatcherSequencingRuleProcessor:
    """Alert & Notification Dispatcher processor for SequencingRule within Scorm (SCM)."""

    SCM_SEQUENCING_RULE_LIMIT = 88
    SCM_SEQUENCING_RULE_FACTOR = 1.39

    def __init__(self):
        self._scm_nodi_sequen_registry: Dict[str, ScormNotificationDispatcherSequencingRuleRecord] = {}
        self._scm_nodi_sequen_audit: List[str] = []

    def upsert_sequencing_rule_nodi(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ScormNotificationDispatcherSequencingRuleRecord:
        """Create or update SequencingRule record with cmi_writes in notification_dispatcher."""
        scm_nodi_sequen_rec = ScormNotificationDispatcherSequencingRuleRecord(
            sequencing_rule_id=rec_id,
            scorm_nodi_stage=stage,
            cmi_writes_nodi=float(value),
        )
        self._scm_nodi_sequen_registry[rec_id] = scm_nodi_sequen_rec
        self._scm_nodi_sequen_audit.append(f"SCM:nodi:SequencingRule:{rec_id}={value:.2f}")
        return scm_nodi_sequen_rec

    def entropy_sequencing_rule_buckets(self, scm_nodi_sequen_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SequencingRule."""
        if not scm_nodi_sequen_points:
            return {"entity": "SequencingRule", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        scm_nodi_sequen_lo, scm_nodi_sequen_hi = min(scm_nodi_sequen_points), max(scm_nodi_sequen_points)
        scm_nodi_sequen_span = (scm_nodi_sequen_hi - scm_nodi_sequen_lo) or 1.0
        scm_nodi_sequen_hist = [0] * bins
        for scm_nodi_sequen_p in scm_nodi_sequen_points:
            scm_nodi_sequen_bi = min(bins - 1, int(((scm_nodi_sequen_p - scm_nodi_sequen_lo) / scm_nodi_sequen_span) * bins))
            scm_nodi_sequen_hist[scm_nodi_sequen_bi] += 1
        scm_nodi_sequen_tot = float(len(scm_nodi_sequen_points))
        scm_nodi_sequen_ent = -sum((c / scm_nodi_sequen_tot) * math.log2(c / scm_nodi_sequen_tot) for c in scm_nodi_sequen_hist if c > 0)
        return {
            "entity": "SequencingRule",
            "bins": scm_nodi_sequen_hist,
            "entropy": round(scm_nodi_sequen_ent, 4),
        }

    def filter_sequencing_rule_above_nodi(self, min_cmi_writes: float = 10.0) -> List[ScormNotificationDispatcherSequencingRuleRecord]:
        """Return SequencingRule records in notification_dispatcher where cmi_writes_nodi >= threshold."""
        return [r for r in self._scm_nodi_sequen_registry.values() if r.cmi_writes_nodi >= min_cmi_writes]

    def export_sequencing_rule_snapshot_nodi(self) -> str:
        """Serialize SequencingRule notification_dispatcher registry state as JSON snapshot."""
        scm_nodi_sequen_rows = [
            {
                "id": r.sequencing_rule_id,
                "stage": r.scorm_nodi_stage,
                "cmi_writes": r.cmi_writes_nodi,
                "score": r.compute_sequencing_rule_score_nodi(),
            }
            for r in self._scm_nodi_sequen_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "notification_dispatcher", "entity": "SequencingRule", "rows": scm_nodi_sequen_rows}, indent=2)

@dataclass
class ScormNotificationDispatcherRollupClauseRecord:
    """Alert & Notification Dispatcher record for RollupClause in Scorm (SCM)."""
    rollup_clause_id: str
    scorm_nodi_stage: str = "TERMINATED"
    rollup_weight_nodi: float = 18.2
    scm_nodi_rollup_tags: List[str] = field(default_factory=lambda: ["SCM", "nodi", "rollup_clause"])
    scm_nodi_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_clause_score_nodi(self, weight: float = 1.56) -> float:
        """Evaluate nodi weighted rollup_weight score for RollupClause."""
        scm_nodi_rollup_raw = (self.rollup_weight_nodi * weight) + 4.2
        scm_nodi_rollup_clamped = max(14.0, min(117.0, scm_nodi_rollup_raw))
        return round(scm_nodi_rollup_clamped, 4)

    def validate_rollup_clause_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RollupClause notification_dispatcher invariants and rollup_weight bounds [14.0, 117.0]."""
        scm_nodi_rollup_issues: List[str] = []
        if not self.rollup_clause_id:
            scm_nodi_rollup_issues.append("SCM-nodi-04: missing rollup_clause_id")
        if self.rollup_weight_nodi < 14.0 or self.rollup_weight_nodi > 117.0:
            scm_nodi_rollup_issues.append(f"SCM-nodi-04: rollup_weight={self.rollup_weight_nodi} outside [14.0, 117.0]")
        if self.scorm_nodi_stage not in SCM_NOTIFICATION_DISPATCHER_STATES:
            scm_nodi_rollup_issues.append(f"SCM-nodi-04: invalid stage {self.scorm_nodi_stage}")
        return len(scm_nodi_rollup_issues) == 0, scm_nodi_rollup_issues


class ScormNotificationDispatcherRollupClauseProcessor:
    """Alert & Notification Dispatcher processor for RollupClause within Scorm (SCM)."""

    SCM_ROLLUP_CLAUSE_LIMIT = 117
    SCM_ROLLUP_CLAUSE_FACTOR = 1.56

    def __init__(self):
        self._scm_nodi_rollup_registry: Dict[str, ScormNotificationDispatcherRollupClauseRecord] = {}
        self._scm_nodi_rollup_audit: List[str] = []

    def upsert_rollup_clause_nodi(self, rec_id: str, value: float, stage: str = "TERMINATED") -> ScormNotificationDispatcherRollupClauseRecord:
        """Create or update RollupClause record with rollup_weight in notification_dispatcher."""
        scm_nodi_rollup_rec = ScormNotificationDispatcherRollupClauseRecord(
            rollup_clause_id=rec_id,
            scorm_nodi_stage=stage,
            rollup_weight_nodi=float(value),
        )
        self._scm_nodi_rollup_registry[rec_id] = scm_nodi_rollup_rec
        self._scm_nodi_rollup_audit.append(f"SCM:nodi:RollupClause:{rec_id}={value:.2f}")
        return scm_nodi_rollup_rec

    def evaluate_rollup_clause_cohort(self, scm_nodi_rollup_samples: List[float]) -> Dict[str, Any]:
        """Compute RollupClause cohort dispersion and z-score outlier count."""
        if not scm_nodi_rollup_samples:
            return {"entity": "RollupClause", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        scm_nodi_rollup_scaled = [round((v * self.SCM_ROLLUP_CLAUSE_FACTOR) + 4.2, 4) for v in scm_nodi_rollup_samples]
        scm_nodi_rollup_n = len(scm_nodi_rollup_scaled)
        scm_nodi_rollup_mean = sum(scm_nodi_rollup_scaled) / float(scm_nodi_rollup_n)
        scm_nodi_rollup_var = sum((x - scm_nodi_rollup_mean) ** 2 for x in scm_nodi_rollup_scaled) / float(scm_nodi_rollup_n)
        scm_nodi_rollup_std = math.sqrt(scm_nodi_rollup_var) or 1e-6
        scm_nodi_rollup_outliers = sum(1 for x in scm_nodi_rollup_scaled if abs(x - scm_nodi_rollup_mean) > 2.0 * scm_nodi_rollup_std)
        return {
            "entity": "RollupClause",
            "metric": "rollup_weight",
            "count": scm_nodi_rollup_n,
            "mean": round(scm_nodi_rollup_mean, 4),
            "std_dev": round(scm_nodi_rollup_std, 4),
            "outliers": scm_nodi_rollup_outliers,
        }

    def filter_rollup_clause_above_nodi(self, min_rollup_weight: float = 24.5) -> List[ScormNotificationDispatcherRollupClauseRecord]:
        """Return RollupClause records in notification_dispatcher where rollup_weight_nodi >= threshold."""
        return [r for r in self._scm_nodi_rollup_registry.values() if r.rollup_weight_nodi >= min_rollup_weight]

    def export_rollup_clause_snapshot_nodi(self) -> str:
        """Serialize RollupClause notification_dispatcher registry state as JSON snapshot."""
        scm_nodi_rollup_rows = [
            {
                "id": r.rollup_clause_id,
                "stage": r.scorm_nodi_stage,
                "rollup_weight": r.rollup_weight_nodi,
                "score": r.compute_rollup_clause_score_nodi(),
            }
            for r in self._scm_nodi_rollup_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "notification_dispatcher", "entity": "RollupClause", "rows": scm_nodi_rollup_rows}, indent=2)

@dataclass
class ScormNotificationDispatcherRteSessionRecord:
    """Alert & Notification Dispatcher record for RteSession in Scorm (SCM)."""
    rte_session_id: str
    scorm_nodi_stage: str = "INITIALIZED"
    session_sec_nodi: float = 25.2
    scm_nodi_rte_se_tags: List[str] = field(default_factory=lambda: ["SCM", "nodi", "rte_session"])
    scm_nodi_rte_se_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rte_session_score_nodi(self, weight: float = 1.73) -> float:
        """Evaluate nodi weighted session_sec score for RteSession."""
        scm_nodi_rte_se_raw = (self.session_sec_nodi * weight) + 0.2
        scm_nodi_rte_se_clamped = max(25.0, min(146.0, scm_nodi_rte_se_raw))
        return round(scm_nodi_rte_se_clamped, 4)

    def validate_rte_session_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RteSession notification_dispatcher invariants and session_sec bounds [25.0, 146.0]."""
        scm_nodi_rte_se_issues: List[str] = []
        if not self.rte_session_id:
            scm_nodi_rte_se_issues.append("SCM-nodi-05: missing rte_session_id")
        if self.session_sec_nodi < 25.0 or self.session_sec_nodi > 146.0:
            scm_nodi_rte_se_issues.append(f"SCM-nodi-05: session_sec={self.session_sec_nodi} outside [25.0, 146.0]")
        if self.scorm_nodi_stage not in SCM_NOTIFICATION_DISPATCHER_STATES:
            scm_nodi_rte_se_issues.append(f"SCM-nodi-05: invalid stage {self.scorm_nodi_stage}")
        return len(scm_nodi_rte_se_issues) == 0, scm_nodi_rte_se_issues


class ScormNotificationDispatcherRteSessionProcessor:
    """Alert & Notification Dispatcher processor for RteSession within Scorm (SCM)."""

    SCM_RTE_SESSION_LIMIT = 146
    SCM_RTE_SESSION_FACTOR = 1.73

    def __init__(self):
        self._scm_nodi_rte_se_registry: Dict[str, ScormNotificationDispatcherRteSessionRecord] = {}
        self._scm_nodi_rte_se_audit: List[str] = []

    def upsert_rte_session_nodi(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormNotificationDispatcherRteSessionRecord:
        """Create or update RteSession record with session_sec in notification_dispatcher."""
        scm_nodi_rte_se_rec = ScormNotificationDispatcherRteSessionRecord(
            rte_session_id=rec_id,
            scorm_nodi_stage=stage,
            session_sec_nodi=float(value),
        )
        self._scm_nodi_rte_se_registry[rec_id] = scm_nodi_rte_se_rec
        self._scm_nodi_rte_se_audit.append(f"SCM:nodi:RteSession:{rec_id}={value:.2f}")
        return scm_nodi_rte_se_rec

    def smooth_rte_session_series(self, scm_nodi_rte_se_series: List[float], alpha: float = 0.29) -> Dict[str, Any]:
        """Apply exponential smoothing over RteSession session_sec time series."""
        if not scm_nodi_rte_se_series:
            return {"entity": "RteSession", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        scm_nodi_rte_se_ema = scm_nodi_rte_se_series[0] * self.SCM_RTE_SESSION_FACTOR
        scm_nodi_rte_se_prev = scm_nodi_rte_se_ema
        for scm_nodi_rte_se_pt in scm_nodi_rte_se_series[1:]:
            scm_nodi_rte_se_prev = scm_nodi_rte_se_ema
            scm_nodi_rte_se_adj = (scm_nodi_rte_se_pt * self.SCM_RTE_SESSION_FACTOR) + 0.2
            scm_nodi_rte_se_ema = (alpha * scm_nodi_rte_se_adj) + ((1.0 - alpha) * scm_nodi_rte_se_ema)
        return {
            "entity": "RteSession",
            "metric": "session_sec",
            "ema": round(scm_nodi_rte_se_ema, 4),
            "slope": round(scm_nodi_rte_se_ema - scm_nodi_rte_se_prev, 4),
        }

    def filter_rte_session_above_nodi(self, min_session_sec: float = 39.0) -> List[ScormNotificationDispatcherRteSessionRecord]:
        """Return RteSession records in notification_dispatcher where session_sec_nodi >= threshold."""
        return [r for r in self._scm_nodi_rte_se_registry.values() if r.session_sec_nodi >= min_session_sec]

    def export_rte_session_snapshot_nodi(self) -> str:
        """Serialize RteSession notification_dispatcher registry state as JSON snapshot."""
        scm_nodi_rte_se_rows = [
            {
                "id": r.rte_session_id,
                "stage": r.scorm_nodi_stage,
                "session_sec": r.session_sec_nodi,
                "score": r.compute_rte_session_score_nodi(),
            }
            for r in self._scm_nodi_rte_se_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "notification_dispatcher", "entity": "RteSession", "rows": scm_nodi_rte_se_rows}, indent=2)

@dataclass
class ScormNotificationDispatcherObjectiveMapRecord:
    """Alert & Notification Dispatcher record for ObjectiveMap in Scorm (SCM)."""
    objective_map_id: str
    scorm_nodi_stage: str = "BROWSED"
    scaled_score_nodi: float = 11.9
    scm_nodi_object_tags: List[str] = field(default_factory=lambda: ["SCM", "nodi", "objective_map"])
    scm_nodi_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_nodi(self, weight: float = 1.05) -> float:
        """Evaluate nodi weighted scaled_score score for ObjectiveMap."""
        scm_nodi_object_raw = (self.scaled_score_nodi * weight) + 0.9
        scm_nodi_object_clamped = max(11.0, min(175.0, scm_nodi_object_raw))
        return round(scm_nodi_object_clamped, 4)

    def validate_objective_map_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap notification_dispatcher invariants and scaled_score bounds [11.0, 175.0]."""
        scm_nodi_object_issues: List[str] = []
        if not self.objective_map_id:
            scm_nodi_object_issues.append("SCM-nodi-06: missing objective_map_id")
        if self.scaled_score_nodi < 11.0 or self.scaled_score_nodi > 175.0:
            scm_nodi_object_issues.append(f"SCM-nodi-06: scaled_score={self.scaled_score_nodi} outside [11.0, 175.0]")
        if self.scorm_nodi_stage not in SCM_NOTIFICATION_DISPATCHER_STATES:
            scm_nodi_object_issues.append(f"SCM-nodi-06: invalid stage {self.scorm_nodi_stage}")
        return len(scm_nodi_object_issues) == 0, scm_nodi_object_issues


class ScormNotificationDispatcherObjectiveMapProcessor:
    """Alert & Notification Dispatcher processor for ObjectiveMap within Scorm (SCM)."""

    SCM_OBJECTIVE_MAP_LIMIT = 175
    SCM_OBJECTIVE_MAP_FACTOR = 1.05

    def __init__(self):
        self._scm_nodi_object_registry: Dict[str, ScormNotificationDispatcherObjectiveMapRecord] = {}
        self._scm_nodi_object_audit: List[str] = []

    def upsert_objective_map_nodi(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormNotificationDispatcherObjectiveMapRecord:
        """Create or update ObjectiveMap record with scaled_score in notification_dispatcher."""
        scm_nodi_object_rec = ScormNotificationDispatcherObjectiveMapRecord(
            objective_map_id=rec_id,
            scorm_nodi_stage=stage,
            scaled_score_nodi=float(value),
        )
        self._scm_nodi_object_registry[rec_id] = scm_nodi_object_rec
        self._scm_nodi_object_audit.append(f"SCM:nodi:ObjectiveMap:{rec_id}={value:.2f}")
        return scm_nodi_object_rec

    def quantiles_objective_map_band(self, scm_nodi_object_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ObjectiveMap scaled_score."""
        if not scm_nodi_object_values:
            return {"entity": "ObjectiveMap", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        scm_nodi_object_sorted = sorted(round(v * self.SCM_OBJECTIVE_MAP_FACTOR + 0.9, 4) for v in scm_nodi_object_values)
        scm_nodi_object_k = len(scm_nodi_object_sorted) - 1
        scm_nodi_object_p25 = scm_nodi_object_sorted[int(0.25 * scm_nodi_object_k)]
        scm_nodi_object_p50 = scm_nodi_object_sorted[int(0.50 * scm_nodi_object_k)]
        scm_nodi_object_p90 = scm_nodi_object_sorted[int(0.90 * scm_nodi_object_k)]
        return {
            "entity": "ObjectiveMap",
            "metric": "scaled_score",
            "p25": scm_nodi_object_p25,
            "p50": scm_nodi_object_p50,
            "p90": scm_nodi_object_p90,
        }

    def filter_objective_map_above_nodi(self, min_scaled_score: float = 28.5) -> List[ScormNotificationDispatcherObjectiveMapRecord]:
        """Return ObjectiveMap records in notification_dispatcher where scaled_score_nodi >= threshold."""
        return [r for r in self._scm_nodi_object_registry.values() if r.scaled_score_nodi >= min_scaled_score]

    def export_objective_map_snapshot_nodi(self) -> str:
        """Serialize ObjectiveMap notification_dispatcher registry state as JSON snapshot."""
        scm_nodi_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.scorm_nodi_stage,
                "scaled_score": r.scaled_score_nodi,
                "score": r.compute_objective_map_score_nodi(),
            }
            for r in self._scm_nodi_object_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "notification_dispatcher", "entity": "ObjectiveMap", "rows": scm_nodi_object_rows}, indent=2)
