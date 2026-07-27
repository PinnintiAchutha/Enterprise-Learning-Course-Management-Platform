"""Enterprise LMS Scorm: Domain Event Bus Subscriber.

Domain Code: SCM | Module: scorm.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for ScoManifest, CmiDataTree, and SequencingRule.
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

SCM_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.2"
SCM_EVENT_BUS_SUBSCRIBER_SEED = 332
SCM_EVENT_BUS_SUBSCRIBER_STATES = ('INITIALIZED', 'BROWSED', 'COMPLETED', 'TERMINATED')
SCM_EVENT_BUS_SUBSCRIBER_METRICS = ('session_sec', 'scaled_score', 'cmi_writes', 'rollup_weight')


@dataclass
class ScormEventBusSubscriberDescriptor:
    """Typed descriptor for Scorm ScoManifest (SCM)."""
    scorm_uid: str = field(default_factory=lambda: f"SCM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScoManifest"
    lifecycle_state: str = "INITIALIZED"
    session_sec: float = 0.57
    scaled_score: float = 1.1
    cmi_writes: float = 72.0
    rollup_weight: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["scorm", "scm", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_scm(self) -> str:
        """Generate deterministic SHA-256 signature for ScoManifest."""
        raw_str = f"{self.scorm_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.session_sec:.4f}|scm_event_bus_subscriber_332"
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

class ScormEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Scorm (SCM)."""

    def __init__(self, capacity: int = 432):
        self.capacity = capacity
        self._scorm_event_bus_subscriber_items: Dict[str, ScormEventBusSubscriberDescriptor] = {}
        self._scorm_event_bus_subscriber_events: List[str] = []

    def register_sco_manifest_scm(self, item: ScormEventBusSubscriberDescriptor) -> ScormEventBusSubscriberDescriptor:
        """Register ScoManifest descriptor inside Scorm event_bus_subscriber."""
        uid = item.scorm_uid
        self._scorm_event_bus_subscriber_items[uid] = item
        self._scorm_event_bus_subscriber_events.append(f"SCM:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_cmi_data_tree_scm(self) -> Dict[str, Any]:
        """Summarize session_sec and scaled_score across registered CmiDataTree records."""
        items = list(self._scorm_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "scorm", "archetype": "event_bus_subscriber", "count": 0, "session_sec_avg": 0.0}
        avg_m0 = sum(getattr(it, "session_sec", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scaled_score", 0.0) for it in items) / len(items)
        return {
            "domain": "scorm",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "session_sec_avg": round(avg_m0, 4),
            "scaled_score_avg": round(avg_m1, 4),
        }

@dataclass
class ScormEventBusSubscriberScoManifestRecord:
    """Domain Event Bus Subscriber record for ScoManifest in Scorm (SCM)."""
    sco_manifest_id: str
    scorm_evbusu_stage: str = "INITIALIZED"
    session_sec_evbusu: float = 8.9
    scm_evbusu_sco_ma_tags: List[str] = field(default_factory=lambda: ["SCM", "evbusu", "sco_manifest"])
    scm_evbusu_sco_ma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sco_manifest_score_evbusu(self, weight: float = 1.77) -> float:
        """Evaluate evbusu weighted session_sec score for ScoManifest."""
        scm_evbusu_sco_ma_raw = (self.session_sec_evbusu * weight) + 0.9
        scm_evbusu_sco_ma_clamped = max(8.0, min(82.0, scm_evbusu_sco_ma_raw))
        return round(scm_evbusu_sco_ma_clamped, 4)

    def validate_sco_manifest_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ScoManifest event_bus_subscriber invariants and session_sec bounds [8.0, 82.0]."""
        scm_evbusu_sco_ma_issues: List[str] = []
        if not self.sco_manifest_id:
            scm_evbusu_sco_ma_issues.append("SCM-evbusu-01: missing sco_manifest_id")
        if self.session_sec_evbusu < 8.0 or self.session_sec_evbusu > 82.0:
            scm_evbusu_sco_ma_issues.append(f"SCM-evbusu-01: session_sec={self.session_sec_evbusu} outside [8.0, 82.0]")
        if self.scorm_evbusu_stage not in SCM_EVENT_BUS_SUBSCRIBER_STATES:
            scm_evbusu_sco_ma_issues.append(f"SCM-evbusu-01: invalid stage {self.scorm_evbusu_stage}")
        return len(scm_evbusu_sco_ma_issues) == 0, scm_evbusu_sco_ma_issues


class ScormEventBusSubscriberScoManifestProcessor:
    """Domain Event Bus Subscriber processor for ScoManifest within Scorm (SCM)."""

    SCM_SCO_MANIFEST_LIMIT = 82
    SCM_SCO_MANIFEST_FACTOR = 1.77

    def __init__(self):
        self._scm_evbusu_sco_ma_registry: Dict[str, ScormEventBusSubscriberScoManifestRecord] = {}
        self._scm_evbusu_sco_ma_audit: List[str] = []

    def upsert_sco_manifest_evbusu(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormEventBusSubscriberScoManifestRecord:
        """Create or update ScoManifest record with session_sec in event_bus_subscriber."""
        scm_evbusu_sco_ma_rec = ScormEventBusSubscriberScoManifestRecord(
            sco_manifest_id=rec_id,
            scorm_evbusu_stage=stage,
            session_sec_evbusu=float(value),
        )
        self._scm_evbusu_sco_ma_registry[rec_id] = scm_evbusu_sco_ma_rec
        self._scm_evbusu_sco_ma_audit.append(f"SCM:evbusu:ScoManifest:{rec_id}={value:.2f}")
        return scm_evbusu_sco_ma_rec

    def audit_sco_manifest_drift(self, scm_evbusu_sco_ma_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ScoManifest threshold drift and integrity digest."""
        scm_evbusu_sco_ma_breaches = [x for x in scm_evbusu_sco_ma_obs if x < 8.0 or x > 82.0]
        scm_evbusu_sco_ma_digest_src = f"SCM:evbusu:ScoManifest:{len(scm_evbusu_sco_ma_obs)}:{len(scm_evbusu_sco_ma_breaches)}"
        scm_evbusu_sco_ma_digest = hashlib.sha256(scm_evbusu_sco_ma_digest_src.encode("utf-8")).hexdigest()[:16]
        scm_evbusu_sco_ma_ratio = round(len(scm_evbusu_sco_ma_breaches) / float(len(scm_evbusu_sco_ma_obs)), 4) if scm_evbusu_sco_ma_obs else 0.0
        return {
            "entity": "ScoManifest",
            "total": len(scm_evbusu_sco_ma_obs),
            "breaches": len(scm_evbusu_sco_ma_breaches),
            "breach_ratio": scm_evbusu_sco_ma_ratio,
            "digest": scm_evbusu_sco_ma_digest,
        }

    def filter_sco_manifest_above_evbusu(self, min_session_sec: float = 8.0) -> List[ScormEventBusSubscriberScoManifestRecord]:
        """Return ScoManifest records in event_bus_subscriber where session_sec_evbusu >= threshold."""
        return [r for r in self._scm_evbusu_sco_ma_registry.values() if r.session_sec_evbusu >= min_session_sec]

    def export_sco_manifest_snapshot_evbusu(self) -> str:
        """Serialize ScoManifest event_bus_subscriber registry state as JSON snapshot."""
        scm_evbusu_sco_ma_rows = [
            {
                "id": r.sco_manifest_id,
                "stage": r.scorm_evbusu_stage,
                "session_sec": r.session_sec_evbusu,
                "score": r.compute_sco_manifest_score_evbusu(),
            }
            for r in self._scm_evbusu_sco_ma_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "event_bus_subscriber", "entity": "ScoManifest", "rows": scm_evbusu_sco_ma_rows}, indent=2)

@dataclass
class ScormEventBusSubscriberCmiDataTreeRecord:
    """Domain Event Bus Subscriber record for CmiDataTree in Scorm (SCM)."""
    cmi_data_tree_id: str
    scorm_evbusu_stage: str = "BROWSED"
    scaled_score_evbusu: float = 20.2
    scm_evbusu_cmi_da_tags: List[str] = field(default_factory=lambda: ["SCM", "evbusu", "cmi_data_tree"])
    scm_evbusu_cmi_da_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cmi_data_tree_score_evbusu(self, weight: float = 1.09) -> float:
        """Evaluate evbusu weighted scaled_score score for CmiDataTree."""
        scm_evbusu_cmi_da_raw = (self.scaled_score_evbusu * weight) + 1.2
        scm_evbusu_cmi_da_clamped = max(19.0, min(111.0, scm_evbusu_cmi_da_raw))
        return round(scm_evbusu_cmi_da_clamped, 4)

    def validate_cmi_data_tree_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CmiDataTree event_bus_subscriber invariants and scaled_score bounds [19.0, 111.0]."""
        scm_evbusu_cmi_da_issues: List[str] = []
        if not self.cmi_data_tree_id:
            scm_evbusu_cmi_da_issues.append("SCM-evbusu-02: missing cmi_data_tree_id")
        if self.scaled_score_evbusu < 19.0 or self.scaled_score_evbusu > 111.0:
            scm_evbusu_cmi_da_issues.append(f"SCM-evbusu-02: scaled_score={self.scaled_score_evbusu} outside [19.0, 111.0]")
        if self.scorm_evbusu_stage not in SCM_EVENT_BUS_SUBSCRIBER_STATES:
            scm_evbusu_cmi_da_issues.append(f"SCM-evbusu-02: invalid stage {self.scorm_evbusu_stage}")
        return len(scm_evbusu_cmi_da_issues) == 0, scm_evbusu_cmi_da_issues


class ScormEventBusSubscriberCmiDataTreeProcessor:
    """Domain Event Bus Subscriber processor for CmiDataTree within Scorm (SCM)."""

    SCM_CMI_DATA_TREE_LIMIT = 111
    SCM_CMI_DATA_TREE_FACTOR = 1.09

    def __init__(self):
        self._scm_evbusu_cmi_da_registry: Dict[str, ScormEventBusSubscriberCmiDataTreeRecord] = {}
        self._scm_evbusu_cmi_da_audit: List[str] = []

    def upsert_cmi_data_tree_evbusu(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormEventBusSubscriberCmiDataTreeRecord:
        """Create or update CmiDataTree record with scaled_score in event_bus_subscriber."""
        scm_evbusu_cmi_da_rec = ScormEventBusSubscriberCmiDataTreeRecord(
            cmi_data_tree_id=rec_id,
            scorm_evbusu_stage=stage,
            scaled_score_evbusu=float(value),
        )
        self._scm_evbusu_cmi_da_registry[rec_id] = scm_evbusu_cmi_da_rec
        self._scm_evbusu_cmi_da_audit.append(f"SCM:evbusu:CmiDataTree:{rec_id}={value:.2f}")
        return scm_evbusu_cmi_da_rec

    def entropy_cmi_data_tree_buckets(self, scm_evbusu_cmi_da_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CmiDataTree."""
        if not scm_evbusu_cmi_da_points:
            return {"entity": "CmiDataTree", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        scm_evbusu_cmi_da_lo, scm_evbusu_cmi_da_hi = min(scm_evbusu_cmi_da_points), max(scm_evbusu_cmi_da_points)
        scm_evbusu_cmi_da_span = (scm_evbusu_cmi_da_hi - scm_evbusu_cmi_da_lo) or 1.0
        scm_evbusu_cmi_da_hist = [0] * bins
        for scm_evbusu_cmi_da_p in scm_evbusu_cmi_da_points:
            scm_evbusu_cmi_da_bi = min(bins - 1, int(((scm_evbusu_cmi_da_p - scm_evbusu_cmi_da_lo) / scm_evbusu_cmi_da_span) * bins))
            scm_evbusu_cmi_da_hist[scm_evbusu_cmi_da_bi] += 1
        scm_evbusu_cmi_da_tot = float(len(scm_evbusu_cmi_da_points))
        scm_evbusu_cmi_da_ent = -sum((c / scm_evbusu_cmi_da_tot) * math.log2(c / scm_evbusu_cmi_da_tot) for c in scm_evbusu_cmi_da_hist if c > 0)
        return {
            "entity": "CmiDataTree",
            "bins": scm_evbusu_cmi_da_hist,
            "entropy": round(scm_evbusu_cmi_da_ent, 4),
        }

    def filter_cmi_data_tree_above_evbusu(self, min_scaled_score: float = 22.5) -> List[ScormEventBusSubscriberCmiDataTreeRecord]:
        """Return CmiDataTree records in event_bus_subscriber where scaled_score_evbusu >= threshold."""
        return [r for r in self._scm_evbusu_cmi_da_registry.values() if r.scaled_score_evbusu >= min_scaled_score]

    def export_cmi_data_tree_snapshot_evbusu(self) -> str:
        """Serialize CmiDataTree event_bus_subscriber registry state as JSON snapshot."""
        scm_evbusu_cmi_da_rows = [
            {
                "id": r.cmi_data_tree_id,
                "stage": r.scorm_evbusu_stage,
                "scaled_score": r.scaled_score_evbusu,
                "score": r.compute_cmi_data_tree_score_evbusu(),
            }
            for r in self._scm_evbusu_cmi_da_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "event_bus_subscriber", "entity": "CmiDataTree", "rows": scm_evbusu_cmi_da_rows}, indent=2)

@dataclass
class ScormEventBusSubscriberSequencingRuleRecord:
    """Domain Event Bus Subscriber record for SequencingRule in Scorm (SCM)."""
    sequencing_rule_id: str
    scorm_evbusu_stage: str = "COMPLETED"
    cmi_writes_evbusu: float = 6.5
    scm_evbusu_sequen_tags: List[str] = field(default_factory=lambda: ["SCM", "evbusu", "sequencing_rule"])
    scm_evbusu_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequencing_rule_score_evbusu(self, weight: float = 1.26) -> float:
        """Evaluate evbusu weighted cmi_writes score for SequencingRule."""
        scm_evbusu_sequen_raw = (self.cmi_writes_evbusu * weight) + 1.5
        scm_evbusu_sequen_clamped = max(5.0, min(140.0, scm_evbusu_sequen_raw))
        return round(scm_evbusu_sequen_clamped, 4)

    def validate_sequencing_rule_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SequencingRule event_bus_subscriber invariants and cmi_writes bounds [5.0, 140.0]."""
        scm_evbusu_sequen_issues: List[str] = []
        if not self.sequencing_rule_id:
            scm_evbusu_sequen_issues.append("SCM-evbusu-03: missing sequencing_rule_id")
        if self.cmi_writes_evbusu < 5.0 or self.cmi_writes_evbusu > 140.0:
            scm_evbusu_sequen_issues.append(f"SCM-evbusu-03: cmi_writes={self.cmi_writes_evbusu} outside [5.0, 140.0]")
        if self.scorm_evbusu_stage not in SCM_EVENT_BUS_SUBSCRIBER_STATES:
            scm_evbusu_sequen_issues.append(f"SCM-evbusu-03: invalid stage {self.scorm_evbusu_stage}")
        return len(scm_evbusu_sequen_issues) == 0, scm_evbusu_sequen_issues


class ScormEventBusSubscriberSequencingRuleProcessor:
    """Domain Event Bus Subscriber processor for SequencingRule within Scorm (SCM)."""

    SCM_SEQUENCING_RULE_LIMIT = 140
    SCM_SEQUENCING_RULE_FACTOR = 1.26

    def __init__(self):
        self._scm_evbusu_sequen_registry: Dict[str, ScormEventBusSubscriberSequencingRuleRecord] = {}
        self._scm_evbusu_sequen_audit: List[str] = []

    def upsert_sequencing_rule_evbusu(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ScormEventBusSubscriberSequencingRuleRecord:
        """Create or update SequencingRule record with cmi_writes in event_bus_subscriber."""
        scm_evbusu_sequen_rec = ScormEventBusSubscriberSequencingRuleRecord(
            sequencing_rule_id=rec_id,
            scorm_evbusu_stage=stage,
            cmi_writes_evbusu=float(value),
        )
        self._scm_evbusu_sequen_registry[rec_id] = scm_evbusu_sequen_rec
        self._scm_evbusu_sequen_audit.append(f"SCM:evbusu:SequencingRule:{rec_id}={value:.2f}")
        return scm_evbusu_sequen_rec

    def evaluate_sequencing_rule_cohort(self, scm_evbusu_sequen_samples: List[float]) -> Dict[str, Any]:
        """Compute SequencingRule cohort dispersion and z-score outlier count."""
        if not scm_evbusu_sequen_samples:
            return {"entity": "SequencingRule", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        scm_evbusu_sequen_scaled = [round((v * self.SCM_SEQUENCING_RULE_FACTOR) + 1.5, 4) for v in scm_evbusu_sequen_samples]
        scm_evbusu_sequen_n = len(scm_evbusu_sequen_scaled)
        scm_evbusu_sequen_mean = sum(scm_evbusu_sequen_scaled) / float(scm_evbusu_sequen_n)
        scm_evbusu_sequen_var = sum((x - scm_evbusu_sequen_mean) ** 2 for x in scm_evbusu_sequen_scaled) / float(scm_evbusu_sequen_n)
        scm_evbusu_sequen_std = math.sqrt(scm_evbusu_sequen_var) or 1e-6
        scm_evbusu_sequen_outliers = sum(1 for x in scm_evbusu_sequen_scaled if abs(x - scm_evbusu_sequen_mean) > 2.0 * scm_evbusu_sequen_std)
        return {
            "entity": "SequencingRule",
            "metric": "cmi_writes",
            "count": scm_evbusu_sequen_n,
            "mean": round(scm_evbusu_sequen_mean, 4),
            "std_dev": round(scm_evbusu_sequen_std, 4),
            "outliers": scm_evbusu_sequen_outliers,
        }

    def filter_sequencing_rule_above_evbusu(self, min_cmi_writes: float = 12.0) -> List[ScormEventBusSubscriberSequencingRuleRecord]:
        """Return SequencingRule records in event_bus_subscriber where cmi_writes_evbusu >= threshold."""
        return [r for r in self._scm_evbusu_sequen_registry.values() if r.cmi_writes_evbusu >= min_cmi_writes]

    def export_sequencing_rule_snapshot_evbusu(self) -> str:
        """Serialize SequencingRule event_bus_subscriber registry state as JSON snapshot."""
        scm_evbusu_sequen_rows = [
            {
                "id": r.sequencing_rule_id,
                "stage": r.scorm_evbusu_stage,
                "cmi_writes": r.cmi_writes_evbusu,
                "score": r.compute_sequencing_rule_score_evbusu(),
            }
            for r in self._scm_evbusu_sequen_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "event_bus_subscriber", "entity": "SequencingRule", "rows": scm_evbusu_sequen_rows}, indent=2)

@dataclass
class ScormEventBusSubscriberRollupClauseRecord:
    """Domain Event Bus Subscriber record for RollupClause in Scorm (SCM)."""
    rollup_clause_id: str
    scorm_evbusu_stage: str = "TERMINATED"
    rollup_weight_evbusu: float = 17.8
    scm_evbusu_rollup_tags: List[str] = field(default_factory=lambda: ["SCM", "evbusu", "rollup_clause"])
    scm_evbusu_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_clause_score_evbusu(self, weight: float = 1.43) -> float:
        """Evaluate evbusu weighted rollup_weight score for RollupClause."""
        scm_evbusu_rollup_raw = (self.rollup_weight_evbusu * weight) + 1.8
        scm_evbusu_rollup_clamped = max(16.0, min(169.0, scm_evbusu_rollup_raw))
        return round(scm_evbusu_rollup_clamped, 4)

    def validate_rollup_clause_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RollupClause event_bus_subscriber invariants and rollup_weight bounds [16.0, 169.0]."""
        scm_evbusu_rollup_issues: List[str] = []
        if not self.rollup_clause_id:
            scm_evbusu_rollup_issues.append("SCM-evbusu-04: missing rollup_clause_id")
        if self.rollup_weight_evbusu < 16.0 or self.rollup_weight_evbusu > 169.0:
            scm_evbusu_rollup_issues.append(f"SCM-evbusu-04: rollup_weight={self.rollup_weight_evbusu} outside [16.0, 169.0]")
        if self.scorm_evbusu_stage not in SCM_EVENT_BUS_SUBSCRIBER_STATES:
            scm_evbusu_rollup_issues.append(f"SCM-evbusu-04: invalid stage {self.scorm_evbusu_stage}")
        return len(scm_evbusu_rollup_issues) == 0, scm_evbusu_rollup_issues


class ScormEventBusSubscriberRollupClauseProcessor:
    """Domain Event Bus Subscriber processor for RollupClause within Scorm (SCM)."""

    SCM_ROLLUP_CLAUSE_LIMIT = 169
    SCM_ROLLUP_CLAUSE_FACTOR = 1.43

    def __init__(self):
        self._scm_evbusu_rollup_registry: Dict[str, ScormEventBusSubscriberRollupClauseRecord] = {}
        self._scm_evbusu_rollup_audit: List[str] = []

    def upsert_rollup_clause_evbusu(self, rec_id: str, value: float, stage: str = "TERMINATED") -> ScormEventBusSubscriberRollupClauseRecord:
        """Create or update RollupClause record with rollup_weight in event_bus_subscriber."""
        scm_evbusu_rollup_rec = ScormEventBusSubscriberRollupClauseRecord(
            rollup_clause_id=rec_id,
            scorm_evbusu_stage=stage,
            rollup_weight_evbusu=float(value),
        )
        self._scm_evbusu_rollup_registry[rec_id] = scm_evbusu_rollup_rec
        self._scm_evbusu_rollup_audit.append(f"SCM:evbusu:RollupClause:{rec_id}={value:.2f}")
        return scm_evbusu_rollup_rec

    def smooth_rollup_clause_series(self, scm_evbusu_rollup_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over RollupClause rollup_weight time series."""
        if not scm_evbusu_rollup_series:
            return {"entity": "RollupClause", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        scm_evbusu_rollup_ema = scm_evbusu_rollup_series[0] * self.SCM_ROLLUP_CLAUSE_FACTOR
        scm_evbusu_rollup_prev = scm_evbusu_rollup_ema
        for scm_evbusu_rollup_pt in scm_evbusu_rollup_series[1:]:
            scm_evbusu_rollup_prev = scm_evbusu_rollup_ema
            scm_evbusu_rollup_adj = (scm_evbusu_rollup_pt * self.SCM_ROLLUP_CLAUSE_FACTOR) + 1.8
            scm_evbusu_rollup_ema = (alpha * scm_evbusu_rollup_adj) + ((1.0 - alpha) * scm_evbusu_rollup_ema)
        return {
            "entity": "RollupClause",
            "metric": "rollup_weight",
            "ema": round(scm_evbusu_rollup_ema, 4),
            "slope": round(scm_evbusu_rollup_ema - scm_evbusu_rollup_prev, 4),
        }

    def filter_rollup_clause_above_evbusu(self, min_rollup_weight: float = 26.5) -> List[ScormEventBusSubscriberRollupClauseRecord]:
        """Return RollupClause records in event_bus_subscriber where rollup_weight_evbusu >= threshold."""
        return [r for r in self._scm_evbusu_rollup_registry.values() if r.rollup_weight_evbusu >= min_rollup_weight]

    def export_rollup_clause_snapshot_evbusu(self) -> str:
        """Serialize RollupClause event_bus_subscriber registry state as JSON snapshot."""
        scm_evbusu_rollup_rows = [
            {
                "id": r.rollup_clause_id,
                "stage": r.scorm_evbusu_stage,
                "rollup_weight": r.rollup_weight_evbusu,
                "score": r.compute_rollup_clause_score_evbusu(),
            }
            for r in self._scm_evbusu_rollup_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "event_bus_subscriber", "entity": "RollupClause", "rows": scm_evbusu_rollup_rows}, indent=2)

@dataclass
class ScormEventBusSubscriberRteSessionRecord:
    """Domain Event Bus Subscriber record for RteSession in Scorm (SCM)."""
    rte_session_id: str
    scorm_evbusu_stage: str = "INITIALIZED"
    session_sec_evbusu: float = 4.1
    scm_evbusu_rte_se_tags: List[str] = field(default_factory=lambda: ["SCM", "evbusu", "rte_session"])
    scm_evbusu_rte_se_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rte_session_score_evbusu(self, weight: float = 1.6) -> float:
        """Evaluate evbusu weighted session_sec score for RteSession."""
        scm_evbusu_rte_se_raw = (self.session_sec_evbusu * weight) + 2.1
        scm_evbusu_rte_se_clamped = max(2.0, min(198.0, scm_evbusu_rte_se_raw))
        return round(scm_evbusu_rte_se_clamped, 4)

    def validate_rte_session_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RteSession event_bus_subscriber invariants and session_sec bounds [2.0, 198.0]."""
        scm_evbusu_rte_se_issues: List[str] = []
        if not self.rte_session_id:
            scm_evbusu_rte_se_issues.append("SCM-evbusu-05: missing rte_session_id")
        if self.session_sec_evbusu < 2.0 or self.session_sec_evbusu > 198.0:
            scm_evbusu_rte_se_issues.append(f"SCM-evbusu-05: session_sec={self.session_sec_evbusu} outside [2.0, 198.0]")
        if self.scorm_evbusu_stage not in SCM_EVENT_BUS_SUBSCRIBER_STATES:
            scm_evbusu_rte_se_issues.append(f"SCM-evbusu-05: invalid stage {self.scorm_evbusu_stage}")
        return len(scm_evbusu_rte_se_issues) == 0, scm_evbusu_rte_se_issues


class ScormEventBusSubscriberRteSessionProcessor:
    """Domain Event Bus Subscriber processor for RteSession within Scorm (SCM)."""

    SCM_RTE_SESSION_LIMIT = 198
    SCM_RTE_SESSION_FACTOR = 1.6

    def __init__(self):
        self._scm_evbusu_rte_se_registry: Dict[str, ScormEventBusSubscriberRteSessionRecord] = {}
        self._scm_evbusu_rte_se_audit: List[str] = []

    def upsert_rte_session_evbusu(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormEventBusSubscriberRteSessionRecord:
        """Create or update RteSession record with session_sec in event_bus_subscriber."""
        scm_evbusu_rte_se_rec = ScormEventBusSubscriberRteSessionRecord(
            rte_session_id=rec_id,
            scorm_evbusu_stage=stage,
            session_sec_evbusu=float(value),
        )
        self._scm_evbusu_rte_se_registry[rec_id] = scm_evbusu_rte_se_rec
        self._scm_evbusu_rte_se_audit.append(f"SCM:evbusu:RteSession:{rec_id}={value:.2f}")
        return scm_evbusu_rte_se_rec

    def quantiles_rte_session_band(self, scm_evbusu_rte_se_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RteSession session_sec."""
        if not scm_evbusu_rte_se_values:
            return {"entity": "RteSession", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        scm_evbusu_rte_se_sorted = sorted(round(v * self.SCM_RTE_SESSION_FACTOR + 2.1, 4) for v in scm_evbusu_rte_se_values)
        scm_evbusu_rte_se_k = len(scm_evbusu_rte_se_sorted) - 1
        scm_evbusu_rte_se_p25 = scm_evbusu_rte_se_sorted[int(0.25 * scm_evbusu_rte_se_k)]
        scm_evbusu_rte_se_p50 = scm_evbusu_rte_se_sorted[int(0.50 * scm_evbusu_rte_se_k)]
        scm_evbusu_rte_se_p90 = scm_evbusu_rte_se_sorted[int(0.90 * scm_evbusu_rte_se_k)]
        return {
            "entity": "RteSession",
            "metric": "session_sec",
            "p25": scm_evbusu_rte_se_p25,
            "p50": scm_evbusu_rte_se_p50,
            "p90": scm_evbusu_rte_se_p90,
        }

    def filter_rte_session_above_evbusu(self, min_session_sec: float = 16.0) -> List[ScormEventBusSubscriberRteSessionRecord]:
        """Return RteSession records in event_bus_subscriber where session_sec_evbusu >= threshold."""
        return [r for r in self._scm_evbusu_rte_se_registry.values() if r.session_sec_evbusu >= min_session_sec]

    def export_rte_session_snapshot_evbusu(self) -> str:
        """Serialize RteSession event_bus_subscriber registry state as JSON snapshot."""
        scm_evbusu_rte_se_rows = [
            {
                "id": r.rte_session_id,
                "stage": r.scorm_evbusu_stage,
                "session_sec": r.session_sec_evbusu,
                "score": r.compute_rte_session_score_evbusu(),
            }
            for r in self._scm_evbusu_rte_se_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "event_bus_subscriber", "entity": "RteSession", "rows": scm_evbusu_rte_se_rows}, indent=2)

@dataclass
class ScormEventBusSubscriberObjectiveMapRecord:
    """Domain Event Bus Subscriber record for ObjectiveMap in Scorm (SCM)."""
    objective_map_id: str
    scorm_evbusu_stage: str = "BROWSED"
    scaled_score_evbusu: float = 15.4
    scm_evbusu_object_tags: List[str] = field(default_factory=lambda: ["SCM", "evbusu", "objective_map"])
    scm_evbusu_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_evbusu(self, weight: float = 1.77) -> float:
        """Evaluate evbusu weighted scaled_score score for ObjectiveMap."""
        scm_evbusu_object_raw = (self.scaled_score_evbusu * weight) + 2.4
        scm_evbusu_object_clamped = max(13.0, min(77.0, scm_evbusu_object_raw))
        return round(scm_evbusu_object_clamped, 4)

    def validate_objective_map_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap event_bus_subscriber invariants and scaled_score bounds [13.0, 77.0]."""
        scm_evbusu_object_issues: List[str] = []
        if not self.objective_map_id:
            scm_evbusu_object_issues.append("SCM-evbusu-06: missing objective_map_id")
        if self.scaled_score_evbusu < 13.0 or self.scaled_score_evbusu > 77.0:
            scm_evbusu_object_issues.append(f"SCM-evbusu-06: scaled_score={self.scaled_score_evbusu} outside [13.0, 77.0]")
        if self.scorm_evbusu_stage not in SCM_EVENT_BUS_SUBSCRIBER_STATES:
            scm_evbusu_object_issues.append(f"SCM-evbusu-06: invalid stage {self.scorm_evbusu_stage}")
        return len(scm_evbusu_object_issues) == 0, scm_evbusu_object_issues


class ScormEventBusSubscriberObjectiveMapProcessor:
    """Domain Event Bus Subscriber processor for ObjectiveMap within Scorm (SCM)."""

    SCM_OBJECTIVE_MAP_LIMIT = 77
    SCM_OBJECTIVE_MAP_FACTOR = 1.77

    def __init__(self):
        self._scm_evbusu_object_registry: Dict[str, ScormEventBusSubscriberObjectiveMapRecord] = {}
        self._scm_evbusu_object_audit: List[str] = []

    def upsert_objective_map_evbusu(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormEventBusSubscriberObjectiveMapRecord:
        """Create or update ObjectiveMap record with scaled_score in event_bus_subscriber."""
        scm_evbusu_object_rec = ScormEventBusSubscriberObjectiveMapRecord(
            objective_map_id=rec_id,
            scorm_evbusu_stage=stage,
            scaled_score_evbusu=float(value),
        )
        self._scm_evbusu_object_registry[rec_id] = scm_evbusu_object_rec
        self._scm_evbusu_object_audit.append(f"SCM:evbusu:ObjectiveMap:{rec_id}={value:.2f}")
        return scm_evbusu_object_rec

    def audit_objective_map_drift(self, scm_evbusu_object_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ObjectiveMap threshold drift and integrity digest."""
        scm_evbusu_object_breaches = [x for x in scm_evbusu_object_obs if x < 13.0 or x > 77.0]
        scm_evbusu_object_digest_src = f"SCM:evbusu:ObjectiveMap:{len(scm_evbusu_object_obs)}:{len(scm_evbusu_object_breaches)}"
        scm_evbusu_object_digest = hashlib.sha256(scm_evbusu_object_digest_src.encode("utf-8")).hexdigest()[:16]
        scm_evbusu_object_ratio = round(len(scm_evbusu_object_breaches) / float(len(scm_evbusu_object_obs)), 4) if scm_evbusu_object_obs else 0.0
        return {
            "entity": "ObjectiveMap",
            "total": len(scm_evbusu_object_obs),
            "breaches": len(scm_evbusu_object_breaches),
            "breach_ratio": scm_evbusu_object_ratio,
            "digest": scm_evbusu_object_digest,
        }

    def filter_objective_map_above_evbusu(self, min_scaled_score: float = 30.5) -> List[ScormEventBusSubscriberObjectiveMapRecord]:
        """Return ObjectiveMap records in event_bus_subscriber where scaled_score_evbusu >= threshold."""
        return [r for r in self._scm_evbusu_object_registry.values() if r.scaled_score_evbusu >= min_scaled_score]

    def export_objective_map_snapshot_evbusu(self) -> str:
        """Serialize ObjectiveMap event_bus_subscriber registry state as JSON snapshot."""
        scm_evbusu_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.scorm_evbusu_stage,
                "scaled_score": r.scaled_score_evbusu,
                "score": r.compute_objective_map_score_evbusu(),
            }
            for r in self._scm_evbusu_object_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "event_bus_subscriber", "entity": "ObjectiveMap", "rows": scm_evbusu_object_rows}, indent=2)
