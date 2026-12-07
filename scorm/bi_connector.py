"""Enterprise LMS Scorm: Business Intelligence Data Connector.

Domain Code: SCM | Module: scorm.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for ScoManifest, CmiDataTree, and SequencingRule.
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

SCM_BI_CONNECTOR_VERSION = "2.6.7"
SCM_BI_CONNECTOR_SEED = 437
SCM_BI_CONNECTOR_STATES = ('INITIALIZED', 'BROWSED', 'COMPLETED', 'TERMINATED')
SCM_BI_CONNECTOR_METRICS = ('session_sec', 'scaled_score', 'cmi_writes', 'rollup_weight')


@dataclass
class ScormBiConnectorDescriptor:
    """Typed descriptor for Scorm ScoManifest (SCM)."""
    scorm_uid: str = field(default_factory=lambda: f"SCM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScoManifest"
    lifecycle_state: str = "INITIALIZED"
    session_sec: float = 0.62
    scaled_score: float = 1.85
    cmi_writes: float = 87.0
    rollup_weight: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["scorm", "scm", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_scm(self) -> str:
        """Generate deterministic SHA-256 signature for ScoManifest."""
        raw_str = f"{self.scorm_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.session_sec:.4f}|scm_bi_connector_437"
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

class ScormBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Scorm (SCM)."""

    def __init__(self, capacity: int = 137):
        self.capacity = capacity
        self._scorm_bi_connector_items: Dict[str, ScormBiConnectorDescriptor] = {}
        self._scorm_bi_connector_events: List[str] = []

    def register_sco_manifest_scm(self, item: ScormBiConnectorDescriptor) -> ScormBiConnectorDescriptor:
        """Register ScoManifest descriptor inside Scorm bi_connector."""
        uid = item.scorm_uid
        self._scorm_bi_connector_items[uid] = item
        self._scorm_bi_connector_events.append(f"SCM:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_cmi_data_tree_scm(self) -> Dict[str, Any]:
        """Summarize session_sec and scaled_score across registered CmiDataTree records."""
        items = list(self._scorm_bi_connector_items.values())
        if not items:
            return {"domain": "scorm", "archetype": "bi_connector", "count": 0, "session_sec_avg": 0.0}
        avg_m0 = sum(getattr(it, "session_sec", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scaled_score", 0.0) for it in items) / len(items)
        return {
            "domain": "scorm",
            "archetype": "bi_connector",
            "count": len(items),
            "session_sec_avg": round(avg_m0, 4),
            "scaled_score_avg": round(avg_m1, 4),
        }

@dataclass
class ScormBiConnectorScoManifestRecord:
    """Business Intelligence Data Connector record for ScoManifest in Scorm (SCM)."""
    sco_manifest_id: str
    scorm_bico_stage: str = "INITIALIZED"
    session_sec_bico: float = 17.2
    scm_bico_sco_ma_tags: List[str] = field(default_factory=lambda: ["SCM", "bico", "sco_manifest"])
    scm_bico_sco_ma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sco_manifest_score_bico(self, weight: float = 1.12) -> float:
        """Evaluate bico weighted session_sec score for ScoManifest."""
        scm_bico_sco_ma_raw = (self.session_sec_bico * weight) + 4.2
        scm_bico_sco_ma_clamped = max(13.0, min(187.0, scm_bico_sco_ma_raw))
        return round(scm_bico_sco_ma_clamped, 4)

    def validate_sco_manifest_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ScoManifest bi_connector invariants and session_sec bounds [13.0, 187.0]."""
        scm_bico_sco_ma_issues: List[str] = []
        if not self.sco_manifest_id:
            scm_bico_sco_ma_issues.append("SCM-bico-01: missing sco_manifest_id")
        if self.session_sec_bico < 13.0 or self.session_sec_bico > 187.0:
            scm_bico_sco_ma_issues.append(f"SCM-bico-01: session_sec={self.session_sec_bico} outside [13.0, 187.0]")
        if self.scorm_bico_stage not in SCM_BI_CONNECTOR_STATES:
            scm_bico_sco_ma_issues.append(f"SCM-bico-01: invalid stage {self.scorm_bico_stage}")
        return len(scm_bico_sco_ma_issues) == 0, scm_bico_sco_ma_issues


class ScormBiConnectorScoManifestProcessor:
    """Business Intelligence Data Connector processor for ScoManifest within Scorm (SCM)."""

    SCM_SCO_MANIFEST_LIMIT = 187
    SCM_SCO_MANIFEST_FACTOR = 1.12

    def __init__(self):
        self._scm_bico_sco_ma_registry: Dict[str, ScormBiConnectorScoManifestRecord] = {}
        self._scm_bico_sco_ma_audit: List[str] = []

    def upsert_sco_manifest_bico(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormBiConnectorScoManifestRecord:
        """Create or update ScoManifest record with session_sec in bi_connector."""
        scm_bico_sco_ma_rec = ScormBiConnectorScoManifestRecord(
            sco_manifest_id=rec_id,
            scorm_bico_stage=stage,
            session_sec_bico=float(value),
        )
        self._scm_bico_sco_ma_registry[rec_id] = scm_bico_sco_ma_rec
        self._scm_bico_sco_ma_audit.append(f"SCM:bico:ScoManifest:{rec_id}={value:.2f}")
        return scm_bico_sco_ma_rec

    def audit_sco_manifest_drift(self, scm_bico_sco_ma_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ScoManifest threshold drift and integrity digest."""
        scm_bico_sco_ma_breaches = [x for x in scm_bico_sco_ma_obs if x < 13.0 or x > 187.0]
        scm_bico_sco_ma_digest_src = f"SCM:bico:ScoManifest:{len(scm_bico_sco_ma_obs)}:{len(scm_bico_sco_ma_breaches)}"
        scm_bico_sco_ma_digest = hashlib.sha256(scm_bico_sco_ma_digest_src.encode("utf-8")).hexdigest()[:16]
        scm_bico_sco_ma_ratio = round(len(scm_bico_sco_ma_breaches) / float(len(scm_bico_sco_ma_obs)), 4) if scm_bico_sco_ma_obs else 0.0
        return {
            "entity": "ScoManifest",
            "total": len(scm_bico_sco_ma_obs),
            "breaches": len(scm_bico_sco_ma_breaches),
            "breach_ratio": scm_bico_sco_ma_ratio,
            "digest": scm_bico_sco_ma_digest,
        }

    def filter_sco_manifest_above_bico(self, min_session_sec: float = 13.0) -> List[ScormBiConnectorScoManifestRecord]:
        """Return ScoManifest records in bi_connector where session_sec_bico >= threshold."""
        return [r for r in self._scm_bico_sco_ma_registry.values() if r.session_sec_bico >= min_session_sec]

    def export_sco_manifest_snapshot_bico(self) -> str:
        """Serialize ScoManifest bi_connector registry state as JSON snapshot."""
        scm_bico_sco_ma_rows = [
            {
                "id": r.sco_manifest_id,
                "stage": r.scorm_bico_stage,
                "session_sec": r.session_sec_bico,
                "score": r.compute_sco_manifest_score_bico(),
            }
            for r in self._scm_bico_sco_ma_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "bi_connector", "entity": "ScoManifest", "rows": scm_bico_sco_ma_rows}, indent=2)

@dataclass
class ScormBiConnectorCmiDataTreeRecord:
    """Business Intelligence Data Connector record for CmiDataTree in Scorm (SCM)."""
    cmi_data_tree_id: str
    scorm_bico_stage: str = "BROWSED"
    scaled_score_bico: float = 24.9
    scm_bico_cmi_da_tags: List[str] = field(default_factory=lambda: ["SCM", "bico", "cmi_data_tree"])
    scm_bico_cmi_da_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cmi_data_tree_score_bico(self, weight: float = 1.29) -> float:
        """Evaluate bico weighted scaled_score score for CmiDataTree."""
        scm_bico_cmi_da_raw = (self.scaled_score_bico * weight) + 0.9
        scm_bico_cmi_da_clamped = max(24.0, min(66.0, scm_bico_cmi_da_raw))
        return round(scm_bico_cmi_da_clamped, 4)

    def validate_cmi_data_tree_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CmiDataTree bi_connector invariants and scaled_score bounds [24.0, 66.0]."""
        scm_bico_cmi_da_issues: List[str] = []
        if not self.cmi_data_tree_id:
            scm_bico_cmi_da_issues.append("SCM-bico-02: missing cmi_data_tree_id")
        if self.scaled_score_bico < 24.0 or self.scaled_score_bico > 66.0:
            scm_bico_cmi_da_issues.append(f"SCM-bico-02: scaled_score={self.scaled_score_bico} outside [24.0, 66.0]")
        if self.scorm_bico_stage not in SCM_BI_CONNECTOR_STATES:
            scm_bico_cmi_da_issues.append(f"SCM-bico-02: invalid stage {self.scorm_bico_stage}")
        return len(scm_bico_cmi_da_issues) == 0, scm_bico_cmi_da_issues


class ScormBiConnectorCmiDataTreeProcessor:
    """Business Intelligence Data Connector processor for CmiDataTree within Scorm (SCM)."""

    SCM_CMI_DATA_TREE_LIMIT = 66
    SCM_CMI_DATA_TREE_FACTOR = 1.29

    def __init__(self):
        self._scm_bico_cmi_da_registry: Dict[str, ScormBiConnectorCmiDataTreeRecord] = {}
        self._scm_bico_cmi_da_audit: List[str] = []

    def upsert_cmi_data_tree_bico(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormBiConnectorCmiDataTreeRecord:
        """Create or update CmiDataTree record with scaled_score in bi_connector."""
        scm_bico_cmi_da_rec = ScormBiConnectorCmiDataTreeRecord(
            cmi_data_tree_id=rec_id,
            scorm_bico_stage=stage,
            scaled_score_bico=float(value),
        )
        self._scm_bico_cmi_da_registry[rec_id] = scm_bico_cmi_da_rec
        self._scm_bico_cmi_da_audit.append(f"SCM:bico:CmiDataTree:{rec_id}={value:.2f}")
        return scm_bico_cmi_da_rec

    def entropy_cmi_data_tree_buckets(self, scm_bico_cmi_da_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CmiDataTree."""
        if not scm_bico_cmi_da_points:
            return {"entity": "CmiDataTree", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        scm_bico_cmi_da_lo, scm_bico_cmi_da_hi = min(scm_bico_cmi_da_points), max(scm_bico_cmi_da_points)
        scm_bico_cmi_da_span = (scm_bico_cmi_da_hi - scm_bico_cmi_da_lo) or 1.0
        scm_bico_cmi_da_hist = [0] * bins
        for scm_bico_cmi_da_p in scm_bico_cmi_da_points:
            scm_bico_cmi_da_bi = min(bins - 1, int(((scm_bico_cmi_da_p - scm_bico_cmi_da_lo) / scm_bico_cmi_da_span) * bins))
            scm_bico_cmi_da_hist[scm_bico_cmi_da_bi] += 1
        scm_bico_cmi_da_tot = float(len(scm_bico_cmi_da_points))
        scm_bico_cmi_da_ent = -sum((c / scm_bico_cmi_da_tot) * math.log2(c / scm_bico_cmi_da_tot) for c in scm_bico_cmi_da_hist if c > 0)
        return {
            "entity": "CmiDataTree",
            "bins": scm_bico_cmi_da_hist,
            "entropy": round(scm_bico_cmi_da_ent, 4),
        }

    def filter_cmi_data_tree_above_bico(self, min_scaled_score: float = 27.5) -> List[ScormBiConnectorCmiDataTreeRecord]:
        """Return CmiDataTree records in bi_connector where scaled_score_bico >= threshold."""
        return [r for r in self._scm_bico_cmi_da_registry.values() if r.scaled_score_bico >= min_scaled_score]

    def export_cmi_data_tree_snapshot_bico(self) -> str:
        """Serialize CmiDataTree bi_connector registry state as JSON snapshot."""
        scm_bico_cmi_da_rows = [
            {
                "id": r.cmi_data_tree_id,
                "stage": r.scorm_bico_stage,
                "scaled_score": r.scaled_score_bico,
                "score": r.compute_cmi_data_tree_score_bico(),
            }
            for r in self._scm_bico_cmi_da_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "bi_connector", "entity": "CmiDataTree", "rows": scm_bico_cmi_da_rows}, indent=2)

@dataclass
class ScormBiConnectorSequencingRuleRecord:
    """Business Intelligence Data Connector record for SequencingRule in Scorm (SCM)."""
    sequencing_rule_id: str
    scorm_bico_stage: str = "COMPLETED"
    cmi_writes_bico: float = 12.3
    scm_bico_sequen_tags: List[str] = field(default_factory=lambda: ["SCM", "bico", "sequencing_rule"])
    scm_bico_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequencing_rule_score_bico(self, weight: float = 1.46) -> float:
        """Evaluate bico weighted cmi_writes score for SequencingRule."""
        scm_bico_sequen_raw = (self.cmi_writes_bico * weight) + 2.3
        scm_bico_sequen_clamped = max(10.0, min(95.0, scm_bico_sequen_raw))
        return round(scm_bico_sequen_clamped, 4)

    def validate_sequencing_rule_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SequencingRule bi_connector invariants and cmi_writes bounds [10.0, 95.0]."""
        scm_bico_sequen_issues: List[str] = []
        if not self.sequencing_rule_id:
            scm_bico_sequen_issues.append("SCM-bico-03: missing sequencing_rule_id")
        if self.cmi_writes_bico < 10.0 or self.cmi_writes_bico > 95.0:
            scm_bico_sequen_issues.append(f"SCM-bico-03: cmi_writes={self.cmi_writes_bico} outside [10.0, 95.0]")
        if self.scorm_bico_stage not in SCM_BI_CONNECTOR_STATES:
            scm_bico_sequen_issues.append(f"SCM-bico-03: invalid stage {self.scorm_bico_stage}")
        return len(scm_bico_sequen_issues) == 0, scm_bico_sequen_issues


class ScormBiConnectorSequencingRuleProcessor:
    """Business Intelligence Data Connector processor for SequencingRule within Scorm (SCM)."""

    SCM_SEQUENCING_RULE_LIMIT = 95
    SCM_SEQUENCING_RULE_FACTOR = 1.46

    def __init__(self):
        self._scm_bico_sequen_registry: Dict[str, ScormBiConnectorSequencingRuleRecord] = {}
        self._scm_bico_sequen_audit: List[str] = []

    def upsert_sequencing_rule_bico(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ScormBiConnectorSequencingRuleRecord:
        """Create or update SequencingRule record with cmi_writes in bi_connector."""
        scm_bico_sequen_rec = ScormBiConnectorSequencingRuleRecord(
            sequencing_rule_id=rec_id,
            scorm_bico_stage=stage,
            cmi_writes_bico=float(value),
        )
        self._scm_bico_sequen_registry[rec_id] = scm_bico_sequen_rec
        self._scm_bico_sequen_audit.append(f"SCM:bico:SequencingRule:{rec_id}={value:.2f}")
        return scm_bico_sequen_rec

    def evaluate_sequencing_rule_cohort(self, scm_bico_sequen_samples: List[float]) -> Dict[str, Any]:
        """Compute SequencingRule cohort dispersion and z-score outlier count."""
        if not scm_bico_sequen_samples:
            return {"entity": "SequencingRule", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        scm_bico_sequen_scaled = [round((v * self.SCM_SEQUENCING_RULE_FACTOR) + 2.3, 4) for v in scm_bico_sequen_samples]
        scm_bico_sequen_n = len(scm_bico_sequen_scaled)
        scm_bico_sequen_mean = sum(scm_bico_sequen_scaled) / float(scm_bico_sequen_n)
        scm_bico_sequen_var = sum((x - scm_bico_sequen_mean) ** 2 for x in scm_bico_sequen_scaled) / float(scm_bico_sequen_n)
        scm_bico_sequen_std = math.sqrt(scm_bico_sequen_var) or 1e-6
        scm_bico_sequen_outliers = sum(1 for x in scm_bico_sequen_scaled if abs(x - scm_bico_sequen_mean) > 2.0 * scm_bico_sequen_std)
        return {
            "entity": "SequencingRule",
            "metric": "cmi_writes",
            "count": scm_bico_sequen_n,
            "mean": round(scm_bico_sequen_mean, 4),
            "std_dev": round(scm_bico_sequen_std, 4),
            "outliers": scm_bico_sequen_outliers,
        }

    def filter_sequencing_rule_above_bico(self, min_cmi_writes: float = 17.0) -> List[ScormBiConnectorSequencingRuleRecord]:
        """Return SequencingRule records in bi_connector where cmi_writes_bico >= threshold."""
        return [r for r in self._scm_bico_sequen_registry.values() if r.cmi_writes_bico >= min_cmi_writes]

    def export_sequencing_rule_snapshot_bico(self) -> str:
        """Serialize SequencingRule bi_connector registry state as JSON snapshot."""
        scm_bico_sequen_rows = [
            {
                "id": r.sequencing_rule_id,
                "stage": r.scorm_bico_stage,
                "cmi_writes": r.cmi_writes_bico,
                "score": r.compute_sequencing_rule_score_bico(),
            }
            for r in self._scm_bico_sequen_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "bi_connector", "entity": "SequencingRule", "rows": scm_bico_sequen_rows}, indent=2)

@dataclass
class ScormBiConnectorRollupClauseRecord:
    """Business Intelligence Data Connector record for RollupClause in Scorm (SCM)."""
    rollup_clause_id: str
    scorm_bico_stage: str = "TERMINATED"
    rollup_weight_bico: float = 24.7
    scm_bico_rollup_tags: List[str] = field(default_factory=lambda: ["SCM", "bico", "rollup_clause"])
    scm_bico_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_clause_score_bico(self, weight: float = 1.63) -> float:
        """Evaluate bico weighted rollup_weight score for RollupClause."""
        scm_bico_rollup_raw = (self.rollup_weight_bico * weight) + 3.7
        scm_bico_rollup_clamped = max(21.0, min(124.0, scm_bico_rollup_raw))
        return round(scm_bico_rollup_clamped, 4)

    def validate_rollup_clause_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RollupClause bi_connector invariants and rollup_weight bounds [21.0, 124.0]."""
        scm_bico_rollup_issues: List[str] = []
        if not self.rollup_clause_id:
            scm_bico_rollup_issues.append("SCM-bico-04: missing rollup_clause_id")
        if self.rollup_weight_bico < 21.0 or self.rollup_weight_bico > 124.0:
            scm_bico_rollup_issues.append(f"SCM-bico-04: rollup_weight={self.rollup_weight_bico} outside [21.0, 124.0]")
        if self.scorm_bico_stage not in SCM_BI_CONNECTOR_STATES:
            scm_bico_rollup_issues.append(f"SCM-bico-04: invalid stage {self.scorm_bico_stage}")
        return len(scm_bico_rollup_issues) == 0, scm_bico_rollup_issues


class ScormBiConnectorRollupClauseProcessor:
    """Business Intelligence Data Connector processor for RollupClause within Scorm (SCM)."""

    SCM_ROLLUP_CLAUSE_LIMIT = 124
    SCM_ROLLUP_CLAUSE_FACTOR = 1.63

    def __init__(self):
        self._scm_bico_rollup_registry: Dict[str, ScormBiConnectorRollupClauseRecord] = {}
        self._scm_bico_rollup_audit: List[str] = []

    def upsert_rollup_clause_bico(self, rec_id: str, value: float, stage: str = "TERMINATED") -> ScormBiConnectorRollupClauseRecord:
        """Create or update RollupClause record with rollup_weight in bi_connector."""
        scm_bico_rollup_rec = ScormBiConnectorRollupClauseRecord(
            rollup_clause_id=rec_id,
            scorm_bico_stage=stage,
            rollup_weight_bico=float(value),
        )
        self._scm_bico_rollup_registry[rec_id] = scm_bico_rollup_rec
        self._scm_bico_rollup_audit.append(f"SCM:bico:RollupClause:{rec_id}={value:.2f}")
        return scm_bico_rollup_rec

    def smooth_rollup_clause_series(self, scm_bico_rollup_series: List[float], alpha: float = 0.35) -> Dict[str, Any]:
        """Apply exponential smoothing over RollupClause rollup_weight time series."""
        if not scm_bico_rollup_series:
            return {"entity": "RollupClause", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        scm_bico_rollup_ema = scm_bico_rollup_series[0] * self.SCM_ROLLUP_CLAUSE_FACTOR
        scm_bico_rollup_prev = scm_bico_rollup_ema
        for scm_bico_rollup_pt in scm_bico_rollup_series[1:]:
            scm_bico_rollup_prev = scm_bico_rollup_ema
            scm_bico_rollup_adj = (scm_bico_rollup_pt * self.SCM_ROLLUP_CLAUSE_FACTOR) + 3.7
            scm_bico_rollup_ema = (alpha * scm_bico_rollup_adj) + ((1.0 - alpha) * scm_bico_rollup_ema)
        return {
            "entity": "RollupClause",
            "metric": "rollup_weight",
            "ema": round(scm_bico_rollup_ema, 4),
            "slope": round(scm_bico_rollup_ema - scm_bico_rollup_prev, 4),
        }

    def filter_rollup_clause_above_bico(self, min_rollup_weight: float = 31.5) -> List[ScormBiConnectorRollupClauseRecord]:
        """Return RollupClause records in bi_connector where rollup_weight_bico >= threshold."""
        return [r for r in self._scm_bico_rollup_registry.values() if r.rollup_weight_bico >= min_rollup_weight]

    def export_rollup_clause_snapshot_bico(self) -> str:
        """Serialize RollupClause bi_connector registry state as JSON snapshot."""
        scm_bico_rollup_rows = [
            {
                "id": r.rollup_clause_id,
                "stage": r.scorm_bico_stage,
                "rollup_weight": r.rollup_weight_bico,
                "score": r.compute_rollup_clause_score_bico(),
            }
            for r in self._scm_bico_rollup_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "bi_connector", "entity": "RollupClause", "rows": scm_bico_rollup_rows}, indent=2)

@dataclass
class ScormBiConnectorRteSessionRecord:
    """Business Intelligence Data Connector record for RteSession in Scorm (SCM)."""
    rte_session_id: str
    scorm_bico_stage: str = "INITIALIZED"
    session_sec_bico: float = 7.4
    scm_bico_rte_se_tags: List[str] = field(default_factory=lambda: ["SCM", "bico", "rte_session"])
    scm_bico_rte_se_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rte_session_score_bico(self, weight: float = 1.8) -> float:
        """Evaluate bico weighted session_sec score for RteSession."""
        scm_bico_rte_se_raw = (self.session_sec_bico * weight) + 0.4
        scm_bico_rte_se_clamped = max(7.0, min(153.0, scm_bico_rte_se_raw))
        return round(scm_bico_rte_se_clamped, 4)

    def validate_rte_session_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RteSession bi_connector invariants and session_sec bounds [7.0, 153.0]."""
        scm_bico_rte_se_issues: List[str] = []
        if not self.rte_session_id:
            scm_bico_rte_se_issues.append("SCM-bico-05: missing rte_session_id")
        if self.session_sec_bico < 7.0 or self.session_sec_bico > 153.0:
            scm_bico_rte_se_issues.append(f"SCM-bico-05: session_sec={self.session_sec_bico} outside [7.0, 153.0]")
        if self.scorm_bico_stage not in SCM_BI_CONNECTOR_STATES:
            scm_bico_rte_se_issues.append(f"SCM-bico-05: invalid stage {self.scorm_bico_stage}")
        return len(scm_bico_rte_se_issues) == 0, scm_bico_rte_se_issues


class ScormBiConnectorRteSessionProcessor:
    """Business Intelligence Data Connector processor for RteSession within Scorm (SCM)."""

    SCM_RTE_SESSION_LIMIT = 153
    SCM_RTE_SESSION_FACTOR = 1.8

    def __init__(self):
        self._scm_bico_rte_se_registry: Dict[str, ScormBiConnectorRteSessionRecord] = {}
        self._scm_bico_rte_se_audit: List[str] = []

    def upsert_rte_session_bico(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormBiConnectorRteSessionRecord:
        """Create or update RteSession record with session_sec in bi_connector."""
        scm_bico_rte_se_rec = ScormBiConnectorRteSessionRecord(
            rte_session_id=rec_id,
            scorm_bico_stage=stage,
            session_sec_bico=float(value),
        )
        self._scm_bico_rte_se_registry[rec_id] = scm_bico_rte_se_rec
        self._scm_bico_rte_se_audit.append(f"SCM:bico:RteSession:{rec_id}={value:.2f}")
        return scm_bico_rte_se_rec

    def quantiles_rte_session_band(self, scm_bico_rte_se_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RteSession session_sec."""
        if not scm_bico_rte_se_values:
            return {"entity": "RteSession", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        scm_bico_rte_se_sorted = sorted(round(v * self.SCM_RTE_SESSION_FACTOR + 0.4, 4) for v in scm_bico_rte_se_values)
        scm_bico_rte_se_k = len(scm_bico_rte_se_sorted) - 1
        scm_bico_rte_se_p25 = scm_bico_rte_se_sorted[int(0.25 * scm_bico_rte_se_k)]
        scm_bico_rte_se_p50 = scm_bico_rte_se_sorted[int(0.50 * scm_bico_rte_se_k)]
        scm_bico_rte_se_p90 = scm_bico_rte_se_sorted[int(0.90 * scm_bico_rte_se_k)]
        return {
            "entity": "RteSession",
            "metric": "session_sec",
            "p25": scm_bico_rte_se_p25,
            "p50": scm_bico_rte_se_p50,
            "p90": scm_bico_rte_se_p90,
        }

    def filter_rte_session_above_bico(self, min_session_sec: float = 21.0) -> List[ScormBiConnectorRteSessionRecord]:
        """Return RteSession records in bi_connector where session_sec_bico >= threshold."""
        return [r for r in self._scm_bico_rte_se_registry.values() if r.session_sec_bico >= min_session_sec]

    def export_rte_session_snapshot_bico(self) -> str:
        """Serialize RteSession bi_connector registry state as JSON snapshot."""
        scm_bico_rte_se_rows = [
            {
                "id": r.rte_session_id,
                "stage": r.scorm_bico_stage,
                "session_sec": r.session_sec_bico,
                "score": r.compute_rte_session_score_bico(),
            }
            for r in self._scm_bico_rte_se_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "bi_connector", "entity": "RteSession", "rows": scm_bico_rte_se_rows}, indent=2)

@dataclass
class ScormBiConnectorObjectiveMapRecord:
    """Business Intelligence Data Connector record for ObjectiveMap in Scorm (SCM)."""
    objective_map_id: str
    scorm_bico_stage: str = "BROWSED"
    scaled_score_bico: float = 19.8
    scm_bico_object_tags: List[str] = field(default_factory=lambda: ["SCM", "bico", "objective_map"])
    scm_bico_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_bico(self, weight: float = 1.12) -> float:
        """Evaluate bico weighted scaled_score score for ObjectiveMap."""
        scm_bico_object_raw = (self.scaled_score_bico * weight) + 1.8
        scm_bico_object_clamped = max(18.0, min(182.0, scm_bico_object_raw))
        return round(scm_bico_object_clamped, 4)

    def validate_objective_map_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap bi_connector invariants and scaled_score bounds [18.0, 182.0]."""
        scm_bico_object_issues: List[str] = []
        if not self.objective_map_id:
            scm_bico_object_issues.append("SCM-bico-06: missing objective_map_id")
        if self.scaled_score_bico < 18.0 or self.scaled_score_bico > 182.0:
            scm_bico_object_issues.append(f"SCM-bico-06: scaled_score={self.scaled_score_bico} outside [18.0, 182.0]")
        if self.scorm_bico_stage not in SCM_BI_CONNECTOR_STATES:
            scm_bico_object_issues.append(f"SCM-bico-06: invalid stage {self.scorm_bico_stage}")
        return len(scm_bico_object_issues) == 0, scm_bico_object_issues


class ScormBiConnectorObjectiveMapProcessor:
    """Business Intelligence Data Connector processor for ObjectiveMap within Scorm (SCM)."""

    SCM_OBJECTIVE_MAP_LIMIT = 182
    SCM_OBJECTIVE_MAP_FACTOR = 1.12

    def __init__(self):
        self._scm_bico_object_registry: Dict[str, ScormBiConnectorObjectiveMapRecord] = {}
        self._scm_bico_object_audit: List[str] = []

    def upsert_objective_map_bico(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormBiConnectorObjectiveMapRecord:
        """Create or update ObjectiveMap record with scaled_score in bi_connector."""
        scm_bico_object_rec = ScormBiConnectorObjectiveMapRecord(
            objective_map_id=rec_id,
            scorm_bico_stage=stage,
            scaled_score_bico=float(value),
        )
        self._scm_bico_object_registry[rec_id] = scm_bico_object_rec
        self._scm_bico_object_audit.append(f"SCM:bico:ObjectiveMap:{rec_id}={value:.2f}")
        return scm_bico_object_rec

    def audit_objective_map_drift(self, scm_bico_object_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ObjectiveMap threshold drift and integrity digest."""
        scm_bico_object_breaches = [x for x in scm_bico_object_obs if x < 18.0 or x > 182.0]
        scm_bico_object_digest_src = f"SCM:bico:ObjectiveMap:{len(scm_bico_object_obs)}:{len(scm_bico_object_breaches)}"
        scm_bico_object_digest = hashlib.sha256(scm_bico_object_digest_src.encode("utf-8")).hexdigest()[:16]
        scm_bico_object_ratio = round(len(scm_bico_object_breaches) / float(len(scm_bico_object_obs)), 4) if scm_bico_object_obs else 0.0
        return {
            "entity": "ObjectiveMap",
            "total": len(scm_bico_object_obs),
            "breaches": len(scm_bico_object_breaches),
            "breach_ratio": scm_bico_object_ratio,
            "digest": scm_bico_object_digest,
        }

    def filter_objective_map_above_bico(self, min_scaled_score: float = 35.5) -> List[ScormBiConnectorObjectiveMapRecord]:
        """Return ObjectiveMap records in bi_connector where scaled_score_bico >= threshold."""
        return [r for r in self._scm_bico_object_registry.values() if r.scaled_score_bico >= min_scaled_score]

    def export_objective_map_snapshot_bico(self) -> str:
        """Serialize ObjectiveMap bi_connector registry state as JSON snapshot."""
        scm_bico_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.scorm_bico_stage,
                "scaled_score": r.scaled_score_bico,
                "score": r.compute_objective_map_score_bico(),
            }
            for r in self._scm_bico_object_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "bi_connector", "entity": "ObjectiveMap", "rows": scm_bico_object_rows}, indent=2)
