"""Enterprise LMS Scorm: Analytical Report Aggregator.

Domain Code: SCM | Module: scorm.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for ScoManifest, CmiDataTree, and SequencingRule.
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

SCM_REPORT_AGGREGATOR_VERSION = "2.6.3"
SCM_REPORT_AGGREGATOR_SEED = 353
SCM_REPORT_AGGREGATOR_STATES = ('INITIALIZED', 'BROWSED', 'COMPLETED', 'TERMINATED')
SCM_REPORT_AGGREGATOR_METRICS = ('session_sec', 'scaled_score', 'cmi_writes', 'rollup_weight')


@dataclass
class ScormReportAggregatorDescriptor:
    """Typed descriptor for Scorm ScoManifest (SCM)."""
    scorm_uid: str = field(default_factory=lambda: f"SCM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScoManifest"
    lifecycle_state: str = "INITIALIZED"
    session_sec: float = 0.28
    scaled_score: float = 2.15
    cmi_writes: float = 93.0
    rollup_weight: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["scorm", "scm", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_scm(self) -> str:
        """Generate deterministic SHA-256 signature for ScoManifest."""
        raw_str = f"{self.scorm_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.session_sec:.4f}|scm_report_aggregator_353"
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

class ScormReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Scorm (SCM)."""

    def __init__(self, capacity: int = 453):
        self.capacity = capacity
        self._scorm_report_aggregator_items: Dict[str, ScormReportAggregatorDescriptor] = {}
        self._scorm_report_aggregator_events: List[str] = []

    def register_sco_manifest_scm(self, item: ScormReportAggregatorDescriptor) -> ScormReportAggregatorDescriptor:
        """Register ScoManifest descriptor inside Scorm report_aggregator."""
        uid = item.scorm_uid
        self._scorm_report_aggregator_items[uid] = item
        self._scorm_report_aggregator_events.append(f"SCM:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_cmi_data_tree_scm(self) -> Dict[str, Any]:
        """Summarize session_sec and scaled_score across registered CmiDataTree records."""
        items = list(self._scorm_report_aggregator_items.values())
        if not items:
            return {"domain": "scorm", "archetype": "report_aggregator", "count": 0, "session_sec_avg": 0.0}
        avg_m0 = sum(getattr(it, "session_sec", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scaled_score", 0.0) for it in items) / len(items)
        return {
            "domain": "scorm",
            "archetype": "report_aggregator",
            "count": len(items),
            "session_sec_avg": round(avg_m0, 4),
            "scaled_score_avg": round(avg_m1, 4),
        }

@dataclass
class ScormReportAggregatorScoManifestRecord:
    """Analytical Report Aggregator record for ScoManifest in Scorm (SCM)."""
    sco_manifest_id: str
    scorm_reag_stage: str = "INITIALIZED"
    session_sec_reag: float = 6.5
    scm_reag_sco_ma_tags: List[str] = field(default_factory=lambda: ["SCM", "reag", "sco_manifest"])
    scm_reag_sco_ma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sco_manifest_score_reag(self, weight: float = 1.13) -> float:
        """Evaluate reag weighted session_sec score for ScoManifest."""
        scm_reag_sco_ma_raw = (self.session_sec_reag * weight) + 2.5
        scm_reag_sco_ma_clamped = max(4.0, min(103.0, scm_reag_sco_ma_raw))
        return round(scm_reag_sco_ma_clamped, 4)

    def validate_sco_manifest_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ScoManifest report_aggregator invariants and session_sec bounds [4.0, 103.0]."""
        scm_reag_sco_ma_issues: List[str] = []
        if not self.sco_manifest_id:
            scm_reag_sco_ma_issues.append("SCM-reag-01: missing sco_manifest_id")
        if self.session_sec_reag < 4.0 or self.session_sec_reag > 103.0:
            scm_reag_sco_ma_issues.append(f"SCM-reag-01: session_sec={self.session_sec_reag} outside [4.0, 103.0]")
        if self.scorm_reag_stage not in SCM_REPORT_AGGREGATOR_STATES:
            scm_reag_sco_ma_issues.append(f"SCM-reag-01: invalid stage {self.scorm_reag_stage}")
        return len(scm_reag_sco_ma_issues) == 0, scm_reag_sco_ma_issues


class ScormReportAggregatorScoManifestProcessor:
    """Analytical Report Aggregator processor for ScoManifest within Scorm (SCM)."""

    SCM_SCO_MANIFEST_LIMIT = 103
    SCM_SCO_MANIFEST_FACTOR = 1.13

    def __init__(self):
        self._scm_reag_sco_ma_registry: Dict[str, ScormReportAggregatorScoManifestRecord] = {}
        self._scm_reag_sco_ma_audit: List[str] = []

    def upsert_sco_manifest_reag(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormReportAggregatorScoManifestRecord:
        """Create or update ScoManifest record with session_sec in report_aggregator."""
        scm_reag_sco_ma_rec = ScormReportAggregatorScoManifestRecord(
            sco_manifest_id=rec_id,
            scorm_reag_stage=stage,
            session_sec_reag=float(value),
        )
        self._scm_reag_sco_ma_registry[rec_id] = scm_reag_sco_ma_rec
        self._scm_reag_sco_ma_audit.append(f"SCM:reag:ScoManifest:{rec_id}={value:.2f}")
        return scm_reag_sco_ma_rec

    def smooth_sco_manifest_series(self, scm_reag_sco_ma_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over ScoManifest session_sec time series."""
        if not scm_reag_sco_ma_series:
            return {"entity": "ScoManifest", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        scm_reag_sco_ma_ema = scm_reag_sco_ma_series[0] * self.SCM_SCO_MANIFEST_FACTOR
        scm_reag_sco_ma_prev = scm_reag_sco_ma_ema
        for scm_reag_sco_ma_pt in scm_reag_sco_ma_series[1:]:
            scm_reag_sco_ma_prev = scm_reag_sco_ma_ema
            scm_reag_sco_ma_adj = (scm_reag_sco_ma_pt * self.SCM_SCO_MANIFEST_FACTOR) + 2.5
            scm_reag_sco_ma_ema = (alpha * scm_reag_sco_ma_adj) + ((1.0 - alpha) * scm_reag_sco_ma_ema)
        return {
            "entity": "ScoManifest",
            "metric": "session_sec",
            "ema": round(scm_reag_sco_ma_ema, 4),
            "slope": round(scm_reag_sco_ma_ema - scm_reag_sco_ma_prev, 4),
        }

    def filter_sco_manifest_above_reag(self, min_session_sec: float = 4.0) -> List[ScormReportAggregatorScoManifestRecord]:
        """Return ScoManifest records in report_aggregator where session_sec_reag >= threshold."""
        return [r for r in self._scm_reag_sco_ma_registry.values() if r.session_sec_reag >= min_session_sec]

    def export_sco_manifest_snapshot_reag(self) -> str:
        """Serialize ScoManifest report_aggregator registry state as JSON snapshot."""
        scm_reag_sco_ma_rows = [
            {
                "id": r.sco_manifest_id,
                "stage": r.scorm_reag_stage,
                "session_sec": r.session_sec_reag,
                "score": r.compute_sco_manifest_score_reag(),
            }
            for r in self._scm_reag_sco_ma_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "report_aggregator", "entity": "ScoManifest", "rows": scm_reag_sco_ma_rows}, indent=2)

@dataclass
class ScormReportAggregatorCmiDataTreeRecord:
    """Analytical Report Aggregator record for CmiDataTree in Scorm (SCM)."""
    cmi_data_tree_id: str
    scorm_reag_stage: str = "BROWSED"
    scaled_score_reag: float = 15.2
    scm_reag_cmi_da_tags: List[str] = field(default_factory=lambda: ["SCM", "reag", "cmi_data_tree"])
    scm_reag_cmi_da_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cmi_data_tree_score_reag(self, weight: float = 1.3) -> float:
        """Evaluate reag weighted scaled_score score for CmiDataTree."""
        scm_reag_cmi_da_raw = (self.scaled_score_reag * weight) + 0.2
        scm_reag_cmi_da_clamped = max(15.0, min(132.0, scm_reag_cmi_da_raw))
        return round(scm_reag_cmi_da_clamped, 4)

    def validate_cmi_data_tree_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CmiDataTree report_aggregator invariants and scaled_score bounds [15.0, 132.0]."""
        scm_reag_cmi_da_issues: List[str] = []
        if not self.cmi_data_tree_id:
            scm_reag_cmi_da_issues.append("SCM-reag-02: missing cmi_data_tree_id")
        if self.scaled_score_reag < 15.0 or self.scaled_score_reag > 132.0:
            scm_reag_cmi_da_issues.append(f"SCM-reag-02: scaled_score={self.scaled_score_reag} outside [15.0, 132.0]")
        if self.scorm_reag_stage not in SCM_REPORT_AGGREGATOR_STATES:
            scm_reag_cmi_da_issues.append(f"SCM-reag-02: invalid stage {self.scorm_reag_stage}")
        return len(scm_reag_cmi_da_issues) == 0, scm_reag_cmi_da_issues


class ScormReportAggregatorCmiDataTreeProcessor:
    """Analytical Report Aggregator processor for CmiDataTree within Scorm (SCM)."""

    SCM_CMI_DATA_TREE_LIMIT = 132
    SCM_CMI_DATA_TREE_FACTOR = 1.3

    def __init__(self):
        self._scm_reag_cmi_da_registry: Dict[str, ScormReportAggregatorCmiDataTreeRecord] = {}
        self._scm_reag_cmi_da_audit: List[str] = []

    def upsert_cmi_data_tree_reag(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormReportAggregatorCmiDataTreeRecord:
        """Create or update CmiDataTree record with scaled_score in report_aggregator."""
        scm_reag_cmi_da_rec = ScormReportAggregatorCmiDataTreeRecord(
            cmi_data_tree_id=rec_id,
            scorm_reag_stage=stage,
            scaled_score_reag=float(value),
        )
        self._scm_reag_cmi_da_registry[rec_id] = scm_reag_cmi_da_rec
        self._scm_reag_cmi_da_audit.append(f"SCM:reag:CmiDataTree:{rec_id}={value:.2f}")
        return scm_reag_cmi_da_rec

    def quantiles_cmi_data_tree_band(self, scm_reag_cmi_da_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CmiDataTree scaled_score."""
        if not scm_reag_cmi_da_values:
            return {"entity": "CmiDataTree", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        scm_reag_cmi_da_sorted = sorted(round(v * self.SCM_CMI_DATA_TREE_FACTOR + 0.2, 4) for v in scm_reag_cmi_da_values)
        scm_reag_cmi_da_k = len(scm_reag_cmi_da_sorted) - 1
        scm_reag_cmi_da_p25 = scm_reag_cmi_da_sorted[int(0.25 * scm_reag_cmi_da_k)]
        scm_reag_cmi_da_p50 = scm_reag_cmi_da_sorted[int(0.50 * scm_reag_cmi_da_k)]
        scm_reag_cmi_da_p90 = scm_reag_cmi_da_sorted[int(0.90 * scm_reag_cmi_da_k)]
        return {
            "entity": "CmiDataTree",
            "metric": "scaled_score",
            "p25": scm_reag_cmi_da_p25,
            "p50": scm_reag_cmi_da_p50,
            "p90": scm_reag_cmi_da_p90,
        }

    def filter_cmi_data_tree_above_reag(self, min_scaled_score: float = 18.5) -> List[ScormReportAggregatorCmiDataTreeRecord]:
        """Return CmiDataTree records in report_aggregator where scaled_score_reag >= threshold."""
        return [r for r in self._scm_reag_cmi_da_registry.values() if r.scaled_score_reag >= min_scaled_score]

    def export_cmi_data_tree_snapshot_reag(self) -> str:
        """Serialize CmiDataTree report_aggregator registry state as JSON snapshot."""
        scm_reag_cmi_da_rows = [
            {
                "id": r.cmi_data_tree_id,
                "stage": r.scorm_reag_stage,
                "scaled_score": r.scaled_score_reag,
                "score": r.compute_cmi_data_tree_score_reag(),
            }
            for r in self._scm_reag_cmi_da_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "report_aggregator", "entity": "CmiDataTree", "rows": scm_reag_cmi_da_rows}, indent=2)

@dataclass
class ScormReportAggregatorSequencingRuleRecord:
    """Analytical Report Aggregator record for SequencingRule in Scorm (SCM)."""
    sequencing_rule_id: str
    scorm_reag_stage: str = "COMPLETED"
    cmi_writes_reag: float = 3.6
    scm_reag_sequen_tags: List[str] = field(default_factory=lambda: ["SCM", "reag", "sequencing_rule"])
    scm_reag_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequencing_rule_score_reag(self, weight: float = 1.47) -> float:
        """Evaluate reag weighted cmi_writes score for SequencingRule."""
        scm_reag_sequen_raw = (self.cmi_writes_reag * weight) + 2.6
        scm_reag_sequen_clamped = max(1.0, min(161.0, scm_reag_sequen_raw))
        return round(scm_reag_sequen_clamped, 4)

    def validate_sequencing_rule_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SequencingRule report_aggregator invariants and cmi_writes bounds [1.0, 161.0]."""
        scm_reag_sequen_issues: List[str] = []
        if not self.sequencing_rule_id:
            scm_reag_sequen_issues.append("SCM-reag-03: missing sequencing_rule_id")
        if self.cmi_writes_reag < 1.0 or self.cmi_writes_reag > 161.0:
            scm_reag_sequen_issues.append(f"SCM-reag-03: cmi_writes={self.cmi_writes_reag} outside [1.0, 161.0]")
        if self.scorm_reag_stage not in SCM_REPORT_AGGREGATOR_STATES:
            scm_reag_sequen_issues.append(f"SCM-reag-03: invalid stage {self.scorm_reag_stage}")
        return len(scm_reag_sequen_issues) == 0, scm_reag_sequen_issues


class ScormReportAggregatorSequencingRuleProcessor:
    """Analytical Report Aggregator processor for SequencingRule within Scorm (SCM)."""

    SCM_SEQUENCING_RULE_LIMIT = 161
    SCM_SEQUENCING_RULE_FACTOR = 1.47

    def __init__(self):
        self._scm_reag_sequen_registry: Dict[str, ScormReportAggregatorSequencingRuleRecord] = {}
        self._scm_reag_sequen_audit: List[str] = []

    def upsert_sequencing_rule_reag(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ScormReportAggregatorSequencingRuleRecord:
        """Create or update SequencingRule record with cmi_writes in report_aggregator."""
        scm_reag_sequen_rec = ScormReportAggregatorSequencingRuleRecord(
            sequencing_rule_id=rec_id,
            scorm_reag_stage=stage,
            cmi_writes_reag=float(value),
        )
        self._scm_reag_sequen_registry[rec_id] = scm_reag_sequen_rec
        self._scm_reag_sequen_audit.append(f"SCM:reag:SequencingRule:{rec_id}={value:.2f}")
        return scm_reag_sequen_rec

    def audit_sequencing_rule_drift(self, scm_reag_sequen_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SequencingRule threshold drift and integrity digest."""
        scm_reag_sequen_breaches = [x for x in scm_reag_sequen_obs if x < 1.0 or x > 161.0]
        scm_reag_sequen_digest_src = f"SCM:reag:SequencingRule:{len(scm_reag_sequen_obs)}:{len(scm_reag_sequen_breaches)}"
        scm_reag_sequen_digest = hashlib.sha256(scm_reag_sequen_digest_src.encode("utf-8")).hexdigest()[:16]
        scm_reag_sequen_ratio = round(len(scm_reag_sequen_breaches) / float(len(scm_reag_sequen_obs)), 4) if scm_reag_sequen_obs else 0.0
        return {
            "entity": "SequencingRule",
            "total": len(scm_reag_sequen_obs),
            "breaches": len(scm_reag_sequen_breaches),
            "breach_ratio": scm_reag_sequen_ratio,
            "digest": scm_reag_sequen_digest,
        }

    def filter_sequencing_rule_above_reag(self, min_cmi_writes: float = 8.0) -> List[ScormReportAggregatorSequencingRuleRecord]:
        """Return SequencingRule records in report_aggregator where cmi_writes_reag >= threshold."""
        return [r for r in self._scm_reag_sequen_registry.values() if r.cmi_writes_reag >= min_cmi_writes]

    def export_sequencing_rule_snapshot_reag(self) -> str:
        """Serialize SequencingRule report_aggregator registry state as JSON snapshot."""
        scm_reag_sequen_rows = [
            {
                "id": r.sequencing_rule_id,
                "stage": r.scorm_reag_stage,
                "cmi_writes": r.cmi_writes_reag,
                "score": r.compute_sequencing_rule_score_reag(),
            }
            for r in self._scm_reag_sequen_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "report_aggregator", "entity": "SequencingRule", "rows": scm_reag_sequen_rows}, indent=2)

@dataclass
class ScormReportAggregatorRollupClauseRecord:
    """Analytical Report Aggregator record for RollupClause in Scorm (SCM)."""
    rollup_clause_id: str
    scorm_reag_stage: str = "TERMINATED"
    rollup_weight_reag: float = 12.3
    scm_reag_rollup_tags: List[str] = field(default_factory=lambda: ["SCM", "reag", "rollup_clause"])
    scm_reag_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_clause_score_reag(self, weight: float = 1.64) -> float:
        """Evaluate reag weighted rollup_weight score for RollupClause."""
        scm_reag_rollup_raw = (self.rollup_weight_reag * weight) + 0.3
        scm_reag_rollup_clamped = max(12.0, min(190.0, scm_reag_rollup_raw))
        return round(scm_reag_rollup_clamped, 4)

    def validate_rollup_clause_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RollupClause report_aggregator invariants and rollup_weight bounds [12.0, 190.0]."""
        scm_reag_rollup_issues: List[str] = []
        if not self.rollup_clause_id:
            scm_reag_rollup_issues.append("SCM-reag-04: missing rollup_clause_id")
        if self.rollup_weight_reag < 12.0 or self.rollup_weight_reag > 190.0:
            scm_reag_rollup_issues.append(f"SCM-reag-04: rollup_weight={self.rollup_weight_reag} outside [12.0, 190.0]")
        if self.scorm_reag_stage not in SCM_REPORT_AGGREGATOR_STATES:
            scm_reag_rollup_issues.append(f"SCM-reag-04: invalid stage {self.scorm_reag_stage}")
        return len(scm_reag_rollup_issues) == 0, scm_reag_rollup_issues


class ScormReportAggregatorRollupClauseProcessor:
    """Analytical Report Aggregator processor for RollupClause within Scorm (SCM)."""

    SCM_ROLLUP_CLAUSE_LIMIT = 190
    SCM_ROLLUP_CLAUSE_FACTOR = 1.64

    def __init__(self):
        self._scm_reag_rollup_registry: Dict[str, ScormReportAggregatorRollupClauseRecord] = {}
        self._scm_reag_rollup_audit: List[str] = []

    def upsert_rollup_clause_reag(self, rec_id: str, value: float, stage: str = "TERMINATED") -> ScormReportAggregatorRollupClauseRecord:
        """Create or update RollupClause record with rollup_weight in report_aggregator."""
        scm_reag_rollup_rec = ScormReportAggregatorRollupClauseRecord(
            rollup_clause_id=rec_id,
            scorm_reag_stage=stage,
            rollup_weight_reag=float(value),
        )
        self._scm_reag_rollup_registry[rec_id] = scm_reag_rollup_rec
        self._scm_reag_rollup_audit.append(f"SCM:reag:RollupClause:{rec_id}={value:.2f}")
        return scm_reag_rollup_rec

    def entropy_rollup_clause_buckets(self, scm_reag_rollup_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for RollupClause."""
        if not scm_reag_rollup_points:
            return {"entity": "RollupClause", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        scm_reag_rollup_lo, scm_reag_rollup_hi = min(scm_reag_rollup_points), max(scm_reag_rollup_points)
        scm_reag_rollup_span = (scm_reag_rollup_hi - scm_reag_rollup_lo) or 1.0
        scm_reag_rollup_hist = [0] * bins
        for scm_reag_rollup_p in scm_reag_rollup_points:
            scm_reag_rollup_bi = min(bins - 1, int(((scm_reag_rollup_p - scm_reag_rollup_lo) / scm_reag_rollup_span) * bins))
            scm_reag_rollup_hist[scm_reag_rollup_bi] += 1
        scm_reag_rollup_tot = float(len(scm_reag_rollup_points))
        scm_reag_rollup_ent = -sum((c / scm_reag_rollup_tot) * math.log2(c / scm_reag_rollup_tot) for c in scm_reag_rollup_hist if c > 0)
        return {
            "entity": "RollupClause",
            "bins": scm_reag_rollup_hist,
            "entropy": round(scm_reag_rollup_ent, 4),
        }

    def filter_rollup_clause_above_reag(self, min_rollup_weight: float = 22.5) -> List[ScormReportAggregatorRollupClauseRecord]:
        """Return RollupClause records in report_aggregator where rollup_weight_reag >= threshold."""
        return [r for r in self._scm_reag_rollup_registry.values() if r.rollup_weight_reag >= min_rollup_weight]

    def export_rollup_clause_snapshot_reag(self) -> str:
        """Serialize RollupClause report_aggregator registry state as JSON snapshot."""
        scm_reag_rollup_rows = [
            {
                "id": r.rollup_clause_id,
                "stage": r.scorm_reag_stage,
                "rollup_weight": r.rollup_weight_reag,
                "score": r.compute_rollup_clause_score_reag(),
            }
            for r in self._scm_reag_rollup_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "report_aggregator", "entity": "RollupClause", "rows": scm_reag_rollup_rows}, indent=2)

@dataclass
class ScormReportAggregatorRteSessionRecord:
    """Analytical Report Aggregator record for RteSession in Scorm (SCM)."""
    rte_session_id: str
    scorm_reag_stage: str = "INITIALIZED"
    session_sec_reag: float = 25.7
    scm_reag_rte_se_tags: List[str] = field(default_factory=lambda: ["SCM", "reag", "rte_session"])
    scm_reag_rte_se_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rte_session_score_reag(self, weight: float = 1.81) -> float:
        """Evaluate reag weighted session_sec score for RteSession."""
        scm_reag_rte_se_raw = (self.session_sec_reag * weight) + 2.7
        scm_reag_rte_se_clamped = max(23.0, min(69.0, scm_reag_rte_se_raw))
        return round(scm_reag_rte_se_clamped, 4)

    def validate_rte_session_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RteSession report_aggregator invariants and session_sec bounds [23.0, 69.0]."""
        scm_reag_rte_se_issues: List[str] = []
        if not self.rte_session_id:
            scm_reag_rte_se_issues.append("SCM-reag-05: missing rte_session_id")
        if self.session_sec_reag < 23.0 or self.session_sec_reag > 69.0:
            scm_reag_rte_se_issues.append(f"SCM-reag-05: session_sec={self.session_sec_reag} outside [23.0, 69.0]")
        if self.scorm_reag_stage not in SCM_REPORT_AGGREGATOR_STATES:
            scm_reag_rte_se_issues.append(f"SCM-reag-05: invalid stage {self.scorm_reag_stage}")
        return len(scm_reag_rte_se_issues) == 0, scm_reag_rte_se_issues


class ScormReportAggregatorRteSessionProcessor:
    """Analytical Report Aggregator processor for RteSession within Scorm (SCM)."""

    SCM_RTE_SESSION_LIMIT = 69
    SCM_RTE_SESSION_FACTOR = 1.81

    def __init__(self):
        self._scm_reag_rte_se_registry: Dict[str, ScormReportAggregatorRteSessionRecord] = {}
        self._scm_reag_rte_se_audit: List[str] = []

    def upsert_rte_session_reag(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormReportAggregatorRteSessionRecord:
        """Create or update RteSession record with session_sec in report_aggregator."""
        scm_reag_rte_se_rec = ScormReportAggregatorRteSessionRecord(
            rte_session_id=rec_id,
            scorm_reag_stage=stage,
            session_sec_reag=float(value),
        )
        self._scm_reag_rte_se_registry[rec_id] = scm_reag_rte_se_rec
        self._scm_reag_rte_se_audit.append(f"SCM:reag:RteSession:{rec_id}={value:.2f}")
        return scm_reag_rte_se_rec

    def evaluate_rte_session_cohort(self, scm_reag_rte_se_samples: List[float]) -> Dict[str, Any]:
        """Compute RteSession cohort dispersion and z-score outlier count."""
        if not scm_reag_rte_se_samples:
            return {"entity": "RteSession", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        scm_reag_rte_se_scaled = [round((v * self.SCM_RTE_SESSION_FACTOR) + 2.7, 4) for v in scm_reag_rte_se_samples]
        scm_reag_rte_se_n = len(scm_reag_rte_se_scaled)
        scm_reag_rte_se_mean = sum(scm_reag_rte_se_scaled) / float(scm_reag_rte_se_n)
        scm_reag_rte_se_var = sum((x - scm_reag_rte_se_mean) ** 2 for x in scm_reag_rte_se_scaled) / float(scm_reag_rte_se_n)
        scm_reag_rte_se_std = math.sqrt(scm_reag_rte_se_var) or 1e-6
        scm_reag_rte_se_outliers = sum(1 for x in scm_reag_rte_se_scaled if abs(x - scm_reag_rte_se_mean) > 2.0 * scm_reag_rte_se_std)
        return {
            "entity": "RteSession",
            "metric": "session_sec",
            "count": scm_reag_rte_se_n,
            "mean": round(scm_reag_rte_se_mean, 4),
            "std_dev": round(scm_reag_rte_se_std, 4),
            "outliers": scm_reag_rte_se_outliers,
        }

    def filter_rte_session_above_reag(self, min_session_sec: float = 37.0) -> List[ScormReportAggregatorRteSessionRecord]:
        """Return RteSession records in report_aggregator where session_sec_reag >= threshold."""
        return [r for r in self._scm_reag_rte_se_registry.values() if r.session_sec_reag >= min_session_sec]

    def export_rte_session_snapshot_reag(self) -> str:
        """Serialize RteSession report_aggregator registry state as JSON snapshot."""
        scm_reag_rte_se_rows = [
            {
                "id": r.rte_session_id,
                "stage": r.scorm_reag_stage,
                "session_sec": r.session_sec_reag,
                "score": r.compute_rte_session_score_reag(),
            }
            for r in self._scm_reag_rte_se_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "report_aggregator", "entity": "RteSession", "rows": scm_reag_rte_se_rows}, indent=2)

@dataclass
class ScormReportAggregatorObjectiveMapRecord:
    """Analytical Report Aggregator record for ObjectiveMap in Scorm (SCM)."""
    objective_map_id: str
    scorm_reag_stage: str = "BROWSED"
    scaled_score_reag: float = 9.4
    scm_reag_object_tags: List[str] = field(default_factory=lambda: ["SCM", "reag", "objective_map"])
    scm_reag_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_reag(self, weight: float = 1.13) -> float:
        """Evaluate reag weighted scaled_score score for ObjectiveMap."""
        scm_reag_object_raw = (self.scaled_score_reag * weight) + 0.4
        scm_reag_object_clamped = max(9.0, min(98.0, scm_reag_object_raw))
        return round(scm_reag_object_clamped, 4)

    def validate_objective_map_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap report_aggregator invariants and scaled_score bounds [9.0, 98.0]."""
        scm_reag_object_issues: List[str] = []
        if not self.objective_map_id:
            scm_reag_object_issues.append("SCM-reag-06: missing objective_map_id")
        if self.scaled_score_reag < 9.0 or self.scaled_score_reag > 98.0:
            scm_reag_object_issues.append(f"SCM-reag-06: scaled_score={self.scaled_score_reag} outside [9.0, 98.0]")
        if self.scorm_reag_stage not in SCM_REPORT_AGGREGATOR_STATES:
            scm_reag_object_issues.append(f"SCM-reag-06: invalid stage {self.scorm_reag_stage}")
        return len(scm_reag_object_issues) == 0, scm_reag_object_issues


class ScormReportAggregatorObjectiveMapProcessor:
    """Analytical Report Aggregator processor for ObjectiveMap within Scorm (SCM)."""

    SCM_OBJECTIVE_MAP_LIMIT = 98
    SCM_OBJECTIVE_MAP_FACTOR = 1.13

    def __init__(self):
        self._scm_reag_object_registry: Dict[str, ScormReportAggregatorObjectiveMapRecord] = {}
        self._scm_reag_object_audit: List[str] = []

    def upsert_objective_map_reag(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormReportAggregatorObjectiveMapRecord:
        """Create or update ObjectiveMap record with scaled_score in report_aggregator."""
        scm_reag_object_rec = ScormReportAggregatorObjectiveMapRecord(
            objective_map_id=rec_id,
            scorm_reag_stage=stage,
            scaled_score_reag=float(value),
        )
        self._scm_reag_object_registry[rec_id] = scm_reag_object_rec
        self._scm_reag_object_audit.append(f"SCM:reag:ObjectiveMap:{rec_id}={value:.2f}")
        return scm_reag_object_rec

    def smooth_objective_map_series(self, scm_reag_object_series: List[float], alpha: float = 0.73) -> Dict[str, Any]:
        """Apply exponential smoothing over ObjectiveMap scaled_score time series."""
        if not scm_reag_object_series:
            return {"entity": "ObjectiveMap", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        scm_reag_object_ema = scm_reag_object_series[0] * self.SCM_OBJECTIVE_MAP_FACTOR
        scm_reag_object_prev = scm_reag_object_ema
        for scm_reag_object_pt in scm_reag_object_series[1:]:
            scm_reag_object_prev = scm_reag_object_ema
            scm_reag_object_adj = (scm_reag_object_pt * self.SCM_OBJECTIVE_MAP_FACTOR) + 0.4
            scm_reag_object_ema = (alpha * scm_reag_object_adj) + ((1.0 - alpha) * scm_reag_object_ema)
        return {
            "entity": "ObjectiveMap",
            "metric": "scaled_score",
            "ema": round(scm_reag_object_ema, 4),
            "slope": round(scm_reag_object_ema - scm_reag_object_prev, 4),
        }

    def filter_objective_map_above_reag(self, min_scaled_score: float = 26.5) -> List[ScormReportAggregatorObjectiveMapRecord]:
        """Return ObjectiveMap records in report_aggregator where scaled_score_reag >= threshold."""
        return [r for r in self._scm_reag_object_registry.values() if r.scaled_score_reag >= min_scaled_score]

    def export_objective_map_snapshot_reag(self) -> str:
        """Serialize ObjectiveMap report_aggregator registry state as JSON snapshot."""
        scm_reag_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.scorm_reag_stage,
                "scaled_score": r.scaled_score_reag,
                "score": r.compute_objective_map_score_reag(),
            }
            for r in self._scm_reag_object_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "report_aggregator", "entity": "ObjectiveMap", "rows": scm_reag_object_rows}, indent=2)
