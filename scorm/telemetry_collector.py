"""Enterprise LMS Scorm: Performance Telemetry Collector.

Domain Code: SCM | Module: scorm.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for ScoManifest, CmiDataTree, and SequencingRule.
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

SCM_TELEMETRY_COLLECTOR_VERSION = "2.6.5"
SCM_TELEMETRY_COLLECTOR_SEED = 395
SCM_TELEMETRY_COLLECTOR_STATES = ('INITIALIZED', 'BROWSED', 'COMPLETED', 'TERMINATED')
SCM_TELEMETRY_COLLECTOR_METRICS = ('session_sec', 'scaled_score', 'cmi_writes', 'rollup_weight')


@dataclass
class ScormTelemetryCollectorDescriptor:
    """Typed descriptor for Scorm ScoManifest (SCM)."""
    scorm_uid: str = field(default_factory=lambda: f"SCM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScoManifest"
    lifecycle_state: str = "INITIALIZED"
    session_sec: float = 0.7
    scaled_score: float = 1.25
    cmi_writes: float = 45.0
    rollup_weight: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["scorm", "scm", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_scm(self) -> str:
        """Generate deterministic SHA-256 signature for ScoManifest."""
        raw_str = f"{self.scorm_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.session_sec:.4f}|scm_telemetry_collector_395"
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

class ScormTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Scorm (SCM)."""

    def __init__(self, window_limit: int = 295):
        self.window_limit = window_limit
        self._scorm_samples: Dict[str, List[float]] = defaultdict(list)
        self._scorm_counters: Dict[str, int] = defaultdict(int)

    def record_sco_manifest_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._scorm_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._scorm_counters[operation] += 1

    def percentiles_cmi_data_tree(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for CmiDataTree."""
        vals = sorted(self._scorm_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class ScormTelemetryCollectorScoManifestRecord:
    """Performance Telemetry Collector record for ScoManifest in Scorm (SCM)."""
    sco_manifest_id: str
    scorm_teco_stage: str = "INITIALIZED"
    session_sec_teco: float = 22.0
    scm_teco_sco_ma_tags: List[str] = field(default_factory=lambda: ["SCM", "teco", "sco_manifest"])
    scm_teco_sco_ma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sco_manifest_score_teco(self, weight: float = 1.55) -> float:
        """Evaluate teco weighted session_sec score for ScoManifest."""
        scm_teco_sco_ma_raw = (self.session_sec_teco * weight) + 1.0
        scm_teco_sco_ma_clamped = max(21.0, min(145.0, scm_teco_sco_ma_raw))
        return round(scm_teco_sco_ma_clamped, 4)

    def validate_sco_manifest_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ScoManifest telemetry_collector invariants and session_sec bounds [21.0, 145.0]."""
        scm_teco_sco_ma_issues: List[str] = []
        if not self.sco_manifest_id:
            scm_teco_sco_ma_issues.append("SCM-teco-01: missing sco_manifest_id")
        if self.session_sec_teco < 21.0 or self.session_sec_teco > 145.0:
            scm_teco_sco_ma_issues.append(f"SCM-teco-01: session_sec={self.session_sec_teco} outside [21.0, 145.0]")
        if self.scorm_teco_stage not in SCM_TELEMETRY_COLLECTOR_STATES:
            scm_teco_sco_ma_issues.append(f"SCM-teco-01: invalid stage {self.scorm_teco_stage}")
        return len(scm_teco_sco_ma_issues) == 0, scm_teco_sco_ma_issues


class ScormTelemetryCollectorScoManifestProcessor:
    """Performance Telemetry Collector processor for ScoManifest within Scorm (SCM)."""

    SCM_SCO_MANIFEST_LIMIT = 145
    SCM_SCO_MANIFEST_FACTOR = 1.55

    def __init__(self):
        self._scm_teco_sco_ma_registry: Dict[str, ScormTelemetryCollectorScoManifestRecord] = {}
        self._scm_teco_sco_ma_audit: List[str] = []

    def upsert_sco_manifest_teco(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormTelemetryCollectorScoManifestRecord:
        """Create or update ScoManifest record with session_sec in telemetry_collector."""
        scm_teco_sco_ma_rec = ScormTelemetryCollectorScoManifestRecord(
            sco_manifest_id=rec_id,
            scorm_teco_stage=stage,
            session_sec_teco=float(value),
        )
        self._scm_teco_sco_ma_registry[rec_id] = scm_teco_sco_ma_rec
        self._scm_teco_sco_ma_audit.append(f"SCM:teco:ScoManifest:{rec_id}={value:.2f}")
        return scm_teco_sco_ma_rec

    def quantiles_sco_manifest_band(self, scm_teco_sco_ma_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ScoManifest session_sec."""
        if not scm_teco_sco_ma_values:
            return {"entity": "ScoManifest", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        scm_teco_sco_ma_sorted = sorted(round(v * self.SCM_SCO_MANIFEST_FACTOR + 1.0, 4) for v in scm_teco_sco_ma_values)
        scm_teco_sco_ma_k = len(scm_teco_sco_ma_sorted) - 1
        scm_teco_sco_ma_p25 = scm_teco_sco_ma_sorted[int(0.25 * scm_teco_sco_ma_k)]
        scm_teco_sco_ma_p50 = scm_teco_sco_ma_sorted[int(0.50 * scm_teco_sco_ma_k)]
        scm_teco_sco_ma_p90 = scm_teco_sco_ma_sorted[int(0.90 * scm_teco_sco_ma_k)]
        return {
            "entity": "ScoManifest",
            "metric": "session_sec",
            "p25": scm_teco_sco_ma_p25,
            "p50": scm_teco_sco_ma_p50,
            "p90": scm_teco_sco_ma_p90,
        }

    def filter_sco_manifest_above_teco(self, min_session_sec: float = 21.0) -> List[ScormTelemetryCollectorScoManifestRecord]:
        """Return ScoManifest records in telemetry_collector where session_sec_teco >= threshold."""
        return [r for r in self._scm_teco_sco_ma_registry.values() if r.session_sec_teco >= min_session_sec]

    def export_sco_manifest_snapshot_teco(self) -> str:
        """Serialize ScoManifest telemetry_collector registry state as JSON snapshot."""
        scm_teco_sco_ma_rows = [
            {
                "id": r.sco_manifest_id,
                "stage": r.scorm_teco_stage,
                "session_sec": r.session_sec_teco,
                "score": r.compute_sco_manifest_score_teco(),
            }
            for r in self._scm_teco_sco_ma_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "telemetry_collector", "entity": "ScoManifest", "rows": scm_teco_sco_ma_rows}, indent=2)

@dataclass
class ScormTelemetryCollectorCmiDataTreeRecord:
    """Performance Telemetry Collector record for CmiDataTree in Scorm (SCM)."""
    cmi_data_tree_id: str
    scorm_teco_stage: str = "BROWSED"
    scaled_score_teco: float = 9.9
    scm_teco_cmi_da_tags: List[str] = field(default_factory=lambda: ["SCM", "teco", "cmi_data_tree"])
    scm_teco_cmi_da_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cmi_data_tree_score_teco(self, weight: float = 1.72) -> float:
        """Evaluate teco weighted scaled_score score for CmiDataTree."""
        scm_teco_cmi_da_raw = (self.scaled_score_teco * weight) + 2.9
        scm_teco_cmi_da_clamped = max(7.0, min(174.0, scm_teco_cmi_da_raw))
        return round(scm_teco_cmi_da_clamped, 4)

    def validate_cmi_data_tree_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify CmiDataTree telemetry_collector invariants and scaled_score bounds [7.0, 174.0]."""
        scm_teco_cmi_da_issues: List[str] = []
        if not self.cmi_data_tree_id:
            scm_teco_cmi_da_issues.append("SCM-teco-02: missing cmi_data_tree_id")
        if self.scaled_score_teco < 7.0 or self.scaled_score_teco > 174.0:
            scm_teco_cmi_da_issues.append(f"SCM-teco-02: scaled_score={self.scaled_score_teco} outside [7.0, 174.0]")
        if self.scorm_teco_stage not in SCM_TELEMETRY_COLLECTOR_STATES:
            scm_teco_cmi_da_issues.append(f"SCM-teco-02: invalid stage {self.scorm_teco_stage}")
        return len(scm_teco_cmi_da_issues) == 0, scm_teco_cmi_da_issues


class ScormTelemetryCollectorCmiDataTreeProcessor:
    """Performance Telemetry Collector processor for CmiDataTree within Scorm (SCM)."""

    SCM_CMI_DATA_TREE_LIMIT = 174
    SCM_CMI_DATA_TREE_FACTOR = 1.72

    def __init__(self):
        self._scm_teco_cmi_da_registry: Dict[str, ScormTelemetryCollectorCmiDataTreeRecord] = {}
        self._scm_teco_cmi_da_audit: List[str] = []

    def upsert_cmi_data_tree_teco(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormTelemetryCollectorCmiDataTreeRecord:
        """Create or update CmiDataTree record with scaled_score in telemetry_collector."""
        scm_teco_cmi_da_rec = ScormTelemetryCollectorCmiDataTreeRecord(
            cmi_data_tree_id=rec_id,
            scorm_teco_stage=stage,
            scaled_score_teco=float(value),
        )
        self._scm_teco_cmi_da_registry[rec_id] = scm_teco_cmi_da_rec
        self._scm_teco_cmi_da_audit.append(f"SCM:teco:CmiDataTree:{rec_id}={value:.2f}")
        return scm_teco_cmi_da_rec

    def audit_cmi_data_tree_drift(self, scm_teco_cmi_da_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CmiDataTree threshold drift and integrity digest."""
        scm_teco_cmi_da_breaches = [x for x in scm_teco_cmi_da_obs if x < 7.0 or x > 174.0]
        scm_teco_cmi_da_digest_src = f"SCM:teco:CmiDataTree:{len(scm_teco_cmi_da_obs)}:{len(scm_teco_cmi_da_breaches)}"
        scm_teco_cmi_da_digest = hashlib.sha256(scm_teco_cmi_da_digest_src.encode("utf-8")).hexdigest()[:16]
        scm_teco_cmi_da_ratio = round(len(scm_teco_cmi_da_breaches) / float(len(scm_teco_cmi_da_obs)), 4) if scm_teco_cmi_da_obs else 0.0
        return {
            "entity": "CmiDataTree",
            "total": len(scm_teco_cmi_da_obs),
            "breaches": len(scm_teco_cmi_da_breaches),
            "breach_ratio": scm_teco_cmi_da_ratio,
            "digest": scm_teco_cmi_da_digest,
        }

    def filter_cmi_data_tree_above_teco(self, min_scaled_score: float = 10.5) -> List[ScormTelemetryCollectorCmiDataTreeRecord]:
        """Return CmiDataTree records in telemetry_collector where scaled_score_teco >= threshold."""
        return [r for r in self._scm_teco_cmi_da_registry.values() if r.scaled_score_teco >= min_scaled_score]

    def export_cmi_data_tree_snapshot_teco(self) -> str:
        """Serialize CmiDataTree telemetry_collector registry state as JSON snapshot."""
        scm_teco_cmi_da_rows = [
            {
                "id": r.cmi_data_tree_id,
                "stage": r.scorm_teco_stage,
                "scaled_score": r.scaled_score_teco,
                "score": r.compute_cmi_data_tree_score_teco(),
            }
            for r in self._scm_teco_cmi_da_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "telemetry_collector", "entity": "CmiDataTree", "rows": scm_teco_cmi_da_rows}, indent=2)

@dataclass
class ScormTelemetryCollectorSequencingRuleRecord:
    """Performance Telemetry Collector record for SequencingRule in Scorm (SCM)."""
    sequencing_rule_id: str
    scorm_teco_stage: str = "COMPLETED"
    cmi_writes_teco: float = 18.1
    scm_teco_sequen_tags: List[str] = field(default_factory=lambda: ["SCM", "teco", "sequencing_rule"])
    scm_teco_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequencing_rule_score_teco(self, weight: float = 1.04) -> float:
        """Evaluate teco weighted cmi_writes score for SequencingRule."""
        scm_teco_sequen_raw = (self.cmi_writes_teco * weight) + 0.1
        scm_teco_sequen_clamped = max(18.0, min(53.0, scm_teco_sequen_raw))
        return round(scm_teco_sequen_clamped, 4)

    def validate_sequencing_rule_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SequencingRule telemetry_collector invariants and cmi_writes bounds [18.0, 53.0]."""
        scm_teco_sequen_issues: List[str] = []
        if not self.sequencing_rule_id:
            scm_teco_sequen_issues.append("SCM-teco-03: missing sequencing_rule_id")
        if self.cmi_writes_teco < 18.0 or self.cmi_writes_teco > 53.0:
            scm_teco_sequen_issues.append(f"SCM-teco-03: cmi_writes={self.cmi_writes_teco} outside [18.0, 53.0]")
        if self.scorm_teco_stage not in SCM_TELEMETRY_COLLECTOR_STATES:
            scm_teco_sequen_issues.append(f"SCM-teco-03: invalid stage {self.scorm_teco_stage}")
        return len(scm_teco_sequen_issues) == 0, scm_teco_sequen_issues


class ScormTelemetryCollectorSequencingRuleProcessor:
    """Performance Telemetry Collector processor for SequencingRule within Scorm (SCM)."""

    SCM_SEQUENCING_RULE_LIMIT = 53
    SCM_SEQUENCING_RULE_FACTOR = 1.04

    def __init__(self):
        self._scm_teco_sequen_registry: Dict[str, ScormTelemetryCollectorSequencingRuleRecord] = {}
        self._scm_teco_sequen_audit: List[str] = []

    def upsert_sequencing_rule_teco(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ScormTelemetryCollectorSequencingRuleRecord:
        """Create or update SequencingRule record with cmi_writes in telemetry_collector."""
        scm_teco_sequen_rec = ScormTelemetryCollectorSequencingRuleRecord(
            sequencing_rule_id=rec_id,
            scorm_teco_stage=stage,
            cmi_writes_teco=float(value),
        )
        self._scm_teco_sequen_registry[rec_id] = scm_teco_sequen_rec
        self._scm_teco_sequen_audit.append(f"SCM:teco:SequencingRule:{rec_id}={value:.2f}")
        return scm_teco_sequen_rec

    def entropy_sequencing_rule_buckets(self, scm_teco_sequen_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SequencingRule."""
        if not scm_teco_sequen_points:
            return {"entity": "SequencingRule", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        scm_teco_sequen_lo, scm_teco_sequen_hi = min(scm_teco_sequen_points), max(scm_teco_sequen_points)
        scm_teco_sequen_span = (scm_teco_sequen_hi - scm_teco_sequen_lo) or 1.0
        scm_teco_sequen_hist = [0] * bins
        for scm_teco_sequen_p in scm_teco_sequen_points:
            scm_teco_sequen_bi = min(bins - 1, int(((scm_teco_sequen_p - scm_teco_sequen_lo) / scm_teco_sequen_span) * bins))
            scm_teco_sequen_hist[scm_teco_sequen_bi] += 1
        scm_teco_sequen_tot = float(len(scm_teco_sequen_points))
        scm_teco_sequen_ent = -sum((c / scm_teco_sequen_tot) * math.log2(c / scm_teco_sequen_tot) for c in scm_teco_sequen_hist if c > 0)
        return {
            "entity": "SequencingRule",
            "bins": scm_teco_sequen_hist,
            "entropy": round(scm_teco_sequen_ent, 4),
        }

    def filter_sequencing_rule_above_teco(self, min_cmi_writes: float = 25.0) -> List[ScormTelemetryCollectorSequencingRuleRecord]:
        """Return SequencingRule records in telemetry_collector where cmi_writes_teco >= threshold."""
        return [r for r in self._scm_teco_sequen_registry.values() if r.cmi_writes_teco >= min_cmi_writes]

    def export_sequencing_rule_snapshot_teco(self) -> str:
        """Serialize SequencingRule telemetry_collector registry state as JSON snapshot."""
        scm_teco_sequen_rows = [
            {
                "id": r.sequencing_rule_id,
                "stage": r.scorm_teco_stage,
                "cmi_writes": r.cmi_writes_teco,
                "score": r.compute_sequencing_rule_score_teco(),
            }
            for r in self._scm_teco_sequen_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "telemetry_collector", "entity": "SequencingRule", "rows": scm_teco_sequen_rows}, indent=2)

@dataclass
class ScormTelemetryCollectorRollupClauseRecord:
    """Performance Telemetry Collector record for RollupClause in Scorm (SCM)."""
    rollup_clause_id: str
    scorm_teco_stage: str = "TERMINATED"
    rollup_weight_teco: float = 6.0
    scm_teco_rollup_tags: List[str] = field(default_factory=lambda: ["SCM", "teco", "rollup_clause"])
    scm_teco_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_clause_score_teco(self, weight: float = 1.21) -> float:
        """Evaluate teco weighted rollup_weight score for RollupClause."""
        scm_teco_rollup_raw = (self.rollup_weight_teco * weight) + 2.0
        scm_teco_rollup_clamped = max(4.0, min(82.0, scm_teco_rollup_raw))
        return round(scm_teco_rollup_clamped, 4)

    def validate_rollup_clause_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RollupClause telemetry_collector invariants and rollup_weight bounds [4.0, 82.0]."""
        scm_teco_rollup_issues: List[str] = []
        if not self.rollup_clause_id:
            scm_teco_rollup_issues.append("SCM-teco-04: missing rollup_clause_id")
        if self.rollup_weight_teco < 4.0 or self.rollup_weight_teco > 82.0:
            scm_teco_rollup_issues.append(f"SCM-teco-04: rollup_weight={self.rollup_weight_teco} outside [4.0, 82.0]")
        if self.scorm_teco_stage not in SCM_TELEMETRY_COLLECTOR_STATES:
            scm_teco_rollup_issues.append(f"SCM-teco-04: invalid stage {self.scorm_teco_stage}")
        return len(scm_teco_rollup_issues) == 0, scm_teco_rollup_issues


class ScormTelemetryCollectorRollupClauseProcessor:
    """Performance Telemetry Collector processor for RollupClause within Scorm (SCM)."""

    SCM_ROLLUP_CLAUSE_LIMIT = 82
    SCM_ROLLUP_CLAUSE_FACTOR = 1.21

    def __init__(self):
        self._scm_teco_rollup_registry: Dict[str, ScormTelemetryCollectorRollupClauseRecord] = {}
        self._scm_teco_rollup_audit: List[str] = []

    def upsert_rollup_clause_teco(self, rec_id: str, value: float, stage: str = "TERMINATED") -> ScormTelemetryCollectorRollupClauseRecord:
        """Create or update RollupClause record with rollup_weight in telemetry_collector."""
        scm_teco_rollup_rec = ScormTelemetryCollectorRollupClauseRecord(
            rollup_clause_id=rec_id,
            scorm_teco_stage=stage,
            rollup_weight_teco=float(value),
        )
        self._scm_teco_rollup_registry[rec_id] = scm_teco_rollup_rec
        self._scm_teco_rollup_audit.append(f"SCM:teco:RollupClause:{rec_id}={value:.2f}")
        return scm_teco_rollup_rec

    def evaluate_rollup_clause_cohort(self, scm_teco_rollup_samples: List[float]) -> Dict[str, Any]:
        """Compute RollupClause cohort dispersion and z-score outlier count."""
        if not scm_teco_rollup_samples:
            return {"entity": "RollupClause", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        scm_teco_rollup_scaled = [round((v * self.SCM_ROLLUP_CLAUSE_FACTOR) + 2.0, 4) for v in scm_teco_rollup_samples]
        scm_teco_rollup_n = len(scm_teco_rollup_scaled)
        scm_teco_rollup_mean = sum(scm_teco_rollup_scaled) / float(scm_teco_rollup_n)
        scm_teco_rollup_var = sum((x - scm_teco_rollup_mean) ** 2 for x in scm_teco_rollup_scaled) / float(scm_teco_rollup_n)
        scm_teco_rollup_std = math.sqrt(scm_teco_rollup_var) or 1e-6
        scm_teco_rollup_outliers = sum(1 for x in scm_teco_rollup_scaled if abs(x - scm_teco_rollup_mean) > 2.0 * scm_teco_rollup_std)
        return {
            "entity": "RollupClause",
            "metric": "rollup_weight",
            "count": scm_teco_rollup_n,
            "mean": round(scm_teco_rollup_mean, 4),
            "std_dev": round(scm_teco_rollup_std, 4),
            "outliers": scm_teco_rollup_outliers,
        }

    def filter_rollup_clause_above_teco(self, min_rollup_weight: float = 14.5) -> List[ScormTelemetryCollectorRollupClauseRecord]:
        """Return RollupClause records in telemetry_collector where rollup_weight_teco >= threshold."""
        return [r for r in self._scm_teco_rollup_registry.values() if r.rollup_weight_teco >= min_rollup_weight]

    def export_rollup_clause_snapshot_teco(self) -> str:
        """Serialize RollupClause telemetry_collector registry state as JSON snapshot."""
        scm_teco_rollup_rows = [
            {
                "id": r.rollup_clause_id,
                "stage": r.scorm_teco_stage,
                "rollup_weight": r.rollup_weight_teco,
                "score": r.compute_rollup_clause_score_teco(),
            }
            for r in self._scm_teco_rollup_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "telemetry_collector", "entity": "RollupClause", "rows": scm_teco_rollup_rows}, indent=2)

@dataclass
class ScormTelemetryCollectorRteSessionRecord:
    """Performance Telemetry Collector record for RteSession in Scorm (SCM)."""
    rte_session_id: str
    scorm_teco_stage: str = "INITIALIZED"
    session_sec_teco: float = 18.9
    scm_teco_rte_se_tags: List[str] = field(default_factory=lambda: ["SCM", "teco", "rte_session"])
    scm_teco_rte_se_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rte_session_score_teco(self, weight: float = 1.38) -> float:
        """Evaluate teco weighted session_sec score for RteSession."""
        scm_teco_rte_se_raw = (self.session_sec_teco * weight) + 3.9
        scm_teco_rte_se_clamped = max(15.0, min(111.0, scm_teco_rte_se_raw))
        return round(scm_teco_rte_se_clamped, 4)

    def validate_rte_session_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RteSession telemetry_collector invariants and session_sec bounds [15.0, 111.0]."""
        scm_teco_rte_se_issues: List[str] = []
        if not self.rte_session_id:
            scm_teco_rte_se_issues.append("SCM-teco-05: missing rte_session_id")
        if self.session_sec_teco < 15.0 or self.session_sec_teco > 111.0:
            scm_teco_rte_se_issues.append(f"SCM-teco-05: session_sec={self.session_sec_teco} outside [15.0, 111.0]")
        if self.scorm_teco_stage not in SCM_TELEMETRY_COLLECTOR_STATES:
            scm_teco_rte_se_issues.append(f"SCM-teco-05: invalid stage {self.scorm_teco_stage}")
        return len(scm_teco_rte_se_issues) == 0, scm_teco_rte_se_issues


class ScormTelemetryCollectorRteSessionProcessor:
    """Performance Telemetry Collector processor for RteSession within Scorm (SCM)."""

    SCM_RTE_SESSION_LIMIT = 111
    SCM_RTE_SESSION_FACTOR = 1.38

    def __init__(self):
        self._scm_teco_rte_se_registry: Dict[str, ScormTelemetryCollectorRteSessionRecord] = {}
        self._scm_teco_rte_se_audit: List[str] = []

    def upsert_rte_session_teco(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormTelemetryCollectorRteSessionRecord:
        """Create or update RteSession record with session_sec in telemetry_collector."""
        scm_teco_rte_se_rec = ScormTelemetryCollectorRteSessionRecord(
            rte_session_id=rec_id,
            scorm_teco_stage=stage,
            session_sec_teco=float(value),
        )
        self._scm_teco_rte_se_registry[rec_id] = scm_teco_rte_se_rec
        self._scm_teco_rte_se_audit.append(f"SCM:teco:RteSession:{rec_id}={value:.2f}")
        return scm_teco_rte_se_rec

    def smooth_rte_session_series(self, scm_teco_rte_se_series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over RteSession session_sec time series."""
        if not scm_teco_rte_se_series:
            return {"entity": "RteSession", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        scm_teco_rte_se_ema = scm_teco_rte_se_series[0] * self.SCM_RTE_SESSION_FACTOR
        scm_teco_rte_se_prev = scm_teco_rte_se_ema
        for scm_teco_rte_se_pt in scm_teco_rte_se_series[1:]:
            scm_teco_rte_se_prev = scm_teco_rte_se_ema
            scm_teco_rte_se_adj = (scm_teco_rte_se_pt * self.SCM_RTE_SESSION_FACTOR) + 3.9
            scm_teco_rte_se_ema = (alpha * scm_teco_rte_se_adj) + ((1.0 - alpha) * scm_teco_rte_se_ema)
        return {
            "entity": "RteSession",
            "metric": "session_sec",
            "ema": round(scm_teco_rte_se_ema, 4),
            "slope": round(scm_teco_rte_se_ema - scm_teco_rte_se_prev, 4),
        }

    def filter_rte_session_above_teco(self, min_session_sec: float = 29.0) -> List[ScormTelemetryCollectorRteSessionRecord]:
        """Return RteSession records in telemetry_collector where session_sec_teco >= threshold."""
        return [r for r in self._scm_teco_rte_se_registry.values() if r.session_sec_teco >= min_session_sec]

    def export_rte_session_snapshot_teco(self) -> str:
        """Serialize RteSession telemetry_collector registry state as JSON snapshot."""
        scm_teco_rte_se_rows = [
            {
                "id": r.rte_session_id,
                "stage": r.scorm_teco_stage,
                "session_sec": r.session_sec_teco,
                "score": r.compute_rte_session_score_teco(),
            }
            for r in self._scm_teco_rte_se_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "telemetry_collector", "entity": "RteSession", "rows": scm_teco_rte_se_rows}, indent=2)

@dataclass
class ScormTelemetryCollectorObjectiveMapRecord:
    """Performance Telemetry Collector record for ObjectiveMap in Scorm (SCM)."""
    objective_map_id: str
    scorm_teco_stage: str = "BROWSED"
    scaled_score_teco: float = 2.1
    scm_teco_object_tags: List[str] = field(default_factory=lambda: ["SCM", "teco", "objective_map"])
    scm_teco_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_teco(self, weight: float = 1.55) -> float:
        """Evaluate teco weighted scaled_score score for ObjectiveMap."""
        scm_teco_object_raw = (self.scaled_score_teco * weight) + 1.1
        scm_teco_object_clamped = max(1.0, min(140.0, scm_teco_object_raw))
        return round(scm_teco_object_clamped, 4)

    def validate_objective_map_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap telemetry_collector invariants and scaled_score bounds [1.0, 140.0]."""
        scm_teco_object_issues: List[str] = []
        if not self.objective_map_id:
            scm_teco_object_issues.append("SCM-teco-06: missing objective_map_id")
        if self.scaled_score_teco < 1.0 or self.scaled_score_teco > 140.0:
            scm_teco_object_issues.append(f"SCM-teco-06: scaled_score={self.scaled_score_teco} outside [1.0, 140.0]")
        if self.scorm_teco_stage not in SCM_TELEMETRY_COLLECTOR_STATES:
            scm_teco_object_issues.append(f"SCM-teco-06: invalid stage {self.scorm_teco_stage}")
        return len(scm_teco_object_issues) == 0, scm_teco_object_issues


class ScormTelemetryCollectorObjectiveMapProcessor:
    """Performance Telemetry Collector processor for ObjectiveMap within Scorm (SCM)."""

    SCM_OBJECTIVE_MAP_LIMIT = 140
    SCM_OBJECTIVE_MAP_FACTOR = 1.55

    def __init__(self):
        self._scm_teco_object_registry: Dict[str, ScormTelemetryCollectorObjectiveMapRecord] = {}
        self._scm_teco_object_audit: List[str] = []

    def upsert_objective_map_teco(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormTelemetryCollectorObjectiveMapRecord:
        """Create or update ObjectiveMap record with scaled_score in telemetry_collector."""
        scm_teco_object_rec = ScormTelemetryCollectorObjectiveMapRecord(
            objective_map_id=rec_id,
            scorm_teco_stage=stage,
            scaled_score_teco=float(value),
        )
        self._scm_teco_object_registry[rec_id] = scm_teco_object_rec
        self._scm_teco_object_audit.append(f"SCM:teco:ObjectiveMap:{rec_id}={value:.2f}")
        return scm_teco_object_rec

    def quantiles_objective_map_band(self, scm_teco_object_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ObjectiveMap scaled_score."""
        if not scm_teco_object_values:
            return {"entity": "ObjectiveMap", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        scm_teco_object_sorted = sorted(round(v * self.SCM_OBJECTIVE_MAP_FACTOR + 1.1, 4) for v in scm_teco_object_values)
        scm_teco_object_k = len(scm_teco_object_sorted) - 1
        scm_teco_object_p25 = scm_teco_object_sorted[int(0.25 * scm_teco_object_k)]
        scm_teco_object_p50 = scm_teco_object_sorted[int(0.50 * scm_teco_object_k)]
        scm_teco_object_p90 = scm_teco_object_sorted[int(0.90 * scm_teco_object_k)]
        return {
            "entity": "ObjectiveMap",
            "metric": "scaled_score",
            "p25": scm_teco_object_p25,
            "p50": scm_teco_object_p50,
            "p90": scm_teco_object_p90,
        }

    def filter_objective_map_above_teco(self, min_scaled_score: float = 18.5) -> List[ScormTelemetryCollectorObjectiveMapRecord]:
        """Return ObjectiveMap records in telemetry_collector where scaled_score_teco >= threshold."""
        return [r for r in self._scm_teco_object_registry.values() if r.scaled_score_teco >= min_scaled_score]

    def export_objective_map_snapshot_teco(self) -> str:
        """Serialize ObjectiveMap telemetry_collector registry state as JSON snapshot."""
        scm_teco_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.scorm_teco_stage,
                "scaled_score": r.scaled_score_teco,
                "score": r.compute_objective_map_score_teco(),
            }
            for r in self._scm_teco_object_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "telemetry_collector", "entity": "ObjectiveMap", "rows": scm_teco_object_rows}, indent=2)
