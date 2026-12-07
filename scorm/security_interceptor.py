"""Enterprise LMS Scorm: Security Boundary Interceptor.

Domain Code: SCM | Module: scorm.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for ScoManifest, CmiDataTree, and SequencingRule.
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

SCM_SECURITY_INTERCEPTOR_VERSION = "2.6.9"
SCM_SECURITY_INTERCEPTOR_SEED = 409
SCM_SECURITY_INTERCEPTOR_STATES = ('INITIALIZED', 'BROWSED', 'COMPLETED', 'TERMINATED')
SCM_SECURITY_INTERCEPTOR_METRICS = ('session_sec', 'scaled_score', 'cmi_writes', 'rollup_weight')


@dataclass
class ScormSecurityInterceptorDescriptor:
    """Typed descriptor for Scorm ScoManifest (SCM)."""
    scorm_uid: str = field(default_factory=lambda: f"SCM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScoManifest"
    lifecycle_state: str = "INITIALIZED"
    session_sec: float = 0.34
    scaled_score: float = 1.95
    cmi_writes: float = 59.0
    rollup_weight: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["scorm", "scm", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_scm(self) -> str:
        """Generate deterministic SHA-256 signature for ScoManifest."""
        raw_str = f"{self.scorm_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.session_sec:.4f}|scm_security_interceptor_409"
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

class ScormSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Scorm (SCM)."""

    def __init__(self, capacity: float = 29.0, refill_per_sec: float = 6.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._scorm_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_sco_manifest_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for ScoManifest actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._scorm_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._scorm_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._scorm_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_cmi_data_tree_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from CmiDataTree input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class ScormSecurityInterceptorScoManifestRecord:
    """Security Boundary Interceptor record for ScoManifest in Scorm (SCM)."""
    sco_manifest_id: str
    scorm_sein_stage: str = "INITIALIZED"
    session_sec_sein: float = 10.5
    scm_sein_sco_ma_tags: List[str] = field(default_factory=lambda: ["SCM", "sein", "sco_manifest"])
    scm_sein_sco_ma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sco_manifest_score_sein(self, weight: float = 1.69) -> float:
        """Evaluate sein weighted session_sec score for ScoManifest."""
        scm_sein_sco_ma_raw = (self.session_sec_sein * weight) + 0.5
        scm_sein_sco_ma_clamped = max(10.0, min(159.0, scm_sein_sco_ma_raw))
        return round(scm_sein_sco_ma_clamped, 4)

    def validate_sco_manifest_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ScoManifest security_interceptor invariants and session_sec bounds [10.0, 159.0]."""
        scm_sein_sco_ma_issues: List[str] = []
        if not self.sco_manifest_id:
            scm_sein_sco_ma_issues.append("SCM-sein-01: missing sco_manifest_id")
        if self.session_sec_sein < 10.0 or self.session_sec_sein > 159.0:
            scm_sein_sco_ma_issues.append(f"SCM-sein-01: session_sec={self.session_sec_sein} outside [10.0, 159.0]")
        if self.scorm_sein_stage not in SCM_SECURITY_INTERCEPTOR_STATES:
            scm_sein_sco_ma_issues.append(f"SCM-sein-01: invalid stage {self.scorm_sein_stage}")
        return len(scm_sein_sco_ma_issues) == 0, scm_sein_sco_ma_issues


class ScormSecurityInterceptorScoManifestProcessor:
    """Security Boundary Interceptor processor for ScoManifest within Scorm (SCM)."""

    SCM_SCO_MANIFEST_LIMIT = 159
    SCM_SCO_MANIFEST_FACTOR = 1.69

    def __init__(self):
        self._scm_sein_sco_ma_registry: Dict[str, ScormSecurityInterceptorScoManifestRecord] = {}
        self._scm_sein_sco_ma_audit: List[str] = []

    def upsert_sco_manifest_sein(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormSecurityInterceptorScoManifestRecord:
        """Create or update ScoManifest record with session_sec in security_interceptor."""
        scm_sein_sco_ma_rec = ScormSecurityInterceptorScoManifestRecord(
            sco_manifest_id=rec_id,
            scorm_sein_stage=stage,
            session_sec_sein=float(value),
        )
        self._scm_sein_sco_ma_registry[rec_id] = scm_sein_sco_ma_rec
        self._scm_sein_sco_ma_audit.append(f"SCM:sein:ScoManifest:{rec_id}={value:.2f}")
        return scm_sein_sco_ma_rec

    def entropy_sco_manifest_buckets(self, scm_sein_sco_ma_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ScoManifest."""
        if not scm_sein_sco_ma_points:
            return {"entity": "ScoManifest", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        scm_sein_sco_ma_lo, scm_sein_sco_ma_hi = min(scm_sein_sco_ma_points), max(scm_sein_sco_ma_points)
        scm_sein_sco_ma_span = (scm_sein_sco_ma_hi - scm_sein_sco_ma_lo) or 1.0
        scm_sein_sco_ma_hist = [0] * bins
        for scm_sein_sco_ma_p in scm_sein_sco_ma_points:
            scm_sein_sco_ma_bi = min(bins - 1, int(((scm_sein_sco_ma_p - scm_sein_sco_ma_lo) / scm_sein_sco_ma_span) * bins))
            scm_sein_sco_ma_hist[scm_sein_sco_ma_bi] += 1
        scm_sein_sco_ma_tot = float(len(scm_sein_sco_ma_points))
        scm_sein_sco_ma_ent = -sum((c / scm_sein_sco_ma_tot) * math.log2(c / scm_sein_sco_ma_tot) for c in scm_sein_sco_ma_hist if c > 0)
        return {
            "entity": "ScoManifest",
            "bins": scm_sein_sco_ma_hist,
            "entropy": round(scm_sein_sco_ma_ent, 4),
        }

    def filter_sco_manifest_above_sein(self, min_session_sec: float = 10.0) -> List[ScormSecurityInterceptorScoManifestRecord]:
        """Return ScoManifest records in security_interceptor where session_sec_sein >= threshold."""
        return [r for r in self._scm_sein_sco_ma_registry.values() if r.session_sec_sein >= min_session_sec]

    def export_sco_manifest_snapshot_sein(self) -> str:
        """Serialize ScoManifest security_interceptor registry state as JSON snapshot."""
        scm_sein_sco_ma_rows = [
            {
                "id": r.sco_manifest_id,
                "stage": r.scorm_sein_stage,
                "session_sec": r.session_sec_sein,
                "score": r.compute_sco_manifest_score_sein(),
            }
            for r in self._scm_sein_sco_ma_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "security_interceptor", "entity": "ScoManifest", "rows": scm_sein_sco_ma_rows}, indent=2)

@dataclass
class ScormSecurityInterceptorCmiDataTreeRecord:
    """Security Boundary Interceptor record for CmiDataTree in Scorm (SCM)."""
    cmi_data_tree_id: str
    scorm_sein_stage: str = "BROWSED"
    scaled_score_sein: float = 24.8
    scm_sein_cmi_da_tags: List[str] = field(default_factory=lambda: ["SCM", "sein", "cmi_data_tree"])
    scm_sein_cmi_da_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cmi_data_tree_score_sein(self, weight: float = 1.01) -> float:
        """Evaluate sein weighted scaled_score score for CmiDataTree."""
        scm_sein_cmi_da_raw = (self.scaled_score_sein * weight) + 3.8
        scm_sein_cmi_da_clamped = max(21.0, min(188.0, scm_sein_cmi_da_raw))
        return round(scm_sein_cmi_da_clamped, 4)

    def validate_cmi_data_tree_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CmiDataTree security_interceptor invariants and scaled_score bounds [21.0, 188.0]."""
        scm_sein_cmi_da_issues: List[str] = []
        if not self.cmi_data_tree_id:
            scm_sein_cmi_da_issues.append("SCM-sein-02: missing cmi_data_tree_id")
        if self.scaled_score_sein < 21.0 or self.scaled_score_sein > 188.0:
            scm_sein_cmi_da_issues.append(f"SCM-sein-02: scaled_score={self.scaled_score_sein} outside [21.0, 188.0]")
        if self.scorm_sein_stage not in SCM_SECURITY_INTERCEPTOR_STATES:
            scm_sein_cmi_da_issues.append(f"SCM-sein-02: invalid stage {self.scorm_sein_stage}")
        return len(scm_sein_cmi_da_issues) == 0, scm_sein_cmi_da_issues


class ScormSecurityInterceptorCmiDataTreeProcessor:
    """Security Boundary Interceptor processor for CmiDataTree within Scorm (SCM)."""

    SCM_CMI_DATA_TREE_LIMIT = 188
    SCM_CMI_DATA_TREE_FACTOR = 1.01

    def __init__(self):
        self._scm_sein_cmi_da_registry: Dict[str, ScormSecurityInterceptorCmiDataTreeRecord] = {}
        self._scm_sein_cmi_da_audit: List[str] = []

    def upsert_cmi_data_tree_sein(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormSecurityInterceptorCmiDataTreeRecord:
        """Create or update CmiDataTree record with scaled_score in security_interceptor."""
        scm_sein_cmi_da_rec = ScormSecurityInterceptorCmiDataTreeRecord(
            cmi_data_tree_id=rec_id,
            scorm_sein_stage=stage,
            scaled_score_sein=float(value),
        )
        self._scm_sein_cmi_da_registry[rec_id] = scm_sein_cmi_da_rec
        self._scm_sein_cmi_da_audit.append(f"SCM:sein:CmiDataTree:{rec_id}={value:.2f}")
        return scm_sein_cmi_da_rec

    def evaluate_cmi_data_tree_cohort(self, scm_sein_cmi_da_samples: List[float]) -> Dict[str, Any]:
        """Compute CmiDataTree cohort dispersion and z-score outlier count."""
        if not scm_sein_cmi_da_samples:
            return {"entity": "CmiDataTree", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        scm_sein_cmi_da_scaled = [round((v * self.SCM_CMI_DATA_TREE_FACTOR) + 3.8, 4) for v in scm_sein_cmi_da_samples]
        scm_sein_cmi_da_n = len(scm_sein_cmi_da_scaled)
        scm_sein_cmi_da_mean = sum(scm_sein_cmi_da_scaled) / float(scm_sein_cmi_da_n)
        scm_sein_cmi_da_var = sum((x - scm_sein_cmi_da_mean) ** 2 for x in scm_sein_cmi_da_scaled) / float(scm_sein_cmi_da_n)
        scm_sein_cmi_da_std = math.sqrt(scm_sein_cmi_da_var) or 1e-6
        scm_sein_cmi_da_outliers = sum(1 for x in scm_sein_cmi_da_scaled if abs(x - scm_sein_cmi_da_mean) > 2.0 * scm_sein_cmi_da_std)
        return {
            "entity": "CmiDataTree",
            "metric": "scaled_score",
            "count": scm_sein_cmi_da_n,
            "mean": round(scm_sein_cmi_da_mean, 4),
            "std_dev": round(scm_sein_cmi_da_std, 4),
            "outliers": scm_sein_cmi_da_outliers,
        }

    def filter_cmi_data_tree_above_sein(self, min_scaled_score: float = 24.5) -> List[ScormSecurityInterceptorCmiDataTreeRecord]:
        """Return CmiDataTree records in security_interceptor where scaled_score_sein >= threshold."""
        return [r for r in self._scm_sein_cmi_da_registry.values() if r.scaled_score_sein >= min_scaled_score]

    def export_cmi_data_tree_snapshot_sein(self) -> str:
        """Serialize CmiDataTree security_interceptor registry state as JSON snapshot."""
        scm_sein_cmi_da_rows = [
            {
                "id": r.cmi_data_tree_id,
                "stage": r.scorm_sein_stage,
                "scaled_score": r.scaled_score_sein,
                "score": r.compute_cmi_data_tree_score_sein(),
            }
            for r in self._scm_sein_cmi_da_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "security_interceptor", "entity": "CmiDataTree", "rows": scm_sein_cmi_da_rows}, indent=2)

@dataclass
class ScormSecurityInterceptorSequencingRuleRecord:
    """Security Boundary Interceptor record for SequencingRule in Scorm (SCM)."""
    sequencing_rule_id: str
    scorm_sein_stage: str = "COMPLETED"
    cmi_writes_sein: float = 9.4
    scm_sein_sequen_tags: List[str] = field(default_factory=lambda: ["SCM", "sein", "sequencing_rule"])
    scm_sein_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequencing_rule_score_sein(self, weight: float = 1.18) -> float:
        """Evaluate sein weighted cmi_writes score for SequencingRule."""
        scm_sein_sequen_raw = (self.cmi_writes_sein * weight) + 2.4
        scm_sein_sequen_clamped = max(7.0, min(67.0, scm_sein_sequen_raw))
        return round(scm_sein_sequen_clamped, 4)

    def validate_sequencing_rule_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SequencingRule security_interceptor invariants and cmi_writes bounds [7.0, 67.0]."""
        scm_sein_sequen_issues: List[str] = []
        if not self.sequencing_rule_id:
            scm_sein_sequen_issues.append("SCM-sein-03: missing sequencing_rule_id")
        if self.cmi_writes_sein < 7.0 or self.cmi_writes_sein > 67.0:
            scm_sein_sequen_issues.append(f"SCM-sein-03: cmi_writes={self.cmi_writes_sein} outside [7.0, 67.0]")
        if self.scorm_sein_stage not in SCM_SECURITY_INTERCEPTOR_STATES:
            scm_sein_sequen_issues.append(f"SCM-sein-03: invalid stage {self.scorm_sein_stage}")
        return len(scm_sein_sequen_issues) == 0, scm_sein_sequen_issues


class ScormSecurityInterceptorSequencingRuleProcessor:
    """Security Boundary Interceptor processor for SequencingRule within Scorm (SCM)."""

    SCM_SEQUENCING_RULE_LIMIT = 67
    SCM_SEQUENCING_RULE_FACTOR = 1.18

    def __init__(self):
        self._scm_sein_sequen_registry: Dict[str, ScormSecurityInterceptorSequencingRuleRecord] = {}
        self._scm_sein_sequen_audit: List[str] = []

    def upsert_sequencing_rule_sein(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ScormSecurityInterceptorSequencingRuleRecord:
        """Create or update SequencingRule record with cmi_writes in security_interceptor."""
        scm_sein_sequen_rec = ScormSecurityInterceptorSequencingRuleRecord(
            sequencing_rule_id=rec_id,
            scorm_sein_stage=stage,
            cmi_writes_sein=float(value),
        )
        self._scm_sein_sequen_registry[rec_id] = scm_sein_sequen_rec
        self._scm_sein_sequen_audit.append(f"SCM:sein:SequencingRule:{rec_id}={value:.2f}")
        return scm_sein_sequen_rec

    def smooth_sequencing_rule_series(self, scm_sein_sequen_series: List[float], alpha: float = 0.66) -> Dict[str, Any]:
        """Apply exponential smoothing over SequencingRule cmi_writes time series."""
        if not scm_sein_sequen_series:
            return {"entity": "SequencingRule", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        scm_sein_sequen_ema = scm_sein_sequen_series[0] * self.SCM_SEQUENCING_RULE_FACTOR
        scm_sein_sequen_prev = scm_sein_sequen_ema
        for scm_sein_sequen_pt in scm_sein_sequen_series[1:]:
            scm_sein_sequen_prev = scm_sein_sequen_ema
            scm_sein_sequen_adj = (scm_sein_sequen_pt * self.SCM_SEQUENCING_RULE_FACTOR) + 2.4
            scm_sein_sequen_ema = (alpha * scm_sein_sequen_adj) + ((1.0 - alpha) * scm_sein_sequen_ema)
        return {
            "entity": "SequencingRule",
            "metric": "cmi_writes",
            "ema": round(scm_sein_sequen_ema, 4),
            "slope": round(scm_sein_sequen_ema - scm_sein_sequen_prev, 4),
        }

    def filter_sequencing_rule_above_sein(self, min_cmi_writes: float = 14.0) -> List[ScormSecurityInterceptorSequencingRuleRecord]:
        """Return SequencingRule records in security_interceptor where cmi_writes_sein >= threshold."""
        return [r for r in self._scm_sein_sequen_registry.values() if r.cmi_writes_sein >= min_cmi_writes]

    def export_sequencing_rule_snapshot_sein(self) -> str:
        """Serialize SequencingRule security_interceptor registry state as JSON snapshot."""
        scm_sein_sequen_rows = [
            {
                "id": r.sequencing_rule_id,
                "stage": r.scorm_sein_stage,
                "cmi_writes": r.cmi_writes_sein,
                "score": r.compute_sequencing_rule_score_sein(),
            }
            for r in self._scm_sein_sequen_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "security_interceptor", "entity": "SequencingRule", "rows": scm_sein_sequen_rows}, indent=2)

@dataclass
class ScormSecurityInterceptorRollupClauseRecord:
    """Security Boundary Interceptor record for RollupClause in Scorm (SCM)."""
    rollup_clause_id: str
    scorm_sein_stage: str = "TERMINATED"
    rollup_weight_sein: float = 19.0
    scm_sein_rollup_tags: List[str] = field(default_factory=lambda: ["SCM", "sein", "rollup_clause"])
    scm_sein_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_clause_score_sein(self, weight: float = 1.35) -> float:
        """Evaluate sein weighted rollup_weight score for RollupClause."""
        scm_sein_rollup_raw = (self.rollup_weight_sein * weight) + 1.0
        scm_sein_rollup_clamped = max(18.0, min(96.0, scm_sein_rollup_raw))
        return round(scm_sein_rollup_clamped, 4)

    def validate_rollup_clause_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RollupClause security_interceptor invariants and rollup_weight bounds [18.0, 96.0]."""
        scm_sein_rollup_issues: List[str] = []
        if not self.rollup_clause_id:
            scm_sein_rollup_issues.append("SCM-sein-04: missing rollup_clause_id")
        if self.rollup_weight_sein < 18.0 or self.rollup_weight_sein > 96.0:
            scm_sein_rollup_issues.append(f"SCM-sein-04: rollup_weight={self.rollup_weight_sein} outside [18.0, 96.0]")
        if self.scorm_sein_stage not in SCM_SECURITY_INTERCEPTOR_STATES:
            scm_sein_rollup_issues.append(f"SCM-sein-04: invalid stage {self.scorm_sein_stage}")
        return len(scm_sein_rollup_issues) == 0, scm_sein_rollup_issues


class ScormSecurityInterceptorRollupClauseProcessor:
    """Security Boundary Interceptor processor for RollupClause within Scorm (SCM)."""

    SCM_ROLLUP_CLAUSE_LIMIT = 96
    SCM_ROLLUP_CLAUSE_FACTOR = 1.35

    def __init__(self):
        self._scm_sein_rollup_registry: Dict[str, ScormSecurityInterceptorRollupClauseRecord] = {}
        self._scm_sein_rollup_audit: List[str] = []

    def upsert_rollup_clause_sein(self, rec_id: str, value: float, stage: str = "TERMINATED") -> ScormSecurityInterceptorRollupClauseRecord:
        """Create or update RollupClause record with rollup_weight in security_interceptor."""
        scm_sein_rollup_rec = ScormSecurityInterceptorRollupClauseRecord(
            rollup_clause_id=rec_id,
            scorm_sein_stage=stage,
            rollup_weight_sein=float(value),
        )
        self._scm_sein_rollup_registry[rec_id] = scm_sein_rollup_rec
        self._scm_sein_rollup_audit.append(f"SCM:sein:RollupClause:{rec_id}={value:.2f}")
        return scm_sein_rollup_rec

    def quantiles_rollup_clause_band(self, scm_sein_rollup_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RollupClause rollup_weight."""
        if not scm_sein_rollup_values:
            return {"entity": "RollupClause", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        scm_sein_rollup_sorted = sorted(round(v * self.SCM_ROLLUP_CLAUSE_FACTOR + 1.0, 4) for v in scm_sein_rollup_values)
        scm_sein_rollup_k = len(scm_sein_rollup_sorted) - 1
        scm_sein_rollup_p25 = scm_sein_rollup_sorted[int(0.25 * scm_sein_rollup_k)]
        scm_sein_rollup_p50 = scm_sein_rollup_sorted[int(0.50 * scm_sein_rollup_k)]
        scm_sein_rollup_p90 = scm_sein_rollup_sorted[int(0.90 * scm_sein_rollup_k)]
        return {
            "entity": "RollupClause",
            "metric": "rollup_weight",
            "p25": scm_sein_rollup_p25,
            "p50": scm_sein_rollup_p50,
            "p90": scm_sein_rollup_p90,
        }

    def filter_rollup_clause_above_sein(self, min_rollup_weight: float = 28.5) -> List[ScormSecurityInterceptorRollupClauseRecord]:
        """Return RollupClause records in security_interceptor where rollup_weight_sein >= threshold."""
        return [r for r in self._scm_sein_rollup_registry.values() if r.rollup_weight_sein >= min_rollup_weight]

    def export_rollup_clause_snapshot_sein(self) -> str:
        """Serialize RollupClause security_interceptor registry state as JSON snapshot."""
        scm_sein_rollup_rows = [
            {
                "id": r.rollup_clause_id,
                "stage": r.scorm_sein_stage,
                "rollup_weight": r.rollup_weight_sein,
                "score": r.compute_rollup_clause_score_sein(),
            }
            for r in self._scm_sein_rollup_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "security_interceptor", "entity": "RollupClause", "rows": scm_sein_rollup_rows}, indent=2)

@dataclass
class ScormSecurityInterceptorRteSessionRecord:
    """Security Boundary Interceptor record for RteSession in Scorm (SCM)."""
    rte_session_id: str
    scorm_sein_stage: str = "INITIALIZED"
    session_sec_sein: float = 8.3
    scm_sein_rte_se_tags: List[str] = field(default_factory=lambda: ["SCM", "sein", "rte_session"])
    scm_sein_rte_se_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rte_session_score_sein(self, weight: float = 1.52) -> float:
        """Evaluate sein weighted session_sec score for RteSession."""
        scm_sein_rte_se_raw = (self.session_sec_sein * weight) + 4.3
        scm_sein_rte_se_clamped = max(4.0, min(125.0, scm_sein_rte_se_raw))
        return round(scm_sein_rte_se_clamped, 4)

    def validate_rte_session_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RteSession security_interceptor invariants and session_sec bounds [4.0, 125.0]."""
        scm_sein_rte_se_issues: List[str] = []
        if not self.rte_session_id:
            scm_sein_rte_se_issues.append("SCM-sein-05: missing rte_session_id")
        if self.session_sec_sein < 4.0 or self.session_sec_sein > 125.0:
            scm_sein_rte_se_issues.append(f"SCM-sein-05: session_sec={self.session_sec_sein} outside [4.0, 125.0]")
        if self.scorm_sein_stage not in SCM_SECURITY_INTERCEPTOR_STATES:
            scm_sein_rte_se_issues.append(f"SCM-sein-05: invalid stage {self.scorm_sein_stage}")
        return len(scm_sein_rte_se_issues) == 0, scm_sein_rte_se_issues


class ScormSecurityInterceptorRteSessionProcessor:
    """Security Boundary Interceptor processor for RteSession within Scorm (SCM)."""

    SCM_RTE_SESSION_LIMIT = 125
    SCM_RTE_SESSION_FACTOR = 1.52

    def __init__(self):
        self._scm_sein_rte_se_registry: Dict[str, ScormSecurityInterceptorRteSessionRecord] = {}
        self._scm_sein_rte_se_audit: List[str] = []

    def upsert_rte_session_sein(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormSecurityInterceptorRteSessionRecord:
        """Create or update RteSession record with session_sec in security_interceptor."""
        scm_sein_rte_se_rec = ScormSecurityInterceptorRteSessionRecord(
            rte_session_id=rec_id,
            scorm_sein_stage=stage,
            session_sec_sein=float(value),
        )
        self._scm_sein_rte_se_registry[rec_id] = scm_sein_rte_se_rec
        self._scm_sein_rte_se_audit.append(f"SCM:sein:RteSession:{rec_id}={value:.2f}")
        return scm_sein_rte_se_rec

    def audit_rte_session_drift(self, scm_sein_rte_se_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RteSession threshold drift and integrity digest."""
        scm_sein_rte_se_breaches = [x for x in scm_sein_rte_se_obs if x < 4.0 or x > 125.0]
        scm_sein_rte_se_digest_src = f"SCM:sein:RteSession:{len(scm_sein_rte_se_obs)}:{len(scm_sein_rte_se_breaches)}"
        scm_sein_rte_se_digest = hashlib.sha256(scm_sein_rte_se_digest_src.encode("utf-8")).hexdigest()[:16]
        scm_sein_rte_se_ratio = round(len(scm_sein_rte_se_breaches) / float(len(scm_sein_rte_se_obs)), 4) if scm_sein_rte_se_obs else 0.0
        return {
            "entity": "RteSession",
            "total": len(scm_sein_rte_se_obs),
            "breaches": len(scm_sein_rte_se_breaches),
            "breach_ratio": scm_sein_rte_se_ratio,
            "digest": scm_sein_rte_se_digest,
        }

    def filter_rte_session_above_sein(self, min_session_sec: float = 18.0) -> List[ScormSecurityInterceptorRteSessionRecord]:
        """Return RteSession records in security_interceptor where session_sec_sein >= threshold."""
        return [r for r in self._scm_sein_rte_se_registry.values() if r.session_sec_sein >= min_session_sec]

    def export_rte_session_snapshot_sein(self) -> str:
        """Serialize RteSession security_interceptor registry state as JSON snapshot."""
        scm_sein_rte_se_rows = [
            {
                "id": r.rte_session_id,
                "stage": r.scorm_sein_stage,
                "session_sec": r.session_sec_sein,
                "score": r.compute_rte_session_score_sein(),
            }
            for r in self._scm_sein_rte_se_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "security_interceptor", "entity": "RteSession", "rows": scm_sein_rte_se_rows}, indent=2)

@dataclass
class ScormSecurityInterceptorObjectiveMapRecord:
    """Security Boundary Interceptor record for ObjectiveMap in Scorm (SCM)."""
    objective_map_id: str
    scorm_sein_stage: str = "BROWSED"
    scaled_score_sein: float = 17.9
    scm_sein_object_tags: List[str] = field(default_factory=lambda: ["SCM", "sein", "objective_map"])
    scm_sein_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_sein(self, weight: float = 1.69) -> float:
        """Evaluate sein weighted scaled_score score for ObjectiveMap."""
        scm_sein_object_raw = (self.scaled_score_sein * weight) + 2.9
        scm_sein_object_clamped = max(15.0, min(154.0, scm_sein_object_raw))
        return round(scm_sein_object_clamped, 4)

    def validate_objective_map_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap security_interceptor invariants and scaled_score bounds [15.0, 154.0]."""
        scm_sein_object_issues: List[str] = []
        if not self.objective_map_id:
            scm_sein_object_issues.append("SCM-sein-06: missing objective_map_id")
        if self.scaled_score_sein < 15.0 or self.scaled_score_sein > 154.0:
            scm_sein_object_issues.append(f"SCM-sein-06: scaled_score={self.scaled_score_sein} outside [15.0, 154.0]")
        if self.scorm_sein_stage not in SCM_SECURITY_INTERCEPTOR_STATES:
            scm_sein_object_issues.append(f"SCM-sein-06: invalid stage {self.scorm_sein_stage}")
        return len(scm_sein_object_issues) == 0, scm_sein_object_issues


class ScormSecurityInterceptorObjectiveMapProcessor:
    """Security Boundary Interceptor processor for ObjectiveMap within Scorm (SCM)."""

    SCM_OBJECTIVE_MAP_LIMIT = 154
    SCM_OBJECTIVE_MAP_FACTOR = 1.69

    def __init__(self):
        self._scm_sein_object_registry: Dict[str, ScormSecurityInterceptorObjectiveMapRecord] = {}
        self._scm_sein_object_audit: List[str] = []

    def upsert_objective_map_sein(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormSecurityInterceptorObjectiveMapRecord:
        """Create or update ObjectiveMap record with scaled_score in security_interceptor."""
        scm_sein_object_rec = ScormSecurityInterceptorObjectiveMapRecord(
            objective_map_id=rec_id,
            scorm_sein_stage=stage,
            scaled_score_sein=float(value),
        )
        self._scm_sein_object_registry[rec_id] = scm_sein_object_rec
        self._scm_sein_object_audit.append(f"SCM:sein:ObjectiveMap:{rec_id}={value:.2f}")
        return scm_sein_object_rec

    def entropy_objective_map_buckets(self, scm_sein_object_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ObjectiveMap."""
        if not scm_sein_object_points:
            return {"entity": "ObjectiveMap", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        scm_sein_object_lo, scm_sein_object_hi = min(scm_sein_object_points), max(scm_sein_object_points)
        scm_sein_object_span = (scm_sein_object_hi - scm_sein_object_lo) or 1.0
        scm_sein_object_hist = [0] * bins
        for scm_sein_object_p in scm_sein_object_points:
            scm_sein_object_bi = min(bins - 1, int(((scm_sein_object_p - scm_sein_object_lo) / scm_sein_object_span) * bins))
            scm_sein_object_hist[scm_sein_object_bi] += 1
        scm_sein_object_tot = float(len(scm_sein_object_points))
        scm_sein_object_ent = -sum((c / scm_sein_object_tot) * math.log2(c / scm_sein_object_tot) for c in scm_sein_object_hist if c > 0)
        return {
            "entity": "ObjectiveMap",
            "bins": scm_sein_object_hist,
            "entropy": round(scm_sein_object_ent, 4),
        }

    def filter_objective_map_above_sein(self, min_scaled_score: float = 32.5) -> List[ScormSecurityInterceptorObjectiveMapRecord]:
        """Return ObjectiveMap records in security_interceptor where scaled_score_sein >= threshold."""
        return [r for r in self._scm_sein_object_registry.values() if r.scaled_score_sein >= min_scaled_score]

    def export_objective_map_snapshot_sein(self) -> str:
        """Serialize ObjectiveMap security_interceptor registry state as JSON snapshot."""
        scm_sein_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.scorm_sein_stage,
                "scaled_score": r.scaled_score_sein,
                "score": r.compute_objective_map_score_sein(),
            }
            for r in self._scm_sein_object_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "security_interceptor", "entity": "ObjectiveMap", "rows": scm_sein_object_rows}, indent=2)
