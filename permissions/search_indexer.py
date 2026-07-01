"""Enterprise LMS Permissions: Full-Text Search Indexer.

Domain Code: PRM | Module: permissions.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_SEARCH_INDEXER_VERSION = "2.6.6"
PRM_SEARCH_INDEXER_SEED = 356
PRM_SEARCH_INDEXER_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_SEARCH_INDEXER_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsSearchIndexerDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.31
    scope_depth: float = 2.3
    grant_count: float = 96.0
    deny_ratio: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_search_indexer_356"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_prm_map(self) -> Dict[str, Any]:
        """Convert ScopeMatrix descriptor to canonical dictionary."""
        return {
            "permissions_uid": self.permissions_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "eval_micros": self.eval_micros,
            "scope_depth": self.scope_depth,
            "grant_count": self.grant_count,
            "deny_ratio": self.deny_ratio,
            "signature": self.signature_prm(),
        }

class PermissionsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Permissions (PRM)."""

    def __init__(self):
        self._permissions_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_prm(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_scope_matrix(self, doc_id: str, text: str) -> int:
        """Index ScopeMatrix document text into inverted postings."""
        tokens = self._tokenize_prm(text)
        self._permissions_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_role_binding(self, query: str, limit: int = 21) -> List[Tuple[str, float]]:
        """Rank matching RoleBinding documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_prm(query)
        n_docs = len(self._permissions_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class PermissionsSearchIndexerScopeMatrixRecord:
    """Full-Text Search Indexer record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_sein_stage: str = "EVALUATED"
    eval_micros_sein: float = 10.4
    prm_sein_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "sein", "scope_matrix"])
    prm_sein_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_sein(self, weight: float = 1.16) -> float:
        """Evaluate sein weighted eval_micros score for ScopeMatrix."""
        prm_sein_scope__raw = (self.eval_micros_sein * weight) + 3.4
        prm_sein_scope__clamped = max(7.0, min(106.0, prm_sein_scope__raw))
        return round(prm_sein_scope__clamped, 4)

    def validate_scope_matrix_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix search_indexer invariants and eval_micros bounds [7.0, 106.0]."""
        prm_sein_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_sein_scope__issues.append("PRM-sein-01: missing scope_matrix_id")
        if self.eval_micros_sein < 7.0 or self.eval_micros_sein > 106.0:
            prm_sein_scope__issues.append(f"PRM-sein-01: eval_micros={self.eval_micros_sein} outside [7.0, 106.0]")
        if self.permissions_sein_stage not in PRM_SEARCH_INDEXER_STATES:
            prm_sein_scope__issues.append(f"PRM-sein-01: invalid stage {self.permissions_sein_stage}")
        return len(prm_sein_scope__issues) == 0, prm_sein_scope__issues


class PermissionsSearchIndexerScopeMatrixProcessor:
    """Full-Text Search Indexer processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 106
    PRM_SCOPE_MATRIX_FACTOR = 1.16

    def __init__(self):
        self._prm_sein_scope__registry: Dict[str, PermissionsSearchIndexerScopeMatrixRecord] = {}
        self._prm_sein_scope__audit: List[str] = []

    def upsert_scope_matrix_sein(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsSearchIndexerScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in search_indexer."""
        prm_sein_scope__rec = PermissionsSearchIndexerScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_sein_stage=stage,
            eval_micros_sein=float(value),
        )
        self._prm_sein_scope__registry[rec_id] = prm_sein_scope__rec
        self._prm_sein_scope__audit.append(f"PRM:sein:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_sein_scope__rec

    def evaluate_scope_matrix_cohort(self, prm_sein_scope__samples: List[float]) -> Dict[str, Any]:
        """Compute ScopeMatrix cohort dispersion and z-score outlier count."""
        if not prm_sein_scope__samples:
            return {"entity": "ScopeMatrix", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        prm_sein_scope__scaled = [round((v * self.PRM_SCOPE_MATRIX_FACTOR) + 3.4, 4) for v in prm_sein_scope__samples]
        prm_sein_scope__n = len(prm_sein_scope__scaled)
        prm_sein_scope__mean = sum(prm_sein_scope__scaled) / float(prm_sein_scope__n)
        prm_sein_scope__var = sum((x - prm_sein_scope__mean) ** 2 for x in prm_sein_scope__scaled) / float(prm_sein_scope__n)
        prm_sein_scope__std = math.sqrt(prm_sein_scope__var) or 1e-6
        prm_sein_scope__outliers = sum(1 for x in prm_sein_scope__scaled if abs(x - prm_sein_scope__mean) > 2.0 * prm_sein_scope__std)
        return {
            "entity": "ScopeMatrix",
            "metric": "eval_micros",
            "count": prm_sein_scope__n,
            "mean": round(prm_sein_scope__mean, 4),
            "std_dev": round(prm_sein_scope__std, 4),
            "outliers": prm_sein_scope__outliers,
        }

    def filter_scope_matrix_above_sein(self, min_eval_micros: float = 7.0) -> List[PermissionsSearchIndexerScopeMatrixRecord]:
        """Return ScopeMatrix records in search_indexer where eval_micros_sein >= threshold."""
        return [r for r in self._prm_sein_scope__registry.values() if r.eval_micros_sein >= min_eval_micros]

    def export_scope_matrix_snapshot_sein(self) -> str:
        """Serialize ScopeMatrix search_indexer registry state as JSON snapshot."""
        prm_sein_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_sein_stage,
                "eval_micros": r.eval_micros_sein,
                "score": r.compute_scope_matrix_score_sein(),
            }
            for r in self._prm_sein_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "search_indexer", "entity": "ScopeMatrix", "rows": prm_sein_scope__rows}, indent=2)

@dataclass
class PermissionsSearchIndexerRoleBindingRecord:
    """Full-Text Search Indexer record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_sein_stage: str = "GRANTED"
    scope_depth_sein: float = 19.4
    prm_sein_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "sein", "role_binding"])
    prm_sein_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_sein(self, weight: float = 1.33) -> float:
        """Evaluate sein weighted scope_depth score for RoleBinding."""
        prm_sein_role_b_raw = (self.scope_depth_sein * weight) + 1.4
        prm_sein_role_b_clamped = max(18.0, min(135.0, prm_sein_role_b_raw))
        return round(prm_sein_role_b_clamped, 4)

    def validate_role_binding_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding search_indexer invariants and scope_depth bounds [18.0, 135.0]."""
        prm_sein_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_sein_role_b_issues.append("PRM-sein-02: missing role_binding_id")
        if self.scope_depth_sein < 18.0 or self.scope_depth_sein > 135.0:
            prm_sein_role_b_issues.append(f"PRM-sein-02: scope_depth={self.scope_depth_sein} outside [18.0, 135.0]")
        if self.permissions_sein_stage not in PRM_SEARCH_INDEXER_STATES:
            prm_sein_role_b_issues.append(f"PRM-sein-02: invalid stage {self.permissions_sein_stage}")
        return len(prm_sein_role_b_issues) == 0, prm_sein_role_b_issues


class PermissionsSearchIndexerRoleBindingProcessor:
    """Full-Text Search Indexer processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 135
    PRM_ROLE_BINDING_FACTOR = 1.33

    def __init__(self):
        self._prm_sein_role_b_registry: Dict[str, PermissionsSearchIndexerRoleBindingRecord] = {}
        self._prm_sein_role_b_audit: List[str] = []

    def upsert_role_binding_sein(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsSearchIndexerRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in search_indexer."""
        prm_sein_role_b_rec = PermissionsSearchIndexerRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_sein_stage=stage,
            scope_depth_sein=float(value),
        )
        self._prm_sein_role_b_registry[rec_id] = prm_sein_role_b_rec
        self._prm_sein_role_b_audit.append(f"PRM:sein:RoleBinding:{rec_id}={value:.2f}")
        return prm_sein_role_b_rec

    def smooth_role_binding_series(self, prm_sein_role_b_series: List[float], alpha: float = 0.72) -> Dict[str, Any]:
        """Apply exponential smoothing over RoleBinding scope_depth time series."""
        if not prm_sein_role_b_series:
            return {"entity": "RoleBinding", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        prm_sein_role_b_ema = prm_sein_role_b_series[0] * self.PRM_ROLE_BINDING_FACTOR
        prm_sein_role_b_prev = prm_sein_role_b_ema
        for prm_sein_role_b_pt in prm_sein_role_b_series[1:]:
            prm_sein_role_b_prev = prm_sein_role_b_ema
            prm_sein_role_b_adj = (prm_sein_role_b_pt * self.PRM_ROLE_BINDING_FACTOR) + 1.4
            prm_sein_role_b_ema = (alpha * prm_sein_role_b_adj) + ((1.0 - alpha) * prm_sein_role_b_ema)
        return {
            "entity": "RoleBinding",
            "metric": "scope_depth",
            "ema": round(prm_sein_role_b_ema, 4),
            "slope": round(prm_sein_role_b_ema - prm_sein_role_b_prev, 4),
        }

    def filter_role_binding_above_sein(self, min_scope_depth: float = 21.5) -> List[PermissionsSearchIndexerRoleBindingRecord]:
        """Return RoleBinding records in search_indexer where scope_depth_sein >= threshold."""
        return [r for r in self._prm_sein_role_b_registry.values() if r.scope_depth_sein >= min_scope_depth]

    def export_role_binding_snapshot_sein(self) -> str:
        """Serialize RoleBinding search_indexer registry state as JSON snapshot."""
        prm_sein_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_sein_stage,
                "scope_depth": r.scope_depth_sein,
                "score": r.compute_role_binding_score_sein(),
            }
            for r in self._prm_sein_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "search_indexer", "entity": "RoleBinding", "rows": prm_sein_role_b_rows}, indent=2)

@dataclass
class PermissionsSearchIndexerBoundaryGuardRecord:
    """Full-Text Search Indexer record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_sein_stage: str = "RESTRICTED"
    grant_count_sein: float = 8.1
    prm_sein_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "sein", "boundary_guard"])
    prm_sein_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_sein(self, weight: float = 1.5) -> float:
        """Evaluate sein weighted grant_count score for BoundaryGuard."""
        prm_sein_bounda_raw = (self.grant_count_sein * weight) + 4.1
        prm_sein_bounda_clamped = max(4.0, min(164.0, prm_sein_bounda_raw))
        return round(prm_sein_bounda_clamped, 4)

    def validate_boundary_guard_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard search_indexer invariants and grant_count bounds [4.0, 164.0]."""
        prm_sein_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_sein_bounda_issues.append("PRM-sein-03: missing boundary_guard_id")
        if self.grant_count_sein < 4.0 or self.grant_count_sein > 164.0:
            prm_sein_bounda_issues.append(f"PRM-sein-03: grant_count={self.grant_count_sein} outside [4.0, 164.0]")
        if self.permissions_sein_stage not in PRM_SEARCH_INDEXER_STATES:
            prm_sein_bounda_issues.append(f"PRM-sein-03: invalid stage {self.permissions_sein_stage}")
        return len(prm_sein_bounda_issues) == 0, prm_sein_bounda_issues


class PermissionsSearchIndexerBoundaryGuardProcessor:
    """Full-Text Search Indexer processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 164
    PRM_BOUNDARY_GUARD_FACTOR = 1.5

    def __init__(self):
        self._prm_sein_bounda_registry: Dict[str, PermissionsSearchIndexerBoundaryGuardRecord] = {}
        self._prm_sein_bounda_audit: List[str] = []

    def upsert_boundary_guard_sein(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsSearchIndexerBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in search_indexer."""
        prm_sein_bounda_rec = PermissionsSearchIndexerBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_sein_stage=stage,
            grant_count_sein=float(value),
        )
        self._prm_sein_bounda_registry[rec_id] = prm_sein_bounda_rec
        self._prm_sein_bounda_audit.append(f"PRM:sein:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_sein_bounda_rec

    def quantiles_boundary_guard_band(self, prm_sein_bounda_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BoundaryGuard grant_count."""
        if not prm_sein_bounda_values:
            return {"entity": "BoundaryGuard", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_sein_bounda_sorted = sorted(round(v * self.PRM_BOUNDARY_GUARD_FACTOR + 4.1, 4) for v in prm_sein_bounda_values)
        prm_sein_bounda_k = len(prm_sein_bounda_sorted) - 1
        prm_sein_bounda_p25 = prm_sein_bounda_sorted[int(0.25 * prm_sein_bounda_k)]
        prm_sein_bounda_p50 = prm_sein_bounda_sorted[int(0.50 * prm_sein_bounda_k)]
        prm_sein_bounda_p90 = prm_sein_bounda_sorted[int(0.90 * prm_sein_bounda_k)]
        return {
            "entity": "BoundaryGuard",
            "metric": "grant_count",
            "p25": prm_sein_bounda_p25,
            "p50": prm_sein_bounda_p50,
            "p90": prm_sein_bounda_p90,
        }

    def filter_boundary_guard_above_sein(self, min_grant_count: float = 11.0) -> List[PermissionsSearchIndexerBoundaryGuardRecord]:
        """Return BoundaryGuard records in search_indexer where grant_count_sein >= threshold."""
        return [r for r in self._prm_sein_bounda_registry.values() if r.grant_count_sein >= min_grant_count]

    def export_boundary_guard_snapshot_sein(self) -> str:
        """Serialize BoundaryGuard search_indexer registry state as JSON snapshot."""
        prm_sein_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_sein_stage,
                "grant_count": r.grant_count_sein,
                "score": r.compute_boundary_guard_score_sein(),
            }
            for r in self._prm_sein_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "search_indexer", "entity": "BoundaryGuard", "rows": prm_sein_bounda_rows}, indent=2)

@dataclass
class PermissionsSearchIndexerPolicyTupleRecord:
    """Full-Text Search Indexer record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_sein_stage: str = "REVOKED"
    deny_ratio_sein: float = 17.1
    prm_sein_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "sein", "policy_tuple"])
    prm_sein_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_sein(self, weight: float = 1.67) -> float:
        """Evaluate sein weighted deny_ratio score for PolicyTuple."""
        prm_sein_policy_raw = (self.deny_ratio_sein * weight) + 2.1
        prm_sein_policy_clamped = max(15.0, min(193.0, prm_sein_policy_raw))
        return round(prm_sein_policy_clamped, 4)

    def validate_policy_tuple_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple search_indexer invariants and deny_ratio bounds [15.0, 193.0]."""
        prm_sein_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_sein_policy_issues.append("PRM-sein-04: missing policy_tuple_id")
        if self.deny_ratio_sein < 15.0 or self.deny_ratio_sein > 193.0:
            prm_sein_policy_issues.append(f"PRM-sein-04: deny_ratio={self.deny_ratio_sein} outside [15.0, 193.0]")
        if self.permissions_sein_stage not in PRM_SEARCH_INDEXER_STATES:
            prm_sein_policy_issues.append(f"PRM-sein-04: invalid stage {self.permissions_sein_stage}")
        return len(prm_sein_policy_issues) == 0, prm_sein_policy_issues


class PermissionsSearchIndexerPolicyTupleProcessor:
    """Full-Text Search Indexer processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 193
    PRM_POLICY_TUPLE_FACTOR = 1.67

    def __init__(self):
        self._prm_sein_policy_registry: Dict[str, PermissionsSearchIndexerPolicyTupleRecord] = {}
        self._prm_sein_policy_audit: List[str] = []

    def upsert_policy_tuple_sein(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsSearchIndexerPolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in search_indexer."""
        prm_sein_policy_rec = PermissionsSearchIndexerPolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_sein_stage=stage,
            deny_ratio_sein=float(value),
        )
        self._prm_sein_policy_registry[rec_id] = prm_sein_policy_rec
        self._prm_sein_policy_audit.append(f"PRM:sein:PolicyTuple:{rec_id}={value:.2f}")
        return prm_sein_policy_rec

    def audit_policy_tuple_drift(self, prm_sein_policy_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PolicyTuple threshold drift and integrity digest."""
        prm_sein_policy_breaches = [x for x in prm_sein_policy_obs if x < 15.0 or x > 193.0]
        prm_sein_policy_digest_src = f"PRM:sein:PolicyTuple:{len(prm_sein_policy_obs)}:{len(prm_sein_policy_breaches)}"
        prm_sein_policy_digest = hashlib.sha256(prm_sein_policy_digest_src.encode("utf-8")).hexdigest()[:16]
        prm_sein_policy_ratio = round(len(prm_sein_policy_breaches) / float(len(prm_sein_policy_obs)), 4) if prm_sein_policy_obs else 0.0
        return {
            "entity": "PolicyTuple",
            "total": len(prm_sein_policy_obs),
            "breaches": len(prm_sein_policy_breaches),
            "breach_ratio": prm_sein_policy_ratio,
            "digest": prm_sein_policy_digest,
        }

    def filter_policy_tuple_above_sein(self, min_deny_ratio: float = 25.5) -> List[PermissionsSearchIndexerPolicyTupleRecord]:
        """Return PolicyTuple records in search_indexer where deny_ratio_sein >= threshold."""
        return [r for r in self._prm_sein_policy_registry.values() if r.deny_ratio_sein >= min_deny_ratio]

    def export_policy_tuple_snapshot_sein(self) -> str:
        """Serialize PolicyTuple search_indexer registry state as JSON snapshot."""
        prm_sein_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_sein_stage,
                "deny_ratio": r.deny_ratio_sein,
                "score": r.compute_policy_tuple_score_sein(),
            }
            for r in self._prm_sein_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "search_indexer", "entity": "PolicyTuple", "rows": prm_sein_policy_rows}, indent=2)

@dataclass
class PermissionsSearchIndexerGrantOverrideRecord:
    """Full-Text Search Indexer record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_sein_stage: str = "EVALUATED"
    eval_micros_sein: float = 1.1
    prm_sein_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "sein", "grant_override"])
    prm_sein_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_sein(self, weight: float = 1.84) -> float:
        """Evaluate sein weighted eval_micros score for GrantOverride."""
        prm_sein_grant__raw = (self.eval_micros_sein * weight) + 0.1
        prm_sein_grant__clamped = max(1.0, min(72.0, prm_sein_grant__raw))
        return round(prm_sein_grant__clamped, 4)

    def validate_grant_override_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride search_indexer invariants and eval_micros bounds [1.0, 72.0]."""
        prm_sein_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_sein_grant__issues.append("PRM-sein-05: missing grant_override_id")
        if self.eval_micros_sein < 1.0 or self.eval_micros_sein > 72.0:
            prm_sein_grant__issues.append(f"PRM-sein-05: eval_micros={self.eval_micros_sein} outside [1.0, 72.0]")
        if self.permissions_sein_stage not in PRM_SEARCH_INDEXER_STATES:
            prm_sein_grant__issues.append(f"PRM-sein-05: invalid stage {self.permissions_sein_stage}")
        return len(prm_sein_grant__issues) == 0, prm_sein_grant__issues


class PermissionsSearchIndexerGrantOverrideProcessor:
    """Full-Text Search Indexer processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 72
    PRM_GRANT_OVERRIDE_FACTOR = 1.84

    def __init__(self):
        self._prm_sein_grant__registry: Dict[str, PermissionsSearchIndexerGrantOverrideRecord] = {}
        self._prm_sein_grant__audit: List[str] = []

    def upsert_grant_override_sein(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsSearchIndexerGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in search_indexer."""
        prm_sein_grant__rec = PermissionsSearchIndexerGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_sein_stage=stage,
            eval_micros_sein=float(value),
        )
        self._prm_sein_grant__registry[rec_id] = prm_sein_grant__rec
        self._prm_sein_grant__audit.append(f"PRM:sein:GrantOverride:{rec_id}={value:.2f}")
        return prm_sein_grant__rec

    def entropy_grant_override_buckets(self, prm_sein_grant__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for GrantOverride."""
        if not prm_sein_grant__points:
            return {"entity": "GrantOverride", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        prm_sein_grant__lo, prm_sein_grant__hi = min(prm_sein_grant__points), max(prm_sein_grant__points)
        prm_sein_grant__span = (prm_sein_grant__hi - prm_sein_grant__lo) or 1.0
        prm_sein_grant__hist = [0] * bins
        for prm_sein_grant__p in prm_sein_grant__points:
            prm_sein_grant__bi = min(bins - 1, int(((prm_sein_grant__p - prm_sein_grant__lo) / prm_sein_grant__span) * bins))
            prm_sein_grant__hist[prm_sein_grant__bi] += 1
        prm_sein_grant__tot = float(len(prm_sein_grant__points))
        prm_sein_grant__ent = -sum((c / prm_sein_grant__tot) * math.log2(c / prm_sein_grant__tot) for c in prm_sein_grant__hist if c > 0)
        return {
            "entity": "GrantOverride",
            "bins": prm_sein_grant__hist,
            "entropy": round(prm_sein_grant__ent, 4),
        }

    def filter_grant_override_above_sein(self, min_eval_micros: float = 15.0) -> List[PermissionsSearchIndexerGrantOverrideRecord]:
        """Return GrantOverride records in search_indexer where eval_micros_sein >= threshold."""
        return [r for r in self._prm_sein_grant__registry.values() if r.eval_micros_sein >= min_eval_micros]

    def export_grant_override_snapshot_sein(self) -> str:
        """Serialize GrantOverride search_indexer registry state as JSON snapshot."""
        prm_sein_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_sein_stage,
                "eval_micros": r.eval_micros_sein,
                "score": r.compute_grant_override_score_sein(),
            }
            for r in self._prm_sein_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "search_indexer", "entity": "GrantOverride", "rows": prm_sein_grant__rows}, indent=2)

@dataclass
class PermissionsSearchIndexerDenyCacheRecord:
    """Full-Text Search Indexer record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_sein_stage: str = "GRANTED"
    scope_depth_sein: float = 14.8
    prm_sein_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "sein", "deny_cache"])
    prm_sein_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_sein(self, weight: float = 1.16) -> float:
        """Evaluate sein weighted scope_depth score for DenyCache."""
        prm_sein_deny_c_raw = (self.scope_depth_sein * weight) + 2.8
        prm_sein_deny_c_clamped = max(12.0, min(101.0, prm_sein_deny_c_raw))
        return round(prm_sein_deny_c_clamped, 4)

    def validate_deny_cache_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache search_indexer invariants and scope_depth bounds [12.0, 101.0]."""
        prm_sein_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_sein_deny_c_issues.append("PRM-sein-06: missing deny_cache_id")
        if self.scope_depth_sein < 12.0 or self.scope_depth_sein > 101.0:
            prm_sein_deny_c_issues.append(f"PRM-sein-06: scope_depth={self.scope_depth_sein} outside [12.0, 101.0]")
        if self.permissions_sein_stage not in PRM_SEARCH_INDEXER_STATES:
            prm_sein_deny_c_issues.append(f"PRM-sein-06: invalid stage {self.permissions_sein_stage}")
        return len(prm_sein_deny_c_issues) == 0, prm_sein_deny_c_issues


class PermissionsSearchIndexerDenyCacheProcessor:
    """Full-Text Search Indexer processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 101
    PRM_DENY_CACHE_FACTOR = 1.16

    def __init__(self):
        self._prm_sein_deny_c_registry: Dict[str, PermissionsSearchIndexerDenyCacheRecord] = {}
        self._prm_sein_deny_c_audit: List[str] = []

    def upsert_deny_cache_sein(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsSearchIndexerDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in search_indexer."""
        prm_sein_deny_c_rec = PermissionsSearchIndexerDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_sein_stage=stage,
            scope_depth_sein=float(value),
        )
        self._prm_sein_deny_c_registry[rec_id] = prm_sein_deny_c_rec
        self._prm_sein_deny_c_audit.append(f"PRM:sein:DenyCache:{rec_id}={value:.2f}")
        return prm_sein_deny_c_rec

    def evaluate_deny_cache_cohort(self, prm_sein_deny_c_samples: List[float]) -> Dict[str, Any]:
        """Compute DenyCache cohort dispersion and z-score outlier count."""
        if not prm_sein_deny_c_samples:
            return {"entity": "DenyCache", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        prm_sein_deny_c_scaled = [round((v * self.PRM_DENY_CACHE_FACTOR) + 2.8, 4) for v in prm_sein_deny_c_samples]
        prm_sein_deny_c_n = len(prm_sein_deny_c_scaled)
        prm_sein_deny_c_mean = sum(prm_sein_deny_c_scaled) / float(prm_sein_deny_c_n)
        prm_sein_deny_c_var = sum((x - prm_sein_deny_c_mean) ** 2 for x in prm_sein_deny_c_scaled) / float(prm_sein_deny_c_n)
        prm_sein_deny_c_std = math.sqrt(prm_sein_deny_c_var) or 1e-6
        prm_sein_deny_c_outliers = sum(1 for x in prm_sein_deny_c_scaled if abs(x - prm_sein_deny_c_mean) > 2.0 * prm_sein_deny_c_std)
        return {
            "entity": "DenyCache",
            "metric": "scope_depth",
            "count": prm_sein_deny_c_n,
            "mean": round(prm_sein_deny_c_mean, 4),
            "std_dev": round(prm_sein_deny_c_std, 4),
            "outliers": prm_sein_deny_c_outliers,
        }

    def filter_deny_cache_above_sein(self, min_scope_depth: float = 29.5) -> List[PermissionsSearchIndexerDenyCacheRecord]:
        """Return DenyCache records in search_indexer where scope_depth_sein >= threshold."""
        return [r for r in self._prm_sein_deny_c_registry.values() if r.scope_depth_sein >= min_scope_depth]

    def export_deny_cache_snapshot_sein(self) -> str:
        """Serialize DenyCache search_indexer registry state as JSON snapshot."""
        prm_sein_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_sein_stage,
                "scope_depth": r.scope_depth_sein,
                "score": r.compute_deny_cache_score_sein(),
            }
            for r in self._prm_sein_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "search_indexer", "entity": "DenyCache", "rows": prm_sein_deny_c_rows}, indent=2)
