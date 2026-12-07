"""Enterprise LMS Roles: Full-Text Search Indexer.

Domain Code: ROL | Module: roles.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for RoleHierarchy, PortalScope, and InheritEdge.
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

ROL_SEARCH_INDEXER_VERSION = "2.6.8"
ROL_SEARCH_INDEXER_SEED = 398
ROL_SEARCH_INDEXER_STATES = ('DEFINED', 'INHERITED', 'ASSIGNED', 'FROZEN')
ROL_SEARCH_INDEXER_METRICS = ('depth_hops', 'member_count', 'perm_density', 'conflict_num')


@dataclass
class RolesSearchIndexerDescriptor:
    """Typed descriptor for Roles RoleHierarchy (ROL)."""
    roles_uid: str = field(default_factory=lambda: f"ROL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "RoleHierarchy"
    lifecycle_state: str = "DEFINED"
    depth_hops: float = 0.73
    member_count: float = 1.4
    perm_density: float = 48.0
    conflict_num: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["roles", "rol", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rol(self) -> str:
        """Generate deterministic SHA-256 signature for RoleHierarchy."""
        raw_str = f"{self.roles_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.depth_hops:.4f}|rol_search_indexer_398"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_rol_map(self) -> Dict[str, Any]:
        """Convert RoleHierarchy descriptor to canonical dictionary."""
        return {
            "roles_uid": self.roles_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "depth_hops": self.depth_hops,
            "member_count": self.member_count,
            "perm_density": self.perm_density,
            "conflict_num": self.conflict_num,
            "signature": self.signature_rol(),
        }

class RolesSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Roles (ROL)."""

    def __init__(self):
        self._roles_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_rol(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_role_hierarchy(self, doc_id: str, text: str) -> int:
        """Index RoleHierarchy document text into inverted postings."""
        tokens = self._tokenize_rol(text)
        self._roles_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_portal_scope(self, query: str, limit: int = 18) -> List[Tuple[str, float]]:
        """Rank matching PortalScope documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_rol(query)
        n_docs = len(self._roles_docs)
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
class RolesSearchIndexerRoleHierarchyRecord:
    """Full-Text Search Indexer record for RoleHierarchy in Roles (ROL)."""
    role_hierarchy_id: str
    roles_sein_stage: str = "DEFINED"
    depth_hops_sein: float = 25.9
    rol_sein_role_h_tags: List[str] = field(default_factory=lambda: ["ROL", "sein", "role_hierarchy"])
    rol_sein_role_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_hierarchy_score_sein(self, weight: float = 1.58) -> float:
        """Evaluate sein weighted depth_hops score for RoleHierarchy."""
        rol_sein_role_h_raw = (self.depth_hops_sein * weight) + 1.9
        rol_sein_role_h_clamped = max(24.0, min(148.0, rol_sein_role_h_raw))
        return round(rol_sein_role_h_clamped, 4)

    def validate_role_hierarchy_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RoleHierarchy search_indexer invariants and depth_hops bounds [24.0, 148.0]."""
        rol_sein_role_h_issues: List[str] = []
        if not self.role_hierarchy_id:
            rol_sein_role_h_issues.append("ROL-sein-01: missing role_hierarchy_id")
        if self.depth_hops_sein < 24.0 or self.depth_hops_sein > 148.0:
            rol_sein_role_h_issues.append(f"ROL-sein-01: depth_hops={self.depth_hops_sein} outside [24.0, 148.0]")
        if self.roles_sein_stage not in ROL_SEARCH_INDEXER_STATES:
            rol_sein_role_h_issues.append(f"ROL-sein-01: invalid stage {self.roles_sein_stage}")
        return len(rol_sein_role_h_issues) == 0, rol_sein_role_h_issues


class RolesSearchIndexerRoleHierarchyProcessor:
    """Full-Text Search Indexer processor for RoleHierarchy within Roles (ROL)."""

    ROL_ROLE_HIERARCHY_LIMIT = 148
    ROL_ROLE_HIERARCHY_FACTOR = 1.58

    def __init__(self):
        self._rol_sein_role_h_registry: Dict[str, RolesSearchIndexerRoleHierarchyRecord] = {}
        self._rol_sein_role_h_audit: List[str] = []

    def upsert_role_hierarchy_sein(self, rec_id: str, value: float, stage: str = "DEFINED") -> RolesSearchIndexerRoleHierarchyRecord:
        """Create or update RoleHierarchy record with depth_hops in search_indexer."""
        rol_sein_role_h_rec = RolesSearchIndexerRoleHierarchyRecord(
            role_hierarchy_id=rec_id,
            roles_sein_stage=stage,
            depth_hops_sein=float(value),
        )
        self._rol_sein_role_h_registry[rec_id] = rol_sein_role_h_rec
        self._rol_sein_role_h_audit.append(f"ROL:sein:RoleHierarchy:{rec_id}={value:.2f}")
        return rol_sein_role_h_rec

    def evaluate_role_hierarchy_cohort(self, rol_sein_role_h_samples: List[float]) -> Dict[str, Any]:
        """Compute RoleHierarchy cohort dispersion and z-score outlier count."""
        if not rol_sein_role_h_samples:
            return {"entity": "RoleHierarchy", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        rol_sein_role_h_scaled = [round((v * self.ROL_ROLE_HIERARCHY_FACTOR) + 1.9, 4) for v in rol_sein_role_h_samples]
        rol_sein_role_h_n = len(rol_sein_role_h_scaled)
        rol_sein_role_h_mean = sum(rol_sein_role_h_scaled) / float(rol_sein_role_h_n)
        rol_sein_role_h_var = sum((x - rol_sein_role_h_mean) ** 2 for x in rol_sein_role_h_scaled) / float(rol_sein_role_h_n)
        rol_sein_role_h_std = math.sqrt(rol_sein_role_h_var) or 1e-6
        rol_sein_role_h_outliers = sum(1 for x in rol_sein_role_h_scaled if abs(x - rol_sein_role_h_mean) > 2.0 * rol_sein_role_h_std)
        return {
            "entity": "RoleHierarchy",
            "metric": "depth_hops",
            "count": rol_sein_role_h_n,
            "mean": round(rol_sein_role_h_mean, 4),
            "std_dev": round(rol_sein_role_h_std, 4),
            "outliers": rol_sein_role_h_outliers,
        }

    def filter_role_hierarchy_above_sein(self, min_depth_hops: float = 24.0) -> List[RolesSearchIndexerRoleHierarchyRecord]:
        """Return RoleHierarchy records in search_indexer where depth_hops_sein >= threshold."""
        return [r for r in self._rol_sein_role_h_registry.values() if r.depth_hops_sein >= min_depth_hops]

    def export_role_hierarchy_snapshot_sein(self) -> str:
        """Serialize RoleHierarchy search_indexer registry state as JSON snapshot."""
        rol_sein_role_h_rows = [
            {
                "id": r.role_hierarchy_id,
                "stage": r.roles_sein_stage,
                "depth_hops": r.depth_hops_sein,
                "score": r.compute_role_hierarchy_score_sein(),
            }
            for r in self._rol_sein_role_h_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "search_indexer", "entity": "RoleHierarchy", "rows": rol_sein_role_h_rows}, indent=2)

@dataclass
class RolesSearchIndexerPortalScopeRecord:
    """Full-Text Search Indexer record for PortalScope in Roles (ROL)."""
    portal_scope_id: str
    roles_sein_stage: str = "INHERITED"
    member_count_sein: float = 14.1
    rol_sein_portal_tags: List[str] = field(default_factory=lambda: ["ROL", "sein", "portal_scope"])
    rol_sein_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_scope_score_sein(self, weight: float = 1.75) -> float:
        """Evaluate sein weighted member_count score for PortalScope."""
        rol_sein_portal_raw = (self.member_count_sein * weight) + 4.1
        rol_sein_portal_clamped = max(10.0, min(177.0, rol_sein_portal_raw))
        return round(rol_sein_portal_clamped, 4)

    def validate_portal_scope_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PortalScope search_indexer invariants and member_count bounds [10.0, 177.0]."""
        rol_sein_portal_issues: List[str] = []
        if not self.portal_scope_id:
            rol_sein_portal_issues.append("ROL-sein-02: missing portal_scope_id")
        if self.member_count_sein < 10.0 or self.member_count_sein > 177.0:
            rol_sein_portal_issues.append(f"ROL-sein-02: member_count={self.member_count_sein} outside [10.0, 177.0]")
        if self.roles_sein_stage not in ROL_SEARCH_INDEXER_STATES:
            rol_sein_portal_issues.append(f"ROL-sein-02: invalid stage {self.roles_sein_stage}")
        return len(rol_sein_portal_issues) == 0, rol_sein_portal_issues


class RolesSearchIndexerPortalScopeProcessor:
    """Full-Text Search Indexer processor for PortalScope within Roles (ROL)."""

    ROL_PORTAL_SCOPE_LIMIT = 177
    ROL_PORTAL_SCOPE_FACTOR = 1.75

    def __init__(self):
        self._rol_sein_portal_registry: Dict[str, RolesSearchIndexerPortalScopeRecord] = {}
        self._rol_sein_portal_audit: List[str] = []

    def upsert_portal_scope_sein(self, rec_id: str, value: float, stage: str = "INHERITED") -> RolesSearchIndexerPortalScopeRecord:
        """Create or update PortalScope record with member_count in search_indexer."""
        rol_sein_portal_rec = RolesSearchIndexerPortalScopeRecord(
            portal_scope_id=rec_id,
            roles_sein_stage=stage,
            member_count_sein=float(value),
        )
        self._rol_sein_portal_registry[rec_id] = rol_sein_portal_rec
        self._rol_sein_portal_audit.append(f"ROL:sein:PortalScope:{rec_id}={value:.2f}")
        return rol_sein_portal_rec

    def smooth_portal_scope_series(self, rol_sein_portal_series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over PortalScope member_count time series."""
        if not rol_sein_portal_series:
            return {"entity": "PortalScope", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        rol_sein_portal_ema = rol_sein_portal_series[0] * self.ROL_PORTAL_SCOPE_FACTOR
        rol_sein_portal_prev = rol_sein_portal_ema
        for rol_sein_portal_pt in rol_sein_portal_series[1:]:
            rol_sein_portal_prev = rol_sein_portal_ema
            rol_sein_portal_adj = (rol_sein_portal_pt * self.ROL_PORTAL_SCOPE_FACTOR) + 4.1
            rol_sein_portal_ema = (alpha * rol_sein_portal_adj) + ((1.0 - alpha) * rol_sein_portal_ema)
        return {
            "entity": "PortalScope",
            "metric": "member_count",
            "ema": round(rol_sein_portal_ema, 4),
            "slope": round(rol_sein_portal_ema - rol_sein_portal_prev, 4),
        }

    def filter_portal_scope_above_sein(self, min_member_count: float = 13.5) -> List[RolesSearchIndexerPortalScopeRecord]:
        """Return PortalScope records in search_indexer where member_count_sein >= threshold."""
        return [r for r in self._rol_sein_portal_registry.values() if r.member_count_sein >= min_member_count]

    def export_portal_scope_snapshot_sein(self) -> str:
        """Serialize PortalScope search_indexer registry state as JSON snapshot."""
        rol_sein_portal_rows = [
            {
                "id": r.portal_scope_id,
                "stage": r.roles_sein_stage,
                "member_count": r.member_count_sein,
                "score": r.compute_portal_scope_score_sein(),
            }
            for r in self._rol_sein_portal_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "search_indexer", "entity": "PortalScope", "rows": rol_sein_portal_rows}, indent=2)

@dataclass
class RolesSearchIndexerInheritEdgeRecord:
    """Full-Text Search Indexer record for InheritEdge in Roles (ROL)."""
    inherit_edge_id: str
    roles_sein_stage: str = "ASSIGNED"
    perm_density_sein: float = 22.6
    rol_sein_inheri_tags: List[str] = field(default_factory=lambda: ["ROL", "sein", "inherit_edge"])
    rol_sein_inheri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inherit_edge_score_sein(self, weight: float = 1.07) -> float:
        """Evaluate sein weighted perm_density score for InheritEdge."""
        rol_sein_inheri_raw = (self.perm_density_sein * weight) + 1.6
        rol_sein_inheri_clamped = max(21.0, min(56.0, rol_sein_inheri_raw))
        return round(rol_sein_inheri_clamped, 4)

    def validate_inherit_edge_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify InheritEdge search_indexer invariants and perm_density bounds [21.0, 56.0]."""
        rol_sein_inheri_issues: List[str] = []
        if not self.inherit_edge_id:
            rol_sein_inheri_issues.append("ROL-sein-03: missing inherit_edge_id")
        if self.perm_density_sein < 21.0 or self.perm_density_sein > 56.0:
            rol_sein_inheri_issues.append(f"ROL-sein-03: perm_density={self.perm_density_sein} outside [21.0, 56.0]")
        if self.roles_sein_stage not in ROL_SEARCH_INDEXER_STATES:
            rol_sein_inheri_issues.append(f"ROL-sein-03: invalid stage {self.roles_sein_stage}")
        return len(rol_sein_inheri_issues) == 0, rol_sein_inheri_issues


class RolesSearchIndexerInheritEdgeProcessor:
    """Full-Text Search Indexer processor for InheritEdge within Roles (ROL)."""

    ROL_INHERIT_EDGE_LIMIT = 56
    ROL_INHERIT_EDGE_FACTOR = 1.07

    def __init__(self):
        self._rol_sein_inheri_registry: Dict[str, RolesSearchIndexerInheritEdgeRecord] = {}
        self._rol_sein_inheri_audit: List[str] = []

    def upsert_inherit_edge_sein(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> RolesSearchIndexerInheritEdgeRecord:
        """Create or update InheritEdge record with perm_density in search_indexer."""
        rol_sein_inheri_rec = RolesSearchIndexerInheritEdgeRecord(
            inherit_edge_id=rec_id,
            roles_sein_stage=stage,
            perm_density_sein=float(value),
        )
        self._rol_sein_inheri_registry[rec_id] = rol_sein_inheri_rec
        self._rol_sein_inheri_audit.append(f"ROL:sein:InheritEdge:{rec_id}={value:.2f}")
        return rol_sein_inheri_rec

    def quantiles_inherit_edge_band(self, rol_sein_inheri_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for InheritEdge perm_density."""
        if not rol_sein_inheri_values:
            return {"entity": "InheritEdge", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rol_sein_inheri_sorted = sorted(round(v * self.ROL_INHERIT_EDGE_FACTOR + 1.6, 4) for v in rol_sein_inheri_values)
        rol_sein_inheri_k = len(rol_sein_inheri_sorted) - 1
        rol_sein_inheri_p25 = rol_sein_inheri_sorted[int(0.25 * rol_sein_inheri_k)]
        rol_sein_inheri_p50 = rol_sein_inheri_sorted[int(0.50 * rol_sein_inheri_k)]
        rol_sein_inheri_p90 = rol_sein_inheri_sorted[int(0.90 * rol_sein_inheri_k)]
        return {
            "entity": "InheritEdge",
            "metric": "perm_density",
            "p25": rol_sein_inheri_p25,
            "p50": rol_sein_inheri_p50,
            "p90": rol_sein_inheri_p90,
        }

    def filter_inherit_edge_above_sein(self, min_perm_density: float = 28.0) -> List[RolesSearchIndexerInheritEdgeRecord]:
        """Return InheritEdge records in search_indexer where perm_density_sein >= threshold."""
        return [r for r in self._rol_sein_inheri_registry.values() if r.perm_density_sein >= min_perm_density]

    def export_inherit_edge_snapshot_sein(self) -> str:
        """Serialize InheritEdge search_indexer registry state as JSON snapshot."""
        rol_sein_inheri_rows = [
            {
                "id": r.inherit_edge_id,
                "stage": r.roles_sein_stage,
                "perm_density": r.perm_density_sein,
                "score": r.compute_inherit_edge_score_sein(),
            }
            for r in self._rol_sein_inheri_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "search_indexer", "entity": "InheritEdge", "rows": rol_sein_inheri_rows}, indent=2)

@dataclass
class RolesSearchIndexerGuardPolicyRecord:
    """Full-Text Search Indexer record for GuardPolicy in Roles (ROL)."""
    guard_policy_id: str
    roles_sein_stage: str = "FROZEN"
    conflict_num_sein: float = 10.8
    rol_sein_guard__tags: List[str] = field(default_factory=lambda: ["ROL", "sein", "guard_policy"])
    rol_sein_guard__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_guard_policy_score_sein(self, weight: float = 1.24) -> float:
        """Evaluate sein weighted conflict_num score for GuardPolicy."""
        rol_sein_guard__raw = (self.conflict_num_sein * weight) + 3.8
        rol_sein_guard__clamped = max(7.0, min(85.0, rol_sein_guard__raw))
        return round(rol_sein_guard__clamped, 4)

    def validate_guard_policy_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GuardPolicy search_indexer invariants and conflict_num bounds [7.0, 85.0]."""
        rol_sein_guard__issues: List[str] = []
        if not self.guard_policy_id:
            rol_sein_guard__issues.append("ROL-sein-04: missing guard_policy_id")
        if self.conflict_num_sein < 7.0 or self.conflict_num_sein > 85.0:
            rol_sein_guard__issues.append(f"ROL-sein-04: conflict_num={self.conflict_num_sein} outside [7.0, 85.0]")
        if self.roles_sein_stage not in ROL_SEARCH_INDEXER_STATES:
            rol_sein_guard__issues.append(f"ROL-sein-04: invalid stage {self.roles_sein_stage}")
        return len(rol_sein_guard__issues) == 0, rol_sein_guard__issues


class RolesSearchIndexerGuardPolicyProcessor:
    """Full-Text Search Indexer processor for GuardPolicy within Roles (ROL)."""

    ROL_GUARD_POLICY_LIMIT = 85
    ROL_GUARD_POLICY_FACTOR = 1.24

    def __init__(self):
        self._rol_sein_guard__registry: Dict[str, RolesSearchIndexerGuardPolicyRecord] = {}
        self._rol_sein_guard__audit: List[str] = []

    def upsert_guard_policy_sein(self, rec_id: str, value: float, stage: str = "FROZEN") -> RolesSearchIndexerGuardPolicyRecord:
        """Create or update GuardPolicy record with conflict_num in search_indexer."""
        rol_sein_guard__rec = RolesSearchIndexerGuardPolicyRecord(
            guard_policy_id=rec_id,
            roles_sein_stage=stage,
            conflict_num_sein=float(value),
        )
        self._rol_sein_guard__registry[rec_id] = rol_sein_guard__rec
        self._rol_sein_guard__audit.append(f"ROL:sein:GuardPolicy:{rec_id}={value:.2f}")
        return rol_sein_guard__rec

    def audit_guard_policy_drift(self, rol_sein_guard__obs: List[float]) -> Dict[str, Any]:
        """Evaluate GuardPolicy threshold drift and integrity digest."""
        rol_sein_guard__breaches = [x for x in rol_sein_guard__obs if x < 7.0 or x > 85.0]
        rol_sein_guard__digest_src = f"ROL:sein:GuardPolicy:{len(rol_sein_guard__obs)}:{len(rol_sein_guard__breaches)}"
        rol_sein_guard__digest = hashlib.sha256(rol_sein_guard__digest_src.encode("utf-8")).hexdigest()[:16]
        rol_sein_guard__ratio = round(len(rol_sein_guard__breaches) / float(len(rol_sein_guard__obs)), 4) if rol_sein_guard__obs else 0.0
        return {
            "entity": "GuardPolicy",
            "total": len(rol_sein_guard__obs),
            "breaches": len(rol_sein_guard__breaches),
            "breach_ratio": rol_sein_guard__ratio,
            "digest": rol_sein_guard__digest,
        }

    def filter_guard_policy_above_sein(self, min_conflict_num: float = 17.5) -> List[RolesSearchIndexerGuardPolicyRecord]:
        """Return GuardPolicy records in search_indexer where conflict_num_sein >= threshold."""
        return [r for r in self._rol_sein_guard__registry.values() if r.conflict_num_sein >= min_conflict_num]

    def export_guard_policy_snapshot_sein(self) -> str:
        """Serialize GuardPolicy search_indexer registry state as JSON snapshot."""
        rol_sein_guard__rows = [
            {
                "id": r.guard_policy_id,
                "stage": r.roles_sein_stage,
                "conflict_num": r.conflict_num_sein,
                "score": r.compute_guard_policy_score_sein(),
            }
            for r in self._rol_sein_guard__registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "search_indexer", "entity": "GuardPolicy", "rows": rol_sein_guard__rows}, indent=2)

@dataclass
class RolesSearchIndexerAssignmentAuditRecord:
    """Full-Text Search Indexer record for AssignmentAudit in Roles (ROL)."""
    assignment_audit_id: str
    roles_sein_stage: str = "DEFINED"
    depth_hops_sein: float = 19.3
    rol_sein_assign_tags: List[str] = field(default_factory=lambda: ["ROL", "sein", "assignment_audit"])
    rol_sein_assign_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_assignment_audit_score_sein(self, weight: float = 1.41) -> float:
        """Evaluate sein weighted depth_hops score for AssignmentAudit."""
        rol_sein_assign_raw = (self.depth_hops_sein * weight) + 1.3
        rol_sein_assign_clamped = max(18.0, min(114.0, rol_sein_assign_raw))
        return round(rol_sein_assign_clamped, 4)

    def validate_assignment_audit_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AssignmentAudit search_indexer invariants and depth_hops bounds [18.0, 114.0]."""
        rol_sein_assign_issues: List[str] = []
        if not self.assignment_audit_id:
            rol_sein_assign_issues.append("ROL-sein-05: missing assignment_audit_id")
        if self.depth_hops_sein < 18.0 or self.depth_hops_sein > 114.0:
            rol_sein_assign_issues.append(f"ROL-sein-05: depth_hops={self.depth_hops_sein} outside [18.0, 114.0]")
        if self.roles_sein_stage not in ROL_SEARCH_INDEXER_STATES:
            rol_sein_assign_issues.append(f"ROL-sein-05: invalid stage {self.roles_sein_stage}")
        return len(rol_sein_assign_issues) == 0, rol_sein_assign_issues


class RolesSearchIndexerAssignmentAuditProcessor:
    """Full-Text Search Indexer processor for AssignmentAudit within Roles (ROL)."""

    ROL_ASSIGNMENT_AUDIT_LIMIT = 114
    ROL_ASSIGNMENT_AUDIT_FACTOR = 1.41

    def __init__(self):
        self._rol_sein_assign_registry: Dict[str, RolesSearchIndexerAssignmentAuditRecord] = {}
        self._rol_sein_assign_audit: List[str] = []

    def upsert_assignment_audit_sein(self, rec_id: str, value: float, stage: str = "DEFINED") -> RolesSearchIndexerAssignmentAuditRecord:
        """Create or update AssignmentAudit record with depth_hops in search_indexer."""
        rol_sein_assign_rec = RolesSearchIndexerAssignmentAuditRecord(
            assignment_audit_id=rec_id,
            roles_sein_stage=stage,
            depth_hops_sein=float(value),
        )
        self._rol_sein_assign_registry[rec_id] = rol_sein_assign_rec
        self._rol_sein_assign_audit.append(f"ROL:sein:AssignmentAudit:{rec_id}={value:.2f}")
        return rol_sein_assign_rec

    def entropy_assignment_audit_buckets(self, rol_sein_assign_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AssignmentAudit."""
        if not rol_sein_assign_points:
            return {"entity": "AssignmentAudit", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        rol_sein_assign_lo, rol_sein_assign_hi = min(rol_sein_assign_points), max(rol_sein_assign_points)
        rol_sein_assign_span = (rol_sein_assign_hi - rol_sein_assign_lo) or 1.0
        rol_sein_assign_hist = [0] * bins
        for rol_sein_assign_p in rol_sein_assign_points:
            rol_sein_assign_bi = min(bins - 1, int(((rol_sein_assign_p - rol_sein_assign_lo) / rol_sein_assign_span) * bins))
            rol_sein_assign_hist[rol_sein_assign_bi] += 1
        rol_sein_assign_tot = float(len(rol_sein_assign_points))
        rol_sein_assign_ent = -sum((c / rol_sein_assign_tot) * math.log2(c / rol_sein_assign_tot) for c in rol_sein_assign_hist if c > 0)
        return {
            "entity": "AssignmentAudit",
            "bins": rol_sein_assign_hist,
            "entropy": round(rol_sein_assign_ent, 4),
        }

    def filter_assignment_audit_above_sein(self, min_depth_hops: float = 32.0) -> List[RolesSearchIndexerAssignmentAuditRecord]:
        """Return AssignmentAudit records in search_indexer where depth_hops_sein >= threshold."""
        return [r for r in self._rol_sein_assign_registry.values() if r.depth_hops_sein >= min_depth_hops]

    def export_assignment_audit_snapshot_sein(self) -> str:
        """Serialize AssignmentAudit search_indexer registry state as JSON snapshot."""
        rol_sein_assign_rows = [
            {
                "id": r.assignment_audit_id,
                "stage": r.roles_sein_stage,
                "depth_hops": r.depth_hops_sein,
                "score": r.compute_assignment_audit_score_sein(),
            }
            for r in self._rol_sein_assign_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "search_indexer", "entity": "AssignmentAudit", "rows": rol_sein_assign_rows}, indent=2)

@dataclass
class RolesSearchIndexerDefaultSetRecord:
    """Full-Text Search Indexer record for DefaultSet in Roles (ROL)."""
    default_set_id: str
    roles_sein_stage: str = "INHERITED"
    member_count_sein: float = 7.5
    rol_sein_defaul_tags: List[str] = field(default_factory=lambda: ["ROL", "sein", "default_set"])
    rol_sein_defaul_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_default_set_score_sein(self, weight: float = 1.58) -> float:
        """Evaluate sein weighted member_count score for DefaultSet."""
        rol_sein_defaul_raw = (self.member_count_sein * weight) + 3.5
        rol_sein_defaul_clamped = max(4.0, min(143.0, rol_sein_defaul_raw))
        return round(rol_sein_defaul_clamped, 4)

    def validate_default_set_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DefaultSet search_indexer invariants and member_count bounds [4.0, 143.0]."""
        rol_sein_defaul_issues: List[str] = []
        if not self.default_set_id:
            rol_sein_defaul_issues.append("ROL-sein-06: missing default_set_id")
        if self.member_count_sein < 4.0 or self.member_count_sein > 143.0:
            rol_sein_defaul_issues.append(f"ROL-sein-06: member_count={self.member_count_sein} outside [4.0, 143.0]")
        if self.roles_sein_stage not in ROL_SEARCH_INDEXER_STATES:
            rol_sein_defaul_issues.append(f"ROL-sein-06: invalid stage {self.roles_sein_stage}")
        return len(rol_sein_defaul_issues) == 0, rol_sein_defaul_issues


class RolesSearchIndexerDefaultSetProcessor:
    """Full-Text Search Indexer processor for DefaultSet within Roles (ROL)."""

    ROL_DEFAULT_SET_LIMIT = 143
    ROL_DEFAULT_SET_FACTOR = 1.58

    def __init__(self):
        self._rol_sein_defaul_registry: Dict[str, RolesSearchIndexerDefaultSetRecord] = {}
        self._rol_sein_defaul_audit: List[str] = []

    def upsert_default_set_sein(self, rec_id: str, value: float, stage: str = "INHERITED") -> RolesSearchIndexerDefaultSetRecord:
        """Create or update DefaultSet record with member_count in search_indexer."""
        rol_sein_defaul_rec = RolesSearchIndexerDefaultSetRecord(
            default_set_id=rec_id,
            roles_sein_stage=stage,
            member_count_sein=float(value),
        )
        self._rol_sein_defaul_registry[rec_id] = rol_sein_defaul_rec
        self._rol_sein_defaul_audit.append(f"ROL:sein:DefaultSet:{rec_id}={value:.2f}")
        return rol_sein_defaul_rec

    def evaluate_default_set_cohort(self, rol_sein_defaul_samples: List[float]) -> Dict[str, Any]:
        """Compute DefaultSet cohort dispersion and z-score outlier count."""
        if not rol_sein_defaul_samples:
            return {"entity": "DefaultSet", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        rol_sein_defaul_scaled = [round((v * self.ROL_DEFAULT_SET_FACTOR) + 3.5, 4) for v in rol_sein_defaul_samples]
        rol_sein_defaul_n = len(rol_sein_defaul_scaled)
        rol_sein_defaul_mean = sum(rol_sein_defaul_scaled) / float(rol_sein_defaul_n)
        rol_sein_defaul_var = sum((x - rol_sein_defaul_mean) ** 2 for x in rol_sein_defaul_scaled) / float(rol_sein_defaul_n)
        rol_sein_defaul_std = math.sqrt(rol_sein_defaul_var) or 1e-6
        rol_sein_defaul_outliers = sum(1 for x in rol_sein_defaul_scaled if abs(x - rol_sein_defaul_mean) > 2.0 * rol_sein_defaul_std)
        return {
            "entity": "DefaultSet",
            "metric": "member_count",
            "count": rol_sein_defaul_n,
            "mean": round(rol_sein_defaul_mean, 4),
            "std_dev": round(rol_sein_defaul_std, 4),
            "outliers": rol_sein_defaul_outliers,
        }

    def filter_default_set_above_sein(self, min_member_count: float = 21.5) -> List[RolesSearchIndexerDefaultSetRecord]:
        """Return DefaultSet records in search_indexer where member_count_sein >= threshold."""
        return [r for r in self._rol_sein_defaul_registry.values() if r.member_count_sein >= min_member_count]

    def export_default_set_snapshot_sein(self) -> str:
        """Serialize DefaultSet search_indexer registry state as JSON snapshot."""
        rol_sein_defaul_rows = [
            {
                "id": r.default_set_id,
                "stage": r.roles_sein_stage,
                "member_count": r.member_count_sein,
                "score": r.compute_default_set_score_sein(),
            }
            for r in self._rol_sein_defaul_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "search_indexer", "entity": "DefaultSet", "rows": rol_sein_defaul_rows}, indent=2)
