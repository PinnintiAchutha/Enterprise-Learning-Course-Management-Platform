"""Enterprise LMS Competencies: Alert & Notification Dispatcher.

Domain Code: CMP | Module: competencies.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for BloomNode, MasteryGate, and OutcomeMatrix.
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

CMP_NOTIFICATION_DISPATCHER_VERSION = "2.6.6"
CMP_NOTIFICATION_DISPATCHER_SEED = 276
CMP_NOTIFICATION_DISPATCHER_STATES = ('INTRODUCED', 'PRACTICED', 'DEMONSTRATED', 'MASTERED')
CMP_NOTIFICATION_DISPATCHER_METRICS = ('mastery_level', 'bloom_depth', 'evidence_weight', 'decay_factor')


@dataclass
class CompetenciesNotificationDispatcherDescriptor:
    """Typed descriptor for Competencies BloomNode (CMP)."""
    competencies_uid: str = field(default_factory=lambda: f"CMP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "BloomNode"
    lifecycle_state: str = "INTRODUCED"
    mastery_level: float = 0.51
    bloom_depth: float = 1.3
    evidence_weight: float = 16.0
    decay_factor: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["competencies", "cmp", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cmp(self) -> str:
        """Generate deterministic SHA-256 signature for BloomNode."""
        raw_str = f"{self.competencies_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.mastery_level:.4f}|cmp_notification_dispatcher_276"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_cmp_map(self) -> Dict[str, Any]:
        """Convert BloomNode descriptor to canonical dictionary."""
        return {
            "competencies_uid": self.competencies_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "mastery_level": self.mastery_level,
            "bloom_depth": self.bloom_depth,
            "evidence_weight": self.evidence_weight,
            "decay_factor": self.decay_factor,
            "signature": self.signature_cmp(),
        }

class CompetenciesNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Competencies (CMP)."""

    def __init__(self, capacity: int = 376):
        self.capacity = capacity
        self._competencies_notification_dispatcher_items: Dict[str, CompetenciesNotificationDispatcherDescriptor] = {}
        self._competencies_notification_dispatcher_events: List[str] = []

    def register_bloom_node_cmp(self, item: CompetenciesNotificationDispatcherDescriptor) -> CompetenciesNotificationDispatcherDescriptor:
        """Register BloomNode descriptor inside Competencies notification_dispatcher."""
        uid = item.competencies_uid
        self._competencies_notification_dispatcher_items[uid] = item
        self._competencies_notification_dispatcher_events.append(f"CMP:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_mastery_gate_cmp(self) -> Dict[str, Any]:
        """Summarize mastery_level and bloom_depth across registered MasteryGate records."""
        items = list(self._competencies_notification_dispatcher_items.values())
        if not items:
            return {"domain": "competencies", "archetype": "notification_dispatcher", "count": 0, "mastery_level_avg": 0.0}
        avg_m0 = sum(getattr(it, "mastery_level", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "bloom_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "competencies",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "mastery_level_avg": round(avg_m0, 4),
            "bloom_depth_avg": round(avg_m1, 4),
        }

@dataclass
class CompetenciesNotificationDispatcherBloomNodeRecord:
    """Alert & Notification Dispatcher record for BloomNode in Competencies (CMP)."""
    bloom_node_id: str
    competencies_nodi_stage: str = "INTRODUCED"
    mastery_level_nodi: float = 4.9
    cmp_nodi_bloom__tags: List[str] = field(default_factory=lambda: ["CMP", "nodi", "bloom_node"])
    cmp_nodi_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_node_score_nodi(self, weight: float = 1.21) -> float:
        """Evaluate nodi weighted mastery_level score for BloomNode."""
        cmp_nodi_bloom__raw = (self.mastery_level_nodi * weight) + 2.9
        cmp_nodi_bloom__clamped = max(2.0, min(176.0, cmp_nodi_bloom__raw))
        return round(cmp_nodi_bloom__clamped, 4)

    def validate_bloom_node_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify BloomNode notification_dispatcher invariants and mastery_level bounds [2.0, 176.0]."""
        cmp_nodi_bloom__issues: List[str] = []
        if not self.bloom_node_id:
            cmp_nodi_bloom__issues.append("CMP-nodi-01: missing bloom_node_id")
        if self.mastery_level_nodi < 2.0 or self.mastery_level_nodi > 176.0:
            cmp_nodi_bloom__issues.append(f"CMP-nodi-01: mastery_level={self.mastery_level_nodi} outside [2.0, 176.0]")
        if self.competencies_nodi_stage not in CMP_NOTIFICATION_DISPATCHER_STATES:
            cmp_nodi_bloom__issues.append(f"CMP-nodi-01: invalid stage {self.competencies_nodi_stage}")
        return len(cmp_nodi_bloom__issues) == 0, cmp_nodi_bloom__issues


class CompetenciesNotificationDispatcherBloomNodeProcessor:
    """Alert & Notification Dispatcher processor for BloomNode within Competencies (CMP)."""

    CMP_BLOOM_NODE_LIMIT = 176
    CMP_BLOOM_NODE_FACTOR = 1.21

    def __init__(self):
        self._cmp_nodi_bloom__registry: Dict[str, CompetenciesNotificationDispatcherBloomNodeRecord] = {}
        self._cmp_nodi_bloom__audit: List[str] = []

    def upsert_bloom_node_nodi(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesNotificationDispatcherBloomNodeRecord:
        """Create or update BloomNode record with mastery_level in notification_dispatcher."""
        cmp_nodi_bloom__rec = CompetenciesNotificationDispatcherBloomNodeRecord(
            bloom_node_id=rec_id,
            competencies_nodi_stage=stage,
            mastery_level_nodi=float(value),
        )
        self._cmp_nodi_bloom__registry[rec_id] = cmp_nodi_bloom__rec
        self._cmp_nodi_bloom__audit.append(f"CMP:nodi:BloomNode:{rec_id}={value:.2f}")
        return cmp_nodi_bloom__rec

    def quantiles_bloom_node_band(self, cmp_nodi_bloom__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BloomNode mastery_level."""
        if not cmp_nodi_bloom__values:
            return {"entity": "BloomNode", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cmp_nodi_bloom__sorted = sorted(round(v * self.CMP_BLOOM_NODE_FACTOR + 2.9, 4) for v in cmp_nodi_bloom__values)
        cmp_nodi_bloom__k = len(cmp_nodi_bloom__sorted) - 1
        cmp_nodi_bloom__p25 = cmp_nodi_bloom__sorted[int(0.25 * cmp_nodi_bloom__k)]
        cmp_nodi_bloom__p50 = cmp_nodi_bloom__sorted[int(0.50 * cmp_nodi_bloom__k)]
        cmp_nodi_bloom__p90 = cmp_nodi_bloom__sorted[int(0.90 * cmp_nodi_bloom__k)]
        return {
            "entity": "BloomNode",
            "metric": "mastery_level",
            "p25": cmp_nodi_bloom__p25,
            "p50": cmp_nodi_bloom__p50,
            "p90": cmp_nodi_bloom__p90,
        }

    def filter_bloom_node_above_nodi(self, min_mastery_level: float = 2.0) -> List[CompetenciesNotificationDispatcherBloomNodeRecord]:
        """Return BloomNode records in notification_dispatcher where mastery_level_nodi >= threshold."""
        return [r for r in self._cmp_nodi_bloom__registry.values() if r.mastery_level_nodi >= min_mastery_level]

    def export_bloom_node_snapshot_nodi(self) -> str:
        """Serialize BloomNode notification_dispatcher registry state as JSON snapshot."""
        cmp_nodi_bloom__rows = [
            {
                "id": r.bloom_node_id,
                "stage": r.competencies_nodi_stage,
                "mastery_level": r.mastery_level_nodi,
                "score": r.compute_bloom_node_score_nodi(),
            }
            for r in self._cmp_nodi_bloom__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "notification_dispatcher", "entity": "BloomNode", "rows": cmp_nodi_bloom__rows}, indent=2)

@dataclass
class CompetenciesNotificationDispatcherMasteryGateRecord:
    """Alert & Notification Dispatcher record for MasteryGate in Competencies (CMP)."""
    mastery_gate_id: str
    competencies_nodi_stage: str = "PRACTICED"
    bloom_depth_nodi: float = 15.3
    cmp_nodi_master_tags: List[str] = field(default_factory=lambda: ["CMP", "nodi", "mastery_gate"])
    cmp_nodi_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_gate_score_nodi(self, weight: float = 1.38) -> float:
        """Evaluate nodi weighted bloom_depth score for MasteryGate."""
        cmp_nodi_master_raw = (self.bloom_depth_nodi * weight) + 2.3
        cmp_nodi_master_clamped = max(13.0, min(55.0, cmp_nodi_master_raw))
        return round(cmp_nodi_master_clamped, 4)

    def validate_mastery_gate_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify MasteryGate notification_dispatcher invariants and bloom_depth bounds [13.0, 55.0]."""
        cmp_nodi_master_issues: List[str] = []
        if not self.mastery_gate_id:
            cmp_nodi_master_issues.append("CMP-nodi-02: missing mastery_gate_id")
        if self.bloom_depth_nodi < 13.0 or self.bloom_depth_nodi > 55.0:
            cmp_nodi_master_issues.append(f"CMP-nodi-02: bloom_depth={self.bloom_depth_nodi} outside [13.0, 55.0]")
        if self.competencies_nodi_stage not in CMP_NOTIFICATION_DISPATCHER_STATES:
            cmp_nodi_master_issues.append(f"CMP-nodi-02: invalid stage {self.competencies_nodi_stage}")
        return len(cmp_nodi_master_issues) == 0, cmp_nodi_master_issues


class CompetenciesNotificationDispatcherMasteryGateProcessor:
    """Alert & Notification Dispatcher processor for MasteryGate within Competencies (CMP)."""

    CMP_MASTERY_GATE_LIMIT = 55
    CMP_MASTERY_GATE_FACTOR = 1.38

    def __init__(self):
        self._cmp_nodi_master_registry: Dict[str, CompetenciesNotificationDispatcherMasteryGateRecord] = {}
        self._cmp_nodi_master_audit: List[str] = []

    def upsert_mastery_gate_nodi(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesNotificationDispatcherMasteryGateRecord:
        """Create or update MasteryGate record with bloom_depth in notification_dispatcher."""
        cmp_nodi_master_rec = CompetenciesNotificationDispatcherMasteryGateRecord(
            mastery_gate_id=rec_id,
            competencies_nodi_stage=stage,
            bloom_depth_nodi=float(value),
        )
        self._cmp_nodi_master_registry[rec_id] = cmp_nodi_master_rec
        self._cmp_nodi_master_audit.append(f"CMP:nodi:MasteryGate:{rec_id}={value:.2f}")
        return cmp_nodi_master_rec

    def audit_mastery_gate_drift(self, cmp_nodi_master_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MasteryGate threshold drift and integrity digest."""
        cmp_nodi_master_breaches = [x for x in cmp_nodi_master_obs if x < 13.0 or x > 55.0]
        cmp_nodi_master_digest_src = f"CMP:nodi:MasteryGate:{len(cmp_nodi_master_obs)}:{len(cmp_nodi_master_breaches)}"
        cmp_nodi_master_digest = hashlib.sha256(cmp_nodi_master_digest_src.encode("utf-8")).hexdigest()[:16]
        cmp_nodi_master_ratio = round(len(cmp_nodi_master_breaches) / float(len(cmp_nodi_master_obs)), 4) if cmp_nodi_master_obs else 0.0
        return {
            "entity": "MasteryGate",
            "total": len(cmp_nodi_master_obs),
            "breaches": len(cmp_nodi_master_breaches),
            "breach_ratio": cmp_nodi_master_ratio,
            "digest": cmp_nodi_master_digest,
        }

    def filter_mastery_gate_above_nodi(self, min_bloom_depth: float = 16.5) -> List[CompetenciesNotificationDispatcherMasteryGateRecord]:
        """Return MasteryGate records in notification_dispatcher where bloom_depth_nodi >= threshold."""
        return [r for r in self._cmp_nodi_master_registry.values() if r.bloom_depth_nodi >= min_bloom_depth]

    def export_mastery_gate_snapshot_nodi(self) -> str:
        """Serialize MasteryGate notification_dispatcher registry state as JSON snapshot."""
        cmp_nodi_master_rows = [
            {
                "id": r.mastery_gate_id,
                "stage": r.competencies_nodi_stage,
                "bloom_depth": r.bloom_depth_nodi,
                "score": r.compute_mastery_gate_score_nodi(),
            }
            for r in self._cmp_nodi_master_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "notification_dispatcher", "entity": "MasteryGate", "rows": cmp_nodi_master_rows}, indent=2)

@dataclass
class CompetenciesNotificationDispatcherOutcomeMatrixRecord:
    """Alert & Notification Dispatcher record for OutcomeMatrix in Competencies (CMP)."""
    outcome_matrix_id: str
    competencies_nodi_stage: str = "DEMONSTRATED"
    evidence_weight_nodi: float = 25.7
    cmp_nodi_outcom_tags: List[str] = field(default_factory=lambda: ["CMP", "nodi", "outcome_matrix"])
    cmp_nodi_outcom_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_outcome_matrix_score_nodi(self, weight: float = 1.55) -> float:
        """Evaluate nodi weighted evidence_weight score for OutcomeMatrix."""
        cmp_nodi_outcom_raw = (self.evidence_weight_nodi * weight) + 1.7
        cmp_nodi_outcom_clamped = max(24.0, min(84.0, cmp_nodi_outcom_raw))
        return round(cmp_nodi_outcom_clamped, 4)

    def validate_outcome_matrix_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify OutcomeMatrix notification_dispatcher invariants and evidence_weight bounds [24.0, 84.0]."""
        cmp_nodi_outcom_issues: List[str] = []
        if not self.outcome_matrix_id:
            cmp_nodi_outcom_issues.append("CMP-nodi-03: missing outcome_matrix_id")
        if self.evidence_weight_nodi < 24.0 or self.evidence_weight_nodi > 84.0:
            cmp_nodi_outcom_issues.append(f"CMP-nodi-03: evidence_weight={self.evidence_weight_nodi} outside [24.0, 84.0]")
        if self.competencies_nodi_stage not in CMP_NOTIFICATION_DISPATCHER_STATES:
            cmp_nodi_outcom_issues.append(f"CMP-nodi-03: invalid stage {self.competencies_nodi_stage}")
        return len(cmp_nodi_outcom_issues) == 0, cmp_nodi_outcom_issues


class CompetenciesNotificationDispatcherOutcomeMatrixProcessor:
    """Alert & Notification Dispatcher processor for OutcomeMatrix within Competencies (CMP)."""

    CMP_OUTCOME_MATRIX_LIMIT = 84
    CMP_OUTCOME_MATRIX_FACTOR = 1.55

    def __init__(self):
        self._cmp_nodi_outcom_registry: Dict[str, CompetenciesNotificationDispatcherOutcomeMatrixRecord] = {}
        self._cmp_nodi_outcom_audit: List[str] = []

    def upsert_outcome_matrix_nodi(self, rec_id: str, value: float, stage: str = "DEMONSTRATED") -> CompetenciesNotificationDispatcherOutcomeMatrixRecord:
        """Create or update OutcomeMatrix record with evidence_weight in notification_dispatcher."""
        cmp_nodi_outcom_rec = CompetenciesNotificationDispatcherOutcomeMatrixRecord(
            outcome_matrix_id=rec_id,
            competencies_nodi_stage=stage,
            evidence_weight_nodi=float(value),
        )
        self._cmp_nodi_outcom_registry[rec_id] = cmp_nodi_outcom_rec
        self._cmp_nodi_outcom_audit.append(f"CMP:nodi:OutcomeMatrix:{rec_id}={value:.2f}")
        return cmp_nodi_outcom_rec

    def entropy_outcome_matrix_buckets(self, cmp_nodi_outcom_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for OutcomeMatrix."""
        if not cmp_nodi_outcom_points:
            return {"entity": "OutcomeMatrix", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        cmp_nodi_outcom_lo, cmp_nodi_outcom_hi = min(cmp_nodi_outcom_points), max(cmp_nodi_outcom_points)
        cmp_nodi_outcom_span = (cmp_nodi_outcom_hi - cmp_nodi_outcom_lo) or 1.0
        cmp_nodi_outcom_hist = [0] * bins
        for cmp_nodi_outcom_p in cmp_nodi_outcom_points:
            cmp_nodi_outcom_bi = min(bins - 1, int(((cmp_nodi_outcom_p - cmp_nodi_outcom_lo) / cmp_nodi_outcom_span) * bins))
            cmp_nodi_outcom_hist[cmp_nodi_outcom_bi] += 1
        cmp_nodi_outcom_tot = float(len(cmp_nodi_outcom_points))
        cmp_nodi_outcom_ent = -sum((c / cmp_nodi_outcom_tot) * math.log2(c / cmp_nodi_outcom_tot) for c in cmp_nodi_outcom_hist if c > 0)
        return {
            "entity": "OutcomeMatrix",
            "bins": cmp_nodi_outcom_hist,
            "entropy": round(cmp_nodi_outcom_ent, 4),
        }

    def filter_outcome_matrix_above_nodi(self, min_evidence_weight: float = 31.0) -> List[CompetenciesNotificationDispatcherOutcomeMatrixRecord]:
        """Return OutcomeMatrix records in notification_dispatcher where evidence_weight_nodi >= threshold."""
        return [r for r in self._cmp_nodi_outcom_registry.values() if r.evidence_weight_nodi >= min_evidence_weight]

    def export_outcome_matrix_snapshot_nodi(self) -> str:
        """Serialize OutcomeMatrix notification_dispatcher registry state as JSON snapshot."""
        cmp_nodi_outcom_rows = [
            {
                "id": r.outcome_matrix_id,
                "stage": r.competencies_nodi_stage,
                "evidence_weight": r.evidence_weight_nodi,
                "score": r.compute_outcome_matrix_score_nodi(),
            }
            for r in self._cmp_nodi_outcom_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "notification_dispatcher", "entity": "OutcomeMatrix", "rows": cmp_nodi_outcom_rows}, indent=2)

@dataclass
class CompetenciesNotificationDispatcherSkillAnchorRecord:
    """Alert & Notification Dispatcher record for SkillAnchor in Competencies (CMP)."""
    skill_anchor_id: str
    competencies_nodi_stage: str = "MASTERED"
    decay_factor_nodi: float = 11.1
    cmp_nodi_skill__tags: List[str] = field(default_factory=lambda: ["CMP", "nodi", "skill_anchor"])
    cmp_nodi_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_anchor_score_nodi(self, weight: float = 1.72) -> float:
        """Evaluate nodi weighted decay_factor score for SkillAnchor."""
        cmp_nodi_skill__raw = (self.decay_factor_nodi * weight) + 1.1
        cmp_nodi_skill__clamped = max(10.0, min(113.0, cmp_nodi_skill__raw))
        return round(cmp_nodi_skill__clamped, 4)

    def validate_skill_anchor_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SkillAnchor notification_dispatcher invariants and decay_factor bounds [10.0, 113.0]."""
        cmp_nodi_skill__issues: List[str] = []
        if not self.skill_anchor_id:
            cmp_nodi_skill__issues.append("CMP-nodi-04: missing skill_anchor_id")
        if self.decay_factor_nodi < 10.0 or self.decay_factor_nodi > 113.0:
            cmp_nodi_skill__issues.append(f"CMP-nodi-04: decay_factor={self.decay_factor_nodi} outside [10.0, 113.0]")
        if self.competencies_nodi_stage not in CMP_NOTIFICATION_DISPATCHER_STATES:
            cmp_nodi_skill__issues.append(f"CMP-nodi-04: invalid stage {self.competencies_nodi_stage}")
        return len(cmp_nodi_skill__issues) == 0, cmp_nodi_skill__issues


class CompetenciesNotificationDispatcherSkillAnchorProcessor:
    """Alert & Notification Dispatcher processor for SkillAnchor within Competencies (CMP)."""

    CMP_SKILL_ANCHOR_LIMIT = 113
    CMP_SKILL_ANCHOR_FACTOR = 1.72

    def __init__(self):
        self._cmp_nodi_skill__registry: Dict[str, CompetenciesNotificationDispatcherSkillAnchorRecord] = {}
        self._cmp_nodi_skill__audit: List[str] = []

    def upsert_skill_anchor_nodi(self, rec_id: str, value: float, stage: str = "MASTERED") -> CompetenciesNotificationDispatcherSkillAnchorRecord:
        """Create or update SkillAnchor record with decay_factor in notification_dispatcher."""
        cmp_nodi_skill__rec = CompetenciesNotificationDispatcherSkillAnchorRecord(
            skill_anchor_id=rec_id,
            competencies_nodi_stage=stage,
            decay_factor_nodi=float(value),
        )
        self._cmp_nodi_skill__registry[rec_id] = cmp_nodi_skill__rec
        self._cmp_nodi_skill__audit.append(f"CMP:nodi:SkillAnchor:{rec_id}={value:.2f}")
        return cmp_nodi_skill__rec

    def evaluate_skill_anchor_cohort(self, cmp_nodi_skill__samples: List[float]) -> Dict[str, Any]:
        """Compute SkillAnchor cohort dispersion and z-score outlier count."""
        if not cmp_nodi_skill__samples:
            return {"entity": "SkillAnchor", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        cmp_nodi_skill__scaled = [round((v * self.CMP_SKILL_ANCHOR_FACTOR) + 1.1, 4) for v in cmp_nodi_skill__samples]
        cmp_nodi_skill__n = len(cmp_nodi_skill__scaled)
        cmp_nodi_skill__mean = sum(cmp_nodi_skill__scaled) / float(cmp_nodi_skill__n)
        cmp_nodi_skill__var = sum((x - cmp_nodi_skill__mean) ** 2 for x in cmp_nodi_skill__scaled) / float(cmp_nodi_skill__n)
        cmp_nodi_skill__std = math.sqrt(cmp_nodi_skill__var) or 1e-6
        cmp_nodi_skill__outliers = sum(1 for x in cmp_nodi_skill__scaled if abs(x - cmp_nodi_skill__mean) > 2.0 * cmp_nodi_skill__std)
        return {
            "entity": "SkillAnchor",
            "metric": "decay_factor",
            "count": cmp_nodi_skill__n,
            "mean": round(cmp_nodi_skill__mean, 4),
            "std_dev": round(cmp_nodi_skill__std, 4),
            "outliers": cmp_nodi_skill__outliers,
        }

    def filter_skill_anchor_above_nodi(self, min_decay_factor: float = 20.5) -> List[CompetenciesNotificationDispatcherSkillAnchorRecord]:
        """Return SkillAnchor records in notification_dispatcher where decay_factor_nodi >= threshold."""
        return [r for r in self._cmp_nodi_skill__registry.values() if r.decay_factor_nodi >= min_decay_factor]

    def export_skill_anchor_snapshot_nodi(self) -> str:
        """Serialize SkillAnchor notification_dispatcher registry state as JSON snapshot."""
        cmp_nodi_skill__rows = [
            {
                "id": r.skill_anchor_id,
                "stage": r.competencies_nodi_stage,
                "decay_factor": r.decay_factor_nodi,
                "score": r.compute_skill_anchor_score_nodi(),
            }
            for r in self._cmp_nodi_skill__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "notification_dispatcher", "entity": "SkillAnchor", "rows": cmp_nodi_skill__rows}, indent=2)

@dataclass
class CompetenciesNotificationDispatcherRubricLinkRecord:
    """Alert & Notification Dispatcher record for RubricLink in Competencies (CMP)."""
    rubric_link_id: str
    competencies_nodi_stage: str = "INTRODUCED"
    mastery_level_nodi: float = 21.5
    cmp_nodi_rubric_tags: List[str] = field(default_factory=lambda: ["CMP", "nodi", "rubric_link"])
    cmp_nodi_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_nodi(self, weight: float = 1.04) -> float:
        """Evaluate nodi weighted mastery_level score for RubricLink."""
        cmp_nodi_rubric_raw = (self.mastery_level_nodi * weight) + 0.5
        cmp_nodi_rubric_clamped = max(21.0, min(142.0, cmp_nodi_rubric_raw))
        return round(cmp_nodi_rubric_clamped, 4)

    def validate_rubric_link_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink notification_dispatcher invariants and mastery_level bounds [21.0, 142.0]."""
        cmp_nodi_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            cmp_nodi_rubric_issues.append("CMP-nodi-05: missing rubric_link_id")
        if self.mastery_level_nodi < 21.0 or self.mastery_level_nodi > 142.0:
            cmp_nodi_rubric_issues.append(f"CMP-nodi-05: mastery_level={self.mastery_level_nodi} outside [21.0, 142.0]")
        if self.competencies_nodi_stage not in CMP_NOTIFICATION_DISPATCHER_STATES:
            cmp_nodi_rubric_issues.append(f"CMP-nodi-05: invalid stage {self.competencies_nodi_stage}")
        return len(cmp_nodi_rubric_issues) == 0, cmp_nodi_rubric_issues


class CompetenciesNotificationDispatcherRubricLinkProcessor:
    """Alert & Notification Dispatcher processor for RubricLink within Competencies (CMP)."""

    CMP_RUBRIC_LINK_LIMIT = 142
    CMP_RUBRIC_LINK_FACTOR = 1.04

    def __init__(self):
        self._cmp_nodi_rubric_registry: Dict[str, CompetenciesNotificationDispatcherRubricLinkRecord] = {}
        self._cmp_nodi_rubric_audit: List[str] = []

    def upsert_rubric_link_nodi(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesNotificationDispatcherRubricLinkRecord:
        """Create or update RubricLink record with mastery_level in notification_dispatcher."""
        cmp_nodi_rubric_rec = CompetenciesNotificationDispatcherRubricLinkRecord(
            rubric_link_id=rec_id,
            competencies_nodi_stage=stage,
            mastery_level_nodi=float(value),
        )
        self._cmp_nodi_rubric_registry[rec_id] = cmp_nodi_rubric_rec
        self._cmp_nodi_rubric_audit.append(f"CMP:nodi:RubricLink:{rec_id}={value:.2f}")
        return cmp_nodi_rubric_rec

    def smooth_rubric_link_series(self, cmp_nodi_rubric_series: List[float], alpha: float = 0.55) -> Dict[str, Any]:
        """Apply exponential smoothing over RubricLink mastery_level time series."""
        if not cmp_nodi_rubric_series:
            return {"entity": "RubricLink", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        cmp_nodi_rubric_ema = cmp_nodi_rubric_series[0] * self.CMP_RUBRIC_LINK_FACTOR
        cmp_nodi_rubric_prev = cmp_nodi_rubric_ema
        for cmp_nodi_rubric_pt in cmp_nodi_rubric_series[1:]:
            cmp_nodi_rubric_prev = cmp_nodi_rubric_ema
            cmp_nodi_rubric_adj = (cmp_nodi_rubric_pt * self.CMP_RUBRIC_LINK_FACTOR) + 0.5
            cmp_nodi_rubric_ema = (alpha * cmp_nodi_rubric_adj) + ((1.0 - alpha) * cmp_nodi_rubric_ema)
        return {
            "entity": "RubricLink",
            "metric": "mastery_level",
            "ema": round(cmp_nodi_rubric_ema, 4),
            "slope": round(cmp_nodi_rubric_ema - cmp_nodi_rubric_prev, 4),
        }

    def filter_rubric_link_above_nodi(self, min_mastery_level: float = 35.0) -> List[CompetenciesNotificationDispatcherRubricLinkRecord]:
        """Return RubricLink records in notification_dispatcher where mastery_level_nodi >= threshold."""
        return [r for r in self._cmp_nodi_rubric_registry.values() if r.mastery_level_nodi >= min_mastery_level]

    def export_rubric_link_snapshot_nodi(self) -> str:
        """Serialize RubricLink notification_dispatcher registry state as JSON snapshot."""
        cmp_nodi_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.competencies_nodi_stage,
                "mastery_level": r.mastery_level_nodi,
                "score": r.compute_rubric_link_score_nodi(),
            }
            for r in self._cmp_nodi_rubric_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "notification_dispatcher", "entity": "RubricLink", "rows": cmp_nodi_rubric_rows}, indent=2)

@dataclass
class CompetenciesNotificationDispatcherEvidenceArtifactRecord:
    """Alert & Notification Dispatcher record for EvidenceArtifact in Competencies (CMP)."""
    evidence_artifact_id: str
    competencies_nodi_stage: str = "PRACTICED"
    bloom_depth_nodi: float = 11.6
    cmp_nodi_eviden_tags: List[str] = field(default_factory=lambda: ["CMP", "nodi", "evidence_artifact"])
    cmp_nodi_eviden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_evidence_artifact_score_nodi(self, weight: float = 1.21) -> float:
        """Evaluate nodi weighted bloom_depth score for EvidenceArtifact."""
        cmp_nodi_eviden_raw = (self.bloom_depth_nodi * weight) + 4.6
        cmp_nodi_eviden_clamped = max(7.0, min(171.0, cmp_nodi_eviden_raw))
        return round(cmp_nodi_eviden_clamped, 4)

    def validate_evidence_artifact_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify EvidenceArtifact notification_dispatcher invariants and bloom_depth bounds [7.0, 171.0]."""
        cmp_nodi_eviden_issues: List[str] = []
        if not self.evidence_artifact_id:
            cmp_nodi_eviden_issues.append("CMP-nodi-06: missing evidence_artifact_id")
        if self.bloom_depth_nodi < 7.0 or self.bloom_depth_nodi > 171.0:
            cmp_nodi_eviden_issues.append(f"CMP-nodi-06: bloom_depth={self.bloom_depth_nodi} outside [7.0, 171.0]")
        if self.competencies_nodi_stage not in CMP_NOTIFICATION_DISPATCHER_STATES:
            cmp_nodi_eviden_issues.append(f"CMP-nodi-06: invalid stage {self.competencies_nodi_stage}")
        return len(cmp_nodi_eviden_issues) == 0, cmp_nodi_eviden_issues


class CompetenciesNotificationDispatcherEvidenceArtifactProcessor:
    """Alert & Notification Dispatcher processor for EvidenceArtifact within Competencies (CMP)."""

    CMP_EVIDENCE_ARTIFACT_LIMIT = 171
    CMP_EVIDENCE_ARTIFACT_FACTOR = 1.21

    def __init__(self):
        self._cmp_nodi_eviden_registry: Dict[str, CompetenciesNotificationDispatcherEvidenceArtifactRecord] = {}
        self._cmp_nodi_eviden_audit: List[str] = []

    def upsert_evidence_artifact_nodi(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesNotificationDispatcherEvidenceArtifactRecord:
        """Create or update EvidenceArtifact record with bloom_depth in notification_dispatcher."""
        cmp_nodi_eviden_rec = CompetenciesNotificationDispatcherEvidenceArtifactRecord(
            evidence_artifact_id=rec_id,
            competencies_nodi_stage=stage,
            bloom_depth_nodi=float(value),
        )
        self._cmp_nodi_eviden_registry[rec_id] = cmp_nodi_eviden_rec
        self._cmp_nodi_eviden_audit.append(f"CMP:nodi:EvidenceArtifact:{rec_id}={value:.2f}")
        return cmp_nodi_eviden_rec

    def quantiles_evidence_artifact_band(self, cmp_nodi_eviden_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for EvidenceArtifact bloom_depth."""
        if not cmp_nodi_eviden_values:
            return {"entity": "EvidenceArtifact", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cmp_nodi_eviden_sorted = sorted(round(v * self.CMP_EVIDENCE_ARTIFACT_FACTOR + 4.6, 4) for v in cmp_nodi_eviden_values)
        cmp_nodi_eviden_k = len(cmp_nodi_eviden_sorted) - 1
        cmp_nodi_eviden_p25 = cmp_nodi_eviden_sorted[int(0.25 * cmp_nodi_eviden_k)]
        cmp_nodi_eviden_p50 = cmp_nodi_eviden_sorted[int(0.50 * cmp_nodi_eviden_k)]
        cmp_nodi_eviden_p90 = cmp_nodi_eviden_sorted[int(0.90 * cmp_nodi_eviden_k)]
        return {
            "entity": "EvidenceArtifact",
            "metric": "bloom_depth",
            "p25": cmp_nodi_eviden_p25,
            "p50": cmp_nodi_eviden_p50,
            "p90": cmp_nodi_eviden_p90,
        }

    def filter_evidence_artifact_above_nodi(self, min_bloom_depth: float = 24.5) -> List[CompetenciesNotificationDispatcherEvidenceArtifactRecord]:
        """Return EvidenceArtifact records in notification_dispatcher where bloom_depth_nodi >= threshold."""
        return [r for r in self._cmp_nodi_eviden_registry.values() if r.bloom_depth_nodi >= min_bloom_depth]

    def export_evidence_artifact_snapshot_nodi(self) -> str:
        """Serialize EvidenceArtifact notification_dispatcher registry state as JSON snapshot."""
        cmp_nodi_eviden_rows = [
            {
                "id": r.evidence_artifact_id,
                "stage": r.competencies_nodi_stage,
                "bloom_depth": r.bloom_depth_nodi,
                "score": r.compute_evidence_artifact_score_nodi(),
            }
            for r in self._cmp_nodi_eviden_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "notification_dispatcher", "entity": "EvidenceArtifact", "rows": cmp_nodi_eviden_rows}, indent=2)
