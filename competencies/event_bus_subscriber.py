"""Enterprise LMS Competencies: Domain Event Bus Subscriber.

Domain Code: CMP | Module: competencies.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for BloomNode, MasteryGate, and OutcomeMatrix.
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

CMP_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.8"
CMP_EVENT_BUS_SUBSCRIBER_SEED = 178
CMP_EVENT_BUS_SUBSCRIBER_STATES = ('INTRODUCED', 'PRACTICED', 'DEMONSTRATED', 'MASTERED')
CMP_EVENT_BUS_SUBSCRIBER_METRICS = ('mastery_level', 'bloom_depth', 'evidence_weight', 'decay_factor')


@dataclass
class CompetenciesEventBusSubscriberDescriptor:
    """Typed descriptor for Competencies BloomNode (CMP)."""
    competencies_uid: str = field(default_factory=lambda: f"CMP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "BloomNode"
    lifecycle_state: str = "INTRODUCED"
    mastery_level: float = 0.53
    bloom_depth: float = 2.4
    evidence_weight: float = 98.0
    decay_factor: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["competencies", "cmp", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cmp(self) -> str:
        """Generate deterministic SHA-256 signature for BloomNode."""
        raw_str = f"{self.competencies_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.mastery_level:.4f}|cmp_event_bus_subscriber_178"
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

class CompetenciesEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Competencies (CMP)."""

    def __init__(self, capacity: int = 278):
        self.capacity = capacity
        self._competencies_event_bus_subscriber_items: Dict[str, CompetenciesEventBusSubscriberDescriptor] = {}
        self._competencies_event_bus_subscriber_events: List[str] = []

    def register_bloom_node_cmp(self, item: CompetenciesEventBusSubscriberDescriptor) -> CompetenciesEventBusSubscriberDescriptor:
        """Register BloomNode descriptor inside Competencies event_bus_subscriber."""
        uid = item.competencies_uid
        self._competencies_event_bus_subscriber_items[uid] = item
        self._competencies_event_bus_subscriber_events.append(f"CMP:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_mastery_gate_cmp(self) -> Dict[str, Any]:
        """Summarize mastery_level and bloom_depth across registered MasteryGate records."""
        items = list(self._competencies_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "competencies", "archetype": "event_bus_subscriber", "count": 0, "mastery_level_avg": 0.0}
        avg_m0 = sum(getattr(it, "mastery_level", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "bloom_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "competencies",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "mastery_level_avg": round(avg_m0, 4),
            "bloom_depth_avg": round(avg_m1, 4),
        }

@dataclass
class CompetenciesEventBusSubscriberBloomNodeRecord:
    """Domain Event Bus Subscriber record for BloomNode in Competencies (CMP)."""
    bloom_node_id: str
    competencies_evbusu_stage: str = "INTRODUCED"
    mastery_level_evbusu: float = 5.7
    cmp_evbusu_bloom__tags: List[str] = field(default_factory=lambda: ["CMP", "evbusu", "bloom_node"])
    cmp_evbusu_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_node_score_evbusu(self, weight: float = 1.08) -> float:
        """Evaluate evbusu weighted mastery_level score for BloomNode."""
        cmp_evbusu_bloom__raw = (self.mastery_level_evbusu * weight) + 1.7
        cmp_evbusu_bloom__clamped = max(4.0, min(78.0, cmp_evbusu_bloom__raw))
        return round(cmp_evbusu_bloom__clamped, 4)

    def validate_bloom_node_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify BloomNode event_bus_subscriber invariants and mastery_level bounds [4.0, 78.0]."""
        cmp_evbusu_bloom__issues: List[str] = []
        if not self.bloom_node_id:
            cmp_evbusu_bloom__issues.append("CMP-evbusu-01: missing bloom_node_id")
        if self.mastery_level_evbusu < 4.0 or self.mastery_level_evbusu > 78.0:
            cmp_evbusu_bloom__issues.append(f"CMP-evbusu-01: mastery_level={self.mastery_level_evbusu} outside [4.0, 78.0]")
        if self.competencies_evbusu_stage not in CMP_EVENT_BUS_SUBSCRIBER_STATES:
            cmp_evbusu_bloom__issues.append(f"CMP-evbusu-01: invalid stage {self.competencies_evbusu_stage}")
        return len(cmp_evbusu_bloom__issues) == 0, cmp_evbusu_bloom__issues


class CompetenciesEventBusSubscriberBloomNodeProcessor:
    """Domain Event Bus Subscriber processor for BloomNode within Competencies (CMP)."""

    CMP_BLOOM_NODE_LIMIT = 78
    CMP_BLOOM_NODE_FACTOR = 1.08

    def __init__(self):
        self._cmp_evbusu_bloom__registry: Dict[str, CompetenciesEventBusSubscriberBloomNodeRecord] = {}
        self._cmp_evbusu_bloom__audit: List[str] = []

    def upsert_bloom_node_evbusu(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesEventBusSubscriberBloomNodeRecord:
        """Create or update BloomNode record with mastery_level in event_bus_subscriber."""
        cmp_evbusu_bloom__rec = CompetenciesEventBusSubscriberBloomNodeRecord(
            bloom_node_id=rec_id,
            competencies_evbusu_stage=stage,
            mastery_level_evbusu=float(value),
        )
        self._cmp_evbusu_bloom__registry[rec_id] = cmp_evbusu_bloom__rec
        self._cmp_evbusu_bloom__audit.append(f"CMP:evbusu:BloomNode:{rec_id}={value:.2f}")
        return cmp_evbusu_bloom__rec

    def audit_bloom_node_drift(self, cmp_evbusu_bloom__obs: List[float]) -> Dict[str, Any]:
        """Evaluate BloomNode threshold drift and integrity digest."""
        cmp_evbusu_bloom__breaches = [x for x in cmp_evbusu_bloom__obs if x < 4.0 or x > 78.0]
        cmp_evbusu_bloom__digest_src = f"CMP:evbusu:BloomNode:{len(cmp_evbusu_bloom__obs)}:{len(cmp_evbusu_bloom__breaches)}"
        cmp_evbusu_bloom__digest = hashlib.sha256(cmp_evbusu_bloom__digest_src.encode("utf-8")).hexdigest()[:16]
        cmp_evbusu_bloom__ratio = round(len(cmp_evbusu_bloom__breaches) / float(len(cmp_evbusu_bloom__obs)), 4) if cmp_evbusu_bloom__obs else 0.0
        return {
            "entity": "BloomNode",
            "total": len(cmp_evbusu_bloom__obs),
            "breaches": len(cmp_evbusu_bloom__breaches),
            "breach_ratio": cmp_evbusu_bloom__ratio,
            "digest": cmp_evbusu_bloom__digest,
        }

    def filter_bloom_node_above_evbusu(self, min_mastery_level: float = 4.0) -> List[CompetenciesEventBusSubscriberBloomNodeRecord]:
        """Return BloomNode records in event_bus_subscriber where mastery_level_evbusu >= threshold."""
        return [r for r in self._cmp_evbusu_bloom__registry.values() if r.mastery_level_evbusu >= min_mastery_level]

    def export_bloom_node_snapshot_evbusu(self) -> str:
        """Serialize BloomNode event_bus_subscriber registry state as JSON snapshot."""
        cmp_evbusu_bloom__rows = [
            {
                "id": r.bloom_node_id,
                "stage": r.competencies_evbusu_stage,
                "mastery_level": r.mastery_level_evbusu,
                "score": r.compute_bloom_node_score_evbusu(),
            }
            for r in self._cmp_evbusu_bloom__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "event_bus_subscriber", "entity": "BloomNode", "rows": cmp_evbusu_bloom__rows}, indent=2)

@dataclass
class CompetenciesEventBusSubscriberMasteryGateRecord:
    """Domain Event Bus Subscriber record for MasteryGate in Competencies (CMP)."""
    mastery_gate_id: str
    competencies_evbusu_stage: str = "PRACTICED"
    bloom_depth_evbusu: float = 15.7
    cmp_evbusu_master_tags: List[str] = field(default_factory=lambda: ["CMP", "evbusu", "mastery_gate"])
    cmp_evbusu_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_gate_score_evbusu(self, weight: float = 1.25) -> float:
        """Evaluate evbusu weighted bloom_depth score for MasteryGate."""
        cmp_evbusu_master_raw = (self.bloom_depth_evbusu * weight) + 0.7
        cmp_evbusu_master_clamped = max(15.0, min(107.0, cmp_evbusu_master_raw))
        return round(cmp_evbusu_master_clamped, 4)

    def validate_mastery_gate_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify MasteryGate event_bus_subscriber invariants and bloom_depth bounds [15.0, 107.0]."""
        cmp_evbusu_master_issues: List[str] = []
        if not self.mastery_gate_id:
            cmp_evbusu_master_issues.append("CMP-evbusu-02: missing mastery_gate_id")
        if self.bloom_depth_evbusu < 15.0 or self.bloom_depth_evbusu > 107.0:
            cmp_evbusu_master_issues.append(f"CMP-evbusu-02: bloom_depth={self.bloom_depth_evbusu} outside [15.0, 107.0]")
        if self.competencies_evbusu_stage not in CMP_EVENT_BUS_SUBSCRIBER_STATES:
            cmp_evbusu_master_issues.append(f"CMP-evbusu-02: invalid stage {self.competencies_evbusu_stage}")
        return len(cmp_evbusu_master_issues) == 0, cmp_evbusu_master_issues


class CompetenciesEventBusSubscriberMasteryGateProcessor:
    """Domain Event Bus Subscriber processor for MasteryGate within Competencies (CMP)."""

    CMP_MASTERY_GATE_LIMIT = 107
    CMP_MASTERY_GATE_FACTOR = 1.25

    def __init__(self):
        self._cmp_evbusu_master_registry: Dict[str, CompetenciesEventBusSubscriberMasteryGateRecord] = {}
        self._cmp_evbusu_master_audit: List[str] = []

    def upsert_mastery_gate_evbusu(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesEventBusSubscriberMasteryGateRecord:
        """Create or update MasteryGate record with bloom_depth in event_bus_subscriber."""
        cmp_evbusu_master_rec = CompetenciesEventBusSubscriberMasteryGateRecord(
            mastery_gate_id=rec_id,
            competencies_evbusu_stage=stage,
            bloom_depth_evbusu=float(value),
        )
        self._cmp_evbusu_master_registry[rec_id] = cmp_evbusu_master_rec
        self._cmp_evbusu_master_audit.append(f"CMP:evbusu:MasteryGate:{rec_id}={value:.2f}")
        return cmp_evbusu_master_rec

    def entropy_mastery_gate_buckets(self, cmp_evbusu_master_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for MasteryGate."""
        if not cmp_evbusu_master_points:
            return {"entity": "MasteryGate", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        cmp_evbusu_master_lo, cmp_evbusu_master_hi = min(cmp_evbusu_master_points), max(cmp_evbusu_master_points)
        cmp_evbusu_master_span = (cmp_evbusu_master_hi - cmp_evbusu_master_lo) or 1.0
        cmp_evbusu_master_hist = [0] * bins
        for cmp_evbusu_master_p in cmp_evbusu_master_points:
            cmp_evbusu_master_bi = min(bins - 1, int(((cmp_evbusu_master_p - cmp_evbusu_master_lo) / cmp_evbusu_master_span) * bins))
            cmp_evbusu_master_hist[cmp_evbusu_master_bi] += 1
        cmp_evbusu_master_tot = float(len(cmp_evbusu_master_points))
        cmp_evbusu_master_ent = -sum((c / cmp_evbusu_master_tot) * math.log2(c / cmp_evbusu_master_tot) for c in cmp_evbusu_master_hist if c > 0)
        return {
            "entity": "MasteryGate",
            "bins": cmp_evbusu_master_hist,
            "entropy": round(cmp_evbusu_master_ent, 4),
        }

    def filter_mastery_gate_above_evbusu(self, min_bloom_depth: float = 18.5) -> List[CompetenciesEventBusSubscriberMasteryGateRecord]:
        """Return MasteryGate records in event_bus_subscriber where bloom_depth_evbusu >= threshold."""
        return [r for r in self._cmp_evbusu_master_registry.values() if r.bloom_depth_evbusu >= min_bloom_depth]

    def export_mastery_gate_snapshot_evbusu(self) -> str:
        """Serialize MasteryGate event_bus_subscriber registry state as JSON snapshot."""
        cmp_evbusu_master_rows = [
            {
                "id": r.mastery_gate_id,
                "stage": r.competencies_evbusu_stage,
                "bloom_depth": r.bloom_depth_evbusu,
                "score": r.compute_mastery_gate_score_evbusu(),
            }
            for r in self._cmp_evbusu_master_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "event_bus_subscriber", "entity": "MasteryGate", "rows": cmp_evbusu_master_rows}, indent=2)

@dataclass
class CompetenciesEventBusSubscriberOutcomeMatrixRecord:
    """Domain Event Bus Subscriber record for OutcomeMatrix in Competencies (CMP)."""
    outcome_matrix_id: str
    competencies_evbusu_stage: str = "DEMONSTRATED"
    evidence_weight_evbusu: float = 5.4
    cmp_evbusu_outcom_tags: List[str] = field(default_factory=lambda: ["CMP", "evbusu", "outcome_matrix"])
    cmp_evbusu_outcom_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_outcome_matrix_score_evbusu(self, weight: float = 1.42) -> float:
        """Evaluate evbusu weighted evidence_weight score for OutcomeMatrix."""
        cmp_evbusu_outcom_raw = (self.evidence_weight_evbusu * weight) + 4.4
        cmp_evbusu_outcom_clamped = max(1.0, min(136.0, cmp_evbusu_outcom_raw))
        return round(cmp_evbusu_outcom_clamped, 4)

    def validate_outcome_matrix_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify OutcomeMatrix event_bus_subscriber invariants and evidence_weight bounds [1.0, 136.0]."""
        cmp_evbusu_outcom_issues: List[str] = []
        if not self.outcome_matrix_id:
            cmp_evbusu_outcom_issues.append("CMP-evbusu-03: missing outcome_matrix_id")
        if self.evidence_weight_evbusu < 1.0 or self.evidence_weight_evbusu > 136.0:
            cmp_evbusu_outcom_issues.append(f"CMP-evbusu-03: evidence_weight={self.evidence_weight_evbusu} outside [1.0, 136.0]")
        if self.competencies_evbusu_stage not in CMP_EVENT_BUS_SUBSCRIBER_STATES:
            cmp_evbusu_outcom_issues.append(f"CMP-evbusu-03: invalid stage {self.competencies_evbusu_stage}")
        return len(cmp_evbusu_outcom_issues) == 0, cmp_evbusu_outcom_issues


class CompetenciesEventBusSubscriberOutcomeMatrixProcessor:
    """Domain Event Bus Subscriber processor for OutcomeMatrix within Competencies (CMP)."""

    CMP_OUTCOME_MATRIX_LIMIT = 136
    CMP_OUTCOME_MATRIX_FACTOR = 1.42

    def __init__(self):
        self._cmp_evbusu_outcom_registry: Dict[str, CompetenciesEventBusSubscriberOutcomeMatrixRecord] = {}
        self._cmp_evbusu_outcom_audit: List[str] = []

    def upsert_outcome_matrix_evbusu(self, rec_id: str, value: float, stage: str = "DEMONSTRATED") -> CompetenciesEventBusSubscriberOutcomeMatrixRecord:
        """Create or update OutcomeMatrix record with evidence_weight in event_bus_subscriber."""
        cmp_evbusu_outcom_rec = CompetenciesEventBusSubscriberOutcomeMatrixRecord(
            outcome_matrix_id=rec_id,
            competencies_evbusu_stage=stage,
            evidence_weight_evbusu=float(value),
        )
        self._cmp_evbusu_outcom_registry[rec_id] = cmp_evbusu_outcom_rec
        self._cmp_evbusu_outcom_audit.append(f"CMP:evbusu:OutcomeMatrix:{rec_id}={value:.2f}")
        return cmp_evbusu_outcom_rec

    def evaluate_outcome_matrix_cohort(self, cmp_evbusu_outcom_samples: List[float]) -> Dict[str, Any]:
        """Compute OutcomeMatrix cohort dispersion and z-score outlier count."""
        if not cmp_evbusu_outcom_samples:
            return {"entity": "OutcomeMatrix", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        cmp_evbusu_outcom_scaled = [round((v * self.CMP_OUTCOME_MATRIX_FACTOR) + 4.4, 4) for v in cmp_evbusu_outcom_samples]
        cmp_evbusu_outcom_n = len(cmp_evbusu_outcom_scaled)
        cmp_evbusu_outcom_mean = sum(cmp_evbusu_outcom_scaled) / float(cmp_evbusu_outcom_n)
        cmp_evbusu_outcom_var = sum((x - cmp_evbusu_outcom_mean) ** 2 for x in cmp_evbusu_outcom_scaled) / float(cmp_evbusu_outcom_n)
        cmp_evbusu_outcom_std = math.sqrt(cmp_evbusu_outcom_var) or 1e-6
        cmp_evbusu_outcom_outliers = sum(1 for x in cmp_evbusu_outcom_scaled if abs(x - cmp_evbusu_outcom_mean) > 2.0 * cmp_evbusu_outcom_std)
        return {
            "entity": "OutcomeMatrix",
            "metric": "evidence_weight",
            "count": cmp_evbusu_outcom_n,
            "mean": round(cmp_evbusu_outcom_mean, 4),
            "std_dev": round(cmp_evbusu_outcom_std, 4),
            "outliers": cmp_evbusu_outcom_outliers,
        }

    def filter_outcome_matrix_above_evbusu(self, min_evidence_weight: float = 8.0) -> List[CompetenciesEventBusSubscriberOutcomeMatrixRecord]:
        """Return OutcomeMatrix records in event_bus_subscriber where evidence_weight_evbusu >= threshold."""
        return [r for r in self._cmp_evbusu_outcom_registry.values() if r.evidence_weight_evbusu >= min_evidence_weight]

    def export_outcome_matrix_snapshot_evbusu(self) -> str:
        """Serialize OutcomeMatrix event_bus_subscriber registry state as JSON snapshot."""
        cmp_evbusu_outcom_rows = [
            {
                "id": r.outcome_matrix_id,
                "stage": r.competencies_evbusu_stage,
                "evidence_weight": r.evidence_weight_evbusu,
                "score": r.compute_outcome_matrix_score_evbusu(),
            }
            for r in self._cmp_evbusu_outcom_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "event_bus_subscriber", "entity": "OutcomeMatrix", "rows": cmp_evbusu_outcom_rows}, indent=2)

@dataclass
class CompetenciesEventBusSubscriberSkillAnchorRecord:
    """Domain Event Bus Subscriber record for SkillAnchor in Competencies (CMP)."""
    skill_anchor_id: str
    competencies_evbusu_stage: str = "MASTERED"
    decay_factor_evbusu: float = 15.4
    cmp_evbusu_skill__tags: List[str] = field(default_factory=lambda: ["CMP", "evbusu", "skill_anchor"])
    cmp_evbusu_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_anchor_score_evbusu(self, weight: float = 1.59) -> float:
        """Evaluate evbusu weighted decay_factor score for SkillAnchor."""
        cmp_evbusu_skill__raw = (self.decay_factor_evbusu * weight) + 3.4
        cmp_evbusu_skill__clamped = max(12.0, min(165.0, cmp_evbusu_skill__raw))
        return round(cmp_evbusu_skill__clamped, 4)

    def validate_skill_anchor_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SkillAnchor event_bus_subscriber invariants and decay_factor bounds [12.0, 165.0]."""
        cmp_evbusu_skill__issues: List[str] = []
        if not self.skill_anchor_id:
            cmp_evbusu_skill__issues.append("CMP-evbusu-04: missing skill_anchor_id")
        if self.decay_factor_evbusu < 12.0 or self.decay_factor_evbusu > 165.0:
            cmp_evbusu_skill__issues.append(f"CMP-evbusu-04: decay_factor={self.decay_factor_evbusu} outside [12.0, 165.0]")
        if self.competencies_evbusu_stage not in CMP_EVENT_BUS_SUBSCRIBER_STATES:
            cmp_evbusu_skill__issues.append(f"CMP-evbusu-04: invalid stage {self.competencies_evbusu_stage}")
        return len(cmp_evbusu_skill__issues) == 0, cmp_evbusu_skill__issues


class CompetenciesEventBusSubscriberSkillAnchorProcessor:
    """Domain Event Bus Subscriber processor for SkillAnchor within Competencies (CMP)."""

    CMP_SKILL_ANCHOR_LIMIT = 165
    CMP_SKILL_ANCHOR_FACTOR = 1.59

    def __init__(self):
        self._cmp_evbusu_skill__registry: Dict[str, CompetenciesEventBusSubscriberSkillAnchorRecord] = {}
        self._cmp_evbusu_skill__audit: List[str] = []

    def upsert_skill_anchor_evbusu(self, rec_id: str, value: float, stage: str = "MASTERED") -> CompetenciesEventBusSubscriberSkillAnchorRecord:
        """Create or update SkillAnchor record with decay_factor in event_bus_subscriber."""
        cmp_evbusu_skill__rec = CompetenciesEventBusSubscriberSkillAnchorRecord(
            skill_anchor_id=rec_id,
            competencies_evbusu_stage=stage,
            decay_factor_evbusu=float(value),
        )
        self._cmp_evbusu_skill__registry[rec_id] = cmp_evbusu_skill__rec
        self._cmp_evbusu_skill__audit.append(f"CMP:evbusu:SkillAnchor:{rec_id}={value:.2f}")
        return cmp_evbusu_skill__rec

    def smooth_skill_anchor_series(self, cmp_evbusu_skill__series: List[float], alpha: float = 0.16) -> Dict[str, Any]:
        """Apply exponential smoothing over SkillAnchor decay_factor time series."""
        if not cmp_evbusu_skill__series:
            return {"entity": "SkillAnchor", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        cmp_evbusu_skill__ema = cmp_evbusu_skill__series[0] * self.CMP_SKILL_ANCHOR_FACTOR
        cmp_evbusu_skill__prev = cmp_evbusu_skill__ema
        for cmp_evbusu_skill__pt in cmp_evbusu_skill__series[1:]:
            cmp_evbusu_skill__prev = cmp_evbusu_skill__ema
            cmp_evbusu_skill__adj = (cmp_evbusu_skill__pt * self.CMP_SKILL_ANCHOR_FACTOR) + 3.4
            cmp_evbusu_skill__ema = (alpha * cmp_evbusu_skill__adj) + ((1.0 - alpha) * cmp_evbusu_skill__ema)
        return {
            "entity": "SkillAnchor",
            "metric": "decay_factor",
            "ema": round(cmp_evbusu_skill__ema, 4),
            "slope": round(cmp_evbusu_skill__ema - cmp_evbusu_skill__prev, 4),
        }

    def filter_skill_anchor_above_evbusu(self, min_decay_factor: float = 22.5) -> List[CompetenciesEventBusSubscriberSkillAnchorRecord]:
        """Return SkillAnchor records in event_bus_subscriber where decay_factor_evbusu >= threshold."""
        return [r for r in self._cmp_evbusu_skill__registry.values() if r.decay_factor_evbusu >= min_decay_factor]

    def export_skill_anchor_snapshot_evbusu(self) -> str:
        """Serialize SkillAnchor event_bus_subscriber registry state as JSON snapshot."""
        cmp_evbusu_skill__rows = [
            {
                "id": r.skill_anchor_id,
                "stage": r.competencies_evbusu_stage,
                "decay_factor": r.decay_factor_evbusu,
                "score": r.compute_skill_anchor_score_evbusu(),
            }
            for r in self._cmp_evbusu_skill__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "event_bus_subscriber", "entity": "SkillAnchor", "rows": cmp_evbusu_skill__rows}, indent=2)

@dataclass
class CompetenciesEventBusSubscriberRubricLinkRecord:
    """Domain Event Bus Subscriber record for RubricLink in Competencies (CMP)."""
    rubric_link_id: str
    competencies_evbusu_stage: str = "INTRODUCED"
    mastery_level_evbusu: float = 25.4
    cmp_evbusu_rubric_tags: List[str] = field(default_factory=lambda: ["CMP", "evbusu", "rubric_link"])
    cmp_evbusu_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_evbusu(self, weight: float = 1.76) -> float:
        """Evaluate evbusu weighted mastery_level score for RubricLink."""
        cmp_evbusu_rubric_raw = (self.mastery_level_evbusu * weight) + 2.4
        cmp_evbusu_rubric_clamped = max(23.0, min(194.0, cmp_evbusu_rubric_raw))
        return round(cmp_evbusu_rubric_clamped, 4)

    def validate_rubric_link_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink event_bus_subscriber invariants and mastery_level bounds [23.0, 194.0]."""
        cmp_evbusu_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            cmp_evbusu_rubric_issues.append("CMP-evbusu-05: missing rubric_link_id")
        if self.mastery_level_evbusu < 23.0 or self.mastery_level_evbusu > 194.0:
            cmp_evbusu_rubric_issues.append(f"CMP-evbusu-05: mastery_level={self.mastery_level_evbusu} outside [23.0, 194.0]")
        if self.competencies_evbusu_stage not in CMP_EVENT_BUS_SUBSCRIBER_STATES:
            cmp_evbusu_rubric_issues.append(f"CMP-evbusu-05: invalid stage {self.competencies_evbusu_stage}")
        return len(cmp_evbusu_rubric_issues) == 0, cmp_evbusu_rubric_issues


class CompetenciesEventBusSubscriberRubricLinkProcessor:
    """Domain Event Bus Subscriber processor for RubricLink within Competencies (CMP)."""

    CMP_RUBRIC_LINK_LIMIT = 194
    CMP_RUBRIC_LINK_FACTOR = 1.76

    def __init__(self):
        self._cmp_evbusu_rubric_registry: Dict[str, CompetenciesEventBusSubscriberRubricLinkRecord] = {}
        self._cmp_evbusu_rubric_audit: List[str] = []

    def upsert_rubric_link_evbusu(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesEventBusSubscriberRubricLinkRecord:
        """Create or update RubricLink record with mastery_level in event_bus_subscriber."""
        cmp_evbusu_rubric_rec = CompetenciesEventBusSubscriberRubricLinkRecord(
            rubric_link_id=rec_id,
            competencies_evbusu_stage=stage,
            mastery_level_evbusu=float(value),
        )
        self._cmp_evbusu_rubric_registry[rec_id] = cmp_evbusu_rubric_rec
        self._cmp_evbusu_rubric_audit.append(f"CMP:evbusu:RubricLink:{rec_id}={value:.2f}")
        return cmp_evbusu_rubric_rec

    def quantiles_rubric_link_band(self, cmp_evbusu_rubric_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RubricLink mastery_level."""
        if not cmp_evbusu_rubric_values:
            return {"entity": "RubricLink", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cmp_evbusu_rubric_sorted = sorted(round(v * self.CMP_RUBRIC_LINK_FACTOR + 2.4, 4) for v in cmp_evbusu_rubric_values)
        cmp_evbusu_rubric_k = len(cmp_evbusu_rubric_sorted) - 1
        cmp_evbusu_rubric_p25 = cmp_evbusu_rubric_sorted[int(0.25 * cmp_evbusu_rubric_k)]
        cmp_evbusu_rubric_p50 = cmp_evbusu_rubric_sorted[int(0.50 * cmp_evbusu_rubric_k)]
        cmp_evbusu_rubric_p90 = cmp_evbusu_rubric_sorted[int(0.90 * cmp_evbusu_rubric_k)]
        return {
            "entity": "RubricLink",
            "metric": "mastery_level",
            "p25": cmp_evbusu_rubric_p25,
            "p50": cmp_evbusu_rubric_p50,
            "p90": cmp_evbusu_rubric_p90,
        }

    def filter_rubric_link_above_evbusu(self, min_mastery_level: float = 37.0) -> List[CompetenciesEventBusSubscriberRubricLinkRecord]:
        """Return RubricLink records in event_bus_subscriber where mastery_level_evbusu >= threshold."""
        return [r for r in self._cmp_evbusu_rubric_registry.values() if r.mastery_level_evbusu >= min_mastery_level]

    def export_rubric_link_snapshot_evbusu(self) -> str:
        """Serialize RubricLink event_bus_subscriber registry state as JSON snapshot."""
        cmp_evbusu_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.competencies_evbusu_stage,
                "mastery_level": r.mastery_level_evbusu,
                "score": r.compute_rubric_link_score_evbusu(),
            }
            for r in self._cmp_evbusu_rubric_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "event_bus_subscriber", "entity": "RubricLink", "rows": cmp_evbusu_rubric_rows}, indent=2)

@dataclass
class CompetenciesEventBusSubscriberEvidenceArtifactRecord:
    """Domain Event Bus Subscriber record for EvidenceArtifact in Competencies (CMP)."""
    evidence_artifact_id: str
    competencies_evbusu_stage: str = "PRACTICED"
    bloom_depth_evbusu: float = 10.4
    cmp_evbusu_eviden_tags: List[str] = field(default_factory=lambda: ["CMP", "evbusu", "evidence_artifact"])
    cmp_evbusu_eviden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_evidence_artifact_score_evbusu(self, weight: float = 1.08) -> float:
        """Evaluate evbusu weighted bloom_depth score for EvidenceArtifact."""
        cmp_evbusu_eviden_raw = (self.bloom_depth_evbusu * weight) + 1.4
        cmp_evbusu_eviden_clamped = max(9.0, min(73.0, cmp_evbusu_eviden_raw))
        return round(cmp_evbusu_eviden_clamped, 4)

    def validate_evidence_artifact_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify EvidenceArtifact event_bus_subscriber invariants and bloom_depth bounds [9.0, 73.0]."""
        cmp_evbusu_eviden_issues: List[str] = []
        if not self.evidence_artifact_id:
            cmp_evbusu_eviden_issues.append("CMP-evbusu-06: missing evidence_artifact_id")
        if self.bloom_depth_evbusu < 9.0 or self.bloom_depth_evbusu > 73.0:
            cmp_evbusu_eviden_issues.append(f"CMP-evbusu-06: bloom_depth={self.bloom_depth_evbusu} outside [9.0, 73.0]")
        if self.competencies_evbusu_stage not in CMP_EVENT_BUS_SUBSCRIBER_STATES:
            cmp_evbusu_eviden_issues.append(f"CMP-evbusu-06: invalid stage {self.competencies_evbusu_stage}")
        return len(cmp_evbusu_eviden_issues) == 0, cmp_evbusu_eviden_issues


class CompetenciesEventBusSubscriberEvidenceArtifactProcessor:
    """Domain Event Bus Subscriber processor for EvidenceArtifact within Competencies (CMP)."""

    CMP_EVIDENCE_ARTIFACT_LIMIT = 73
    CMP_EVIDENCE_ARTIFACT_FACTOR = 1.08

    def __init__(self):
        self._cmp_evbusu_eviden_registry: Dict[str, CompetenciesEventBusSubscriberEvidenceArtifactRecord] = {}
        self._cmp_evbusu_eviden_audit: List[str] = []

    def upsert_evidence_artifact_evbusu(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesEventBusSubscriberEvidenceArtifactRecord:
        """Create or update EvidenceArtifact record with bloom_depth in event_bus_subscriber."""
        cmp_evbusu_eviden_rec = CompetenciesEventBusSubscriberEvidenceArtifactRecord(
            evidence_artifact_id=rec_id,
            competencies_evbusu_stage=stage,
            bloom_depth_evbusu=float(value),
        )
        self._cmp_evbusu_eviden_registry[rec_id] = cmp_evbusu_eviden_rec
        self._cmp_evbusu_eviden_audit.append(f"CMP:evbusu:EvidenceArtifact:{rec_id}={value:.2f}")
        return cmp_evbusu_eviden_rec

    def audit_evidence_artifact_drift(self, cmp_evbusu_eviden_obs: List[float]) -> Dict[str, Any]:
        """Evaluate EvidenceArtifact threshold drift and integrity digest."""
        cmp_evbusu_eviden_breaches = [x for x in cmp_evbusu_eviden_obs if x < 9.0 or x > 73.0]
        cmp_evbusu_eviden_digest_src = f"CMP:evbusu:EvidenceArtifact:{len(cmp_evbusu_eviden_obs)}:{len(cmp_evbusu_eviden_breaches)}"
        cmp_evbusu_eviden_digest = hashlib.sha256(cmp_evbusu_eviden_digest_src.encode("utf-8")).hexdigest()[:16]
        cmp_evbusu_eviden_ratio = round(len(cmp_evbusu_eviden_breaches) / float(len(cmp_evbusu_eviden_obs)), 4) if cmp_evbusu_eviden_obs else 0.0
        return {
            "entity": "EvidenceArtifact",
            "total": len(cmp_evbusu_eviden_obs),
            "breaches": len(cmp_evbusu_eviden_breaches),
            "breach_ratio": cmp_evbusu_eviden_ratio,
            "digest": cmp_evbusu_eviden_digest,
        }

    def filter_evidence_artifact_above_evbusu(self, min_bloom_depth: float = 26.5) -> List[CompetenciesEventBusSubscriberEvidenceArtifactRecord]:
        """Return EvidenceArtifact records in event_bus_subscriber where bloom_depth_evbusu >= threshold."""
        return [r for r in self._cmp_evbusu_eviden_registry.values() if r.bloom_depth_evbusu >= min_bloom_depth]

    def export_evidence_artifact_snapshot_evbusu(self) -> str:
        """Serialize EvidenceArtifact event_bus_subscriber registry state as JSON snapshot."""
        cmp_evbusu_eviden_rows = [
            {
                "id": r.evidence_artifact_id,
                "stage": r.competencies_evbusu_stage,
                "bloom_depth": r.bloom_depth_evbusu,
                "score": r.compute_evidence_artifact_score_evbusu(),
            }
            for r in self._cmp_evbusu_eviden_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "event_bus_subscriber", "entity": "EvidenceArtifact", "rows": cmp_evbusu_eviden_rows}, indent=2)
