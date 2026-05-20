"""Enterprise LMS Competencies: Security Boundary Interceptor.

Domain Code: CMP | Module: competencies.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for BloomNode, MasteryGate, and OutcomeMatrix.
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

CMP_SECURITY_INTERCEPTOR_VERSION = "2.6.5"
CMP_SECURITY_INTERCEPTOR_SEED = 255
CMP_SECURITY_INTERCEPTOR_STATES = ('INTRODUCED', 'PRACTICED', 'DEMONSTRATED', 'MASTERED')
CMP_SECURITY_INTERCEPTOR_METRICS = ('mastery_level', 'bloom_depth', 'evidence_weight', 'decay_factor')


@dataclass
class CompetenciesSecurityInterceptorDescriptor:
    """Typed descriptor for Competencies BloomNode (CMP)."""
    competencies_uid: str = field(default_factory=lambda: f"CMP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "BloomNode"
    lifecycle_state: str = "INTRODUCED"
    mastery_level: float = 0.3
    bloom_depth: float = 1.75
    evidence_weight: float = 85.0
    decay_factor: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["competencies", "cmp", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cmp(self) -> str:
        """Generate deterministic SHA-256 signature for BloomNode."""
        raw_str = f"{self.competencies_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.mastery_level:.4f}|cmp_security_interceptor_255"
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

class CompetenciesSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Competencies (CMP)."""

    def __init__(self, capacity: float = 35.0, refill_per_sec: float = 2.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._competencies_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_bloom_node_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for BloomNode actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._competencies_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._competencies_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._competencies_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_mastery_gate_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from MasteryGate input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class CompetenciesSecurityInterceptorBloomNodeRecord:
    """Security Boundary Interceptor record for BloomNode in Competencies (CMP)."""
    bloom_node_id: str
    competencies_sein_stage: str = "INTRODUCED"
    mastery_level_sein: float = 7.3
    cmp_sein_bloom__tags: List[str] = field(default_factory=lambda: ["CMP", "sein", "bloom_node"])
    cmp_sein_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_node_score_sein(self, weight: float = 1.0) -> float:
        """Evaluate sein weighted mastery_level score for BloomNode."""
        cmp_sein_bloom__raw = (self.mastery_level_sein * weight) + 1.3
        cmp_sein_bloom__clamped = max(6.0, min(155.0, cmp_sein_bloom__raw))
        return round(cmp_sein_bloom__clamped, 4)

    def validate_bloom_node_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BloomNode security_interceptor invariants and mastery_level bounds [6.0, 155.0]."""
        cmp_sein_bloom__issues: List[str] = []
        if not self.bloom_node_id:
            cmp_sein_bloom__issues.append("CMP-sein-01: missing bloom_node_id")
        if self.mastery_level_sein < 6.0 or self.mastery_level_sein > 155.0:
            cmp_sein_bloom__issues.append(f"CMP-sein-01: mastery_level={self.mastery_level_sein} outside [6.0, 155.0]")
        if self.competencies_sein_stage not in CMP_SECURITY_INTERCEPTOR_STATES:
            cmp_sein_bloom__issues.append(f"CMP-sein-01: invalid stage {self.competencies_sein_stage}")
        return len(cmp_sein_bloom__issues) == 0, cmp_sein_bloom__issues


class CompetenciesSecurityInterceptorBloomNodeProcessor:
    """Security Boundary Interceptor processor for BloomNode within Competencies (CMP)."""

    CMP_BLOOM_NODE_LIMIT = 155
    CMP_BLOOM_NODE_FACTOR = 1.0

    def __init__(self):
        self._cmp_sein_bloom__registry: Dict[str, CompetenciesSecurityInterceptorBloomNodeRecord] = {}
        self._cmp_sein_bloom__audit: List[str] = []

    def upsert_bloom_node_sein(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesSecurityInterceptorBloomNodeRecord:
        """Create or update BloomNode record with mastery_level in security_interceptor."""
        cmp_sein_bloom__rec = CompetenciesSecurityInterceptorBloomNodeRecord(
            bloom_node_id=rec_id,
            competencies_sein_stage=stage,
            mastery_level_sein=float(value),
        )
        self._cmp_sein_bloom__registry[rec_id] = cmp_sein_bloom__rec
        self._cmp_sein_bloom__audit.append(f"CMP:sein:BloomNode:{rec_id}={value:.2f}")
        return cmp_sein_bloom__rec

    def entropy_bloom_node_buckets(self, cmp_sein_bloom__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for BloomNode."""
        if not cmp_sein_bloom__points:
            return {"entity": "BloomNode", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cmp_sein_bloom__lo, cmp_sein_bloom__hi = min(cmp_sein_bloom__points), max(cmp_sein_bloom__points)
        cmp_sein_bloom__span = (cmp_sein_bloom__hi - cmp_sein_bloom__lo) or 1.0
        cmp_sein_bloom__hist = [0] * bins
        for cmp_sein_bloom__p in cmp_sein_bloom__points:
            cmp_sein_bloom__bi = min(bins - 1, int(((cmp_sein_bloom__p - cmp_sein_bloom__lo) / cmp_sein_bloom__span) * bins))
            cmp_sein_bloom__hist[cmp_sein_bloom__bi] += 1
        cmp_sein_bloom__tot = float(len(cmp_sein_bloom__points))
        cmp_sein_bloom__ent = -sum((c / cmp_sein_bloom__tot) * math.log2(c / cmp_sein_bloom__tot) for c in cmp_sein_bloom__hist if c > 0)
        return {
            "entity": "BloomNode",
            "bins": cmp_sein_bloom__hist,
            "entropy": round(cmp_sein_bloom__ent, 4),
        }

    def filter_bloom_node_above_sein(self, min_mastery_level: float = 6.0) -> List[CompetenciesSecurityInterceptorBloomNodeRecord]:
        """Return BloomNode records in security_interceptor where mastery_level_sein >= threshold."""
        return [r for r in self._cmp_sein_bloom__registry.values() if r.mastery_level_sein >= min_mastery_level]

    def export_bloom_node_snapshot_sein(self) -> str:
        """Serialize BloomNode security_interceptor registry state as JSON snapshot."""
        cmp_sein_bloom__rows = [
            {
                "id": r.bloom_node_id,
                "stage": r.competencies_sein_stage,
                "mastery_level": r.mastery_level_sein,
                "score": r.compute_bloom_node_score_sein(),
            }
            for r in self._cmp_sein_bloom__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "security_interceptor", "entity": "BloomNode", "rows": cmp_sein_bloom__rows}, indent=2)

@dataclass
class CompetenciesSecurityInterceptorMasteryGateRecord:
    """Security Boundary Interceptor record for MasteryGate in Competencies (CMP)."""
    mastery_gate_id: str
    competencies_sein_stage: str = "PRACTICED"
    bloom_depth_sein: float = 20.3
    cmp_sein_master_tags: List[str] = field(default_factory=lambda: ["CMP", "sein", "mastery_gate"])
    cmp_sein_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_gate_score_sein(self, weight: float = 1.17) -> float:
        """Evaluate sein weighted bloom_depth score for MasteryGate."""
        cmp_sein_master_raw = (self.bloom_depth_sein * weight) + 3.3
        cmp_sein_master_clamped = max(17.0, min(184.0, cmp_sein_master_raw))
        return round(cmp_sein_master_clamped, 4)

    def validate_mastery_gate_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MasteryGate security_interceptor invariants and bloom_depth bounds [17.0, 184.0]."""
        cmp_sein_master_issues: List[str] = []
        if not self.mastery_gate_id:
            cmp_sein_master_issues.append("CMP-sein-02: missing mastery_gate_id")
        if self.bloom_depth_sein < 17.0 or self.bloom_depth_sein > 184.0:
            cmp_sein_master_issues.append(f"CMP-sein-02: bloom_depth={self.bloom_depth_sein} outside [17.0, 184.0]")
        if self.competencies_sein_stage not in CMP_SECURITY_INTERCEPTOR_STATES:
            cmp_sein_master_issues.append(f"CMP-sein-02: invalid stage {self.competencies_sein_stage}")
        return len(cmp_sein_master_issues) == 0, cmp_sein_master_issues


class CompetenciesSecurityInterceptorMasteryGateProcessor:
    """Security Boundary Interceptor processor for MasteryGate within Competencies (CMP)."""

    CMP_MASTERY_GATE_LIMIT = 184
    CMP_MASTERY_GATE_FACTOR = 1.17

    def __init__(self):
        self._cmp_sein_master_registry: Dict[str, CompetenciesSecurityInterceptorMasteryGateRecord] = {}
        self._cmp_sein_master_audit: List[str] = []

    def upsert_mastery_gate_sein(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesSecurityInterceptorMasteryGateRecord:
        """Create or update MasteryGate record with bloom_depth in security_interceptor."""
        cmp_sein_master_rec = CompetenciesSecurityInterceptorMasteryGateRecord(
            mastery_gate_id=rec_id,
            competencies_sein_stage=stage,
            bloom_depth_sein=float(value),
        )
        self._cmp_sein_master_registry[rec_id] = cmp_sein_master_rec
        self._cmp_sein_master_audit.append(f"CMP:sein:MasteryGate:{rec_id}={value:.2f}")
        return cmp_sein_master_rec

    def evaluate_mastery_gate_cohort(self, cmp_sein_master_samples: List[float]) -> Dict[str, Any]:
        """Compute MasteryGate cohort dispersion and z-score outlier count."""
        if not cmp_sein_master_samples:
            return {"entity": "MasteryGate", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cmp_sein_master_scaled = [round((v * self.CMP_MASTERY_GATE_FACTOR) + 3.3, 4) for v in cmp_sein_master_samples]
        cmp_sein_master_n = len(cmp_sein_master_scaled)
        cmp_sein_master_mean = sum(cmp_sein_master_scaled) / float(cmp_sein_master_n)
        cmp_sein_master_var = sum((x - cmp_sein_master_mean) ** 2 for x in cmp_sein_master_scaled) / float(cmp_sein_master_n)
        cmp_sein_master_std = math.sqrt(cmp_sein_master_var) or 1e-6
        cmp_sein_master_outliers = sum(1 for x in cmp_sein_master_scaled if abs(x - cmp_sein_master_mean) > 2.0 * cmp_sein_master_std)
        return {
            "entity": "MasteryGate",
            "metric": "bloom_depth",
            "count": cmp_sein_master_n,
            "mean": round(cmp_sein_master_mean, 4),
            "std_dev": round(cmp_sein_master_std, 4),
            "outliers": cmp_sein_master_outliers,
        }

    def filter_mastery_gate_above_sein(self, min_bloom_depth: float = 20.5) -> List[CompetenciesSecurityInterceptorMasteryGateRecord]:
        """Return MasteryGate records in security_interceptor where bloom_depth_sein >= threshold."""
        return [r for r in self._cmp_sein_master_registry.values() if r.bloom_depth_sein >= min_bloom_depth]

    def export_mastery_gate_snapshot_sein(self) -> str:
        """Serialize MasteryGate security_interceptor registry state as JSON snapshot."""
        cmp_sein_master_rows = [
            {
                "id": r.mastery_gate_id,
                "stage": r.competencies_sein_stage,
                "bloom_depth": r.bloom_depth_sein,
                "score": r.compute_mastery_gate_score_sein(),
            }
            for r in self._cmp_sein_master_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "security_interceptor", "entity": "MasteryGate", "rows": cmp_sein_master_rows}, indent=2)

@dataclass
class CompetenciesSecurityInterceptorOutcomeMatrixRecord:
    """Security Boundary Interceptor record for OutcomeMatrix in Competencies (CMP)."""
    outcome_matrix_id: str
    competencies_sein_stage: str = "DEMONSTRATED"
    evidence_weight_sein: float = 3.6
    cmp_sein_outcom_tags: List[str] = field(default_factory=lambda: ["CMP", "sein", "outcome_matrix"])
    cmp_sein_outcom_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_outcome_matrix_score_sein(self, weight: float = 1.34) -> float:
        """Evaluate sein weighted evidence_weight score for OutcomeMatrix."""
        cmp_sein_outcom_raw = (self.evidence_weight_sein * weight) + 0.6
        cmp_sein_outcom_clamped = max(3.0, min(63.0, cmp_sein_outcom_raw))
        return round(cmp_sein_outcom_clamped, 4)

    def validate_outcome_matrix_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify OutcomeMatrix security_interceptor invariants and evidence_weight bounds [3.0, 63.0]."""
        cmp_sein_outcom_issues: List[str] = []
        if not self.outcome_matrix_id:
            cmp_sein_outcom_issues.append("CMP-sein-03: missing outcome_matrix_id")
        if self.evidence_weight_sein < 3.0 or self.evidence_weight_sein > 63.0:
            cmp_sein_outcom_issues.append(f"CMP-sein-03: evidence_weight={self.evidence_weight_sein} outside [3.0, 63.0]")
        if self.competencies_sein_stage not in CMP_SECURITY_INTERCEPTOR_STATES:
            cmp_sein_outcom_issues.append(f"CMP-sein-03: invalid stage {self.competencies_sein_stage}")
        return len(cmp_sein_outcom_issues) == 0, cmp_sein_outcom_issues


class CompetenciesSecurityInterceptorOutcomeMatrixProcessor:
    """Security Boundary Interceptor processor for OutcomeMatrix within Competencies (CMP)."""

    CMP_OUTCOME_MATRIX_LIMIT = 63
    CMP_OUTCOME_MATRIX_FACTOR = 1.34

    def __init__(self):
        self._cmp_sein_outcom_registry: Dict[str, CompetenciesSecurityInterceptorOutcomeMatrixRecord] = {}
        self._cmp_sein_outcom_audit: List[str] = []

    def upsert_outcome_matrix_sein(self, rec_id: str, value: float, stage: str = "DEMONSTRATED") -> CompetenciesSecurityInterceptorOutcomeMatrixRecord:
        """Create or update OutcomeMatrix record with evidence_weight in security_interceptor."""
        cmp_sein_outcom_rec = CompetenciesSecurityInterceptorOutcomeMatrixRecord(
            outcome_matrix_id=rec_id,
            competencies_sein_stage=stage,
            evidence_weight_sein=float(value),
        )
        self._cmp_sein_outcom_registry[rec_id] = cmp_sein_outcom_rec
        self._cmp_sein_outcom_audit.append(f"CMP:sein:OutcomeMatrix:{rec_id}={value:.2f}")
        return cmp_sein_outcom_rec

    def smooth_outcome_matrix_series(self, cmp_sein_outcom_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over OutcomeMatrix evidence_weight time series."""
        if not cmp_sein_outcom_series:
            return {"entity": "OutcomeMatrix", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        cmp_sein_outcom_ema = cmp_sein_outcom_series[0] * self.CMP_OUTCOME_MATRIX_FACTOR
        cmp_sein_outcom_prev = cmp_sein_outcom_ema
        for cmp_sein_outcom_pt in cmp_sein_outcom_series[1:]:
            cmp_sein_outcom_prev = cmp_sein_outcom_ema
            cmp_sein_outcom_adj = (cmp_sein_outcom_pt * self.CMP_OUTCOME_MATRIX_FACTOR) + 0.6
            cmp_sein_outcom_ema = (alpha * cmp_sein_outcom_adj) + ((1.0 - alpha) * cmp_sein_outcom_ema)
        return {
            "entity": "OutcomeMatrix",
            "metric": "evidence_weight",
            "ema": round(cmp_sein_outcom_ema, 4),
            "slope": round(cmp_sein_outcom_ema - cmp_sein_outcom_prev, 4),
        }

    def filter_outcome_matrix_above_sein(self, min_evidence_weight: float = 10.0) -> List[CompetenciesSecurityInterceptorOutcomeMatrixRecord]:
        """Return OutcomeMatrix records in security_interceptor where evidence_weight_sein >= threshold."""
        return [r for r in self._cmp_sein_outcom_registry.values() if r.evidence_weight_sein >= min_evidence_weight]

    def export_outcome_matrix_snapshot_sein(self) -> str:
        """Serialize OutcomeMatrix security_interceptor registry state as JSON snapshot."""
        cmp_sein_outcom_rows = [
            {
                "id": r.outcome_matrix_id,
                "stage": r.competencies_sein_stage,
                "evidence_weight": r.evidence_weight_sein,
                "score": r.compute_outcome_matrix_score_sein(),
            }
            for r in self._cmp_sein_outcom_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "security_interceptor", "entity": "OutcomeMatrix", "rows": cmp_sein_outcom_rows}, indent=2)

@dataclass
class CompetenciesSecurityInterceptorSkillAnchorRecord:
    """Security Boundary Interceptor record for SkillAnchor in Competencies (CMP)."""
    skill_anchor_id: str
    competencies_sein_stage: str = "MASTERED"
    decay_factor_sein: float = 16.6
    cmp_sein_skill__tags: List[str] = field(default_factory=lambda: ["CMP", "sein", "skill_anchor"])
    cmp_sein_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_anchor_score_sein(self, weight: float = 1.51) -> float:
        """Evaluate sein weighted decay_factor score for SkillAnchor."""
        cmp_sein_skill__raw = (self.decay_factor_sein * weight) + 2.6
        cmp_sein_skill__clamped = max(14.0, min(92.0, cmp_sein_skill__raw))
        return round(cmp_sein_skill__clamped, 4)

    def validate_skill_anchor_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SkillAnchor security_interceptor invariants and decay_factor bounds [14.0, 92.0]."""
        cmp_sein_skill__issues: List[str] = []
        if not self.skill_anchor_id:
            cmp_sein_skill__issues.append("CMP-sein-04: missing skill_anchor_id")
        if self.decay_factor_sein < 14.0 or self.decay_factor_sein > 92.0:
            cmp_sein_skill__issues.append(f"CMP-sein-04: decay_factor={self.decay_factor_sein} outside [14.0, 92.0]")
        if self.competencies_sein_stage not in CMP_SECURITY_INTERCEPTOR_STATES:
            cmp_sein_skill__issues.append(f"CMP-sein-04: invalid stage {self.competencies_sein_stage}")
        return len(cmp_sein_skill__issues) == 0, cmp_sein_skill__issues


class CompetenciesSecurityInterceptorSkillAnchorProcessor:
    """Security Boundary Interceptor processor for SkillAnchor within Competencies (CMP)."""

    CMP_SKILL_ANCHOR_LIMIT = 92
    CMP_SKILL_ANCHOR_FACTOR = 1.51

    def __init__(self):
        self._cmp_sein_skill__registry: Dict[str, CompetenciesSecurityInterceptorSkillAnchorRecord] = {}
        self._cmp_sein_skill__audit: List[str] = []

    def upsert_skill_anchor_sein(self, rec_id: str, value: float, stage: str = "MASTERED") -> CompetenciesSecurityInterceptorSkillAnchorRecord:
        """Create or update SkillAnchor record with decay_factor in security_interceptor."""
        cmp_sein_skill__rec = CompetenciesSecurityInterceptorSkillAnchorRecord(
            skill_anchor_id=rec_id,
            competencies_sein_stage=stage,
            decay_factor_sein=float(value),
        )
        self._cmp_sein_skill__registry[rec_id] = cmp_sein_skill__rec
        self._cmp_sein_skill__audit.append(f"CMP:sein:SkillAnchor:{rec_id}={value:.2f}")
        return cmp_sein_skill__rec

    def quantiles_skill_anchor_band(self, cmp_sein_skill__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SkillAnchor decay_factor."""
        if not cmp_sein_skill__values:
            return {"entity": "SkillAnchor", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cmp_sein_skill__sorted = sorted(round(v * self.CMP_SKILL_ANCHOR_FACTOR + 2.6, 4) for v in cmp_sein_skill__values)
        cmp_sein_skill__k = len(cmp_sein_skill__sorted) - 1
        cmp_sein_skill__p25 = cmp_sein_skill__sorted[int(0.25 * cmp_sein_skill__k)]
        cmp_sein_skill__p50 = cmp_sein_skill__sorted[int(0.50 * cmp_sein_skill__k)]
        cmp_sein_skill__p90 = cmp_sein_skill__sorted[int(0.90 * cmp_sein_skill__k)]
        return {
            "entity": "SkillAnchor",
            "metric": "decay_factor",
            "p25": cmp_sein_skill__p25,
            "p50": cmp_sein_skill__p50,
            "p90": cmp_sein_skill__p90,
        }

    def filter_skill_anchor_above_sein(self, min_decay_factor: float = 24.5) -> List[CompetenciesSecurityInterceptorSkillAnchorRecord]:
        """Return SkillAnchor records in security_interceptor where decay_factor_sein >= threshold."""
        return [r for r in self._cmp_sein_skill__registry.values() if r.decay_factor_sein >= min_decay_factor]

    def export_skill_anchor_snapshot_sein(self) -> str:
        """Serialize SkillAnchor security_interceptor registry state as JSON snapshot."""
        cmp_sein_skill__rows = [
            {
                "id": r.skill_anchor_id,
                "stage": r.competencies_sein_stage,
                "decay_factor": r.decay_factor_sein,
                "score": r.compute_skill_anchor_score_sein(),
            }
            for r in self._cmp_sein_skill__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "security_interceptor", "entity": "SkillAnchor", "rows": cmp_sein_skill__rows}, indent=2)

@dataclass
class CompetenciesSecurityInterceptorRubricLinkRecord:
    """Security Boundary Interceptor record for RubricLink in Competencies (CMP)."""
    rubric_link_id: str
    competencies_sein_stage: str = "INTRODUCED"
    mastery_level_sein: float = 29.6
    cmp_sein_rubric_tags: List[str] = field(default_factory=lambda: ["CMP", "sein", "rubric_link"])
    cmp_sein_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_sein(self, weight: float = 1.68) -> float:
        """Evaluate sein weighted mastery_level score for RubricLink."""
        cmp_sein_rubric_raw = (self.mastery_level_sein * weight) + 4.6
        cmp_sein_rubric_clamped = max(25.0, min(121.0, cmp_sein_rubric_raw))
        return round(cmp_sein_rubric_clamped, 4)

    def validate_rubric_link_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink security_interceptor invariants and mastery_level bounds [25.0, 121.0]."""
        cmp_sein_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            cmp_sein_rubric_issues.append("CMP-sein-05: missing rubric_link_id")
        if self.mastery_level_sein < 25.0 or self.mastery_level_sein > 121.0:
            cmp_sein_rubric_issues.append(f"CMP-sein-05: mastery_level={self.mastery_level_sein} outside [25.0, 121.0]")
        if self.competencies_sein_stage not in CMP_SECURITY_INTERCEPTOR_STATES:
            cmp_sein_rubric_issues.append(f"CMP-sein-05: invalid stage {self.competencies_sein_stage}")
        return len(cmp_sein_rubric_issues) == 0, cmp_sein_rubric_issues


class CompetenciesSecurityInterceptorRubricLinkProcessor:
    """Security Boundary Interceptor processor for RubricLink within Competencies (CMP)."""

    CMP_RUBRIC_LINK_LIMIT = 121
    CMP_RUBRIC_LINK_FACTOR = 1.68

    def __init__(self):
        self._cmp_sein_rubric_registry: Dict[str, CompetenciesSecurityInterceptorRubricLinkRecord] = {}
        self._cmp_sein_rubric_audit: List[str] = []

    def upsert_rubric_link_sein(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesSecurityInterceptorRubricLinkRecord:
        """Create or update RubricLink record with mastery_level in security_interceptor."""
        cmp_sein_rubric_rec = CompetenciesSecurityInterceptorRubricLinkRecord(
            rubric_link_id=rec_id,
            competencies_sein_stage=stage,
            mastery_level_sein=float(value),
        )
        self._cmp_sein_rubric_registry[rec_id] = cmp_sein_rubric_rec
        self._cmp_sein_rubric_audit.append(f"CMP:sein:RubricLink:{rec_id}={value:.2f}")
        return cmp_sein_rubric_rec

    def audit_rubric_link_drift(self, cmp_sein_rubric_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RubricLink threshold drift and integrity digest."""
        cmp_sein_rubric_breaches = [x for x in cmp_sein_rubric_obs if x < 25.0 or x > 121.0]
        cmp_sein_rubric_digest_src = f"CMP:sein:RubricLink:{len(cmp_sein_rubric_obs)}:{len(cmp_sein_rubric_breaches)}"
        cmp_sein_rubric_digest = hashlib.sha256(cmp_sein_rubric_digest_src.encode("utf-8")).hexdigest()[:16]
        cmp_sein_rubric_ratio = round(len(cmp_sein_rubric_breaches) / float(len(cmp_sein_rubric_obs)), 4) if cmp_sein_rubric_obs else 0.0
        return {
            "entity": "RubricLink",
            "total": len(cmp_sein_rubric_obs),
            "breaches": len(cmp_sein_rubric_breaches),
            "breach_ratio": cmp_sein_rubric_ratio,
            "digest": cmp_sein_rubric_digest,
        }

    def filter_rubric_link_above_sein(self, min_mastery_level: float = 39.0) -> List[CompetenciesSecurityInterceptorRubricLinkRecord]:
        """Return RubricLink records in security_interceptor where mastery_level_sein >= threshold."""
        return [r for r in self._cmp_sein_rubric_registry.values() if r.mastery_level_sein >= min_mastery_level]

    def export_rubric_link_snapshot_sein(self) -> str:
        """Serialize RubricLink security_interceptor registry state as JSON snapshot."""
        cmp_sein_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.competencies_sein_stage,
                "mastery_level": r.mastery_level_sein,
                "score": r.compute_rubric_link_score_sein(),
            }
            for r in self._cmp_sein_rubric_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "security_interceptor", "entity": "RubricLink", "rows": cmp_sein_rubric_rows}, indent=2)

@dataclass
class CompetenciesSecurityInterceptorEvidenceArtifactRecord:
    """Security Boundary Interceptor record for EvidenceArtifact in Competencies (CMP)."""
    evidence_artifact_id: str
    competencies_sein_stage: str = "PRACTICED"
    bloom_depth_sein: float = 12.9
    cmp_sein_eviden_tags: List[str] = field(default_factory=lambda: ["CMP", "sein", "evidence_artifact"])
    cmp_sein_eviden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_evidence_artifact_score_sein(self, weight: float = 1.0) -> float:
        """Evaluate sein weighted bloom_depth score for EvidenceArtifact."""
        cmp_sein_eviden_raw = (self.bloom_depth_sein * weight) + 1.9
        cmp_sein_eviden_clamped = max(11.0, min(150.0, cmp_sein_eviden_raw))
        return round(cmp_sein_eviden_clamped, 4)

    def validate_evidence_artifact_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify EvidenceArtifact security_interceptor invariants and bloom_depth bounds [11.0, 150.0]."""
        cmp_sein_eviden_issues: List[str] = []
        if not self.evidence_artifact_id:
            cmp_sein_eviden_issues.append("CMP-sein-06: missing evidence_artifact_id")
        if self.bloom_depth_sein < 11.0 or self.bloom_depth_sein > 150.0:
            cmp_sein_eviden_issues.append(f"CMP-sein-06: bloom_depth={self.bloom_depth_sein} outside [11.0, 150.0]")
        if self.competencies_sein_stage not in CMP_SECURITY_INTERCEPTOR_STATES:
            cmp_sein_eviden_issues.append(f"CMP-sein-06: invalid stage {self.competencies_sein_stage}")
        return len(cmp_sein_eviden_issues) == 0, cmp_sein_eviden_issues


class CompetenciesSecurityInterceptorEvidenceArtifactProcessor:
    """Security Boundary Interceptor processor for EvidenceArtifact within Competencies (CMP)."""

    CMP_EVIDENCE_ARTIFACT_LIMIT = 150
    CMP_EVIDENCE_ARTIFACT_FACTOR = 1.0

    def __init__(self):
        self._cmp_sein_eviden_registry: Dict[str, CompetenciesSecurityInterceptorEvidenceArtifactRecord] = {}
        self._cmp_sein_eviden_audit: List[str] = []

    def upsert_evidence_artifact_sein(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesSecurityInterceptorEvidenceArtifactRecord:
        """Create or update EvidenceArtifact record with bloom_depth in security_interceptor."""
        cmp_sein_eviden_rec = CompetenciesSecurityInterceptorEvidenceArtifactRecord(
            evidence_artifact_id=rec_id,
            competencies_sein_stage=stage,
            bloom_depth_sein=float(value),
        )
        self._cmp_sein_eviden_registry[rec_id] = cmp_sein_eviden_rec
        self._cmp_sein_eviden_audit.append(f"CMP:sein:EvidenceArtifact:{rec_id}={value:.2f}")
        return cmp_sein_eviden_rec

    def entropy_evidence_artifact_buckets(self, cmp_sein_eviden_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for EvidenceArtifact."""
        if not cmp_sein_eviden_points:
            return {"entity": "EvidenceArtifact", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cmp_sein_eviden_lo, cmp_sein_eviden_hi = min(cmp_sein_eviden_points), max(cmp_sein_eviden_points)
        cmp_sein_eviden_span = (cmp_sein_eviden_hi - cmp_sein_eviden_lo) or 1.0
        cmp_sein_eviden_hist = [0] * bins
        for cmp_sein_eviden_p in cmp_sein_eviden_points:
            cmp_sein_eviden_bi = min(bins - 1, int(((cmp_sein_eviden_p - cmp_sein_eviden_lo) / cmp_sein_eviden_span) * bins))
            cmp_sein_eviden_hist[cmp_sein_eviden_bi] += 1
        cmp_sein_eviden_tot = float(len(cmp_sein_eviden_points))
        cmp_sein_eviden_ent = -sum((c / cmp_sein_eviden_tot) * math.log2(c / cmp_sein_eviden_tot) for c in cmp_sein_eviden_hist if c > 0)
        return {
            "entity": "EvidenceArtifact",
            "bins": cmp_sein_eviden_hist,
            "entropy": round(cmp_sein_eviden_ent, 4),
        }

    def filter_evidence_artifact_above_sein(self, min_bloom_depth: float = 28.5) -> List[CompetenciesSecurityInterceptorEvidenceArtifactRecord]:
        """Return EvidenceArtifact records in security_interceptor where bloom_depth_sein >= threshold."""
        return [r for r in self._cmp_sein_eviden_registry.values() if r.bloom_depth_sein >= min_bloom_depth]

    def export_evidence_artifact_snapshot_sein(self) -> str:
        """Serialize EvidenceArtifact security_interceptor registry state as JSON snapshot."""
        cmp_sein_eviden_rows = [
            {
                "id": r.evidence_artifact_id,
                "stage": r.competencies_sein_stage,
                "bloom_depth": r.bloom_depth_sein,
                "score": r.compute_evidence_artifact_score_sein(),
            }
            for r in self._cmp_sein_eviden_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "security_interceptor", "entity": "EvidenceArtifact", "rows": cmp_sein_eviden_rows}, indent=2)
