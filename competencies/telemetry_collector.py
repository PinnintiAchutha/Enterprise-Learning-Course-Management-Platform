"""Enterprise LMS Competencies: Performance Telemetry Collector.

Domain Code: CMP | Module: competencies.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for BloomNode, MasteryGate, and OutcomeMatrix.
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

CMP_TELEMETRY_COLLECTOR_VERSION = "2.6.1"
CMP_TELEMETRY_COLLECTOR_SEED = 241
CMP_TELEMETRY_COLLECTOR_STATES = ('INTRODUCED', 'PRACTICED', 'DEMONSTRATED', 'MASTERED')
CMP_TELEMETRY_COLLECTOR_METRICS = ('mastery_level', 'bloom_depth', 'evidence_weight', 'decay_factor')


@dataclass
class CompetenciesTelemetryCollectorDescriptor:
    """Typed descriptor for Competencies BloomNode (CMP)."""
    competencies_uid: str = field(default_factory=lambda: f"CMP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "BloomNode"
    lifecycle_state: str = "INTRODUCED"
    mastery_level: float = 0.66
    bloom_depth: float = 1.05
    evidence_weight: float = 71.0
    decay_factor: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["competencies", "cmp", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cmp(self) -> str:
        """Generate deterministic SHA-256 signature for BloomNode."""
        raw_str = f"{self.competencies_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.mastery_level:.4f}|cmp_telemetry_collector_241"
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

class CompetenciesTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Competencies (CMP)."""

    def __init__(self, window_limit: int = 441):
        self.window_limit = window_limit
        self._competencies_samples: Dict[str, List[float]] = defaultdict(list)
        self._competencies_counters: Dict[str, int] = defaultdict(int)

    def record_bloom_node_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._competencies_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._competencies_counters[operation] += 1

    def percentiles_mastery_gate(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for MasteryGate."""
        vals = sorted(self._competencies_samples.get(operation, []))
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
class CompetenciesTelemetryCollectorBloomNodeRecord:
    """Performance Telemetry Collector record for BloomNode in Competencies (CMP)."""
    bloom_node_id: str
    competencies_teco_stage: str = "INTRODUCED"
    mastery_level_teco: float = 18.8
    cmp_teco_bloom__tags: List[str] = field(default_factory=lambda: ["CMP", "teco", "bloom_node"])
    cmp_teco_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_node_score_teco(self, weight: float = 1.71) -> float:
        """Evaluate teco weighted mastery_level score for BloomNode."""
        cmp_teco_bloom__raw = (self.mastery_level_teco * weight) + 1.8
        cmp_teco_bloom__clamped = max(17.0, min(141.0, cmp_teco_bloom__raw))
        return round(cmp_teco_bloom__clamped, 4)

    def validate_bloom_node_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify BloomNode telemetry_collector invariants and mastery_level bounds [17.0, 141.0]."""
        cmp_teco_bloom__issues: List[str] = []
        if not self.bloom_node_id:
            cmp_teco_bloom__issues.append("CMP-teco-01: missing bloom_node_id")
        if self.mastery_level_teco < 17.0 or self.mastery_level_teco > 141.0:
            cmp_teco_bloom__issues.append(f"CMP-teco-01: mastery_level={self.mastery_level_teco} outside [17.0, 141.0]")
        if self.competencies_teco_stage not in CMP_TELEMETRY_COLLECTOR_STATES:
            cmp_teco_bloom__issues.append(f"CMP-teco-01: invalid stage {self.competencies_teco_stage}")
        return len(cmp_teco_bloom__issues) == 0, cmp_teco_bloom__issues


class CompetenciesTelemetryCollectorBloomNodeProcessor:
    """Performance Telemetry Collector processor for BloomNode within Competencies (CMP)."""

    CMP_BLOOM_NODE_LIMIT = 141
    CMP_BLOOM_NODE_FACTOR = 1.71

    def __init__(self):
        self._cmp_teco_bloom__registry: Dict[str, CompetenciesTelemetryCollectorBloomNodeRecord] = {}
        self._cmp_teco_bloom__audit: List[str] = []

    def upsert_bloom_node_teco(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesTelemetryCollectorBloomNodeRecord:
        """Create or update BloomNode record with mastery_level in telemetry_collector."""
        cmp_teco_bloom__rec = CompetenciesTelemetryCollectorBloomNodeRecord(
            bloom_node_id=rec_id,
            competencies_teco_stage=stage,
            mastery_level_teco=float(value),
        )
        self._cmp_teco_bloom__registry[rec_id] = cmp_teco_bloom__rec
        self._cmp_teco_bloom__audit.append(f"CMP:teco:BloomNode:{rec_id}={value:.2f}")
        return cmp_teco_bloom__rec

    def quantiles_bloom_node_band(self, cmp_teco_bloom__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BloomNode mastery_level."""
        if not cmp_teco_bloom__values:
            return {"entity": "BloomNode", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cmp_teco_bloom__sorted = sorted(round(v * self.CMP_BLOOM_NODE_FACTOR + 1.8, 4) for v in cmp_teco_bloom__values)
        cmp_teco_bloom__k = len(cmp_teco_bloom__sorted) - 1
        cmp_teco_bloom__p25 = cmp_teco_bloom__sorted[int(0.25 * cmp_teco_bloom__k)]
        cmp_teco_bloom__p50 = cmp_teco_bloom__sorted[int(0.50 * cmp_teco_bloom__k)]
        cmp_teco_bloom__p90 = cmp_teco_bloom__sorted[int(0.90 * cmp_teco_bloom__k)]
        return {
            "entity": "BloomNode",
            "metric": "mastery_level",
            "p25": cmp_teco_bloom__p25,
            "p50": cmp_teco_bloom__p50,
            "p90": cmp_teco_bloom__p90,
        }

    def filter_bloom_node_above_teco(self, min_mastery_level: float = 17.0) -> List[CompetenciesTelemetryCollectorBloomNodeRecord]:
        """Return BloomNode records in telemetry_collector where mastery_level_teco >= threshold."""
        return [r for r in self._cmp_teco_bloom__registry.values() if r.mastery_level_teco >= min_mastery_level]

    def export_bloom_node_snapshot_teco(self) -> str:
        """Serialize BloomNode telemetry_collector registry state as JSON snapshot."""
        cmp_teco_bloom__rows = [
            {
                "id": r.bloom_node_id,
                "stage": r.competencies_teco_stage,
                "mastery_level": r.mastery_level_teco,
                "score": r.compute_bloom_node_score_teco(),
            }
            for r in self._cmp_teco_bloom__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "telemetry_collector", "entity": "BloomNode", "rows": cmp_teco_bloom__rows}, indent=2)

@dataclass
class CompetenciesTelemetryCollectorMasteryGateRecord:
    """Performance Telemetry Collector record for MasteryGate in Competencies (CMP)."""
    mastery_gate_id: str
    competencies_teco_stage: str = "PRACTICED"
    bloom_depth_teco: float = 5.4
    cmp_teco_master_tags: List[str] = field(default_factory=lambda: ["CMP", "teco", "mastery_gate"])
    cmp_teco_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_gate_score_teco(self, weight: float = 1.03) -> float:
        """Evaluate teco weighted bloom_depth score for MasteryGate."""
        cmp_teco_master_raw = (self.bloom_depth_teco * weight) + 2.4
        cmp_teco_master_clamped = max(3.0, min(170.0, cmp_teco_master_raw))
        return round(cmp_teco_master_clamped, 4)

    def validate_mastery_gate_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify MasteryGate telemetry_collector invariants and bloom_depth bounds [3.0, 170.0]."""
        cmp_teco_master_issues: List[str] = []
        if not self.mastery_gate_id:
            cmp_teco_master_issues.append("CMP-teco-02: missing mastery_gate_id")
        if self.bloom_depth_teco < 3.0 or self.bloom_depth_teco > 170.0:
            cmp_teco_master_issues.append(f"CMP-teco-02: bloom_depth={self.bloom_depth_teco} outside [3.0, 170.0]")
        if self.competencies_teco_stage not in CMP_TELEMETRY_COLLECTOR_STATES:
            cmp_teco_master_issues.append(f"CMP-teco-02: invalid stage {self.competencies_teco_stage}")
        return len(cmp_teco_master_issues) == 0, cmp_teco_master_issues


class CompetenciesTelemetryCollectorMasteryGateProcessor:
    """Performance Telemetry Collector processor for MasteryGate within Competencies (CMP)."""

    CMP_MASTERY_GATE_LIMIT = 170
    CMP_MASTERY_GATE_FACTOR = 1.03

    def __init__(self):
        self._cmp_teco_master_registry: Dict[str, CompetenciesTelemetryCollectorMasteryGateRecord] = {}
        self._cmp_teco_master_audit: List[str] = []

    def upsert_mastery_gate_teco(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesTelemetryCollectorMasteryGateRecord:
        """Create or update MasteryGate record with bloom_depth in telemetry_collector."""
        cmp_teco_master_rec = CompetenciesTelemetryCollectorMasteryGateRecord(
            mastery_gate_id=rec_id,
            competencies_teco_stage=stage,
            bloom_depth_teco=float(value),
        )
        self._cmp_teco_master_registry[rec_id] = cmp_teco_master_rec
        self._cmp_teco_master_audit.append(f"CMP:teco:MasteryGate:{rec_id}={value:.2f}")
        return cmp_teco_master_rec

    def audit_mastery_gate_drift(self, cmp_teco_master_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MasteryGate threshold drift and integrity digest."""
        cmp_teco_master_breaches = [x for x in cmp_teco_master_obs if x < 3.0 or x > 170.0]
        cmp_teco_master_digest_src = f"CMP:teco:MasteryGate:{len(cmp_teco_master_obs)}:{len(cmp_teco_master_breaches)}"
        cmp_teco_master_digest = hashlib.sha256(cmp_teco_master_digest_src.encode("utf-8")).hexdigest()[:16]
        cmp_teco_master_ratio = round(len(cmp_teco_master_breaches) / float(len(cmp_teco_master_obs)), 4) if cmp_teco_master_obs else 0.0
        return {
            "entity": "MasteryGate",
            "total": len(cmp_teco_master_obs),
            "breaches": len(cmp_teco_master_breaches),
            "breach_ratio": cmp_teco_master_ratio,
            "digest": cmp_teco_master_digest,
        }

    def filter_mastery_gate_above_teco(self, min_bloom_depth: float = 6.5) -> List[CompetenciesTelemetryCollectorMasteryGateRecord]:
        """Return MasteryGate records in telemetry_collector where bloom_depth_teco >= threshold."""
        return [r for r in self._cmp_teco_master_registry.values() if r.bloom_depth_teco >= min_bloom_depth]

    def export_mastery_gate_snapshot_teco(self) -> str:
        """Serialize MasteryGate telemetry_collector registry state as JSON snapshot."""
        cmp_teco_master_rows = [
            {
                "id": r.mastery_gate_id,
                "stage": r.competencies_teco_stage,
                "bloom_depth": r.bloom_depth_teco,
                "score": r.compute_mastery_gate_score_teco(),
            }
            for r in self._cmp_teco_master_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "telemetry_collector", "entity": "MasteryGate", "rows": cmp_teco_master_rows}, indent=2)

@dataclass
class CompetenciesTelemetryCollectorOutcomeMatrixRecord:
    """Performance Telemetry Collector record for OutcomeMatrix in Competencies (CMP)."""
    outcome_matrix_id: str
    competencies_teco_stage: str = "DEMONSTRATED"
    evidence_weight_teco: float = 17.0
    cmp_teco_outcom_tags: List[str] = field(default_factory=lambda: ["CMP", "teco", "outcome_matrix"])
    cmp_teco_outcom_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_outcome_matrix_score_teco(self, weight: float = 1.2) -> float:
        """Evaluate teco weighted evidence_weight score for OutcomeMatrix."""
        cmp_teco_outcom_raw = (self.evidence_weight_teco * weight) + 3.0
        cmp_teco_outcom_clamped = max(14.0, min(199.0, cmp_teco_outcom_raw))
        return round(cmp_teco_outcom_clamped, 4)

    def validate_outcome_matrix_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify OutcomeMatrix telemetry_collector invariants and evidence_weight bounds [14.0, 199.0]."""
        cmp_teco_outcom_issues: List[str] = []
        if not self.outcome_matrix_id:
            cmp_teco_outcom_issues.append("CMP-teco-03: missing outcome_matrix_id")
        if self.evidence_weight_teco < 14.0 or self.evidence_weight_teco > 199.0:
            cmp_teco_outcom_issues.append(f"CMP-teco-03: evidence_weight={self.evidence_weight_teco} outside [14.0, 199.0]")
        if self.competencies_teco_stage not in CMP_TELEMETRY_COLLECTOR_STATES:
            cmp_teco_outcom_issues.append(f"CMP-teco-03: invalid stage {self.competencies_teco_stage}")
        return len(cmp_teco_outcom_issues) == 0, cmp_teco_outcom_issues


class CompetenciesTelemetryCollectorOutcomeMatrixProcessor:
    """Performance Telemetry Collector processor for OutcomeMatrix within Competencies (CMP)."""

    CMP_OUTCOME_MATRIX_LIMIT = 199
    CMP_OUTCOME_MATRIX_FACTOR = 1.2

    def __init__(self):
        self._cmp_teco_outcom_registry: Dict[str, CompetenciesTelemetryCollectorOutcomeMatrixRecord] = {}
        self._cmp_teco_outcom_audit: List[str] = []

    def upsert_outcome_matrix_teco(self, rec_id: str, value: float, stage: str = "DEMONSTRATED") -> CompetenciesTelemetryCollectorOutcomeMatrixRecord:
        """Create or update OutcomeMatrix record with evidence_weight in telemetry_collector."""
        cmp_teco_outcom_rec = CompetenciesTelemetryCollectorOutcomeMatrixRecord(
            outcome_matrix_id=rec_id,
            competencies_teco_stage=stage,
            evidence_weight_teco=float(value),
        )
        self._cmp_teco_outcom_registry[rec_id] = cmp_teco_outcom_rec
        self._cmp_teco_outcom_audit.append(f"CMP:teco:OutcomeMatrix:{rec_id}={value:.2f}")
        return cmp_teco_outcom_rec

    def entropy_outcome_matrix_buckets(self, cmp_teco_outcom_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for OutcomeMatrix."""
        if not cmp_teco_outcom_points:
            return {"entity": "OutcomeMatrix", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        cmp_teco_outcom_lo, cmp_teco_outcom_hi = min(cmp_teco_outcom_points), max(cmp_teco_outcom_points)
        cmp_teco_outcom_span = (cmp_teco_outcom_hi - cmp_teco_outcom_lo) or 1.0
        cmp_teco_outcom_hist = [0] * bins
        for cmp_teco_outcom_p in cmp_teco_outcom_points:
            cmp_teco_outcom_bi = min(bins - 1, int(((cmp_teco_outcom_p - cmp_teco_outcom_lo) / cmp_teco_outcom_span) * bins))
            cmp_teco_outcom_hist[cmp_teco_outcom_bi] += 1
        cmp_teco_outcom_tot = float(len(cmp_teco_outcom_points))
        cmp_teco_outcom_ent = -sum((c / cmp_teco_outcom_tot) * math.log2(c / cmp_teco_outcom_tot) for c in cmp_teco_outcom_hist if c > 0)
        return {
            "entity": "OutcomeMatrix",
            "bins": cmp_teco_outcom_hist,
            "entropy": round(cmp_teco_outcom_ent, 4),
        }

    def filter_outcome_matrix_above_teco(self, min_evidence_weight: float = 21.0) -> List[CompetenciesTelemetryCollectorOutcomeMatrixRecord]:
        """Return OutcomeMatrix records in telemetry_collector where evidence_weight_teco >= threshold."""
        return [r for r in self._cmp_teco_outcom_registry.values() if r.evidence_weight_teco >= min_evidence_weight]

    def export_outcome_matrix_snapshot_teco(self) -> str:
        """Serialize OutcomeMatrix telemetry_collector registry state as JSON snapshot."""
        cmp_teco_outcom_rows = [
            {
                "id": r.outcome_matrix_id,
                "stage": r.competencies_teco_stage,
                "evidence_weight": r.evidence_weight_teco,
                "score": r.compute_outcome_matrix_score_teco(),
            }
            for r in self._cmp_teco_outcom_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "telemetry_collector", "entity": "OutcomeMatrix", "rows": cmp_teco_outcom_rows}, indent=2)

@dataclass
class CompetenciesTelemetryCollectorSkillAnchorRecord:
    """Performance Telemetry Collector record for SkillAnchor in Competencies (CMP)."""
    skill_anchor_id: str
    competencies_teco_stage: str = "MASTERED"
    decay_factor_teco: float = 28.6
    cmp_teco_skill__tags: List[str] = field(default_factory=lambda: ["CMP", "teco", "skill_anchor"])
    cmp_teco_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_anchor_score_teco(self, weight: float = 1.37) -> float:
        """Evaluate teco weighted decay_factor score for SkillAnchor."""
        cmp_teco_skill__raw = (self.decay_factor_teco * weight) + 3.6
        cmp_teco_skill__clamped = max(25.0, min(78.0, cmp_teco_skill__raw))
        return round(cmp_teco_skill__clamped, 4)

    def validate_skill_anchor_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SkillAnchor telemetry_collector invariants and decay_factor bounds [25.0, 78.0]."""
        cmp_teco_skill__issues: List[str] = []
        if not self.skill_anchor_id:
            cmp_teco_skill__issues.append("CMP-teco-04: missing skill_anchor_id")
        if self.decay_factor_teco < 25.0 or self.decay_factor_teco > 78.0:
            cmp_teco_skill__issues.append(f"CMP-teco-04: decay_factor={self.decay_factor_teco} outside [25.0, 78.0]")
        if self.competencies_teco_stage not in CMP_TELEMETRY_COLLECTOR_STATES:
            cmp_teco_skill__issues.append(f"CMP-teco-04: invalid stage {self.competencies_teco_stage}")
        return len(cmp_teco_skill__issues) == 0, cmp_teco_skill__issues


class CompetenciesTelemetryCollectorSkillAnchorProcessor:
    """Performance Telemetry Collector processor for SkillAnchor within Competencies (CMP)."""

    CMP_SKILL_ANCHOR_LIMIT = 78
    CMP_SKILL_ANCHOR_FACTOR = 1.37

    def __init__(self):
        self._cmp_teco_skill__registry: Dict[str, CompetenciesTelemetryCollectorSkillAnchorRecord] = {}
        self._cmp_teco_skill__audit: List[str] = []

    def upsert_skill_anchor_teco(self, rec_id: str, value: float, stage: str = "MASTERED") -> CompetenciesTelemetryCollectorSkillAnchorRecord:
        """Create or update SkillAnchor record with decay_factor in telemetry_collector."""
        cmp_teco_skill__rec = CompetenciesTelemetryCollectorSkillAnchorRecord(
            skill_anchor_id=rec_id,
            competencies_teco_stage=stage,
            decay_factor_teco=float(value),
        )
        self._cmp_teco_skill__registry[rec_id] = cmp_teco_skill__rec
        self._cmp_teco_skill__audit.append(f"CMP:teco:SkillAnchor:{rec_id}={value:.2f}")
        return cmp_teco_skill__rec

    def evaluate_skill_anchor_cohort(self, cmp_teco_skill__samples: List[float]) -> Dict[str, Any]:
        """Compute SkillAnchor cohort dispersion and z-score outlier count."""
        if not cmp_teco_skill__samples:
            return {"entity": "SkillAnchor", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        cmp_teco_skill__scaled = [round((v * self.CMP_SKILL_ANCHOR_FACTOR) + 3.6, 4) for v in cmp_teco_skill__samples]
        cmp_teco_skill__n = len(cmp_teco_skill__scaled)
        cmp_teco_skill__mean = sum(cmp_teco_skill__scaled) / float(cmp_teco_skill__n)
        cmp_teco_skill__var = sum((x - cmp_teco_skill__mean) ** 2 for x in cmp_teco_skill__scaled) / float(cmp_teco_skill__n)
        cmp_teco_skill__std = math.sqrt(cmp_teco_skill__var) or 1e-6
        cmp_teco_skill__outliers = sum(1 for x in cmp_teco_skill__scaled if abs(x - cmp_teco_skill__mean) > 2.0 * cmp_teco_skill__std)
        return {
            "entity": "SkillAnchor",
            "metric": "decay_factor",
            "count": cmp_teco_skill__n,
            "mean": round(cmp_teco_skill__mean, 4),
            "std_dev": round(cmp_teco_skill__std, 4),
            "outliers": cmp_teco_skill__outliers,
        }

    def filter_skill_anchor_above_teco(self, min_decay_factor: float = 35.5) -> List[CompetenciesTelemetryCollectorSkillAnchorRecord]:
        """Return SkillAnchor records in telemetry_collector where decay_factor_teco >= threshold."""
        return [r for r in self._cmp_teco_skill__registry.values() if r.decay_factor_teco >= min_decay_factor]

    def export_skill_anchor_snapshot_teco(self) -> str:
        """Serialize SkillAnchor telemetry_collector registry state as JSON snapshot."""
        cmp_teco_skill__rows = [
            {
                "id": r.skill_anchor_id,
                "stage": r.competencies_teco_stage,
                "decay_factor": r.decay_factor_teco,
                "score": r.compute_skill_anchor_score_teco(),
            }
            for r in self._cmp_teco_skill__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "telemetry_collector", "entity": "SkillAnchor", "rows": cmp_teco_skill__rows}, indent=2)

@dataclass
class CompetenciesTelemetryCollectorRubricLinkRecord:
    """Performance Telemetry Collector record for RubricLink in Competencies (CMP)."""
    rubric_link_id: str
    competencies_teco_stage: str = "INTRODUCED"
    mastery_level_teco: float = 15.2
    cmp_teco_rubric_tags: List[str] = field(default_factory=lambda: ["CMP", "teco", "rubric_link"])
    cmp_teco_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_teco(self, weight: float = 1.54) -> float:
        """Evaluate teco weighted mastery_level score for RubricLink."""
        cmp_teco_rubric_raw = (self.mastery_level_teco * weight) + 4.2
        cmp_teco_rubric_clamped = max(11.0, min(107.0, cmp_teco_rubric_raw))
        return round(cmp_teco_rubric_clamped, 4)

    def validate_rubric_link_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink telemetry_collector invariants and mastery_level bounds [11.0, 107.0]."""
        cmp_teco_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            cmp_teco_rubric_issues.append("CMP-teco-05: missing rubric_link_id")
        if self.mastery_level_teco < 11.0 or self.mastery_level_teco > 107.0:
            cmp_teco_rubric_issues.append(f"CMP-teco-05: mastery_level={self.mastery_level_teco} outside [11.0, 107.0]")
        if self.competencies_teco_stage not in CMP_TELEMETRY_COLLECTOR_STATES:
            cmp_teco_rubric_issues.append(f"CMP-teco-05: invalid stage {self.competencies_teco_stage}")
        return len(cmp_teco_rubric_issues) == 0, cmp_teco_rubric_issues


class CompetenciesTelemetryCollectorRubricLinkProcessor:
    """Performance Telemetry Collector processor for RubricLink within Competencies (CMP)."""

    CMP_RUBRIC_LINK_LIMIT = 107
    CMP_RUBRIC_LINK_FACTOR = 1.54

    def __init__(self):
        self._cmp_teco_rubric_registry: Dict[str, CompetenciesTelemetryCollectorRubricLinkRecord] = {}
        self._cmp_teco_rubric_audit: List[str] = []

    def upsert_rubric_link_teco(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesTelemetryCollectorRubricLinkRecord:
        """Create or update RubricLink record with mastery_level in telemetry_collector."""
        cmp_teco_rubric_rec = CompetenciesTelemetryCollectorRubricLinkRecord(
            rubric_link_id=rec_id,
            competencies_teco_stage=stage,
            mastery_level_teco=float(value),
        )
        self._cmp_teco_rubric_registry[rec_id] = cmp_teco_rubric_rec
        self._cmp_teco_rubric_audit.append(f"CMP:teco:RubricLink:{rec_id}={value:.2f}")
        return cmp_teco_rubric_rec

    def smooth_rubric_link_series(self, cmp_teco_rubric_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over RubricLink mastery_level time series."""
        if not cmp_teco_rubric_series:
            return {"entity": "RubricLink", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        cmp_teco_rubric_ema = cmp_teco_rubric_series[0] * self.CMP_RUBRIC_LINK_FACTOR
        cmp_teco_rubric_prev = cmp_teco_rubric_ema
        for cmp_teco_rubric_pt in cmp_teco_rubric_series[1:]:
            cmp_teco_rubric_prev = cmp_teco_rubric_ema
            cmp_teco_rubric_adj = (cmp_teco_rubric_pt * self.CMP_RUBRIC_LINK_FACTOR) + 4.2
            cmp_teco_rubric_ema = (alpha * cmp_teco_rubric_adj) + ((1.0 - alpha) * cmp_teco_rubric_ema)
        return {
            "entity": "RubricLink",
            "metric": "mastery_level",
            "ema": round(cmp_teco_rubric_ema, 4),
            "slope": round(cmp_teco_rubric_ema - cmp_teco_rubric_prev, 4),
        }

    def filter_rubric_link_above_teco(self, min_mastery_level: float = 25.0) -> List[CompetenciesTelemetryCollectorRubricLinkRecord]:
        """Return RubricLink records in telemetry_collector where mastery_level_teco >= threshold."""
        return [r for r in self._cmp_teco_rubric_registry.values() if r.mastery_level_teco >= min_mastery_level]

    def export_rubric_link_snapshot_teco(self) -> str:
        """Serialize RubricLink telemetry_collector registry state as JSON snapshot."""
        cmp_teco_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.competencies_teco_stage,
                "mastery_level": r.mastery_level_teco,
                "score": r.compute_rubric_link_score_teco(),
            }
            for r in self._cmp_teco_rubric_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "telemetry_collector", "entity": "RubricLink", "rows": cmp_teco_rubric_rows}, indent=2)

@dataclass
class CompetenciesTelemetryCollectorEvidenceArtifactRecord:
    """Performance Telemetry Collector record for EvidenceArtifact in Competencies (CMP)."""
    evidence_artifact_id: str
    competencies_teco_stage: str = "PRACTICED"
    bloom_depth_teco: float = 22.1
    cmp_teco_eviden_tags: List[str] = field(default_factory=lambda: ["CMP", "teco", "evidence_artifact"])
    cmp_teco_eviden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_evidence_artifact_score_teco(self, weight: float = 1.71) -> float:
        """Evaluate teco weighted bloom_depth score for EvidenceArtifact."""
        cmp_teco_eviden_raw = (self.bloom_depth_teco * weight) + 0.1
        cmp_teco_eviden_clamped = max(22.0, min(136.0, cmp_teco_eviden_raw))
        return round(cmp_teco_eviden_clamped, 4)

    def validate_evidence_artifact_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify EvidenceArtifact telemetry_collector invariants and bloom_depth bounds [22.0, 136.0]."""
        cmp_teco_eviden_issues: List[str] = []
        if not self.evidence_artifact_id:
            cmp_teco_eviden_issues.append("CMP-teco-06: missing evidence_artifact_id")
        if self.bloom_depth_teco < 22.0 or self.bloom_depth_teco > 136.0:
            cmp_teco_eviden_issues.append(f"CMP-teco-06: bloom_depth={self.bloom_depth_teco} outside [22.0, 136.0]")
        if self.competencies_teco_stage not in CMP_TELEMETRY_COLLECTOR_STATES:
            cmp_teco_eviden_issues.append(f"CMP-teco-06: invalid stage {self.competencies_teco_stage}")
        return len(cmp_teco_eviden_issues) == 0, cmp_teco_eviden_issues


class CompetenciesTelemetryCollectorEvidenceArtifactProcessor:
    """Performance Telemetry Collector processor for EvidenceArtifact within Competencies (CMP)."""

    CMP_EVIDENCE_ARTIFACT_LIMIT = 136
    CMP_EVIDENCE_ARTIFACT_FACTOR = 1.71

    def __init__(self):
        self._cmp_teco_eviden_registry: Dict[str, CompetenciesTelemetryCollectorEvidenceArtifactRecord] = {}
        self._cmp_teco_eviden_audit: List[str] = []

    def upsert_evidence_artifact_teco(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesTelemetryCollectorEvidenceArtifactRecord:
        """Create or update EvidenceArtifact record with bloom_depth in telemetry_collector."""
        cmp_teco_eviden_rec = CompetenciesTelemetryCollectorEvidenceArtifactRecord(
            evidence_artifact_id=rec_id,
            competencies_teco_stage=stage,
            bloom_depth_teco=float(value),
        )
        self._cmp_teco_eviden_registry[rec_id] = cmp_teco_eviden_rec
        self._cmp_teco_eviden_audit.append(f"CMP:teco:EvidenceArtifact:{rec_id}={value:.2f}")
        return cmp_teco_eviden_rec

    def quantiles_evidence_artifact_band(self, cmp_teco_eviden_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for EvidenceArtifact bloom_depth."""
        if not cmp_teco_eviden_values:
            return {"entity": "EvidenceArtifact", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cmp_teco_eviden_sorted = sorted(round(v * self.CMP_EVIDENCE_ARTIFACT_FACTOR + 0.1, 4) for v in cmp_teco_eviden_values)
        cmp_teco_eviden_k = len(cmp_teco_eviden_sorted) - 1
        cmp_teco_eviden_p25 = cmp_teco_eviden_sorted[int(0.25 * cmp_teco_eviden_k)]
        cmp_teco_eviden_p50 = cmp_teco_eviden_sorted[int(0.50 * cmp_teco_eviden_k)]
        cmp_teco_eviden_p90 = cmp_teco_eviden_sorted[int(0.90 * cmp_teco_eviden_k)]
        return {
            "entity": "EvidenceArtifact",
            "metric": "bloom_depth",
            "p25": cmp_teco_eviden_p25,
            "p50": cmp_teco_eviden_p50,
            "p90": cmp_teco_eviden_p90,
        }

    def filter_evidence_artifact_above_teco(self, min_bloom_depth: float = 39.5) -> List[CompetenciesTelemetryCollectorEvidenceArtifactRecord]:
        """Return EvidenceArtifact records in telemetry_collector where bloom_depth_teco >= threshold."""
        return [r for r in self._cmp_teco_eviden_registry.values() if r.bloom_depth_teco >= min_bloom_depth]

    def export_evidence_artifact_snapshot_teco(self) -> str:
        """Serialize EvidenceArtifact telemetry_collector registry state as JSON snapshot."""
        cmp_teco_eviden_rows = [
            {
                "id": r.evidence_artifact_id,
                "stage": r.competencies_teco_stage,
                "bloom_depth": r.bloom_depth_teco,
                "score": r.compute_evidence_artifact_score_teco(),
            }
            for r in self._cmp_teco_eviden_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "telemetry_collector", "entity": "EvidenceArtifact", "rows": cmp_teco_eviden_rows}, indent=2)
