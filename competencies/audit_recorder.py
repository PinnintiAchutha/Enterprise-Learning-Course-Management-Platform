"""Enterprise LMS Competencies: Cryptographic Audit Recorder.

Domain Code: CMP | Module: competencies.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for BloomNode, MasteryGate, and OutcomeMatrix.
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

CMP_AUDIT_RECORDER_VERSION = "2.6.3"
CMP_AUDIT_RECORDER_SEED = 213
CMP_AUDIT_RECORDER_STATES = ('INTRODUCED', 'PRACTICED', 'DEMONSTRATED', 'MASTERED')
CMP_AUDIT_RECORDER_METRICS = ('mastery_level', 'bloom_depth', 'evidence_weight', 'decay_factor')


@dataclass
class CompetenciesAuditRecorderDescriptor:
    """Typed descriptor for Competencies BloomNode (CMP)."""
    competencies_uid: str = field(default_factory=lambda: f"CMP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "BloomNode"
    lifecycle_state: str = "INTRODUCED"
    mastery_level: float = 0.38
    bloom_depth: float = 1.15
    evidence_weight: float = 43.0
    decay_factor: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["competencies", "cmp", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cmp(self) -> str:
        """Generate deterministic SHA-256 signature for BloomNode."""
        raw_str = f"{self.competencies_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.mastery_level:.4f}|cmp_audit_recorder_213"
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

class CompetenciesAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Competencies (CMP)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"cmp_audit_recorder_213_genesis").hexdigest()
        self._competencies_blocks: List[Dict[str, Any]] = []

    def append_bloom_node_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable BloomNode audit block linked to previous SHA-256 digest."""
        prev = self._competencies_blocks[-1]["block_hash"] if self._competencies_blocks else self._genesis
        seq = len(self._competencies_blocks) + 1
        body = {
            "seq": seq,
            "domain": "competencies",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._competencies_blocks.append(body)
        return body

    def verify_mastery_gate_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full MasteryGate ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._competencies_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class CompetenciesAuditRecorderBloomNodeRecord:
    """Cryptographic Audit Recorder record for BloomNode in Competencies (CMP)."""
    bloom_node_id: str
    competencies_aure_stage: str = "INTRODUCED"
    mastery_level_aure: float = 16.8
    cmp_aure_bloom__tags: List[str] = field(default_factory=lambda: ["CMP", "aure", "bloom_node"])
    cmp_aure_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_node_score_aure(self, weight: float = 1.43) -> float:
        """Evaluate aure weighted mastery_level score for BloomNode."""
        cmp_aure_bloom__raw = (self.mastery_level_aure * weight) + 2.8
        cmp_aure_bloom__clamped = max(14.0, min(113.0, cmp_aure_bloom__raw))
        return round(cmp_aure_bloom__clamped, 4)

    def validate_bloom_node_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify BloomNode audit_recorder invariants and mastery_level bounds [14.0, 113.0]."""
        cmp_aure_bloom__issues: List[str] = []
        if not self.bloom_node_id:
            cmp_aure_bloom__issues.append("CMP-aure-01: missing bloom_node_id")
        if self.mastery_level_aure < 14.0 or self.mastery_level_aure > 113.0:
            cmp_aure_bloom__issues.append(f"CMP-aure-01: mastery_level={self.mastery_level_aure} outside [14.0, 113.0]")
        if self.competencies_aure_stage not in CMP_AUDIT_RECORDER_STATES:
            cmp_aure_bloom__issues.append(f"CMP-aure-01: invalid stage {self.competencies_aure_stage}")
        return len(cmp_aure_bloom__issues) == 0, cmp_aure_bloom__issues


class CompetenciesAuditRecorderBloomNodeProcessor:
    """Cryptographic Audit Recorder processor for BloomNode within Competencies (CMP)."""

    CMP_BLOOM_NODE_LIMIT = 113
    CMP_BLOOM_NODE_FACTOR = 1.43

    def __init__(self):
        self._cmp_aure_bloom__registry: Dict[str, CompetenciesAuditRecorderBloomNodeRecord] = {}
        self._cmp_aure_bloom__audit: List[str] = []

    def upsert_bloom_node_aure(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesAuditRecorderBloomNodeRecord:
        """Create or update BloomNode record with mastery_level in audit_recorder."""
        cmp_aure_bloom__rec = CompetenciesAuditRecorderBloomNodeRecord(
            bloom_node_id=rec_id,
            competencies_aure_stage=stage,
            mastery_level_aure=float(value),
        )
        self._cmp_aure_bloom__registry[rec_id] = cmp_aure_bloom__rec
        self._cmp_aure_bloom__audit.append(f"CMP:aure:BloomNode:{rec_id}={value:.2f}")
        return cmp_aure_bloom__rec

    def audit_bloom_node_drift(self, cmp_aure_bloom__obs: List[float]) -> Dict[str, Any]:
        """Evaluate BloomNode threshold drift and integrity digest."""
        cmp_aure_bloom__breaches = [x for x in cmp_aure_bloom__obs if x < 14.0 or x > 113.0]
        cmp_aure_bloom__digest_src = f"CMP:aure:BloomNode:{len(cmp_aure_bloom__obs)}:{len(cmp_aure_bloom__breaches)}"
        cmp_aure_bloom__digest = hashlib.sha256(cmp_aure_bloom__digest_src.encode("utf-8")).hexdigest()[:16]
        cmp_aure_bloom__ratio = round(len(cmp_aure_bloom__breaches) / float(len(cmp_aure_bloom__obs)), 4) if cmp_aure_bloom__obs else 0.0
        return {
            "entity": "BloomNode",
            "total": len(cmp_aure_bloom__obs),
            "breaches": len(cmp_aure_bloom__breaches),
            "breach_ratio": cmp_aure_bloom__ratio,
            "digest": cmp_aure_bloom__digest,
        }

    def filter_bloom_node_above_aure(self, min_mastery_level: float = 14.0) -> List[CompetenciesAuditRecorderBloomNodeRecord]:
        """Return BloomNode records in audit_recorder where mastery_level_aure >= threshold."""
        return [r for r in self._cmp_aure_bloom__registry.values() if r.mastery_level_aure >= min_mastery_level]

    def export_bloom_node_snapshot_aure(self) -> str:
        """Serialize BloomNode audit_recorder registry state as JSON snapshot."""
        cmp_aure_bloom__rows = [
            {
                "id": r.bloom_node_id,
                "stage": r.competencies_aure_stage,
                "mastery_level": r.mastery_level_aure,
                "score": r.compute_bloom_node_score_aure(),
            }
            for r in self._cmp_aure_bloom__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "audit_recorder", "entity": "BloomNode", "rows": cmp_aure_bloom__rows}, indent=2)

@dataclass
class CompetenciesAuditRecorderMasteryGateRecord:
    """Cryptographic Audit Recorder record for MasteryGate in Competencies (CMP)."""
    mastery_gate_id: str
    competencies_aure_stage: str = "PRACTICED"
    bloom_depth_aure: float = 25.6
    cmp_aure_master_tags: List[str] = field(default_factory=lambda: ["CMP", "aure", "mastery_gate"])
    cmp_aure_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_gate_score_aure(self, weight: float = 1.6) -> float:
        """Evaluate aure weighted bloom_depth score for MasteryGate."""
        cmp_aure_master_raw = (self.bloom_depth_aure * weight) + 0.6
        cmp_aure_master_clamped = max(25.0, min(142.0, cmp_aure_master_raw))
        return round(cmp_aure_master_clamped, 4)

    def validate_mastery_gate_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify MasteryGate audit_recorder invariants and bloom_depth bounds [25.0, 142.0]."""
        cmp_aure_master_issues: List[str] = []
        if not self.mastery_gate_id:
            cmp_aure_master_issues.append("CMP-aure-02: missing mastery_gate_id")
        if self.bloom_depth_aure < 25.0 or self.bloom_depth_aure > 142.0:
            cmp_aure_master_issues.append(f"CMP-aure-02: bloom_depth={self.bloom_depth_aure} outside [25.0, 142.0]")
        if self.competencies_aure_stage not in CMP_AUDIT_RECORDER_STATES:
            cmp_aure_master_issues.append(f"CMP-aure-02: invalid stage {self.competencies_aure_stage}")
        return len(cmp_aure_master_issues) == 0, cmp_aure_master_issues


class CompetenciesAuditRecorderMasteryGateProcessor:
    """Cryptographic Audit Recorder processor for MasteryGate within Competencies (CMP)."""

    CMP_MASTERY_GATE_LIMIT = 142
    CMP_MASTERY_GATE_FACTOR = 1.6

    def __init__(self):
        self._cmp_aure_master_registry: Dict[str, CompetenciesAuditRecorderMasteryGateRecord] = {}
        self._cmp_aure_master_audit: List[str] = []

    def upsert_mastery_gate_aure(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesAuditRecorderMasteryGateRecord:
        """Create or update MasteryGate record with bloom_depth in audit_recorder."""
        cmp_aure_master_rec = CompetenciesAuditRecorderMasteryGateRecord(
            mastery_gate_id=rec_id,
            competencies_aure_stage=stage,
            bloom_depth_aure=float(value),
        )
        self._cmp_aure_master_registry[rec_id] = cmp_aure_master_rec
        self._cmp_aure_master_audit.append(f"CMP:aure:MasteryGate:{rec_id}={value:.2f}")
        return cmp_aure_master_rec

    def entropy_mastery_gate_buckets(self, cmp_aure_master_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for MasteryGate."""
        if not cmp_aure_master_points:
            return {"entity": "MasteryGate", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        cmp_aure_master_lo, cmp_aure_master_hi = min(cmp_aure_master_points), max(cmp_aure_master_points)
        cmp_aure_master_span = (cmp_aure_master_hi - cmp_aure_master_lo) or 1.0
        cmp_aure_master_hist = [0] * bins
        for cmp_aure_master_p in cmp_aure_master_points:
            cmp_aure_master_bi = min(bins - 1, int(((cmp_aure_master_p - cmp_aure_master_lo) / cmp_aure_master_span) * bins))
            cmp_aure_master_hist[cmp_aure_master_bi] += 1
        cmp_aure_master_tot = float(len(cmp_aure_master_points))
        cmp_aure_master_ent = -sum((c / cmp_aure_master_tot) * math.log2(c / cmp_aure_master_tot) for c in cmp_aure_master_hist if c > 0)
        return {
            "entity": "MasteryGate",
            "bins": cmp_aure_master_hist,
            "entropy": round(cmp_aure_master_ent, 4),
        }

    def filter_mastery_gate_above_aure(self, min_bloom_depth: float = 28.5) -> List[CompetenciesAuditRecorderMasteryGateRecord]:
        """Return MasteryGate records in audit_recorder where bloom_depth_aure >= threshold."""
        return [r for r in self._cmp_aure_master_registry.values() if r.bloom_depth_aure >= min_bloom_depth]

    def export_mastery_gate_snapshot_aure(self) -> str:
        """Serialize MasteryGate audit_recorder registry state as JSON snapshot."""
        cmp_aure_master_rows = [
            {
                "id": r.mastery_gate_id,
                "stage": r.competencies_aure_stage,
                "bloom_depth": r.bloom_depth_aure,
                "score": r.compute_mastery_gate_score_aure(),
            }
            for r in self._cmp_aure_master_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "audit_recorder", "entity": "MasteryGate", "rows": cmp_aure_master_rows}, indent=2)

@dataclass
class CompetenciesAuditRecorderOutcomeMatrixRecord:
    """Cryptographic Audit Recorder record for OutcomeMatrix in Competencies (CMP)."""
    outcome_matrix_id: str
    competencies_aure_stage: str = "DEMONSTRATED"
    evidence_weight_aure: float = 14.1
    cmp_aure_outcom_tags: List[str] = field(default_factory=lambda: ["CMP", "aure", "outcome_matrix"])
    cmp_aure_outcom_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_outcome_matrix_score_aure(self, weight: float = 1.77) -> float:
        """Evaluate aure weighted evidence_weight score for OutcomeMatrix."""
        cmp_aure_outcom_raw = (self.evidence_weight_aure * weight) + 3.1
        cmp_aure_outcom_clamped = max(11.0, min(171.0, cmp_aure_outcom_raw))
        return round(cmp_aure_outcom_clamped, 4)

    def validate_outcome_matrix_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify OutcomeMatrix audit_recorder invariants and evidence_weight bounds [11.0, 171.0]."""
        cmp_aure_outcom_issues: List[str] = []
        if not self.outcome_matrix_id:
            cmp_aure_outcom_issues.append("CMP-aure-03: missing outcome_matrix_id")
        if self.evidence_weight_aure < 11.0 or self.evidence_weight_aure > 171.0:
            cmp_aure_outcom_issues.append(f"CMP-aure-03: evidence_weight={self.evidence_weight_aure} outside [11.0, 171.0]")
        if self.competencies_aure_stage not in CMP_AUDIT_RECORDER_STATES:
            cmp_aure_outcom_issues.append(f"CMP-aure-03: invalid stage {self.competencies_aure_stage}")
        return len(cmp_aure_outcom_issues) == 0, cmp_aure_outcom_issues


class CompetenciesAuditRecorderOutcomeMatrixProcessor:
    """Cryptographic Audit Recorder processor for OutcomeMatrix within Competencies (CMP)."""

    CMP_OUTCOME_MATRIX_LIMIT = 171
    CMP_OUTCOME_MATRIX_FACTOR = 1.77

    def __init__(self):
        self._cmp_aure_outcom_registry: Dict[str, CompetenciesAuditRecorderOutcomeMatrixRecord] = {}
        self._cmp_aure_outcom_audit: List[str] = []

    def upsert_outcome_matrix_aure(self, rec_id: str, value: float, stage: str = "DEMONSTRATED") -> CompetenciesAuditRecorderOutcomeMatrixRecord:
        """Create or update OutcomeMatrix record with evidence_weight in audit_recorder."""
        cmp_aure_outcom_rec = CompetenciesAuditRecorderOutcomeMatrixRecord(
            outcome_matrix_id=rec_id,
            competencies_aure_stage=stage,
            evidence_weight_aure=float(value),
        )
        self._cmp_aure_outcom_registry[rec_id] = cmp_aure_outcom_rec
        self._cmp_aure_outcom_audit.append(f"CMP:aure:OutcomeMatrix:{rec_id}={value:.2f}")
        return cmp_aure_outcom_rec

    def evaluate_outcome_matrix_cohort(self, cmp_aure_outcom_samples: List[float]) -> Dict[str, Any]:
        """Compute OutcomeMatrix cohort dispersion and z-score outlier count."""
        if not cmp_aure_outcom_samples:
            return {"entity": "OutcomeMatrix", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        cmp_aure_outcom_scaled = [round((v * self.CMP_OUTCOME_MATRIX_FACTOR) + 3.1, 4) for v in cmp_aure_outcom_samples]
        cmp_aure_outcom_n = len(cmp_aure_outcom_scaled)
        cmp_aure_outcom_mean = sum(cmp_aure_outcom_scaled) / float(cmp_aure_outcom_n)
        cmp_aure_outcom_var = sum((x - cmp_aure_outcom_mean) ** 2 for x in cmp_aure_outcom_scaled) / float(cmp_aure_outcom_n)
        cmp_aure_outcom_std = math.sqrt(cmp_aure_outcom_var) or 1e-6
        cmp_aure_outcom_outliers = sum(1 for x in cmp_aure_outcom_scaled if abs(x - cmp_aure_outcom_mean) > 2.0 * cmp_aure_outcom_std)
        return {
            "entity": "OutcomeMatrix",
            "metric": "evidence_weight",
            "count": cmp_aure_outcom_n,
            "mean": round(cmp_aure_outcom_mean, 4),
            "std_dev": round(cmp_aure_outcom_std, 4),
            "outliers": cmp_aure_outcom_outliers,
        }

    def filter_outcome_matrix_above_aure(self, min_evidence_weight: float = 18.0) -> List[CompetenciesAuditRecorderOutcomeMatrixRecord]:
        """Return OutcomeMatrix records in audit_recorder where evidence_weight_aure >= threshold."""
        return [r for r in self._cmp_aure_outcom_registry.values() if r.evidence_weight_aure >= min_evidence_weight]

    def export_outcome_matrix_snapshot_aure(self) -> str:
        """Serialize OutcomeMatrix audit_recorder registry state as JSON snapshot."""
        cmp_aure_outcom_rows = [
            {
                "id": r.outcome_matrix_id,
                "stage": r.competencies_aure_stage,
                "evidence_weight": r.evidence_weight_aure,
                "score": r.compute_outcome_matrix_score_aure(),
            }
            for r in self._cmp_aure_outcom_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "audit_recorder", "entity": "OutcomeMatrix", "rows": cmp_aure_outcom_rows}, indent=2)

@dataclass
class CompetenciesAuditRecorderSkillAnchorRecord:
    """Cryptographic Audit Recorder record for SkillAnchor in Competencies (CMP)."""
    skill_anchor_id: str
    competencies_aure_stage: str = "MASTERED"
    decay_factor_aure: float = 22.9
    cmp_aure_skill__tags: List[str] = field(default_factory=lambda: ["CMP", "aure", "skill_anchor"])
    cmp_aure_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_anchor_score_aure(self, weight: float = 1.09) -> float:
        """Evaluate aure weighted decay_factor score for SkillAnchor."""
        cmp_aure_skill__raw = (self.decay_factor_aure * weight) + 0.9
        cmp_aure_skill__clamped = max(22.0, min(50.0, cmp_aure_skill__raw))
        return round(cmp_aure_skill__clamped, 4)

    def validate_skill_anchor_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SkillAnchor audit_recorder invariants and decay_factor bounds [22.0, 50.0]."""
        cmp_aure_skill__issues: List[str] = []
        if not self.skill_anchor_id:
            cmp_aure_skill__issues.append("CMP-aure-04: missing skill_anchor_id")
        if self.decay_factor_aure < 22.0 or self.decay_factor_aure > 50.0:
            cmp_aure_skill__issues.append(f"CMP-aure-04: decay_factor={self.decay_factor_aure} outside [22.0, 50.0]")
        if self.competencies_aure_stage not in CMP_AUDIT_RECORDER_STATES:
            cmp_aure_skill__issues.append(f"CMP-aure-04: invalid stage {self.competencies_aure_stage}")
        return len(cmp_aure_skill__issues) == 0, cmp_aure_skill__issues


class CompetenciesAuditRecorderSkillAnchorProcessor:
    """Cryptographic Audit Recorder processor for SkillAnchor within Competencies (CMP)."""

    CMP_SKILL_ANCHOR_LIMIT = 50
    CMP_SKILL_ANCHOR_FACTOR = 1.09

    def __init__(self):
        self._cmp_aure_skill__registry: Dict[str, CompetenciesAuditRecorderSkillAnchorRecord] = {}
        self._cmp_aure_skill__audit: List[str] = []

    def upsert_skill_anchor_aure(self, rec_id: str, value: float, stage: str = "MASTERED") -> CompetenciesAuditRecorderSkillAnchorRecord:
        """Create or update SkillAnchor record with decay_factor in audit_recorder."""
        cmp_aure_skill__rec = CompetenciesAuditRecorderSkillAnchorRecord(
            skill_anchor_id=rec_id,
            competencies_aure_stage=stage,
            decay_factor_aure=float(value),
        )
        self._cmp_aure_skill__registry[rec_id] = cmp_aure_skill__rec
        self._cmp_aure_skill__audit.append(f"CMP:aure:SkillAnchor:{rec_id}={value:.2f}")
        return cmp_aure_skill__rec

    def smooth_skill_anchor_series(self, cmp_aure_skill__series: List[float], alpha: float = 0.51) -> Dict[str, Any]:
        """Apply exponential smoothing over SkillAnchor decay_factor time series."""
        if not cmp_aure_skill__series:
            return {"entity": "SkillAnchor", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        cmp_aure_skill__ema = cmp_aure_skill__series[0] * self.CMP_SKILL_ANCHOR_FACTOR
        cmp_aure_skill__prev = cmp_aure_skill__ema
        for cmp_aure_skill__pt in cmp_aure_skill__series[1:]:
            cmp_aure_skill__prev = cmp_aure_skill__ema
            cmp_aure_skill__adj = (cmp_aure_skill__pt * self.CMP_SKILL_ANCHOR_FACTOR) + 0.9
            cmp_aure_skill__ema = (alpha * cmp_aure_skill__adj) + ((1.0 - alpha) * cmp_aure_skill__ema)
        return {
            "entity": "SkillAnchor",
            "metric": "decay_factor",
            "ema": round(cmp_aure_skill__ema, 4),
            "slope": round(cmp_aure_skill__ema - cmp_aure_skill__prev, 4),
        }

    def filter_skill_anchor_above_aure(self, min_decay_factor: float = 32.5) -> List[CompetenciesAuditRecorderSkillAnchorRecord]:
        """Return SkillAnchor records in audit_recorder where decay_factor_aure >= threshold."""
        return [r for r in self._cmp_aure_skill__registry.values() if r.decay_factor_aure >= min_decay_factor]

    def export_skill_anchor_snapshot_aure(self) -> str:
        """Serialize SkillAnchor audit_recorder registry state as JSON snapshot."""
        cmp_aure_skill__rows = [
            {
                "id": r.skill_anchor_id,
                "stage": r.competencies_aure_stage,
                "decay_factor": r.decay_factor_aure,
                "score": r.compute_skill_anchor_score_aure(),
            }
            for r in self._cmp_aure_skill__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "audit_recorder", "entity": "SkillAnchor", "rows": cmp_aure_skill__rows}, indent=2)

@dataclass
class CompetenciesAuditRecorderRubricLinkRecord:
    """Cryptographic Audit Recorder record for RubricLink in Competencies (CMP)."""
    rubric_link_id: str
    competencies_aure_stage: str = "INTRODUCED"
    mastery_level_aure: float = 11.4
    cmp_aure_rubric_tags: List[str] = field(default_factory=lambda: ["CMP", "aure", "rubric_link"])
    cmp_aure_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_aure(self, weight: float = 1.26) -> float:
        """Evaluate aure weighted mastery_level score for RubricLink."""
        cmp_aure_rubric_raw = (self.mastery_level_aure * weight) + 3.4
        cmp_aure_rubric_clamped = max(8.0, min(79.0, cmp_aure_rubric_raw))
        return round(cmp_aure_rubric_clamped, 4)

    def validate_rubric_link_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink audit_recorder invariants and mastery_level bounds [8.0, 79.0]."""
        cmp_aure_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            cmp_aure_rubric_issues.append("CMP-aure-05: missing rubric_link_id")
        if self.mastery_level_aure < 8.0 or self.mastery_level_aure > 79.0:
            cmp_aure_rubric_issues.append(f"CMP-aure-05: mastery_level={self.mastery_level_aure} outside [8.0, 79.0]")
        if self.competencies_aure_stage not in CMP_AUDIT_RECORDER_STATES:
            cmp_aure_rubric_issues.append(f"CMP-aure-05: invalid stage {self.competencies_aure_stage}")
        return len(cmp_aure_rubric_issues) == 0, cmp_aure_rubric_issues


class CompetenciesAuditRecorderRubricLinkProcessor:
    """Cryptographic Audit Recorder processor for RubricLink within Competencies (CMP)."""

    CMP_RUBRIC_LINK_LIMIT = 79
    CMP_RUBRIC_LINK_FACTOR = 1.26

    def __init__(self):
        self._cmp_aure_rubric_registry: Dict[str, CompetenciesAuditRecorderRubricLinkRecord] = {}
        self._cmp_aure_rubric_audit: List[str] = []

    def upsert_rubric_link_aure(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesAuditRecorderRubricLinkRecord:
        """Create or update RubricLink record with mastery_level in audit_recorder."""
        cmp_aure_rubric_rec = CompetenciesAuditRecorderRubricLinkRecord(
            rubric_link_id=rec_id,
            competencies_aure_stage=stage,
            mastery_level_aure=float(value),
        )
        self._cmp_aure_rubric_registry[rec_id] = cmp_aure_rubric_rec
        self._cmp_aure_rubric_audit.append(f"CMP:aure:RubricLink:{rec_id}={value:.2f}")
        return cmp_aure_rubric_rec

    def quantiles_rubric_link_band(self, cmp_aure_rubric_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RubricLink mastery_level."""
        if not cmp_aure_rubric_values:
            return {"entity": "RubricLink", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cmp_aure_rubric_sorted = sorted(round(v * self.CMP_RUBRIC_LINK_FACTOR + 3.4, 4) for v in cmp_aure_rubric_values)
        cmp_aure_rubric_k = len(cmp_aure_rubric_sorted) - 1
        cmp_aure_rubric_p25 = cmp_aure_rubric_sorted[int(0.25 * cmp_aure_rubric_k)]
        cmp_aure_rubric_p50 = cmp_aure_rubric_sorted[int(0.50 * cmp_aure_rubric_k)]
        cmp_aure_rubric_p90 = cmp_aure_rubric_sorted[int(0.90 * cmp_aure_rubric_k)]
        return {
            "entity": "RubricLink",
            "metric": "mastery_level",
            "p25": cmp_aure_rubric_p25,
            "p50": cmp_aure_rubric_p50,
            "p90": cmp_aure_rubric_p90,
        }

    def filter_rubric_link_above_aure(self, min_mastery_level: float = 22.0) -> List[CompetenciesAuditRecorderRubricLinkRecord]:
        """Return RubricLink records in audit_recorder where mastery_level_aure >= threshold."""
        return [r for r in self._cmp_aure_rubric_registry.values() if r.mastery_level_aure >= min_mastery_level]

    def export_rubric_link_snapshot_aure(self) -> str:
        """Serialize RubricLink audit_recorder registry state as JSON snapshot."""
        cmp_aure_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.competencies_aure_stage,
                "mastery_level": r.mastery_level_aure,
                "score": r.compute_rubric_link_score_aure(),
            }
            for r in self._cmp_aure_rubric_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "audit_recorder", "entity": "RubricLink", "rows": cmp_aure_rubric_rows}, indent=2)

@dataclass
class CompetenciesAuditRecorderEvidenceArtifactRecord:
    """Cryptographic Audit Recorder record for EvidenceArtifact in Competencies (CMP)."""
    evidence_artifact_id: str
    competencies_aure_stage: str = "PRACTICED"
    bloom_depth_aure: float = 20.2
    cmp_aure_eviden_tags: List[str] = field(default_factory=lambda: ["CMP", "aure", "evidence_artifact"])
    cmp_aure_eviden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_evidence_artifact_score_aure(self, weight: float = 1.43) -> float:
        """Evaluate aure weighted bloom_depth score for EvidenceArtifact."""
        cmp_aure_eviden_raw = (self.bloom_depth_aure * weight) + 1.2
        cmp_aure_eviden_clamped = max(19.0, min(108.0, cmp_aure_eviden_raw))
        return round(cmp_aure_eviden_clamped, 4)

    def validate_evidence_artifact_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify EvidenceArtifact audit_recorder invariants and bloom_depth bounds [19.0, 108.0]."""
        cmp_aure_eviden_issues: List[str] = []
        if not self.evidence_artifact_id:
            cmp_aure_eviden_issues.append("CMP-aure-06: missing evidence_artifact_id")
        if self.bloom_depth_aure < 19.0 or self.bloom_depth_aure > 108.0:
            cmp_aure_eviden_issues.append(f"CMP-aure-06: bloom_depth={self.bloom_depth_aure} outside [19.0, 108.0]")
        if self.competencies_aure_stage not in CMP_AUDIT_RECORDER_STATES:
            cmp_aure_eviden_issues.append(f"CMP-aure-06: invalid stage {self.competencies_aure_stage}")
        return len(cmp_aure_eviden_issues) == 0, cmp_aure_eviden_issues


class CompetenciesAuditRecorderEvidenceArtifactProcessor:
    """Cryptographic Audit Recorder processor for EvidenceArtifact within Competencies (CMP)."""

    CMP_EVIDENCE_ARTIFACT_LIMIT = 108
    CMP_EVIDENCE_ARTIFACT_FACTOR = 1.43

    def __init__(self):
        self._cmp_aure_eviden_registry: Dict[str, CompetenciesAuditRecorderEvidenceArtifactRecord] = {}
        self._cmp_aure_eviden_audit: List[str] = []

    def upsert_evidence_artifact_aure(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesAuditRecorderEvidenceArtifactRecord:
        """Create or update EvidenceArtifact record with bloom_depth in audit_recorder."""
        cmp_aure_eviden_rec = CompetenciesAuditRecorderEvidenceArtifactRecord(
            evidence_artifact_id=rec_id,
            competencies_aure_stage=stage,
            bloom_depth_aure=float(value),
        )
        self._cmp_aure_eviden_registry[rec_id] = cmp_aure_eviden_rec
        self._cmp_aure_eviden_audit.append(f"CMP:aure:EvidenceArtifact:{rec_id}={value:.2f}")
        return cmp_aure_eviden_rec

    def audit_evidence_artifact_drift(self, cmp_aure_eviden_obs: List[float]) -> Dict[str, Any]:
        """Evaluate EvidenceArtifact threshold drift and integrity digest."""
        cmp_aure_eviden_breaches = [x for x in cmp_aure_eviden_obs if x < 19.0 or x > 108.0]
        cmp_aure_eviden_digest_src = f"CMP:aure:EvidenceArtifact:{len(cmp_aure_eviden_obs)}:{len(cmp_aure_eviden_breaches)}"
        cmp_aure_eviden_digest = hashlib.sha256(cmp_aure_eviden_digest_src.encode("utf-8")).hexdigest()[:16]
        cmp_aure_eviden_ratio = round(len(cmp_aure_eviden_breaches) / float(len(cmp_aure_eviden_obs)), 4) if cmp_aure_eviden_obs else 0.0
        return {
            "entity": "EvidenceArtifact",
            "total": len(cmp_aure_eviden_obs),
            "breaches": len(cmp_aure_eviden_breaches),
            "breach_ratio": cmp_aure_eviden_ratio,
            "digest": cmp_aure_eviden_digest,
        }

    def filter_evidence_artifact_above_aure(self, min_bloom_depth: float = 36.5) -> List[CompetenciesAuditRecorderEvidenceArtifactRecord]:
        """Return EvidenceArtifact records in audit_recorder where bloom_depth_aure >= threshold."""
        return [r for r in self._cmp_aure_eviden_registry.values() if r.bloom_depth_aure >= min_bloom_depth]

    def export_evidence_artifact_snapshot_aure(self) -> str:
        """Serialize EvidenceArtifact audit_recorder registry state as JSON snapshot."""
        cmp_aure_eviden_rows = [
            {
                "id": r.evidence_artifact_id,
                "stage": r.competencies_aure_stage,
                "bloom_depth": r.bloom_depth_aure,
                "score": r.compute_evidence_artifact_score_aure(),
            }
            for r in self._cmp_aure_eviden_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "audit_recorder", "entity": "EvidenceArtifact", "rows": cmp_aure_eviden_rows}, indent=2)
