"""Enterprise LMS Competencies: Full-Text Search Indexer.

Domain Code: CMP | Module: competencies.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for BloomNode, MasteryGate, and OutcomeMatrix.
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

CMP_SEARCH_INDEXER_VERSION = "2.6.2"
CMP_SEARCH_INDEXER_SEED = 262
CMP_SEARCH_INDEXER_STATES = ('INTRODUCED', 'PRACTICED', 'DEMONSTRATED', 'MASTERED')
CMP_SEARCH_INDEXER_METRICS = ('mastery_level', 'bloom_depth', 'evidence_weight', 'decay_factor')


@dataclass
class CompetenciesSearchIndexerDescriptor:
    """Typed descriptor for Competencies BloomNode (CMP)."""
    competencies_uid: str = field(default_factory=lambda: f"CMP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "BloomNode"
    lifecycle_state: str = "INTRODUCED"
    mastery_level: float = 0.37
    bloom_depth: float = 2.1
    evidence_weight: float = 92.0
    decay_factor: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["competencies", "cmp", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cmp(self) -> str:
        """Generate deterministic SHA-256 signature for BloomNode."""
        raw_str = f"{self.competencies_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.mastery_level:.4f}|cmp_search_indexer_262"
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

class CompetenciesSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Competencies (CMP)."""

    def __init__(self):
        self._competencies_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_cmp(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_bloom_node(self, doc_id: str, text: str) -> int:
        """Index BloomNode document text into inverted postings."""
        tokens = self._tokenize_cmp(text)
        self._competencies_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_mastery_gate(self, query: str, limit: int = 17) -> List[Tuple[str, float]]:
        """Rank matching MasteryGate documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_cmp(query)
        n_docs = len(self._competencies_docs)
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
class CompetenciesSearchIndexerBloomNodeRecord:
    """Full-Text Search Indexer record for BloomNode in Competencies (CMP)."""
    bloom_node_id: str
    competencies_sein_stage: str = "INTRODUCED"
    mastery_level_sein: float = 16.4
    cmp_sein_bloom__tags: List[str] = field(default_factory=lambda: ["CMP", "sein", "bloom_node"])
    cmp_sein_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_node_score_sein(self, weight: float = 1.07) -> float:
        """Evaluate sein weighted mastery_level score for BloomNode."""
        cmp_sein_bloom__raw = (self.mastery_level_sein * weight) + 3.4
        cmp_sein_bloom__clamped = max(13.0, min(162.0, cmp_sein_bloom__raw))
        return round(cmp_sein_bloom__clamped, 4)

    def validate_bloom_node_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BloomNode search_indexer invariants and mastery_level bounds [13.0, 162.0]."""
        cmp_sein_bloom__issues: List[str] = []
        if not self.bloom_node_id:
            cmp_sein_bloom__issues.append("CMP-sein-01: missing bloom_node_id")
        if self.mastery_level_sein < 13.0 or self.mastery_level_sein > 162.0:
            cmp_sein_bloom__issues.append(f"CMP-sein-01: mastery_level={self.mastery_level_sein} outside [13.0, 162.0]")
        if self.competencies_sein_stage not in CMP_SEARCH_INDEXER_STATES:
            cmp_sein_bloom__issues.append(f"CMP-sein-01: invalid stage {self.competencies_sein_stage}")
        return len(cmp_sein_bloom__issues) == 0, cmp_sein_bloom__issues


class CompetenciesSearchIndexerBloomNodeProcessor:
    """Full-Text Search Indexer processor for BloomNode within Competencies (CMP)."""

    CMP_BLOOM_NODE_LIMIT = 162
    CMP_BLOOM_NODE_FACTOR = 1.07

    def __init__(self):
        self._cmp_sein_bloom__registry: Dict[str, CompetenciesSearchIndexerBloomNodeRecord] = {}
        self._cmp_sein_bloom__audit: List[str] = []

    def upsert_bloom_node_sein(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesSearchIndexerBloomNodeRecord:
        """Create or update BloomNode record with mastery_level in search_indexer."""
        cmp_sein_bloom__rec = CompetenciesSearchIndexerBloomNodeRecord(
            bloom_node_id=rec_id,
            competencies_sein_stage=stage,
            mastery_level_sein=float(value),
        )
        self._cmp_sein_bloom__registry[rec_id] = cmp_sein_bloom__rec
        self._cmp_sein_bloom__audit.append(f"CMP:sein:BloomNode:{rec_id}={value:.2f}")
        return cmp_sein_bloom__rec

    def evaluate_bloom_node_cohort(self, cmp_sein_bloom__samples: List[float]) -> Dict[str, Any]:
        """Compute BloomNode cohort dispersion and z-score outlier count."""
        if not cmp_sein_bloom__samples:
            return {"entity": "BloomNode", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cmp_sein_bloom__scaled = [round((v * self.CMP_BLOOM_NODE_FACTOR) + 3.4, 4) for v in cmp_sein_bloom__samples]
        cmp_sein_bloom__n = len(cmp_sein_bloom__scaled)
        cmp_sein_bloom__mean = sum(cmp_sein_bloom__scaled) / float(cmp_sein_bloom__n)
        cmp_sein_bloom__var = sum((x - cmp_sein_bloom__mean) ** 2 for x in cmp_sein_bloom__scaled) / float(cmp_sein_bloom__n)
        cmp_sein_bloom__std = math.sqrt(cmp_sein_bloom__var) or 1e-6
        cmp_sein_bloom__outliers = sum(1 for x in cmp_sein_bloom__scaled if abs(x - cmp_sein_bloom__mean) > 2.0 * cmp_sein_bloom__std)
        return {
            "entity": "BloomNode",
            "metric": "mastery_level",
            "count": cmp_sein_bloom__n,
            "mean": round(cmp_sein_bloom__mean, 4),
            "std_dev": round(cmp_sein_bloom__std, 4),
            "outliers": cmp_sein_bloom__outliers,
        }

    def filter_bloom_node_above_sein(self, min_mastery_level: float = 13.0) -> List[CompetenciesSearchIndexerBloomNodeRecord]:
        """Return BloomNode records in search_indexer where mastery_level_sein >= threshold."""
        return [r for r in self._cmp_sein_bloom__registry.values() if r.mastery_level_sein >= min_mastery_level]

    def export_bloom_node_snapshot_sein(self) -> str:
        """Serialize BloomNode search_indexer registry state as JSON snapshot."""
        cmp_sein_bloom__rows = [
            {
                "id": r.bloom_node_id,
                "stage": r.competencies_sein_stage,
                "mastery_level": r.mastery_level_sein,
                "score": r.compute_bloom_node_score_sein(),
            }
            for r in self._cmp_sein_bloom__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "search_indexer", "entity": "BloomNode", "rows": cmp_sein_bloom__rows}, indent=2)

@dataclass
class CompetenciesSearchIndexerMasteryGateRecord:
    """Full-Text Search Indexer record for MasteryGate in Competencies (CMP)."""
    mastery_gate_id: str
    competencies_sein_stage: str = "PRACTICED"
    bloom_depth_sein: float = 25.4
    cmp_sein_master_tags: List[str] = field(default_factory=lambda: ["CMP", "sein", "mastery_gate"])
    cmp_sein_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_gate_score_sein(self, weight: float = 1.24) -> float:
        """Evaluate sein weighted bloom_depth score for MasteryGate."""
        cmp_sein_master_raw = (self.bloom_depth_sein * weight) + 1.4
        cmp_sein_master_clamped = max(24.0, min(191.0, cmp_sein_master_raw))
        return round(cmp_sein_master_clamped, 4)

    def validate_mastery_gate_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MasteryGate search_indexer invariants and bloom_depth bounds [24.0, 191.0]."""
        cmp_sein_master_issues: List[str] = []
        if not self.mastery_gate_id:
            cmp_sein_master_issues.append("CMP-sein-02: missing mastery_gate_id")
        if self.bloom_depth_sein < 24.0 or self.bloom_depth_sein > 191.0:
            cmp_sein_master_issues.append(f"CMP-sein-02: bloom_depth={self.bloom_depth_sein} outside [24.0, 191.0]")
        if self.competencies_sein_stage not in CMP_SEARCH_INDEXER_STATES:
            cmp_sein_master_issues.append(f"CMP-sein-02: invalid stage {self.competencies_sein_stage}")
        return len(cmp_sein_master_issues) == 0, cmp_sein_master_issues


class CompetenciesSearchIndexerMasteryGateProcessor:
    """Full-Text Search Indexer processor for MasteryGate within Competencies (CMP)."""

    CMP_MASTERY_GATE_LIMIT = 191
    CMP_MASTERY_GATE_FACTOR = 1.24

    def __init__(self):
        self._cmp_sein_master_registry: Dict[str, CompetenciesSearchIndexerMasteryGateRecord] = {}
        self._cmp_sein_master_audit: List[str] = []

    def upsert_mastery_gate_sein(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesSearchIndexerMasteryGateRecord:
        """Create or update MasteryGate record with bloom_depth in search_indexer."""
        cmp_sein_master_rec = CompetenciesSearchIndexerMasteryGateRecord(
            mastery_gate_id=rec_id,
            competencies_sein_stage=stage,
            bloom_depth_sein=float(value),
        )
        self._cmp_sein_master_registry[rec_id] = cmp_sein_master_rec
        self._cmp_sein_master_audit.append(f"CMP:sein:MasteryGate:{rec_id}={value:.2f}")
        return cmp_sein_master_rec

    def smooth_mastery_gate_series(self, cmp_sein_master_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over MasteryGate bloom_depth time series."""
        if not cmp_sein_master_series:
            return {"entity": "MasteryGate", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        cmp_sein_master_ema = cmp_sein_master_series[0] * self.CMP_MASTERY_GATE_FACTOR
        cmp_sein_master_prev = cmp_sein_master_ema
        for cmp_sein_master_pt in cmp_sein_master_series[1:]:
            cmp_sein_master_prev = cmp_sein_master_ema
            cmp_sein_master_adj = (cmp_sein_master_pt * self.CMP_MASTERY_GATE_FACTOR) + 1.4
            cmp_sein_master_ema = (alpha * cmp_sein_master_adj) + ((1.0 - alpha) * cmp_sein_master_ema)
        return {
            "entity": "MasteryGate",
            "metric": "bloom_depth",
            "ema": round(cmp_sein_master_ema, 4),
            "slope": round(cmp_sein_master_ema - cmp_sein_master_prev, 4),
        }

    def filter_mastery_gate_above_sein(self, min_bloom_depth: float = 27.5) -> List[CompetenciesSearchIndexerMasteryGateRecord]:
        """Return MasteryGate records in search_indexer where bloom_depth_sein >= threshold."""
        return [r for r in self._cmp_sein_master_registry.values() if r.bloom_depth_sein >= min_bloom_depth]

    def export_mastery_gate_snapshot_sein(self) -> str:
        """Serialize MasteryGate search_indexer registry state as JSON snapshot."""
        cmp_sein_master_rows = [
            {
                "id": r.mastery_gate_id,
                "stage": r.competencies_sein_stage,
                "bloom_depth": r.bloom_depth_sein,
                "score": r.compute_mastery_gate_score_sein(),
            }
            for r in self._cmp_sein_master_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "search_indexer", "entity": "MasteryGate", "rows": cmp_sein_master_rows}, indent=2)

@dataclass
class CompetenciesSearchIndexerOutcomeMatrixRecord:
    """Full-Text Search Indexer record for OutcomeMatrix in Competencies (CMP)."""
    outcome_matrix_id: str
    competencies_sein_stage: str = "DEMONSTRATED"
    evidence_weight_sein: float = 14.1
    cmp_sein_outcom_tags: List[str] = field(default_factory=lambda: ["CMP", "sein", "outcome_matrix"])
    cmp_sein_outcom_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_outcome_matrix_score_sein(self, weight: float = 1.41) -> float:
        """Evaluate sein weighted evidence_weight score for OutcomeMatrix."""
        cmp_sein_outcom_raw = (self.evidence_weight_sein * weight) + 4.1
        cmp_sein_outcom_clamped = max(10.0, min(70.0, cmp_sein_outcom_raw))
        return round(cmp_sein_outcom_clamped, 4)

    def validate_outcome_matrix_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify OutcomeMatrix search_indexer invariants and evidence_weight bounds [10.0, 70.0]."""
        cmp_sein_outcom_issues: List[str] = []
        if not self.outcome_matrix_id:
            cmp_sein_outcom_issues.append("CMP-sein-03: missing outcome_matrix_id")
        if self.evidence_weight_sein < 10.0 or self.evidence_weight_sein > 70.0:
            cmp_sein_outcom_issues.append(f"CMP-sein-03: evidence_weight={self.evidence_weight_sein} outside [10.0, 70.0]")
        if self.competencies_sein_stage not in CMP_SEARCH_INDEXER_STATES:
            cmp_sein_outcom_issues.append(f"CMP-sein-03: invalid stage {self.competencies_sein_stage}")
        return len(cmp_sein_outcom_issues) == 0, cmp_sein_outcom_issues


class CompetenciesSearchIndexerOutcomeMatrixProcessor:
    """Full-Text Search Indexer processor for OutcomeMatrix within Competencies (CMP)."""

    CMP_OUTCOME_MATRIX_LIMIT = 70
    CMP_OUTCOME_MATRIX_FACTOR = 1.41

    def __init__(self):
        self._cmp_sein_outcom_registry: Dict[str, CompetenciesSearchIndexerOutcomeMatrixRecord] = {}
        self._cmp_sein_outcom_audit: List[str] = []

    def upsert_outcome_matrix_sein(self, rec_id: str, value: float, stage: str = "DEMONSTRATED") -> CompetenciesSearchIndexerOutcomeMatrixRecord:
        """Create or update OutcomeMatrix record with evidence_weight in search_indexer."""
        cmp_sein_outcom_rec = CompetenciesSearchIndexerOutcomeMatrixRecord(
            outcome_matrix_id=rec_id,
            competencies_sein_stage=stage,
            evidence_weight_sein=float(value),
        )
        self._cmp_sein_outcom_registry[rec_id] = cmp_sein_outcom_rec
        self._cmp_sein_outcom_audit.append(f"CMP:sein:OutcomeMatrix:{rec_id}={value:.2f}")
        return cmp_sein_outcom_rec

    def quantiles_outcome_matrix_band(self, cmp_sein_outcom_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for OutcomeMatrix evidence_weight."""
        if not cmp_sein_outcom_values:
            return {"entity": "OutcomeMatrix", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cmp_sein_outcom_sorted = sorted(round(v * self.CMP_OUTCOME_MATRIX_FACTOR + 4.1, 4) for v in cmp_sein_outcom_values)
        cmp_sein_outcom_k = len(cmp_sein_outcom_sorted) - 1
        cmp_sein_outcom_p25 = cmp_sein_outcom_sorted[int(0.25 * cmp_sein_outcom_k)]
        cmp_sein_outcom_p50 = cmp_sein_outcom_sorted[int(0.50 * cmp_sein_outcom_k)]
        cmp_sein_outcom_p90 = cmp_sein_outcom_sorted[int(0.90 * cmp_sein_outcom_k)]
        return {
            "entity": "OutcomeMatrix",
            "metric": "evidence_weight",
            "p25": cmp_sein_outcom_p25,
            "p50": cmp_sein_outcom_p50,
            "p90": cmp_sein_outcom_p90,
        }

    def filter_outcome_matrix_above_sein(self, min_evidence_weight: float = 17.0) -> List[CompetenciesSearchIndexerOutcomeMatrixRecord]:
        """Return OutcomeMatrix records in search_indexer where evidence_weight_sein >= threshold."""
        return [r for r in self._cmp_sein_outcom_registry.values() if r.evidence_weight_sein >= min_evidence_weight]

    def export_outcome_matrix_snapshot_sein(self) -> str:
        """Serialize OutcomeMatrix search_indexer registry state as JSON snapshot."""
        cmp_sein_outcom_rows = [
            {
                "id": r.outcome_matrix_id,
                "stage": r.competencies_sein_stage,
                "evidence_weight": r.evidence_weight_sein,
                "score": r.compute_outcome_matrix_score_sein(),
            }
            for r in self._cmp_sein_outcom_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "search_indexer", "entity": "OutcomeMatrix", "rows": cmp_sein_outcom_rows}, indent=2)

@dataclass
class CompetenciesSearchIndexerSkillAnchorRecord:
    """Full-Text Search Indexer record for SkillAnchor in Competencies (CMP)."""
    skill_anchor_id: str
    competencies_sein_stage: str = "MASTERED"
    decay_factor_sein: float = 23.1
    cmp_sein_skill__tags: List[str] = field(default_factory=lambda: ["CMP", "sein", "skill_anchor"])
    cmp_sein_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_anchor_score_sein(self, weight: float = 1.58) -> float:
        """Evaluate sein weighted decay_factor score for SkillAnchor."""
        cmp_sein_skill__raw = (self.decay_factor_sein * weight) + 2.1
        cmp_sein_skill__clamped = max(21.0, min(99.0, cmp_sein_skill__raw))
        return round(cmp_sein_skill__clamped, 4)

    def validate_skill_anchor_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SkillAnchor search_indexer invariants and decay_factor bounds [21.0, 99.0]."""
        cmp_sein_skill__issues: List[str] = []
        if not self.skill_anchor_id:
            cmp_sein_skill__issues.append("CMP-sein-04: missing skill_anchor_id")
        if self.decay_factor_sein < 21.0 or self.decay_factor_sein > 99.0:
            cmp_sein_skill__issues.append(f"CMP-sein-04: decay_factor={self.decay_factor_sein} outside [21.0, 99.0]")
        if self.competencies_sein_stage not in CMP_SEARCH_INDEXER_STATES:
            cmp_sein_skill__issues.append(f"CMP-sein-04: invalid stage {self.competencies_sein_stage}")
        return len(cmp_sein_skill__issues) == 0, cmp_sein_skill__issues


class CompetenciesSearchIndexerSkillAnchorProcessor:
    """Full-Text Search Indexer processor for SkillAnchor within Competencies (CMP)."""

    CMP_SKILL_ANCHOR_LIMIT = 99
    CMP_SKILL_ANCHOR_FACTOR = 1.58

    def __init__(self):
        self._cmp_sein_skill__registry: Dict[str, CompetenciesSearchIndexerSkillAnchorRecord] = {}
        self._cmp_sein_skill__audit: List[str] = []

    def upsert_skill_anchor_sein(self, rec_id: str, value: float, stage: str = "MASTERED") -> CompetenciesSearchIndexerSkillAnchorRecord:
        """Create or update SkillAnchor record with decay_factor in search_indexer."""
        cmp_sein_skill__rec = CompetenciesSearchIndexerSkillAnchorRecord(
            skill_anchor_id=rec_id,
            competencies_sein_stage=stage,
            decay_factor_sein=float(value),
        )
        self._cmp_sein_skill__registry[rec_id] = cmp_sein_skill__rec
        self._cmp_sein_skill__audit.append(f"CMP:sein:SkillAnchor:{rec_id}={value:.2f}")
        return cmp_sein_skill__rec

    def audit_skill_anchor_drift(self, cmp_sein_skill__obs: List[float]) -> Dict[str, Any]:
        """Evaluate SkillAnchor threshold drift and integrity digest."""
        cmp_sein_skill__breaches = [x for x in cmp_sein_skill__obs if x < 21.0 or x > 99.0]
        cmp_sein_skill__digest_src = f"CMP:sein:SkillAnchor:{len(cmp_sein_skill__obs)}:{len(cmp_sein_skill__breaches)}"
        cmp_sein_skill__digest = hashlib.sha256(cmp_sein_skill__digest_src.encode("utf-8")).hexdigest()[:16]
        cmp_sein_skill__ratio = round(len(cmp_sein_skill__breaches) / float(len(cmp_sein_skill__obs)), 4) if cmp_sein_skill__obs else 0.0
        return {
            "entity": "SkillAnchor",
            "total": len(cmp_sein_skill__obs),
            "breaches": len(cmp_sein_skill__breaches),
            "breach_ratio": cmp_sein_skill__ratio,
            "digest": cmp_sein_skill__digest,
        }

    def filter_skill_anchor_above_sein(self, min_decay_factor: float = 31.5) -> List[CompetenciesSearchIndexerSkillAnchorRecord]:
        """Return SkillAnchor records in search_indexer where decay_factor_sein >= threshold."""
        return [r for r in self._cmp_sein_skill__registry.values() if r.decay_factor_sein >= min_decay_factor]

    def export_skill_anchor_snapshot_sein(self) -> str:
        """Serialize SkillAnchor search_indexer registry state as JSON snapshot."""
        cmp_sein_skill__rows = [
            {
                "id": r.skill_anchor_id,
                "stage": r.competencies_sein_stage,
                "decay_factor": r.decay_factor_sein,
                "score": r.compute_skill_anchor_score_sein(),
            }
            for r in self._cmp_sein_skill__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "search_indexer", "entity": "SkillAnchor", "rows": cmp_sein_skill__rows}, indent=2)

@dataclass
class CompetenciesSearchIndexerRubricLinkRecord:
    """Full-Text Search Indexer record for RubricLink in Competencies (CMP)."""
    rubric_link_id: str
    competencies_sein_stage: str = "INTRODUCED"
    mastery_level_sein: float = 7.1
    cmp_sein_rubric_tags: List[str] = field(default_factory=lambda: ["CMP", "sein", "rubric_link"])
    cmp_sein_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_sein(self, weight: float = 1.75) -> float:
        """Evaluate sein weighted mastery_level score for RubricLink."""
        cmp_sein_rubric_raw = (self.mastery_level_sein * weight) + 0.1
        cmp_sein_rubric_clamped = max(7.0, min(128.0, cmp_sein_rubric_raw))
        return round(cmp_sein_rubric_clamped, 4)

    def validate_rubric_link_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink search_indexer invariants and mastery_level bounds [7.0, 128.0]."""
        cmp_sein_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            cmp_sein_rubric_issues.append("CMP-sein-05: missing rubric_link_id")
        if self.mastery_level_sein < 7.0 or self.mastery_level_sein > 128.0:
            cmp_sein_rubric_issues.append(f"CMP-sein-05: mastery_level={self.mastery_level_sein} outside [7.0, 128.0]")
        if self.competencies_sein_stage not in CMP_SEARCH_INDEXER_STATES:
            cmp_sein_rubric_issues.append(f"CMP-sein-05: invalid stage {self.competencies_sein_stage}")
        return len(cmp_sein_rubric_issues) == 0, cmp_sein_rubric_issues


class CompetenciesSearchIndexerRubricLinkProcessor:
    """Full-Text Search Indexer processor for RubricLink within Competencies (CMP)."""

    CMP_RUBRIC_LINK_LIMIT = 128
    CMP_RUBRIC_LINK_FACTOR = 1.75

    def __init__(self):
        self._cmp_sein_rubric_registry: Dict[str, CompetenciesSearchIndexerRubricLinkRecord] = {}
        self._cmp_sein_rubric_audit: List[str] = []

    def upsert_rubric_link_sein(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesSearchIndexerRubricLinkRecord:
        """Create or update RubricLink record with mastery_level in search_indexer."""
        cmp_sein_rubric_rec = CompetenciesSearchIndexerRubricLinkRecord(
            rubric_link_id=rec_id,
            competencies_sein_stage=stage,
            mastery_level_sein=float(value),
        )
        self._cmp_sein_rubric_registry[rec_id] = cmp_sein_rubric_rec
        self._cmp_sein_rubric_audit.append(f"CMP:sein:RubricLink:{rec_id}={value:.2f}")
        return cmp_sein_rubric_rec

    def entropy_rubric_link_buckets(self, cmp_sein_rubric_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RubricLink."""
        if not cmp_sein_rubric_points:
            return {"entity": "RubricLink", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cmp_sein_rubric_lo, cmp_sein_rubric_hi = min(cmp_sein_rubric_points), max(cmp_sein_rubric_points)
        cmp_sein_rubric_span = (cmp_sein_rubric_hi - cmp_sein_rubric_lo) or 1.0
        cmp_sein_rubric_hist = [0] * bins
        for cmp_sein_rubric_p in cmp_sein_rubric_points:
            cmp_sein_rubric_bi = min(bins - 1, int(((cmp_sein_rubric_p - cmp_sein_rubric_lo) / cmp_sein_rubric_span) * bins))
            cmp_sein_rubric_hist[cmp_sein_rubric_bi] += 1
        cmp_sein_rubric_tot = float(len(cmp_sein_rubric_points))
        cmp_sein_rubric_ent = -sum((c / cmp_sein_rubric_tot) * math.log2(c / cmp_sein_rubric_tot) for c in cmp_sein_rubric_hist if c > 0)
        return {
            "entity": "RubricLink",
            "bins": cmp_sein_rubric_hist,
            "entropy": round(cmp_sein_rubric_ent, 4),
        }

    def filter_rubric_link_above_sein(self, min_mastery_level: float = 21.0) -> List[CompetenciesSearchIndexerRubricLinkRecord]:
        """Return RubricLink records in search_indexer where mastery_level_sein >= threshold."""
        return [r for r in self._cmp_sein_rubric_registry.values() if r.mastery_level_sein >= min_mastery_level]

    def export_rubric_link_snapshot_sein(self) -> str:
        """Serialize RubricLink search_indexer registry state as JSON snapshot."""
        cmp_sein_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.competencies_sein_stage,
                "mastery_level": r.mastery_level_sein,
                "score": r.compute_rubric_link_score_sein(),
            }
            for r in self._cmp_sein_rubric_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "search_indexer", "entity": "RubricLink", "rows": cmp_sein_rubric_rows}, indent=2)

@dataclass
class CompetenciesSearchIndexerEvidenceArtifactRecord:
    """Full-Text Search Indexer record for EvidenceArtifact in Competencies (CMP)."""
    evidence_artifact_id: str
    competencies_sein_stage: str = "PRACTICED"
    bloom_depth_sein: float = 20.8
    cmp_sein_eviden_tags: List[str] = field(default_factory=lambda: ["CMP", "sein", "evidence_artifact"])
    cmp_sein_eviden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_evidence_artifact_score_sein(self, weight: float = 1.07) -> float:
        """Evaluate sein weighted bloom_depth score for EvidenceArtifact."""
        cmp_sein_eviden_raw = (self.bloom_depth_sein * weight) + 2.8
        cmp_sein_eviden_clamped = max(18.0, min(157.0, cmp_sein_eviden_raw))
        return round(cmp_sein_eviden_clamped, 4)

    def validate_evidence_artifact_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify EvidenceArtifact search_indexer invariants and bloom_depth bounds [18.0, 157.0]."""
        cmp_sein_eviden_issues: List[str] = []
        if not self.evidence_artifact_id:
            cmp_sein_eviden_issues.append("CMP-sein-06: missing evidence_artifact_id")
        if self.bloom_depth_sein < 18.0 or self.bloom_depth_sein > 157.0:
            cmp_sein_eviden_issues.append(f"CMP-sein-06: bloom_depth={self.bloom_depth_sein} outside [18.0, 157.0]")
        if self.competencies_sein_stage not in CMP_SEARCH_INDEXER_STATES:
            cmp_sein_eviden_issues.append(f"CMP-sein-06: invalid stage {self.competencies_sein_stage}")
        return len(cmp_sein_eviden_issues) == 0, cmp_sein_eviden_issues


class CompetenciesSearchIndexerEvidenceArtifactProcessor:
    """Full-Text Search Indexer processor for EvidenceArtifact within Competencies (CMP)."""

    CMP_EVIDENCE_ARTIFACT_LIMIT = 157
    CMP_EVIDENCE_ARTIFACT_FACTOR = 1.07

    def __init__(self):
        self._cmp_sein_eviden_registry: Dict[str, CompetenciesSearchIndexerEvidenceArtifactRecord] = {}
        self._cmp_sein_eviden_audit: List[str] = []

    def upsert_evidence_artifact_sein(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesSearchIndexerEvidenceArtifactRecord:
        """Create or update EvidenceArtifact record with bloom_depth in search_indexer."""
        cmp_sein_eviden_rec = CompetenciesSearchIndexerEvidenceArtifactRecord(
            evidence_artifact_id=rec_id,
            competencies_sein_stage=stage,
            bloom_depth_sein=float(value),
        )
        self._cmp_sein_eviden_registry[rec_id] = cmp_sein_eviden_rec
        self._cmp_sein_eviden_audit.append(f"CMP:sein:EvidenceArtifact:{rec_id}={value:.2f}")
        return cmp_sein_eviden_rec

    def evaluate_evidence_artifact_cohort(self, cmp_sein_eviden_samples: List[float]) -> Dict[str, Any]:
        """Compute EvidenceArtifact cohort dispersion and z-score outlier count."""
        if not cmp_sein_eviden_samples:
            return {"entity": "EvidenceArtifact", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cmp_sein_eviden_scaled = [round((v * self.CMP_EVIDENCE_ARTIFACT_FACTOR) + 2.8, 4) for v in cmp_sein_eviden_samples]
        cmp_sein_eviden_n = len(cmp_sein_eviden_scaled)
        cmp_sein_eviden_mean = sum(cmp_sein_eviden_scaled) / float(cmp_sein_eviden_n)
        cmp_sein_eviden_var = sum((x - cmp_sein_eviden_mean) ** 2 for x in cmp_sein_eviden_scaled) / float(cmp_sein_eviden_n)
        cmp_sein_eviden_std = math.sqrt(cmp_sein_eviden_var) or 1e-6
        cmp_sein_eviden_outliers = sum(1 for x in cmp_sein_eviden_scaled if abs(x - cmp_sein_eviden_mean) > 2.0 * cmp_sein_eviden_std)
        return {
            "entity": "EvidenceArtifact",
            "metric": "bloom_depth",
            "count": cmp_sein_eviden_n,
            "mean": round(cmp_sein_eviden_mean, 4),
            "std_dev": round(cmp_sein_eviden_std, 4),
            "outliers": cmp_sein_eviden_outliers,
        }

    def filter_evidence_artifact_above_sein(self, min_bloom_depth: float = 35.5) -> List[CompetenciesSearchIndexerEvidenceArtifactRecord]:
        """Return EvidenceArtifact records in search_indexer where bloom_depth_sein >= threshold."""
        return [r for r in self._cmp_sein_eviden_registry.values() if r.bloom_depth_sein >= min_bloom_depth]

    def export_evidence_artifact_snapshot_sein(self) -> str:
        """Serialize EvidenceArtifact search_indexer registry state as JSON snapshot."""
        cmp_sein_eviden_rows = [
            {
                "id": r.evidence_artifact_id,
                "stage": r.competencies_sein_stage,
                "bloom_depth": r.bloom_depth_sein,
                "score": r.compute_evidence_artifact_score_sein(),
            }
            for r in self._cmp_sein_eviden_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "search_indexer", "entity": "EvidenceArtifact", "rows": cmp_sein_eviden_rows}, indent=2)
