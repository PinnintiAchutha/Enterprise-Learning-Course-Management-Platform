"""Enterprise LMS Skills: Full-Text Search Indexer.

Domain Code: SKL | Module: skills.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for OntologyNode, TagWeight, and PortfolioClaim.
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

SKL_SEARCH_INDEXER_VERSION = "2.6.6"
SKL_SEARCH_INDEXER_SEED = 436
SKL_SEARCH_INDEXER_STATES = ('TAGGED', 'VERIFIED', 'ENDORSED', 'CERTIFIED')
SKL_SEARCH_INDEXER_METRICS = ('proficiency', 'decay_rate', 'endorse_cnt', 'coverage_pct')


@dataclass
class SkillsSearchIndexerDescriptor:
    """Typed descriptor for Skills OntologyNode (SKL)."""
    skills_uid: str = field(default_factory=lambda: f"SKL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "OntologyNode"
    lifecycle_state: str = "TAGGED"
    proficiency: float = 0.61
    decay_rate: float = 1.8
    endorse_cnt: float = 86.0
    coverage_pct: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["skills", "skl", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_skl(self) -> str:
        """Generate deterministic SHA-256 signature for OntologyNode."""
        raw_str = f"{self.skills_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.proficiency:.4f}|skl_search_indexer_436"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_skl_map(self) -> Dict[str, Any]:
        """Convert OntologyNode descriptor to canonical dictionary."""
        return {
            "skills_uid": self.skills_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "proficiency": self.proficiency,
            "decay_rate": self.decay_rate,
            "endorse_cnt": self.endorse_cnt,
            "coverage_pct": self.coverage_pct,
            "signature": self.signature_skl(),
        }

class SkillsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Skills (SKL)."""

    def __init__(self):
        self._skills_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_skl(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_ontology_node(self, doc_id: str, text: str) -> int:
        """Index OntologyNode document text into inverted postings."""
        tokens = self._tokenize_skl(text)
        self._skills_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_tag_weight(self, query: str, limit: int = 11) -> List[Tuple[str, float]]:
        """Rank matching TagWeight documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_skl(query)
        n_docs = len(self._skills_docs)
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
class SkillsSearchIndexerOntologyNodeRecord:
    """Full-Text Search Indexer record for OntologyNode in Skills (SKL)."""
    ontology_node_id: str
    skills_sein_stage: str = "TAGGED"
    proficiency_sein: float = 15.9
    skl_sein_ontolo_tags: List[str] = field(default_factory=lambda: ["SKL", "sein", "ontology_node"])
    skl_sein_ontolo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ontology_node_score_sein(self, weight: float = 1.11) -> float:
        """Evaluate sein weighted proficiency score for OntologyNode."""
        skl_sein_ontolo_raw = (self.proficiency_sein * weight) + 3.9
        skl_sein_ontolo_clamped = max(12.0, min(186.0, skl_sein_ontolo_raw))
        return round(skl_sein_ontolo_clamped, 4)

    def validate_ontology_node_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify OntologyNode search_indexer invariants and proficiency bounds [12.0, 186.0]."""
        skl_sein_ontolo_issues: List[str] = []
        if not self.ontology_node_id:
            skl_sein_ontolo_issues.append("SKL-sein-01: missing ontology_node_id")
        if self.proficiency_sein < 12.0 or self.proficiency_sein > 186.0:
            skl_sein_ontolo_issues.append(f"SKL-sein-01: proficiency={self.proficiency_sein} outside [12.0, 186.0]")
        if self.skills_sein_stage not in SKL_SEARCH_INDEXER_STATES:
            skl_sein_ontolo_issues.append(f"SKL-sein-01: invalid stage {self.skills_sein_stage}")
        return len(skl_sein_ontolo_issues) == 0, skl_sein_ontolo_issues


class SkillsSearchIndexerOntologyNodeProcessor:
    """Full-Text Search Indexer processor for OntologyNode within Skills (SKL)."""

    SKL_ONTOLOGY_NODE_LIMIT = 186
    SKL_ONTOLOGY_NODE_FACTOR = 1.11

    def __init__(self):
        self._skl_sein_ontolo_registry: Dict[str, SkillsSearchIndexerOntologyNodeRecord] = {}
        self._skl_sein_ontolo_audit: List[str] = []

    def upsert_ontology_node_sein(self, rec_id: str, value: float, stage: str = "TAGGED") -> SkillsSearchIndexerOntologyNodeRecord:
        """Create or update OntologyNode record with proficiency in search_indexer."""
        skl_sein_ontolo_rec = SkillsSearchIndexerOntologyNodeRecord(
            ontology_node_id=rec_id,
            skills_sein_stage=stage,
            proficiency_sein=float(value),
        )
        self._skl_sein_ontolo_registry[rec_id] = skl_sein_ontolo_rec
        self._skl_sein_ontolo_audit.append(f"SKL:sein:OntologyNode:{rec_id}={value:.2f}")
        return skl_sein_ontolo_rec

    def evaluate_ontology_node_cohort(self, skl_sein_ontolo_samples: List[float]) -> Dict[str, Any]:
        """Compute OntologyNode cohort dispersion and z-score outlier count."""
        if not skl_sein_ontolo_samples:
            return {"entity": "OntologyNode", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        skl_sein_ontolo_scaled = [round((v * self.SKL_ONTOLOGY_NODE_FACTOR) + 3.9, 4) for v in skl_sein_ontolo_samples]
        skl_sein_ontolo_n = len(skl_sein_ontolo_scaled)
        skl_sein_ontolo_mean = sum(skl_sein_ontolo_scaled) / float(skl_sein_ontolo_n)
        skl_sein_ontolo_var = sum((x - skl_sein_ontolo_mean) ** 2 for x in skl_sein_ontolo_scaled) / float(skl_sein_ontolo_n)
        skl_sein_ontolo_std = math.sqrt(skl_sein_ontolo_var) or 1e-6
        skl_sein_ontolo_outliers = sum(1 for x in skl_sein_ontolo_scaled if abs(x - skl_sein_ontolo_mean) > 2.0 * skl_sein_ontolo_std)
        return {
            "entity": "OntologyNode",
            "metric": "proficiency",
            "count": skl_sein_ontolo_n,
            "mean": round(skl_sein_ontolo_mean, 4),
            "std_dev": round(skl_sein_ontolo_std, 4),
            "outliers": skl_sein_ontolo_outliers,
        }

    def filter_ontology_node_above_sein(self, min_proficiency: float = 12.0) -> List[SkillsSearchIndexerOntologyNodeRecord]:
        """Return OntologyNode records in search_indexer where proficiency_sein >= threshold."""
        return [r for r in self._skl_sein_ontolo_registry.values() if r.proficiency_sein >= min_proficiency]

    def export_ontology_node_snapshot_sein(self) -> str:
        """Serialize OntologyNode search_indexer registry state as JSON snapshot."""
        skl_sein_ontolo_rows = [
            {
                "id": r.ontology_node_id,
                "stage": r.skills_sein_stage,
                "proficiency": r.proficiency_sein,
                "score": r.compute_ontology_node_score_sein(),
            }
            for r in self._skl_sein_ontolo_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "search_indexer", "entity": "OntologyNode", "rows": skl_sein_ontolo_rows}, indent=2)

@dataclass
class SkillsSearchIndexerTagWeightRecord:
    """Full-Text Search Indexer record for TagWeight in Skills (SKL)."""
    tag_weight_id: str
    skills_sein_stage: str = "VERIFIED"
    decay_rate_sein: float = 23.5
    skl_sein_tag_we_tags: List[str] = field(default_factory=lambda: ["SKL", "sein", "tag_weight"])
    skl_sein_tag_we_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tag_weight_score_sein(self, weight: float = 1.28) -> float:
        """Evaluate sein weighted decay_rate score for TagWeight."""
        skl_sein_tag_we_raw = (self.decay_rate_sein * weight) + 0.5
        skl_sein_tag_we_clamped = max(23.0, min(65.0, skl_sein_tag_we_raw))
        return round(skl_sein_tag_we_clamped, 4)

    def validate_tag_weight_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TagWeight search_indexer invariants and decay_rate bounds [23.0, 65.0]."""
        skl_sein_tag_we_issues: List[str] = []
        if not self.tag_weight_id:
            skl_sein_tag_we_issues.append("SKL-sein-02: missing tag_weight_id")
        if self.decay_rate_sein < 23.0 or self.decay_rate_sein > 65.0:
            skl_sein_tag_we_issues.append(f"SKL-sein-02: decay_rate={self.decay_rate_sein} outside [23.0, 65.0]")
        if self.skills_sein_stage not in SKL_SEARCH_INDEXER_STATES:
            skl_sein_tag_we_issues.append(f"SKL-sein-02: invalid stage {self.skills_sein_stage}")
        return len(skl_sein_tag_we_issues) == 0, skl_sein_tag_we_issues


class SkillsSearchIndexerTagWeightProcessor:
    """Full-Text Search Indexer processor for TagWeight within Skills (SKL)."""

    SKL_TAG_WEIGHT_LIMIT = 65
    SKL_TAG_WEIGHT_FACTOR = 1.28

    def __init__(self):
        self._skl_sein_tag_we_registry: Dict[str, SkillsSearchIndexerTagWeightRecord] = {}
        self._skl_sein_tag_we_audit: List[str] = []

    def upsert_tag_weight_sein(self, rec_id: str, value: float, stage: str = "VERIFIED") -> SkillsSearchIndexerTagWeightRecord:
        """Create or update TagWeight record with decay_rate in search_indexer."""
        skl_sein_tag_we_rec = SkillsSearchIndexerTagWeightRecord(
            tag_weight_id=rec_id,
            skills_sein_stage=stage,
            decay_rate_sein=float(value),
        )
        self._skl_sein_tag_we_registry[rec_id] = skl_sein_tag_we_rec
        self._skl_sein_tag_we_audit.append(f"SKL:sein:TagWeight:{rec_id}={value:.2f}")
        return skl_sein_tag_we_rec

    def smooth_tag_weight_series(self, skl_sein_tag_we_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over TagWeight decay_rate time series."""
        if not skl_sein_tag_we_series:
            return {"entity": "TagWeight", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        skl_sein_tag_we_ema = skl_sein_tag_we_series[0] * self.SKL_TAG_WEIGHT_FACTOR
        skl_sein_tag_we_prev = skl_sein_tag_we_ema
        for skl_sein_tag_we_pt in skl_sein_tag_we_series[1:]:
            skl_sein_tag_we_prev = skl_sein_tag_we_ema
            skl_sein_tag_we_adj = (skl_sein_tag_we_pt * self.SKL_TAG_WEIGHT_FACTOR) + 0.5
            skl_sein_tag_we_ema = (alpha * skl_sein_tag_we_adj) + ((1.0 - alpha) * skl_sein_tag_we_ema)
        return {
            "entity": "TagWeight",
            "metric": "decay_rate",
            "ema": round(skl_sein_tag_we_ema, 4),
            "slope": round(skl_sein_tag_we_ema - skl_sein_tag_we_prev, 4),
        }

    def filter_tag_weight_above_sein(self, min_decay_rate: float = 26.5) -> List[SkillsSearchIndexerTagWeightRecord]:
        """Return TagWeight records in search_indexer where decay_rate_sein >= threshold."""
        return [r for r in self._skl_sein_tag_we_registry.values() if r.decay_rate_sein >= min_decay_rate]

    def export_tag_weight_snapshot_sein(self) -> str:
        """Serialize TagWeight search_indexer registry state as JSON snapshot."""
        skl_sein_tag_we_rows = [
            {
                "id": r.tag_weight_id,
                "stage": r.skills_sein_stage,
                "decay_rate": r.decay_rate_sein,
                "score": r.compute_tag_weight_score_sein(),
            }
            for r in self._skl_sein_tag_we_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "search_indexer", "entity": "TagWeight", "rows": skl_sein_tag_we_rows}, indent=2)

@dataclass
class SkillsSearchIndexerPortfolioClaimRecord:
    """Full-Text Search Indexer record for PortfolioClaim in Skills (SKL)."""
    portfolio_claim_id: str
    skills_sein_stage: str = "ENDORSED"
    endorse_cnt_sein: float = 10.8
    skl_sein_portfo_tags: List[str] = field(default_factory=lambda: ["SKL", "sein", "portfolio_claim"])
    skl_sein_portfo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portfolio_claim_score_sein(self, weight: float = 1.45) -> float:
        """Evaluate sein weighted endorse_cnt score for PortfolioClaim."""
        skl_sein_portfo_raw = (self.endorse_cnt_sein * weight) + 1.8
        skl_sein_portfo_clamped = max(9.0, min(94.0, skl_sein_portfo_raw))
        return round(skl_sein_portfo_clamped, 4)

    def validate_portfolio_claim_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PortfolioClaim search_indexer invariants and endorse_cnt bounds [9.0, 94.0]."""
        skl_sein_portfo_issues: List[str] = []
        if not self.portfolio_claim_id:
            skl_sein_portfo_issues.append("SKL-sein-03: missing portfolio_claim_id")
        if self.endorse_cnt_sein < 9.0 or self.endorse_cnt_sein > 94.0:
            skl_sein_portfo_issues.append(f"SKL-sein-03: endorse_cnt={self.endorse_cnt_sein} outside [9.0, 94.0]")
        if self.skills_sein_stage not in SKL_SEARCH_INDEXER_STATES:
            skl_sein_portfo_issues.append(f"SKL-sein-03: invalid stage {self.skills_sein_stage}")
        return len(skl_sein_portfo_issues) == 0, skl_sein_portfo_issues


class SkillsSearchIndexerPortfolioClaimProcessor:
    """Full-Text Search Indexer processor for PortfolioClaim within Skills (SKL)."""

    SKL_PORTFOLIO_CLAIM_LIMIT = 94
    SKL_PORTFOLIO_CLAIM_FACTOR = 1.45

    def __init__(self):
        self._skl_sein_portfo_registry: Dict[str, SkillsSearchIndexerPortfolioClaimRecord] = {}
        self._skl_sein_portfo_audit: List[str] = []

    def upsert_portfolio_claim_sein(self, rec_id: str, value: float, stage: str = "ENDORSED") -> SkillsSearchIndexerPortfolioClaimRecord:
        """Create or update PortfolioClaim record with endorse_cnt in search_indexer."""
        skl_sein_portfo_rec = SkillsSearchIndexerPortfolioClaimRecord(
            portfolio_claim_id=rec_id,
            skills_sein_stage=stage,
            endorse_cnt_sein=float(value),
        )
        self._skl_sein_portfo_registry[rec_id] = skl_sein_portfo_rec
        self._skl_sein_portfo_audit.append(f"SKL:sein:PortfolioClaim:{rec_id}={value:.2f}")
        return skl_sein_portfo_rec

    def quantiles_portfolio_claim_band(self, skl_sein_portfo_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PortfolioClaim endorse_cnt."""
        if not skl_sein_portfo_values:
            return {"entity": "PortfolioClaim", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        skl_sein_portfo_sorted = sorted(round(v * self.SKL_PORTFOLIO_CLAIM_FACTOR + 1.8, 4) for v in skl_sein_portfo_values)
        skl_sein_portfo_k = len(skl_sein_portfo_sorted) - 1
        skl_sein_portfo_p25 = skl_sein_portfo_sorted[int(0.25 * skl_sein_portfo_k)]
        skl_sein_portfo_p50 = skl_sein_portfo_sorted[int(0.50 * skl_sein_portfo_k)]
        skl_sein_portfo_p90 = skl_sein_portfo_sorted[int(0.90 * skl_sein_portfo_k)]
        return {
            "entity": "PortfolioClaim",
            "metric": "endorse_cnt",
            "p25": skl_sein_portfo_p25,
            "p50": skl_sein_portfo_p50,
            "p90": skl_sein_portfo_p90,
        }

    def filter_portfolio_claim_above_sein(self, min_endorse_cnt: float = 16.0) -> List[SkillsSearchIndexerPortfolioClaimRecord]:
        """Return PortfolioClaim records in search_indexer where endorse_cnt_sein >= threshold."""
        return [r for r in self._skl_sein_portfo_registry.values() if r.endorse_cnt_sein >= min_endorse_cnt]

    def export_portfolio_claim_snapshot_sein(self) -> str:
        """Serialize PortfolioClaim search_indexer registry state as JSON snapshot."""
        skl_sein_portfo_rows = [
            {
                "id": r.portfolio_claim_id,
                "stage": r.skills_sein_stage,
                "endorse_cnt": r.endorse_cnt_sein,
                "score": r.compute_portfolio_claim_score_sein(),
            }
            for r in self._skl_sein_portfo_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "search_indexer", "entity": "PortfolioClaim", "rows": skl_sein_portfo_rows}, indent=2)

@dataclass
class SkillsSearchIndexerGapVectorRecord:
    """Full-Text Search Indexer record for GapVector in Skills (SKL)."""
    gap_vector_id: str
    skills_sein_stage: str = "CERTIFIED"
    coverage_pct_sein: float = 23.1
    skl_sein_gap_ve_tags: List[str] = field(default_factory=lambda: ["SKL", "sein", "gap_vector"])
    skl_sein_gap_ve_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gap_vector_score_sein(self, weight: float = 1.62) -> float:
        """Evaluate sein weighted coverage_pct score for GapVector."""
        skl_sein_gap_ve_raw = (self.coverage_pct_sein * weight) + 3.1
        skl_sein_gap_ve_clamped = max(20.0, min(123.0, skl_sein_gap_ve_raw))
        return round(skl_sein_gap_ve_clamped, 4)

    def validate_gap_vector_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GapVector search_indexer invariants and coverage_pct bounds [20.0, 123.0]."""
        skl_sein_gap_ve_issues: List[str] = []
        if not self.gap_vector_id:
            skl_sein_gap_ve_issues.append("SKL-sein-04: missing gap_vector_id")
        if self.coverage_pct_sein < 20.0 or self.coverage_pct_sein > 123.0:
            skl_sein_gap_ve_issues.append(f"SKL-sein-04: coverage_pct={self.coverage_pct_sein} outside [20.0, 123.0]")
        if self.skills_sein_stage not in SKL_SEARCH_INDEXER_STATES:
            skl_sein_gap_ve_issues.append(f"SKL-sein-04: invalid stage {self.skills_sein_stage}")
        return len(skl_sein_gap_ve_issues) == 0, skl_sein_gap_ve_issues


class SkillsSearchIndexerGapVectorProcessor:
    """Full-Text Search Indexer processor for GapVector within Skills (SKL)."""

    SKL_GAP_VECTOR_LIMIT = 123
    SKL_GAP_VECTOR_FACTOR = 1.62

    def __init__(self):
        self._skl_sein_gap_ve_registry: Dict[str, SkillsSearchIndexerGapVectorRecord] = {}
        self._skl_sein_gap_ve_audit: List[str] = []

    def upsert_gap_vector_sein(self, rec_id: str, value: float, stage: str = "CERTIFIED") -> SkillsSearchIndexerGapVectorRecord:
        """Create or update GapVector record with coverage_pct in search_indexer."""
        skl_sein_gap_ve_rec = SkillsSearchIndexerGapVectorRecord(
            gap_vector_id=rec_id,
            skills_sein_stage=stage,
            coverage_pct_sein=float(value),
        )
        self._skl_sein_gap_ve_registry[rec_id] = skl_sein_gap_ve_rec
        self._skl_sein_gap_ve_audit.append(f"SKL:sein:GapVector:{rec_id}={value:.2f}")
        return skl_sein_gap_ve_rec

    def audit_gap_vector_drift(self, skl_sein_gap_ve_obs: List[float]) -> Dict[str, Any]:
        """Evaluate GapVector threshold drift and integrity digest."""
        skl_sein_gap_ve_breaches = [x for x in skl_sein_gap_ve_obs if x < 20.0 or x > 123.0]
        skl_sein_gap_ve_digest_src = f"SKL:sein:GapVector:{len(skl_sein_gap_ve_obs)}:{len(skl_sein_gap_ve_breaches)}"
        skl_sein_gap_ve_digest = hashlib.sha256(skl_sein_gap_ve_digest_src.encode("utf-8")).hexdigest()[:16]
        skl_sein_gap_ve_ratio = round(len(skl_sein_gap_ve_breaches) / float(len(skl_sein_gap_ve_obs)), 4) if skl_sein_gap_ve_obs else 0.0
        return {
            "entity": "GapVector",
            "total": len(skl_sein_gap_ve_obs),
            "breaches": len(skl_sein_gap_ve_breaches),
            "breach_ratio": skl_sein_gap_ve_ratio,
            "digest": skl_sein_gap_ve_digest,
        }

    def filter_gap_vector_above_sein(self, min_coverage_pct: float = 30.5) -> List[SkillsSearchIndexerGapVectorRecord]:
        """Return GapVector records in search_indexer where coverage_pct_sein >= threshold."""
        return [r for r in self._skl_sein_gap_ve_registry.values() if r.coverage_pct_sein >= min_coverage_pct]

    def export_gap_vector_snapshot_sein(self) -> str:
        """Serialize GapVector search_indexer registry state as JSON snapshot."""
        skl_sein_gap_ve_rows = [
            {
                "id": r.gap_vector_id,
                "stage": r.skills_sein_stage,
                "coverage_pct": r.coverage_pct_sein,
                "score": r.compute_gap_vector_score_sein(),
            }
            for r in self._skl_sein_gap_ve_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "search_indexer", "entity": "GapVector", "rows": skl_sein_gap_ve_rows}, indent=2)

@dataclass
class SkillsSearchIndexerEndorseStampRecord:
    """Full-Text Search Indexer record for EndorseStamp in Skills (SKL)."""
    endorse_stamp_id: str
    skills_sein_stage: str = "TAGGED"
    proficiency_sein: float = 10.4
    skl_sein_endors_tags: List[str] = field(default_factory=lambda: ["SKL", "sein", "endorse_stamp"])
    skl_sein_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_stamp_score_sein(self, weight: float = 1.79) -> float:
        """Evaluate sein weighted proficiency score for EndorseStamp."""
        skl_sein_endors_raw = (self.proficiency_sein * weight) + 4.4
        skl_sein_endors_clamped = max(6.0, min(152.0, skl_sein_endors_raw))
        return round(skl_sein_endors_clamped, 4)

    def validate_endorse_stamp_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify EndorseStamp search_indexer invariants and proficiency bounds [6.0, 152.0]."""
        skl_sein_endors_issues: List[str] = []
        if not self.endorse_stamp_id:
            skl_sein_endors_issues.append("SKL-sein-05: missing endorse_stamp_id")
        if self.proficiency_sein < 6.0 or self.proficiency_sein > 152.0:
            skl_sein_endors_issues.append(f"SKL-sein-05: proficiency={self.proficiency_sein} outside [6.0, 152.0]")
        if self.skills_sein_stage not in SKL_SEARCH_INDEXER_STATES:
            skl_sein_endors_issues.append(f"SKL-sein-05: invalid stage {self.skills_sein_stage}")
        return len(skl_sein_endors_issues) == 0, skl_sein_endors_issues


class SkillsSearchIndexerEndorseStampProcessor:
    """Full-Text Search Indexer processor for EndorseStamp within Skills (SKL)."""

    SKL_ENDORSE_STAMP_LIMIT = 152
    SKL_ENDORSE_STAMP_FACTOR = 1.79

    def __init__(self):
        self._skl_sein_endors_registry: Dict[str, SkillsSearchIndexerEndorseStampRecord] = {}
        self._skl_sein_endors_audit: List[str] = []

    def upsert_endorse_stamp_sein(self, rec_id: str, value: float, stage: str = "TAGGED") -> SkillsSearchIndexerEndorseStampRecord:
        """Create or update EndorseStamp record with proficiency in search_indexer."""
        skl_sein_endors_rec = SkillsSearchIndexerEndorseStampRecord(
            endorse_stamp_id=rec_id,
            skills_sein_stage=stage,
            proficiency_sein=float(value),
        )
        self._skl_sein_endors_registry[rec_id] = skl_sein_endors_rec
        self._skl_sein_endors_audit.append(f"SKL:sein:EndorseStamp:{rec_id}={value:.2f}")
        return skl_sein_endors_rec

    def entropy_endorse_stamp_buckets(self, skl_sein_endors_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for EndorseStamp."""
        if not skl_sein_endors_points:
            return {"entity": "EndorseStamp", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        skl_sein_endors_lo, skl_sein_endors_hi = min(skl_sein_endors_points), max(skl_sein_endors_points)
        skl_sein_endors_span = (skl_sein_endors_hi - skl_sein_endors_lo) or 1.0
        skl_sein_endors_hist = [0] * bins
        for skl_sein_endors_p in skl_sein_endors_points:
            skl_sein_endors_bi = min(bins - 1, int(((skl_sein_endors_p - skl_sein_endors_lo) / skl_sein_endors_span) * bins))
            skl_sein_endors_hist[skl_sein_endors_bi] += 1
        skl_sein_endors_tot = float(len(skl_sein_endors_points))
        skl_sein_endors_ent = -sum((c / skl_sein_endors_tot) * math.log2(c / skl_sein_endors_tot) for c in skl_sein_endors_hist if c > 0)
        return {
            "entity": "EndorseStamp",
            "bins": skl_sein_endors_hist,
            "entropy": round(skl_sein_endors_ent, 4),
        }

    def filter_endorse_stamp_above_sein(self, min_proficiency: float = 20.0) -> List[SkillsSearchIndexerEndorseStampRecord]:
        """Return EndorseStamp records in search_indexer where proficiency_sein >= threshold."""
        return [r for r in self._skl_sein_endors_registry.values() if r.proficiency_sein >= min_proficiency]

    def export_endorse_stamp_snapshot_sein(self) -> str:
        """Serialize EndorseStamp search_indexer registry state as JSON snapshot."""
        skl_sein_endors_rows = [
            {
                "id": r.endorse_stamp_id,
                "stage": r.skills_sein_stage,
                "proficiency": r.proficiency_sein,
                "score": r.compute_endorse_stamp_score_sein(),
            }
            for r in self._skl_sein_endors_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "search_indexer", "entity": "EndorseStamp", "rows": skl_sein_endors_rows}, indent=2)

@dataclass
class SkillsSearchIndexerLevelScaleRecord:
    """Full-Text Search Indexer record for LevelScale in Skills (SKL)."""
    level_scale_id: str
    skills_sein_stage: str = "VERIFIED"
    decay_rate_sein: float = 18.0
    skl_sein_level__tags: List[str] = field(default_factory=lambda: ["SKL", "sein", "level_scale"])
    skl_sein_level__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_level_scale_score_sein(self, weight: float = 1.11) -> float:
        """Evaluate sein weighted decay_rate score for LevelScale."""
        skl_sein_level__raw = (self.decay_rate_sein * weight) + 1.0
        skl_sein_level__clamped = max(17.0, min(181.0, skl_sein_level__raw))
        return round(skl_sein_level__clamped, 4)

    def validate_level_scale_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LevelScale search_indexer invariants and decay_rate bounds [17.0, 181.0]."""
        skl_sein_level__issues: List[str] = []
        if not self.level_scale_id:
            skl_sein_level__issues.append("SKL-sein-06: missing level_scale_id")
        if self.decay_rate_sein < 17.0 or self.decay_rate_sein > 181.0:
            skl_sein_level__issues.append(f"SKL-sein-06: decay_rate={self.decay_rate_sein} outside [17.0, 181.0]")
        if self.skills_sein_stage not in SKL_SEARCH_INDEXER_STATES:
            skl_sein_level__issues.append(f"SKL-sein-06: invalid stage {self.skills_sein_stage}")
        return len(skl_sein_level__issues) == 0, skl_sein_level__issues


class SkillsSearchIndexerLevelScaleProcessor:
    """Full-Text Search Indexer processor for LevelScale within Skills (SKL)."""

    SKL_LEVEL_SCALE_LIMIT = 181
    SKL_LEVEL_SCALE_FACTOR = 1.11

    def __init__(self):
        self._skl_sein_level__registry: Dict[str, SkillsSearchIndexerLevelScaleRecord] = {}
        self._skl_sein_level__audit: List[str] = []

    def upsert_level_scale_sein(self, rec_id: str, value: float, stage: str = "VERIFIED") -> SkillsSearchIndexerLevelScaleRecord:
        """Create or update LevelScale record with decay_rate in search_indexer."""
        skl_sein_level__rec = SkillsSearchIndexerLevelScaleRecord(
            level_scale_id=rec_id,
            skills_sein_stage=stage,
            decay_rate_sein=float(value),
        )
        self._skl_sein_level__registry[rec_id] = skl_sein_level__rec
        self._skl_sein_level__audit.append(f"SKL:sein:LevelScale:{rec_id}={value:.2f}")
        return skl_sein_level__rec

    def evaluate_level_scale_cohort(self, skl_sein_level__samples: List[float]) -> Dict[str, Any]:
        """Compute LevelScale cohort dispersion and z-score outlier count."""
        if not skl_sein_level__samples:
            return {"entity": "LevelScale", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        skl_sein_level__scaled = [round((v * self.SKL_LEVEL_SCALE_FACTOR) + 1.0, 4) for v in skl_sein_level__samples]
        skl_sein_level__n = len(skl_sein_level__scaled)
        skl_sein_level__mean = sum(skl_sein_level__scaled) / float(skl_sein_level__n)
        skl_sein_level__var = sum((x - skl_sein_level__mean) ** 2 for x in skl_sein_level__scaled) / float(skl_sein_level__n)
        skl_sein_level__std = math.sqrt(skl_sein_level__var) or 1e-6
        skl_sein_level__outliers = sum(1 for x in skl_sein_level__scaled if abs(x - skl_sein_level__mean) > 2.0 * skl_sein_level__std)
        return {
            "entity": "LevelScale",
            "metric": "decay_rate",
            "count": skl_sein_level__n,
            "mean": round(skl_sein_level__mean, 4),
            "std_dev": round(skl_sein_level__std, 4),
            "outliers": skl_sein_level__outliers,
        }

    def filter_level_scale_above_sein(self, min_decay_rate: float = 34.5) -> List[SkillsSearchIndexerLevelScaleRecord]:
        """Return LevelScale records in search_indexer where decay_rate_sein >= threshold."""
        return [r for r in self._skl_sein_level__registry.values() if r.decay_rate_sein >= min_decay_rate]

    def export_level_scale_snapshot_sein(self) -> str:
        """Serialize LevelScale search_indexer registry state as JSON snapshot."""
        skl_sein_level__rows = [
            {
                "id": r.level_scale_id,
                "stage": r.skills_sein_stage,
                "decay_rate": r.decay_rate_sein,
                "score": r.compute_level_scale_score_sein(),
            }
            for r in self._skl_sein_level__registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "search_indexer", "entity": "LevelScale", "rows": skl_sein_level__rows}, indent=2)
