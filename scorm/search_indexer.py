"""Enterprise LMS Scorm: Full-Text Search Indexer.

Domain Code: SCM | Module: scorm.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for ScoManifest, CmiDataTree, and SequencingRule.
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

SCM_SEARCH_INDEXER_VERSION = "2.6.6"
SCM_SEARCH_INDEXER_SEED = 416
SCM_SEARCH_INDEXER_STATES = ('INITIALIZED', 'BROWSED', 'COMPLETED', 'TERMINATED')
SCM_SEARCH_INDEXER_METRICS = ('session_sec', 'scaled_score', 'cmi_writes', 'rollup_weight')


@dataclass
class ScormSearchIndexerDescriptor:
    """Typed descriptor for Scorm ScoManifest (SCM)."""
    scorm_uid: str = field(default_factory=lambda: f"SCM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScoManifest"
    lifecycle_state: str = "INITIALIZED"
    session_sec: float = 0.41
    scaled_score: float = 2.3
    cmi_writes: float = 66.0
    rollup_weight: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["scorm", "scm", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_scm(self) -> str:
        """Generate deterministic SHA-256 signature for ScoManifest."""
        raw_str = f"{self.scorm_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.session_sec:.4f}|scm_search_indexer_416"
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

class ScormSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Scorm (SCM)."""

    def __init__(self):
        self._scorm_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_scm(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_sco_manifest(self, doc_id: str, text: str) -> int:
        """Index ScoManifest document text into inverted postings."""
        tokens = self._tokenize_scm(text)
        self._scorm_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_cmi_data_tree(self, query: str, limit: int = 21) -> List[Tuple[str, float]]:
        """Rank matching CmiDataTree documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_scm(query)
        n_docs = len(self._scorm_docs)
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
class ScormSearchIndexerScoManifestRecord:
    """Full-Text Search Indexer record for ScoManifest in Scorm (SCM)."""
    sco_manifest_id: str
    scorm_sein_stage: str = "INITIALIZED"
    session_sec_sein: float = 19.6
    scm_sein_sco_ma_tags: List[str] = field(default_factory=lambda: ["SCM", "sein", "sco_manifest"])
    scm_sein_sco_ma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sco_manifest_score_sein(self, weight: float = 1.76) -> float:
        """Evaluate sein weighted session_sec score for ScoManifest."""
        scm_sein_sco_ma_raw = (self.session_sec_sein * weight) + 2.6
        scm_sein_sco_ma_clamped = max(17.0, min(166.0, scm_sein_sco_ma_raw))
        return round(scm_sein_sco_ma_clamped, 4)

    def validate_sco_manifest_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ScoManifest search_indexer invariants and session_sec bounds [17.0, 166.0]."""
        scm_sein_sco_ma_issues: List[str] = []
        if not self.sco_manifest_id:
            scm_sein_sco_ma_issues.append("SCM-sein-01: missing sco_manifest_id")
        if self.session_sec_sein < 17.0 or self.session_sec_sein > 166.0:
            scm_sein_sco_ma_issues.append(f"SCM-sein-01: session_sec={self.session_sec_sein} outside [17.0, 166.0]")
        if self.scorm_sein_stage not in SCM_SEARCH_INDEXER_STATES:
            scm_sein_sco_ma_issues.append(f"SCM-sein-01: invalid stage {self.scorm_sein_stage}")
        return len(scm_sein_sco_ma_issues) == 0, scm_sein_sco_ma_issues


class ScormSearchIndexerScoManifestProcessor:
    """Full-Text Search Indexer processor for ScoManifest within Scorm (SCM)."""

    SCM_SCO_MANIFEST_LIMIT = 166
    SCM_SCO_MANIFEST_FACTOR = 1.76

    def __init__(self):
        self._scm_sein_sco_ma_registry: Dict[str, ScormSearchIndexerScoManifestRecord] = {}
        self._scm_sein_sco_ma_audit: List[str] = []

    def upsert_sco_manifest_sein(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormSearchIndexerScoManifestRecord:
        """Create or update ScoManifest record with session_sec in search_indexer."""
        scm_sein_sco_ma_rec = ScormSearchIndexerScoManifestRecord(
            sco_manifest_id=rec_id,
            scorm_sein_stage=stage,
            session_sec_sein=float(value),
        )
        self._scm_sein_sco_ma_registry[rec_id] = scm_sein_sco_ma_rec
        self._scm_sein_sco_ma_audit.append(f"SCM:sein:ScoManifest:{rec_id}={value:.2f}")
        return scm_sein_sco_ma_rec

    def evaluate_sco_manifest_cohort(self, scm_sein_sco_ma_samples: List[float]) -> Dict[str, Any]:
        """Compute ScoManifest cohort dispersion and z-score outlier count."""
        if not scm_sein_sco_ma_samples:
            return {"entity": "ScoManifest", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        scm_sein_sco_ma_scaled = [round((v * self.SCM_SCO_MANIFEST_FACTOR) + 2.6, 4) for v in scm_sein_sco_ma_samples]
        scm_sein_sco_ma_n = len(scm_sein_sco_ma_scaled)
        scm_sein_sco_ma_mean = sum(scm_sein_sco_ma_scaled) / float(scm_sein_sco_ma_n)
        scm_sein_sco_ma_var = sum((x - scm_sein_sco_ma_mean) ** 2 for x in scm_sein_sco_ma_scaled) / float(scm_sein_sco_ma_n)
        scm_sein_sco_ma_std = math.sqrt(scm_sein_sco_ma_var) or 1e-6
        scm_sein_sco_ma_outliers = sum(1 for x in scm_sein_sco_ma_scaled if abs(x - scm_sein_sco_ma_mean) > 2.0 * scm_sein_sco_ma_std)
        return {
            "entity": "ScoManifest",
            "metric": "session_sec",
            "count": scm_sein_sco_ma_n,
            "mean": round(scm_sein_sco_ma_mean, 4),
            "std_dev": round(scm_sein_sco_ma_std, 4),
            "outliers": scm_sein_sco_ma_outliers,
        }

    def filter_sco_manifest_above_sein(self, min_session_sec: float = 17.0) -> List[ScormSearchIndexerScoManifestRecord]:
        """Return ScoManifest records in search_indexer where session_sec_sein >= threshold."""
        return [r for r in self._scm_sein_sco_ma_registry.values() if r.session_sec_sein >= min_session_sec]

    def export_sco_manifest_snapshot_sein(self) -> str:
        """Serialize ScoManifest search_indexer registry state as JSON snapshot."""
        scm_sein_sco_ma_rows = [
            {
                "id": r.sco_manifest_id,
                "stage": r.scorm_sein_stage,
                "session_sec": r.session_sec_sein,
                "score": r.compute_sco_manifest_score_sein(),
            }
            for r in self._scm_sein_sco_ma_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "search_indexer", "entity": "ScoManifest", "rows": scm_sein_sco_ma_rows}, indent=2)

@dataclass
class ScormSearchIndexerCmiDataTreeRecord:
    """Full-Text Search Indexer record for CmiDataTree in Scorm (SCM)."""
    cmi_data_tree_id: str
    scorm_sein_stage: str = "BROWSED"
    scaled_score_sein: float = 4.9
    scm_sein_cmi_da_tags: List[str] = field(default_factory=lambda: ["SCM", "sein", "cmi_data_tree"])
    scm_sein_cmi_da_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cmi_data_tree_score_sein(self, weight: float = 1.08) -> float:
        """Evaluate sein weighted scaled_score score for CmiDataTree."""
        scm_sein_cmi_da_raw = (self.scaled_score_sein * weight) + 1.9
        scm_sein_cmi_da_clamped = max(3.0, min(195.0, scm_sein_cmi_da_raw))
        return round(scm_sein_cmi_da_clamped, 4)

    def validate_cmi_data_tree_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CmiDataTree search_indexer invariants and scaled_score bounds [3.0, 195.0]."""
        scm_sein_cmi_da_issues: List[str] = []
        if not self.cmi_data_tree_id:
            scm_sein_cmi_da_issues.append("SCM-sein-02: missing cmi_data_tree_id")
        if self.scaled_score_sein < 3.0 or self.scaled_score_sein > 195.0:
            scm_sein_cmi_da_issues.append(f"SCM-sein-02: scaled_score={self.scaled_score_sein} outside [3.0, 195.0]")
        if self.scorm_sein_stage not in SCM_SEARCH_INDEXER_STATES:
            scm_sein_cmi_da_issues.append(f"SCM-sein-02: invalid stage {self.scorm_sein_stage}")
        return len(scm_sein_cmi_da_issues) == 0, scm_sein_cmi_da_issues


class ScormSearchIndexerCmiDataTreeProcessor:
    """Full-Text Search Indexer processor for CmiDataTree within Scorm (SCM)."""

    SCM_CMI_DATA_TREE_LIMIT = 195
    SCM_CMI_DATA_TREE_FACTOR = 1.08

    def __init__(self):
        self._scm_sein_cmi_da_registry: Dict[str, ScormSearchIndexerCmiDataTreeRecord] = {}
        self._scm_sein_cmi_da_audit: List[str] = []

    def upsert_cmi_data_tree_sein(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormSearchIndexerCmiDataTreeRecord:
        """Create or update CmiDataTree record with scaled_score in search_indexer."""
        scm_sein_cmi_da_rec = ScormSearchIndexerCmiDataTreeRecord(
            cmi_data_tree_id=rec_id,
            scorm_sein_stage=stage,
            scaled_score_sein=float(value),
        )
        self._scm_sein_cmi_da_registry[rec_id] = scm_sein_cmi_da_rec
        self._scm_sein_cmi_da_audit.append(f"SCM:sein:CmiDataTree:{rec_id}={value:.2f}")
        return scm_sein_cmi_da_rec

    def smooth_cmi_data_tree_series(self, scm_sein_cmi_da_series: List[float], alpha: float = 0.72) -> Dict[str, Any]:
        """Apply exponential smoothing over CmiDataTree scaled_score time series."""
        if not scm_sein_cmi_da_series:
            return {"entity": "CmiDataTree", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        scm_sein_cmi_da_ema = scm_sein_cmi_da_series[0] * self.SCM_CMI_DATA_TREE_FACTOR
        scm_sein_cmi_da_prev = scm_sein_cmi_da_ema
        for scm_sein_cmi_da_pt in scm_sein_cmi_da_series[1:]:
            scm_sein_cmi_da_prev = scm_sein_cmi_da_ema
            scm_sein_cmi_da_adj = (scm_sein_cmi_da_pt * self.SCM_CMI_DATA_TREE_FACTOR) + 1.9
            scm_sein_cmi_da_ema = (alpha * scm_sein_cmi_da_adj) + ((1.0 - alpha) * scm_sein_cmi_da_ema)
        return {
            "entity": "CmiDataTree",
            "metric": "scaled_score",
            "ema": round(scm_sein_cmi_da_ema, 4),
            "slope": round(scm_sein_cmi_da_ema - scm_sein_cmi_da_prev, 4),
        }

    def filter_cmi_data_tree_above_sein(self, min_scaled_score: float = 6.5) -> List[ScormSearchIndexerCmiDataTreeRecord]:
        """Return CmiDataTree records in search_indexer where scaled_score_sein >= threshold."""
        return [r for r in self._scm_sein_cmi_da_registry.values() if r.scaled_score_sein >= min_scaled_score]

    def export_cmi_data_tree_snapshot_sein(self) -> str:
        """Serialize CmiDataTree search_indexer registry state as JSON snapshot."""
        scm_sein_cmi_da_rows = [
            {
                "id": r.cmi_data_tree_id,
                "stage": r.scorm_sein_stage,
                "scaled_score": r.scaled_score_sein,
                "score": r.compute_cmi_data_tree_score_sein(),
            }
            for r in self._scm_sein_cmi_da_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "search_indexer", "entity": "CmiDataTree", "rows": scm_sein_cmi_da_rows}, indent=2)

@dataclass
class ScormSearchIndexerSequencingRuleRecord:
    """Full-Text Search Indexer record for SequencingRule in Scorm (SCM)."""
    sequencing_rule_id: str
    scorm_sein_stage: str = "COMPLETED"
    cmi_writes_sein: float = 15.2
    scm_sein_sequen_tags: List[str] = field(default_factory=lambda: ["SCM", "sein", "sequencing_rule"])
    scm_sein_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequencing_rule_score_sein(self, weight: float = 1.25) -> float:
        """Evaluate sein weighted cmi_writes score for SequencingRule."""
        scm_sein_sequen_raw = (self.cmi_writes_sein * weight) + 1.2
        scm_sein_sequen_clamped = max(14.0, min(74.0, scm_sein_sequen_raw))
        return round(scm_sein_sequen_clamped, 4)

    def validate_sequencing_rule_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SequencingRule search_indexer invariants and cmi_writes bounds [14.0, 74.0]."""
        scm_sein_sequen_issues: List[str] = []
        if not self.sequencing_rule_id:
            scm_sein_sequen_issues.append("SCM-sein-03: missing sequencing_rule_id")
        if self.cmi_writes_sein < 14.0 or self.cmi_writes_sein > 74.0:
            scm_sein_sequen_issues.append(f"SCM-sein-03: cmi_writes={self.cmi_writes_sein} outside [14.0, 74.0]")
        if self.scorm_sein_stage not in SCM_SEARCH_INDEXER_STATES:
            scm_sein_sequen_issues.append(f"SCM-sein-03: invalid stage {self.scorm_sein_stage}")
        return len(scm_sein_sequen_issues) == 0, scm_sein_sequen_issues


class ScormSearchIndexerSequencingRuleProcessor:
    """Full-Text Search Indexer processor for SequencingRule within Scorm (SCM)."""

    SCM_SEQUENCING_RULE_LIMIT = 74
    SCM_SEQUENCING_RULE_FACTOR = 1.25

    def __init__(self):
        self._scm_sein_sequen_registry: Dict[str, ScormSearchIndexerSequencingRuleRecord] = {}
        self._scm_sein_sequen_audit: List[str] = []

    def upsert_sequencing_rule_sein(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ScormSearchIndexerSequencingRuleRecord:
        """Create or update SequencingRule record with cmi_writes in search_indexer."""
        scm_sein_sequen_rec = ScormSearchIndexerSequencingRuleRecord(
            sequencing_rule_id=rec_id,
            scorm_sein_stage=stage,
            cmi_writes_sein=float(value),
        )
        self._scm_sein_sequen_registry[rec_id] = scm_sein_sequen_rec
        self._scm_sein_sequen_audit.append(f"SCM:sein:SequencingRule:{rec_id}={value:.2f}")
        return scm_sein_sequen_rec

    def quantiles_sequencing_rule_band(self, scm_sein_sequen_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SequencingRule cmi_writes."""
        if not scm_sein_sequen_values:
            return {"entity": "SequencingRule", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        scm_sein_sequen_sorted = sorted(round(v * self.SCM_SEQUENCING_RULE_FACTOR + 1.2, 4) for v in scm_sein_sequen_values)
        scm_sein_sequen_k = len(scm_sein_sequen_sorted) - 1
        scm_sein_sequen_p25 = scm_sein_sequen_sorted[int(0.25 * scm_sein_sequen_k)]
        scm_sein_sequen_p50 = scm_sein_sequen_sorted[int(0.50 * scm_sein_sequen_k)]
        scm_sein_sequen_p90 = scm_sein_sequen_sorted[int(0.90 * scm_sein_sequen_k)]
        return {
            "entity": "SequencingRule",
            "metric": "cmi_writes",
            "p25": scm_sein_sequen_p25,
            "p50": scm_sein_sequen_p50,
            "p90": scm_sein_sequen_p90,
        }

    def filter_sequencing_rule_above_sein(self, min_cmi_writes: float = 21.0) -> List[ScormSearchIndexerSequencingRuleRecord]:
        """Return SequencingRule records in search_indexer where cmi_writes_sein >= threshold."""
        return [r for r in self._scm_sein_sequen_registry.values() if r.cmi_writes_sein >= min_cmi_writes]

    def export_sequencing_rule_snapshot_sein(self) -> str:
        """Serialize SequencingRule search_indexer registry state as JSON snapshot."""
        scm_sein_sequen_rows = [
            {
                "id": r.sequencing_rule_id,
                "stage": r.scorm_sein_stage,
                "cmi_writes": r.cmi_writes_sein,
                "score": r.compute_sequencing_rule_score_sein(),
            }
            for r in self._scm_sein_sequen_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "search_indexer", "entity": "SequencingRule", "rows": scm_sein_sequen_rows}, indent=2)

@dataclass
class ScormSearchIndexerRollupClauseRecord:
    """Full-Text Search Indexer record for RollupClause in Scorm (SCM)."""
    rollup_clause_id: str
    scorm_sein_stage: str = "TERMINATED"
    rollup_weight_sein: float = 25.5
    scm_sein_rollup_tags: List[str] = field(default_factory=lambda: ["SCM", "sein", "rollup_clause"])
    scm_sein_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_clause_score_sein(self, weight: float = 1.42) -> float:
        """Evaluate sein weighted rollup_weight score for RollupClause."""
        scm_sein_rollup_raw = (self.rollup_weight_sein * weight) + 0.5
        scm_sein_rollup_clamped = max(25.0, min(103.0, scm_sein_rollup_raw))
        return round(scm_sein_rollup_clamped, 4)

    def validate_rollup_clause_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RollupClause search_indexer invariants and rollup_weight bounds [25.0, 103.0]."""
        scm_sein_rollup_issues: List[str] = []
        if not self.rollup_clause_id:
            scm_sein_rollup_issues.append("SCM-sein-04: missing rollup_clause_id")
        if self.rollup_weight_sein < 25.0 or self.rollup_weight_sein > 103.0:
            scm_sein_rollup_issues.append(f"SCM-sein-04: rollup_weight={self.rollup_weight_sein} outside [25.0, 103.0]")
        if self.scorm_sein_stage not in SCM_SEARCH_INDEXER_STATES:
            scm_sein_rollup_issues.append(f"SCM-sein-04: invalid stage {self.scorm_sein_stage}")
        return len(scm_sein_rollup_issues) == 0, scm_sein_rollup_issues


class ScormSearchIndexerRollupClauseProcessor:
    """Full-Text Search Indexer processor for RollupClause within Scorm (SCM)."""

    SCM_ROLLUP_CLAUSE_LIMIT = 103
    SCM_ROLLUP_CLAUSE_FACTOR = 1.42

    def __init__(self):
        self._scm_sein_rollup_registry: Dict[str, ScormSearchIndexerRollupClauseRecord] = {}
        self._scm_sein_rollup_audit: List[str] = []

    def upsert_rollup_clause_sein(self, rec_id: str, value: float, stage: str = "TERMINATED") -> ScormSearchIndexerRollupClauseRecord:
        """Create or update RollupClause record with rollup_weight in search_indexer."""
        scm_sein_rollup_rec = ScormSearchIndexerRollupClauseRecord(
            rollup_clause_id=rec_id,
            scorm_sein_stage=stage,
            rollup_weight_sein=float(value),
        )
        self._scm_sein_rollup_registry[rec_id] = scm_sein_rollup_rec
        self._scm_sein_rollup_audit.append(f"SCM:sein:RollupClause:{rec_id}={value:.2f}")
        return scm_sein_rollup_rec

    def audit_rollup_clause_drift(self, scm_sein_rollup_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RollupClause threshold drift and integrity digest."""
        scm_sein_rollup_breaches = [x for x in scm_sein_rollup_obs if x < 25.0 or x > 103.0]
        scm_sein_rollup_digest_src = f"SCM:sein:RollupClause:{len(scm_sein_rollup_obs)}:{len(scm_sein_rollup_breaches)}"
        scm_sein_rollup_digest = hashlib.sha256(scm_sein_rollup_digest_src.encode("utf-8")).hexdigest()[:16]
        scm_sein_rollup_ratio = round(len(scm_sein_rollup_breaches) / float(len(scm_sein_rollup_obs)), 4) if scm_sein_rollup_obs else 0.0
        return {
            "entity": "RollupClause",
            "total": len(scm_sein_rollup_obs),
            "breaches": len(scm_sein_rollup_breaches),
            "breach_ratio": scm_sein_rollup_ratio,
            "digest": scm_sein_rollup_digest,
        }

    def filter_rollup_clause_above_sein(self, min_rollup_weight: float = 35.5) -> List[ScormSearchIndexerRollupClauseRecord]:
        """Return RollupClause records in search_indexer where rollup_weight_sein >= threshold."""
        return [r for r in self._scm_sein_rollup_registry.values() if r.rollup_weight_sein >= min_rollup_weight]

    def export_rollup_clause_snapshot_sein(self) -> str:
        """Serialize RollupClause search_indexer registry state as JSON snapshot."""
        scm_sein_rollup_rows = [
            {
                "id": r.rollup_clause_id,
                "stage": r.scorm_sein_stage,
                "rollup_weight": r.rollup_weight_sein,
                "score": r.compute_rollup_clause_score_sein(),
            }
            for r in self._scm_sein_rollup_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "search_indexer", "entity": "RollupClause", "rows": scm_sein_rollup_rows}, indent=2)

@dataclass
class ScormSearchIndexerRteSessionRecord:
    """Full-Text Search Indexer record for RteSession in Scorm (SCM)."""
    rte_session_id: str
    scorm_sein_stage: str = "INITIALIZED"
    session_sec_sein: float = 15.5
    scm_sein_rte_se_tags: List[str] = field(default_factory=lambda: ["SCM", "sein", "rte_session"])
    scm_sein_rte_se_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rte_session_score_sein(self, weight: float = 1.59) -> float:
        """Evaluate sein weighted session_sec score for RteSession."""
        scm_sein_rte_se_raw = (self.session_sec_sein * weight) + 4.5
        scm_sein_rte_se_clamped = max(11.0, min(132.0, scm_sein_rte_se_raw))
        return round(scm_sein_rte_se_clamped, 4)

    def validate_rte_session_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RteSession search_indexer invariants and session_sec bounds [11.0, 132.0]."""
        scm_sein_rte_se_issues: List[str] = []
        if not self.rte_session_id:
            scm_sein_rte_se_issues.append("SCM-sein-05: missing rte_session_id")
        if self.session_sec_sein < 11.0 or self.session_sec_sein > 132.0:
            scm_sein_rte_se_issues.append(f"SCM-sein-05: session_sec={self.session_sec_sein} outside [11.0, 132.0]")
        if self.scorm_sein_stage not in SCM_SEARCH_INDEXER_STATES:
            scm_sein_rte_se_issues.append(f"SCM-sein-05: invalid stage {self.scorm_sein_stage}")
        return len(scm_sein_rte_se_issues) == 0, scm_sein_rte_se_issues


class ScormSearchIndexerRteSessionProcessor:
    """Full-Text Search Indexer processor for RteSession within Scorm (SCM)."""

    SCM_RTE_SESSION_LIMIT = 132
    SCM_RTE_SESSION_FACTOR = 1.59

    def __init__(self):
        self._scm_sein_rte_se_registry: Dict[str, ScormSearchIndexerRteSessionRecord] = {}
        self._scm_sein_rte_se_audit: List[str] = []

    def upsert_rte_session_sein(self, rec_id: str, value: float, stage: str = "INITIALIZED") -> ScormSearchIndexerRteSessionRecord:
        """Create or update RteSession record with session_sec in search_indexer."""
        scm_sein_rte_se_rec = ScormSearchIndexerRteSessionRecord(
            rte_session_id=rec_id,
            scorm_sein_stage=stage,
            session_sec_sein=float(value),
        )
        self._scm_sein_rte_se_registry[rec_id] = scm_sein_rte_se_rec
        self._scm_sein_rte_se_audit.append(f"SCM:sein:RteSession:{rec_id}={value:.2f}")
        return scm_sein_rte_se_rec

    def entropy_rte_session_buckets(self, scm_sein_rte_se_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RteSession."""
        if not scm_sein_rte_se_points:
            return {"entity": "RteSession", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        scm_sein_rte_se_lo, scm_sein_rte_se_hi = min(scm_sein_rte_se_points), max(scm_sein_rte_se_points)
        scm_sein_rte_se_span = (scm_sein_rte_se_hi - scm_sein_rte_se_lo) or 1.0
        scm_sein_rte_se_hist = [0] * bins
        for scm_sein_rte_se_p in scm_sein_rte_se_points:
            scm_sein_rte_se_bi = min(bins - 1, int(((scm_sein_rte_se_p - scm_sein_rte_se_lo) / scm_sein_rte_se_span) * bins))
            scm_sein_rte_se_hist[scm_sein_rte_se_bi] += 1
        scm_sein_rte_se_tot = float(len(scm_sein_rte_se_points))
        scm_sein_rte_se_ent = -sum((c / scm_sein_rte_se_tot) * math.log2(c / scm_sein_rte_se_tot) for c in scm_sein_rte_se_hist if c > 0)
        return {
            "entity": "RteSession",
            "bins": scm_sein_rte_se_hist,
            "entropy": round(scm_sein_rte_se_ent, 4),
        }

    def filter_rte_session_above_sein(self, min_session_sec: float = 25.0) -> List[ScormSearchIndexerRteSessionRecord]:
        """Return RteSession records in search_indexer where session_sec_sein >= threshold."""
        return [r for r in self._scm_sein_rte_se_registry.values() if r.session_sec_sein >= min_session_sec]

    def export_rte_session_snapshot_sein(self) -> str:
        """Serialize RteSession search_indexer registry state as JSON snapshot."""
        scm_sein_rte_se_rows = [
            {
                "id": r.rte_session_id,
                "stage": r.scorm_sein_stage,
                "session_sec": r.session_sec_sein,
                "score": r.compute_rte_session_score_sein(),
            }
            for r in self._scm_sein_rte_se_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "search_indexer", "entity": "RteSession", "rows": scm_sein_rte_se_rows}, indent=2)

@dataclass
class ScormSearchIndexerObjectiveMapRecord:
    """Full-Text Search Indexer record for ObjectiveMap in Scorm (SCM)."""
    objective_map_id: str
    scorm_sein_stage: str = "BROWSED"
    scaled_score_sein: float = 25.8
    scm_sein_object_tags: List[str] = field(default_factory=lambda: ["SCM", "sein", "objective_map"])
    scm_sein_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_sein(self, weight: float = 1.76) -> float:
        """Evaluate sein weighted scaled_score score for ObjectiveMap."""
        scm_sein_object_raw = (self.scaled_score_sein * weight) + 3.8
        scm_sein_object_clamped = max(22.0, min(161.0, scm_sein_object_raw))
        return round(scm_sein_object_clamped, 4)

    def validate_objective_map_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap search_indexer invariants and scaled_score bounds [22.0, 161.0]."""
        scm_sein_object_issues: List[str] = []
        if not self.objective_map_id:
            scm_sein_object_issues.append("SCM-sein-06: missing objective_map_id")
        if self.scaled_score_sein < 22.0 or self.scaled_score_sein > 161.0:
            scm_sein_object_issues.append(f"SCM-sein-06: scaled_score={self.scaled_score_sein} outside [22.0, 161.0]")
        if self.scorm_sein_stage not in SCM_SEARCH_INDEXER_STATES:
            scm_sein_object_issues.append(f"SCM-sein-06: invalid stage {self.scorm_sein_stage}")
        return len(scm_sein_object_issues) == 0, scm_sein_object_issues


class ScormSearchIndexerObjectiveMapProcessor:
    """Full-Text Search Indexer processor for ObjectiveMap within Scorm (SCM)."""

    SCM_OBJECTIVE_MAP_LIMIT = 161
    SCM_OBJECTIVE_MAP_FACTOR = 1.76

    def __init__(self):
        self._scm_sein_object_registry: Dict[str, ScormSearchIndexerObjectiveMapRecord] = {}
        self._scm_sein_object_audit: List[str] = []

    def upsert_objective_map_sein(self, rec_id: str, value: float, stage: str = "BROWSED") -> ScormSearchIndexerObjectiveMapRecord:
        """Create or update ObjectiveMap record with scaled_score in search_indexer."""
        scm_sein_object_rec = ScormSearchIndexerObjectiveMapRecord(
            objective_map_id=rec_id,
            scorm_sein_stage=stage,
            scaled_score_sein=float(value),
        )
        self._scm_sein_object_registry[rec_id] = scm_sein_object_rec
        self._scm_sein_object_audit.append(f"SCM:sein:ObjectiveMap:{rec_id}={value:.2f}")
        return scm_sein_object_rec

    def evaluate_objective_map_cohort(self, scm_sein_object_samples: List[float]) -> Dict[str, Any]:
        """Compute ObjectiveMap cohort dispersion and z-score outlier count."""
        if not scm_sein_object_samples:
            return {"entity": "ObjectiveMap", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        scm_sein_object_scaled = [round((v * self.SCM_OBJECTIVE_MAP_FACTOR) + 3.8, 4) for v in scm_sein_object_samples]
        scm_sein_object_n = len(scm_sein_object_scaled)
        scm_sein_object_mean = sum(scm_sein_object_scaled) / float(scm_sein_object_n)
        scm_sein_object_var = sum((x - scm_sein_object_mean) ** 2 for x in scm_sein_object_scaled) / float(scm_sein_object_n)
        scm_sein_object_std = math.sqrt(scm_sein_object_var) or 1e-6
        scm_sein_object_outliers = sum(1 for x in scm_sein_object_scaled if abs(x - scm_sein_object_mean) > 2.0 * scm_sein_object_std)
        return {
            "entity": "ObjectiveMap",
            "metric": "scaled_score",
            "count": scm_sein_object_n,
            "mean": round(scm_sein_object_mean, 4),
            "std_dev": round(scm_sein_object_std, 4),
            "outliers": scm_sein_object_outliers,
        }

    def filter_objective_map_above_sein(self, min_scaled_score: float = 39.5) -> List[ScormSearchIndexerObjectiveMapRecord]:
        """Return ObjectiveMap records in search_indexer where scaled_score_sein >= threshold."""
        return [r for r in self._scm_sein_object_registry.values() if r.scaled_score_sein >= min_scaled_score]

    def export_objective_map_snapshot_sein(self) -> str:
        """Serialize ObjectiveMap search_indexer registry state as JSON snapshot."""
        scm_sein_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.scorm_sein_stage,
                "scaled_score": r.scaled_score_sein,
                "score": r.compute_objective_map_score_sein(),
            }
            for r in self._scm_sein_object_registry.values()
        ]
        return json.dumps({"domain": "scorm", "module": "search_indexer", "entity": "ObjectiveMap", "rows": scm_sein_object_rows}, indent=2)
