"""Enterprise LMS Reports: Full-Text Search Indexer.

Domain Code: RPS | Module: reports.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for AccreditationPack, CohortSummary, and GradeHistogram.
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

RPS_SEARCH_INDEXER_VERSION = "2.6.8"
RPS_SEARCH_INDEXER_SEED = 388
RPS_SEARCH_INDEXER_STATES = ('COMPILED', 'REVIEWED', 'SIGNED', 'DISTRIBUTED')
RPS_SEARCH_INDEXER_METRICS = ('cohort_mean', 'percentile_90', 'variance_val', 'page_count')


@dataclass
class ReportsSearchIndexerDescriptor:
    """Typed descriptor for Reports AccreditationPack (RPS)."""
    reports_uid: str = field(default_factory=lambda: f"RPS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccreditationPack"
    lifecycle_state: str = "COMPILED"
    cohort_mean: float = 0.63
    percentile_90: float = 2.4
    variance_val: float = 38.0
    page_count: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["reports", "rps", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rps(self) -> str:
        """Generate deterministic SHA-256 signature for AccreditationPack."""
        raw_str = f"{self.reports_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cohort_mean:.4f}|rps_search_indexer_388"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_rps_map(self) -> Dict[str, Any]:
        """Convert AccreditationPack descriptor to canonical dictionary."""
        return {
            "reports_uid": self.reports_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "cohort_mean": self.cohort_mean,
            "percentile_90": self.percentile_90,
            "variance_val": self.variance_val,
            "page_count": self.page_count,
            "signature": self.signature_rps(),
        }

class ReportsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Reports (RPS)."""

    def __init__(self):
        self._reports_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_rps(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_accreditation_pack(self, doc_id: str, text: str) -> int:
        """Index AccreditationPack document text into inverted postings."""
        tokens = self._tokenize_rps(text)
        self._reports_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_cohort_summary(self, query: str, limit: int = 23) -> List[Tuple[str, float]]:
        """Rank matching CohortSummary documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_rps(query)
        n_docs = len(self._reports_docs)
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
class ReportsSearchIndexerAccreditationPackRecord:
    """Full-Text Search Indexer record for AccreditationPack in Reports (RPS)."""
    accreditation_pack_id: str
    reports_sein_stage: str = "COMPILED"
    cohort_mean_sein: float = 17.6
    rps_sein_accred_tags: List[str] = field(default_factory=lambda: ["RPS", "sein", "accreditation_pack"])
    rps_sein_accred_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_accreditation_pack_score_sein(self, weight: float = 1.48) -> float:
        """Evaluate sein weighted cohort_mean score for AccreditationPack."""
        rps_sein_accred_raw = (self.cohort_mean_sein * weight) + 3.6
        rps_sein_accred_clamped = max(14.0, min(138.0, rps_sein_accred_raw))
        return round(rps_sein_accred_clamped, 4)

    def validate_accreditation_pack_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AccreditationPack search_indexer invariants and cohort_mean bounds [14.0, 138.0]."""
        rps_sein_accred_issues: List[str] = []
        if not self.accreditation_pack_id:
            rps_sein_accred_issues.append("RPS-sein-01: missing accreditation_pack_id")
        if self.cohort_mean_sein < 14.0 or self.cohort_mean_sein > 138.0:
            rps_sein_accred_issues.append(f"RPS-sein-01: cohort_mean={self.cohort_mean_sein} outside [14.0, 138.0]")
        if self.reports_sein_stage not in RPS_SEARCH_INDEXER_STATES:
            rps_sein_accred_issues.append(f"RPS-sein-01: invalid stage {self.reports_sein_stage}")
        return len(rps_sein_accred_issues) == 0, rps_sein_accred_issues


class ReportsSearchIndexerAccreditationPackProcessor:
    """Full-Text Search Indexer processor for AccreditationPack within Reports (RPS)."""

    RPS_ACCREDITATION_PACK_LIMIT = 138
    RPS_ACCREDITATION_PACK_FACTOR = 1.48

    def __init__(self):
        self._rps_sein_accred_registry: Dict[str, ReportsSearchIndexerAccreditationPackRecord] = {}
        self._rps_sein_accred_audit: List[str] = []

    def upsert_accreditation_pack_sein(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsSearchIndexerAccreditationPackRecord:
        """Create or update AccreditationPack record with cohort_mean in search_indexer."""
        rps_sein_accred_rec = ReportsSearchIndexerAccreditationPackRecord(
            accreditation_pack_id=rec_id,
            reports_sein_stage=stage,
            cohort_mean_sein=float(value),
        )
        self._rps_sein_accred_registry[rec_id] = rps_sein_accred_rec
        self._rps_sein_accred_audit.append(f"RPS:sein:AccreditationPack:{rec_id}={value:.2f}")
        return rps_sein_accred_rec

    def evaluate_accreditation_pack_cohort(self, rps_sein_accred_samples: List[float]) -> Dict[str, Any]:
        """Compute AccreditationPack cohort dispersion and z-score outlier count."""
        if not rps_sein_accred_samples:
            return {"entity": "AccreditationPack", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        rps_sein_accred_scaled = [round((v * self.RPS_ACCREDITATION_PACK_FACTOR) + 3.6, 4) for v in rps_sein_accred_samples]
        rps_sein_accred_n = len(rps_sein_accred_scaled)
        rps_sein_accred_mean = sum(rps_sein_accred_scaled) / float(rps_sein_accred_n)
        rps_sein_accred_var = sum((x - rps_sein_accred_mean) ** 2 for x in rps_sein_accred_scaled) / float(rps_sein_accred_n)
        rps_sein_accred_std = math.sqrt(rps_sein_accred_var) or 1e-6
        rps_sein_accred_outliers = sum(1 for x in rps_sein_accred_scaled if abs(x - rps_sein_accred_mean) > 2.0 * rps_sein_accred_std)
        return {
            "entity": "AccreditationPack",
            "metric": "cohort_mean",
            "count": rps_sein_accred_n,
            "mean": round(rps_sein_accred_mean, 4),
            "std_dev": round(rps_sein_accred_std, 4),
            "outliers": rps_sein_accred_outliers,
        }

    def filter_accreditation_pack_above_sein(self, min_cohort_mean: float = 14.0) -> List[ReportsSearchIndexerAccreditationPackRecord]:
        """Return AccreditationPack records in search_indexer where cohort_mean_sein >= threshold."""
        return [r for r in self._rps_sein_accred_registry.values() if r.cohort_mean_sein >= min_cohort_mean]

    def export_accreditation_pack_snapshot_sein(self) -> str:
        """Serialize AccreditationPack search_indexer registry state as JSON snapshot."""
        rps_sein_accred_rows = [
            {
                "id": r.accreditation_pack_id,
                "stage": r.reports_sein_stage,
                "cohort_mean": r.cohort_mean_sein,
                "score": r.compute_accreditation_pack_score_sein(),
            }
            for r in self._rps_sein_accred_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "search_indexer", "entity": "AccreditationPack", "rows": rps_sein_accred_rows}, indent=2)

@dataclass
class ReportsSearchIndexerCohortSummaryRecord:
    """Full-Text Search Indexer record for CohortSummary in Reports (RPS)."""
    cohort_summary_id: str
    reports_sein_stage: str = "REVIEWED"
    percentile_90_sein: float = 25.1
    rps_sein_cohort_tags: List[str] = field(default_factory=lambda: ["RPS", "sein", "cohort_summary"])
    rps_sein_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_summary_score_sein(self, weight: float = 1.65) -> float:
        """Evaluate sein weighted percentile_90 score for CohortSummary."""
        rps_sein_cohort_raw = (self.percentile_90_sein * weight) + 0.1
        rps_sein_cohort_clamped = max(25.0, min(167.0, rps_sein_cohort_raw))
        return round(rps_sein_cohort_clamped, 4)

    def validate_cohort_summary_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CohortSummary search_indexer invariants and percentile_90 bounds [25.0, 167.0]."""
        rps_sein_cohort_issues: List[str] = []
        if not self.cohort_summary_id:
            rps_sein_cohort_issues.append("RPS-sein-02: missing cohort_summary_id")
        if self.percentile_90_sein < 25.0 or self.percentile_90_sein > 167.0:
            rps_sein_cohort_issues.append(f"RPS-sein-02: percentile_90={self.percentile_90_sein} outside [25.0, 167.0]")
        if self.reports_sein_stage not in RPS_SEARCH_INDEXER_STATES:
            rps_sein_cohort_issues.append(f"RPS-sein-02: invalid stage {self.reports_sein_stage}")
        return len(rps_sein_cohort_issues) == 0, rps_sein_cohort_issues


class ReportsSearchIndexerCohortSummaryProcessor:
    """Full-Text Search Indexer processor for CohortSummary within Reports (RPS)."""

    RPS_COHORT_SUMMARY_LIMIT = 167
    RPS_COHORT_SUMMARY_FACTOR = 1.65

    def __init__(self):
        self._rps_sein_cohort_registry: Dict[str, ReportsSearchIndexerCohortSummaryRecord] = {}
        self._rps_sein_cohort_audit: List[str] = []

    def upsert_cohort_summary_sein(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsSearchIndexerCohortSummaryRecord:
        """Create or update CohortSummary record with percentile_90 in search_indexer."""
        rps_sein_cohort_rec = ReportsSearchIndexerCohortSummaryRecord(
            cohort_summary_id=rec_id,
            reports_sein_stage=stage,
            percentile_90_sein=float(value),
        )
        self._rps_sein_cohort_registry[rec_id] = rps_sein_cohort_rec
        self._rps_sein_cohort_audit.append(f"RPS:sein:CohortSummary:{rec_id}={value:.2f}")
        return rps_sein_cohort_rec

    def smooth_cohort_summary_series(self, rps_sein_cohort_series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over CohortSummary percentile_90 time series."""
        if not rps_sein_cohort_series:
            return {"entity": "CohortSummary", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        rps_sein_cohort_ema = rps_sein_cohort_series[0] * self.RPS_COHORT_SUMMARY_FACTOR
        rps_sein_cohort_prev = rps_sein_cohort_ema
        for rps_sein_cohort_pt in rps_sein_cohort_series[1:]:
            rps_sein_cohort_prev = rps_sein_cohort_ema
            rps_sein_cohort_adj = (rps_sein_cohort_pt * self.RPS_COHORT_SUMMARY_FACTOR) + 0.1
            rps_sein_cohort_ema = (alpha * rps_sein_cohort_adj) + ((1.0 - alpha) * rps_sein_cohort_ema)
        return {
            "entity": "CohortSummary",
            "metric": "percentile_90",
            "ema": round(rps_sein_cohort_ema, 4),
            "slope": round(rps_sein_cohort_ema - rps_sein_cohort_prev, 4),
        }

    def filter_cohort_summary_above_sein(self, min_percentile_90: float = 28.5) -> List[ReportsSearchIndexerCohortSummaryRecord]:
        """Return CohortSummary records in search_indexer where percentile_90_sein >= threshold."""
        return [r for r in self._rps_sein_cohort_registry.values() if r.percentile_90_sein >= min_percentile_90]

    def export_cohort_summary_snapshot_sein(self) -> str:
        """Serialize CohortSummary search_indexer registry state as JSON snapshot."""
        rps_sein_cohort_rows = [
            {
                "id": r.cohort_summary_id,
                "stage": r.reports_sein_stage,
                "percentile_90": r.percentile_90_sein,
                "score": r.compute_cohort_summary_score_sein(),
            }
            for r in self._rps_sein_cohort_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "search_indexer", "entity": "CohortSummary", "rows": rps_sein_cohort_rows}, indent=2)

@dataclass
class ReportsSearchIndexerGradeHistogramRecord:
    """Full-Text Search Indexer record for GradeHistogram in Reports (RPS)."""
    grade_histogram_id: str
    reports_sein_stage: str = "SIGNED"
    variance_val_sein: float = 12.3
    rps_sein_grade__tags: List[str] = field(default_factory=lambda: ["RPS", "sein", "grade_histogram"])
    rps_sein_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_histogram_score_sein(self, weight: float = 1.82) -> float:
        """Evaluate sein weighted variance_val score for GradeHistogram."""
        rps_sein_grade__raw = (self.variance_val_sein * weight) + 1.3
        rps_sein_grade__clamped = max(11.0, min(196.0, rps_sein_grade__raw))
        return round(rps_sein_grade__clamped, 4)

    def validate_grade_histogram_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GradeHistogram search_indexer invariants and variance_val bounds [11.0, 196.0]."""
        rps_sein_grade__issues: List[str] = []
        if not self.grade_histogram_id:
            rps_sein_grade__issues.append("RPS-sein-03: missing grade_histogram_id")
        if self.variance_val_sein < 11.0 or self.variance_val_sein > 196.0:
            rps_sein_grade__issues.append(f"RPS-sein-03: variance_val={self.variance_val_sein} outside [11.0, 196.0]")
        if self.reports_sein_stage not in RPS_SEARCH_INDEXER_STATES:
            rps_sein_grade__issues.append(f"RPS-sein-03: invalid stage {self.reports_sein_stage}")
        return len(rps_sein_grade__issues) == 0, rps_sein_grade__issues


class ReportsSearchIndexerGradeHistogramProcessor:
    """Full-Text Search Indexer processor for GradeHistogram within Reports (RPS)."""

    RPS_GRADE_HISTOGRAM_LIMIT = 196
    RPS_GRADE_HISTOGRAM_FACTOR = 1.82

    def __init__(self):
        self._rps_sein_grade__registry: Dict[str, ReportsSearchIndexerGradeHistogramRecord] = {}
        self._rps_sein_grade__audit: List[str] = []

    def upsert_grade_histogram_sein(self, rec_id: str, value: float, stage: str = "SIGNED") -> ReportsSearchIndexerGradeHistogramRecord:
        """Create or update GradeHistogram record with variance_val in search_indexer."""
        rps_sein_grade__rec = ReportsSearchIndexerGradeHistogramRecord(
            grade_histogram_id=rec_id,
            reports_sein_stage=stage,
            variance_val_sein=float(value),
        )
        self._rps_sein_grade__registry[rec_id] = rps_sein_grade__rec
        self._rps_sein_grade__audit.append(f"RPS:sein:GradeHistogram:{rec_id}={value:.2f}")
        return rps_sein_grade__rec

    def quantiles_grade_histogram_band(self, rps_sein_grade__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for GradeHistogram variance_val."""
        if not rps_sein_grade__values:
            return {"entity": "GradeHistogram", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_sein_grade__sorted = sorted(round(v * self.RPS_GRADE_HISTOGRAM_FACTOR + 1.3, 4) for v in rps_sein_grade__values)
        rps_sein_grade__k = len(rps_sein_grade__sorted) - 1
        rps_sein_grade__p25 = rps_sein_grade__sorted[int(0.25 * rps_sein_grade__k)]
        rps_sein_grade__p50 = rps_sein_grade__sorted[int(0.50 * rps_sein_grade__k)]
        rps_sein_grade__p90 = rps_sein_grade__sorted[int(0.90 * rps_sein_grade__k)]
        return {
            "entity": "GradeHistogram",
            "metric": "variance_val",
            "p25": rps_sein_grade__p25,
            "p50": rps_sein_grade__p50,
            "p90": rps_sein_grade__p90,
        }

    def filter_grade_histogram_above_sein(self, min_variance_val: float = 18.0) -> List[ReportsSearchIndexerGradeHistogramRecord]:
        """Return GradeHistogram records in search_indexer where variance_val_sein >= threshold."""
        return [r for r in self._rps_sein_grade__registry.values() if r.variance_val_sein >= min_variance_val]

    def export_grade_histogram_snapshot_sein(self) -> str:
        """Serialize GradeHistogram search_indexer registry state as JSON snapshot."""
        rps_sein_grade__rows = [
            {
                "id": r.grade_histogram_id,
                "stage": r.reports_sein_stage,
                "variance_val": r.variance_val_sein,
                "score": r.compute_grade_histogram_score_sein(),
            }
            for r in self._rps_sein_grade__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "search_indexer", "entity": "GradeHistogram", "rows": rps_sein_grade__rows}, indent=2)

@dataclass
class ReportsSearchIndexerAuditDigestRecord:
    """Full-Text Search Indexer record for AuditDigest in Reports (RPS)."""
    audit_digest_id: str
    reports_sein_stage: str = "DISTRIBUTED"
    page_count_sein: float = 24.5
    rps_sein_audit__tags: List[str] = field(default_factory=lambda: ["RPS", "sein", "audit_digest"])
    rps_sein_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_digest_score_sein(self, weight: float = 1.14) -> float:
        """Evaluate sein weighted page_count score for AuditDigest."""
        rps_sein_audit__raw = (self.page_count_sein * weight) + 2.5
        rps_sein_audit__clamped = max(22.0, min(75.0, rps_sein_audit__raw))
        return round(rps_sein_audit__clamped, 4)

    def validate_audit_digest_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AuditDigest search_indexer invariants and page_count bounds [22.0, 75.0]."""
        rps_sein_audit__issues: List[str] = []
        if not self.audit_digest_id:
            rps_sein_audit__issues.append("RPS-sein-04: missing audit_digest_id")
        if self.page_count_sein < 22.0 or self.page_count_sein > 75.0:
            rps_sein_audit__issues.append(f"RPS-sein-04: page_count={self.page_count_sein} outside [22.0, 75.0]")
        if self.reports_sein_stage not in RPS_SEARCH_INDEXER_STATES:
            rps_sein_audit__issues.append(f"RPS-sein-04: invalid stage {self.reports_sein_stage}")
        return len(rps_sein_audit__issues) == 0, rps_sein_audit__issues


class ReportsSearchIndexerAuditDigestProcessor:
    """Full-Text Search Indexer processor for AuditDigest within Reports (RPS)."""

    RPS_AUDIT_DIGEST_LIMIT = 75
    RPS_AUDIT_DIGEST_FACTOR = 1.14

    def __init__(self):
        self._rps_sein_audit__registry: Dict[str, ReportsSearchIndexerAuditDigestRecord] = {}
        self._rps_sein_audit__audit: List[str] = []

    def upsert_audit_digest_sein(self, rec_id: str, value: float, stage: str = "DISTRIBUTED") -> ReportsSearchIndexerAuditDigestRecord:
        """Create or update AuditDigest record with page_count in search_indexer."""
        rps_sein_audit__rec = ReportsSearchIndexerAuditDigestRecord(
            audit_digest_id=rec_id,
            reports_sein_stage=stage,
            page_count_sein=float(value),
        )
        self._rps_sein_audit__registry[rec_id] = rps_sein_audit__rec
        self._rps_sein_audit__audit.append(f"RPS:sein:AuditDigest:{rec_id}={value:.2f}")
        return rps_sein_audit__rec

    def audit_audit_digest_drift(self, rps_sein_audit__obs: List[float]) -> Dict[str, Any]:
        """Evaluate AuditDigest threshold drift and integrity digest."""
        rps_sein_audit__breaches = [x for x in rps_sein_audit__obs if x < 22.0 or x > 75.0]
        rps_sein_audit__digest_src = f"RPS:sein:AuditDigest:{len(rps_sein_audit__obs)}:{len(rps_sein_audit__breaches)}"
        rps_sein_audit__digest = hashlib.sha256(rps_sein_audit__digest_src.encode("utf-8")).hexdigest()[:16]
        rps_sein_audit__ratio = round(len(rps_sein_audit__breaches) / float(len(rps_sein_audit__obs)), 4) if rps_sein_audit__obs else 0.0
        return {
            "entity": "AuditDigest",
            "total": len(rps_sein_audit__obs),
            "breaches": len(rps_sein_audit__breaches),
            "breach_ratio": rps_sein_audit__ratio,
            "digest": rps_sein_audit__digest,
        }

    def filter_audit_digest_above_sein(self, min_page_count: float = 32.5) -> List[ReportsSearchIndexerAuditDigestRecord]:
        """Return AuditDigest records in search_indexer where page_count_sein >= threshold."""
        return [r for r in self._rps_sein_audit__registry.values() if r.page_count_sein >= min_page_count]

    def export_audit_digest_snapshot_sein(self) -> str:
        """Serialize AuditDigest search_indexer registry state as JSON snapshot."""
        rps_sein_audit__rows = [
            {
                "id": r.audit_digest_id,
                "stage": r.reports_sein_stage,
                "page_count": r.page_count_sein,
                "score": r.compute_audit_digest_score_sein(),
            }
            for r in self._rps_sein_audit__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "search_indexer", "entity": "AuditDigest", "rows": rps_sein_audit__rows}, indent=2)

@dataclass
class ReportsSearchIndexerDeanBriefingRecord:
    """Full-Text Search Indexer record for DeanBriefing in Reports (RPS)."""
    dean_briefing_id: str
    reports_sein_stage: str = "COMPILED"
    cohort_mean_sein: float = 11.7
    rps_sein_dean_b_tags: List[str] = field(default_factory=lambda: ["RPS", "sein", "dean_briefing"])
    rps_sein_dean_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dean_briefing_score_sein(self, weight: float = 1.31) -> float:
        """Evaluate sein weighted cohort_mean score for DeanBriefing."""
        rps_sein_dean_b_raw = (self.cohort_mean_sein * weight) + 3.7
        rps_sein_dean_b_clamped = max(8.0, min(104.0, rps_sein_dean_b_raw))
        return round(rps_sein_dean_b_clamped, 4)

    def validate_dean_briefing_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DeanBriefing search_indexer invariants and cohort_mean bounds [8.0, 104.0]."""
        rps_sein_dean_b_issues: List[str] = []
        if not self.dean_briefing_id:
            rps_sein_dean_b_issues.append("RPS-sein-05: missing dean_briefing_id")
        if self.cohort_mean_sein < 8.0 or self.cohort_mean_sein > 104.0:
            rps_sein_dean_b_issues.append(f"RPS-sein-05: cohort_mean={self.cohort_mean_sein} outside [8.0, 104.0]")
        if self.reports_sein_stage not in RPS_SEARCH_INDEXER_STATES:
            rps_sein_dean_b_issues.append(f"RPS-sein-05: invalid stage {self.reports_sein_stage}")
        return len(rps_sein_dean_b_issues) == 0, rps_sein_dean_b_issues


class ReportsSearchIndexerDeanBriefingProcessor:
    """Full-Text Search Indexer processor for DeanBriefing within Reports (RPS)."""

    RPS_DEAN_BRIEFING_LIMIT = 104
    RPS_DEAN_BRIEFING_FACTOR = 1.31

    def __init__(self):
        self._rps_sein_dean_b_registry: Dict[str, ReportsSearchIndexerDeanBriefingRecord] = {}
        self._rps_sein_dean_b_audit: List[str] = []

    def upsert_dean_briefing_sein(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsSearchIndexerDeanBriefingRecord:
        """Create or update DeanBriefing record with cohort_mean in search_indexer."""
        rps_sein_dean_b_rec = ReportsSearchIndexerDeanBriefingRecord(
            dean_briefing_id=rec_id,
            reports_sein_stage=stage,
            cohort_mean_sein=float(value),
        )
        self._rps_sein_dean_b_registry[rec_id] = rps_sein_dean_b_rec
        self._rps_sein_dean_b_audit.append(f"RPS:sein:DeanBriefing:{rec_id}={value:.2f}")
        return rps_sein_dean_b_rec

    def entropy_dean_briefing_buckets(self, rps_sein_dean_b_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for DeanBriefing."""
        if not rps_sein_dean_b_points:
            return {"entity": "DeanBriefing", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        rps_sein_dean_b_lo, rps_sein_dean_b_hi = min(rps_sein_dean_b_points), max(rps_sein_dean_b_points)
        rps_sein_dean_b_span = (rps_sein_dean_b_hi - rps_sein_dean_b_lo) or 1.0
        rps_sein_dean_b_hist = [0] * bins
        for rps_sein_dean_b_p in rps_sein_dean_b_points:
            rps_sein_dean_b_bi = min(bins - 1, int(((rps_sein_dean_b_p - rps_sein_dean_b_lo) / rps_sein_dean_b_span) * bins))
            rps_sein_dean_b_hist[rps_sein_dean_b_bi] += 1
        rps_sein_dean_b_tot = float(len(rps_sein_dean_b_points))
        rps_sein_dean_b_ent = -sum((c / rps_sein_dean_b_tot) * math.log2(c / rps_sein_dean_b_tot) for c in rps_sein_dean_b_hist if c > 0)
        return {
            "entity": "DeanBriefing",
            "bins": rps_sein_dean_b_hist,
            "entropy": round(rps_sein_dean_b_ent, 4),
        }

    def filter_dean_briefing_above_sein(self, min_cohort_mean: float = 22.0) -> List[ReportsSearchIndexerDeanBriefingRecord]:
        """Return DeanBriefing records in search_indexer where cohort_mean_sein >= threshold."""
        return [r for r in self._rps_sein_dean_b_registry.values() if r.cohort_mean_sein >= min_cohort_mean]

    def export_dean_briefing_snapshot_sein(self) -> str:
        """Serialize DeanBriefing search_indexer registry state as JSON snapshot."""
        rps_sein_dean_b_rows = [
            {
                "id": r.dean_briefing_id,
                "stage": r.reports_sein_stage,
                "cohort_mean": r.cohort_mean_sein,
                "score": r.compute_dean_briefing_score_sein(),
            }
            for r in self._rps_sein_dean_b_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "search_indexer", "entity": "DeanBriefing", "rows": rps_sein_dean_b_rows}, indent=2)

@dataclass
class ReportsSearchIndexerExportManifestRecord:
    """Full-Text Search Indexer record for ExportManifest in Reports (RPS)."""
    export_manifest_id: str
    reports_sein_stage: str = "REVIEWED"
    percentile_90_sein: float = 19.2
    rps_sein_export_tags: List[str] = field(default_factory=lambda: ["RPS", "sein", "export_manifest"])
    rps_sein_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_manifest_score_sein(self, weight: float = 1.48) -> float:
        """Evaluate sein weighted percentile_90 score for ExportManifest."""
        rps_sein_export_raw = (self.percentile_90_sein * weight) + 0.2
        rps_sein_export_clamped = max(19.0, min(133.0, rps_sein_export_raw))
        return round(rps_sein_export_clamped, 4)

    def validate_export_manifest_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExportManifest search_indexer invariants and percentile_90 bounds [19.0, 133.0]."""
        rps_sein_export_issues: List[str] = []
        if not self.export_manifest_id:
            rps_sein_export_issues.append("RPS-sein-06: missing export_manifest_id")
        if self.percentile_90_sein < 19.0 or self.percentile_90_sein > 133.0:
            rps_sein_export_issues.append(f"RPS-sein-06: percentile_90={self.percentile_90_sein} outside [19.0, 133.0]")
        if self.reports_sein_stage not in RPS_SEARCH_INDEXER_STATES:
            rps_sein_export_issues.append(f"RPS-sein-06: invalid stage {self.reports_sein_stage}")
        return len(rps_sein_export_issues) == 0, rps_sein_export_issues


class ReportsSearchIndexerExportManifestProcessor:
    """Full-Text Search Indexer processor for ExportManifest within Reports (RPS)."""

    RPS_EXPORT_MANIFEST_LIMIT = 133
    RPS_EXPORT_MANIFEST_FACTOR = 1.48

    def __init__(self):
        self._rps_sein_export_registry: Dict[str, ReportsSearchIndexerExportManifestRecord] = {}
        self._rps_sein_export_audit: List[str] = []

    def upsert_export_manifest_sein(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsSearchIndexerExportManifestRecord:
        """Create or update ExportManifest record with percentile_90 in search_indexer."""
        rps_sein_export_rec = ReportsSearchIndexerExportManifestRecord(
            export_manifest_id=rec_id,
            reports_sein_stage=stage,
            percentile_90_sein=float(value),
        )
        self._rps_sein_export_registry[rec_id] = rps_sein_export_rec
        self._rps_sein_export_audit.append(f"RPS:sein:ExportManifest:{rec_id}={value:.2f}")
        return rps_sein_export_rec

    def evaluate_export_manifest_cohort(self, rps_sein_export_samples: List[float]) -> Dict[str, Any]:
        """Compute ExportManifest cohort dispersion and z-score outlier count."""
        if not rps_sein_export_samples:
            return {"entity": "ExportManifest", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        rps_sein_export_scaled = [round((v * self.RPS_EXPORT_MANIFEST_FACTOR) + 0.2, 4) for v in rps_sein_export_samples]
        rps_sein_export_n = len(rps_sein_export_scaled)
        rps_sein_export_mean = sum(rps_sein_export_scaled) / float(rps_sein_export_n)
        rps_sein_export_var = sum((x - rps_sein_export_mean) ** 2 for x in rps_sein_export_scaled) / float(rps_sein_export_n)
        rps_sein_export_std = math.sqrt(rps_sein_export_var) or 1e-6
        rps_sein_export_outliers = sum(1 for x in rps_sein_export_scaled if abs(x - rps_sein_export_mean) > 2.0 * rps_sein_export_std)
        return {
            "entity": "ExportManifest",
            "metric": "percentile_90",
            "count": rps_sein_export_n,
            "mean": round(rps_sein_export_mean, 4),
            "std_dev": round(rps_sein_export_std, 4),
            "outliers": rps_sein_export_outliers,
        }

    def filter_export_manifest_above_sein(self, min_percentile_90: float = 36.5) -> List[ReportsSearchIndexerExportManifestRecord]:
        """Return ExportManifest records in search_indexer where percentile_90_sein >= threshold."""
        return [r for r in self._rps_sein_export_registry.values() if r.percentile_90_sein >= min_percentile_90]

    def export_export_manifest_snapshot_sein(self) -> str:
        """Serialize ExportManifest search_indexer registry state as JSON snapshot."""
        rps_sein_export_rows = [
            {
                "id": r.export_manifest_id,
                "stage": r.reports_sein_stage,
                "percentile_90": r.percentile_90_sein,
                "score": r.compute_export_manifest_score_sein(),
            }
            for r in self._rps_sein_export_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "search_indexer", "entity": "ExportManifest", "rows": rps_sein_export_rows}, indent=2)
