"""Enterprise LMS Reports: Cryptographic Audit Recorder.

Domain Code: RPS | Module: reports.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for AccreditationPack, CohortSummary, and GradeHistogram.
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

RPS_AUDIT_RECORDER_VERSION = "2.6.9"
RPS_AUDIT_RECORDER_SEED = 339
RPS_AUDIT_RECORDER_STATES = ('COMPILED', 'REVIEWED', 'SIGNED', 'DISTRIBUTED')
RPS_AUDIT_RECORDER_METRICS = ('cohort_mean', 'percentile_90', 'variance_val', 'page_count')


@dataclass
class ReportsAuditRecorderDescriptor:
    """Typed descriptor for Reports AccreditationPack (RPS)."""
    reports_uid: str = field(default_factory=lambda: f"RPS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccreditationPack"
    lifecycle_state: str = "COMPILED"
    cohort_mean: float = 0.64
    percentile_90: float = 1.45
    variance_val: float = 79.0
    page_count: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["reports", "rps", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rps(self) -> str:
        """Generate deterministic SHA-256 signature for AccreditationPack."""
        raw_str = f"{self.reports_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cohort_mean:.4f}|rps_audit_recorder_339"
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

class ReportsAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Reports (RPS)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"rps_audit_recorder_339_genesis").hexdigest()
        self._reports_blocks: List[Dict[str, Any]] = []

    def append_accreditation_pack_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable AccreditationPack audit block linked to previous SHA-256 digest."""
        prev = self._reports_blocks[-1]["block_hash"] if self._reports_blocks else self._genesis
        seq = len(self._reports_blocks) + 1
        body = {
            "seq": seq,
            "domain": "reports",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._reports_blocks.append(body)
        return body

    def verify_cohort_summary_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full CohortSummary ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._reports_blocks):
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
class ReportsAuditRecorderAccreditationPackRecord:
    """Cryptographic Audit Recorder record for AccreditationPack in Reports (RPS)."""
    accreditation_pack_id: str
    reports_aure_stage: str = "COMPILED"
    cohort_mean_aure: float = 18.0
    rps_aure_accred_tags: List[str] = field(default_factory=lambda: ["RPS", "aure", "accreditation_pack"])
    rps_aure_accred_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_accreditation_pack_score_aure(self, weight: float = 1.84) -> float:
        """Evaluate aure weighted cohort_mean score for AccreditationPack."""
        rps_aure_accred_raw = (self.cohort_mean_aure * weight) + 3.0
        rps_aure_accred_clamped = max(15.0, min(89.0, rps_aure_accred_raw))
        return round(rps_aure_accred_clamped, 4)

    def validate_accreditation_pack_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AccreditationPack audit_recorder invariants and cohort_mean bounds [15.0, 89.0]."""
        rps_aure_accred_issues: List[str] = []
        if not self.accreditation_pack_id:
            rps_aure_accred_issues.append("RPS-aure-01: missing accreditation_pack_id")
        if self.cohort_mean_aure < 15.0 or self.cohort_mean_aure > 89.0:
            rps_aure_accred_issues.append(f"RPS-aure-01: cohort_mean={self.cohort_mean_aure} outside [15.0, 89.0]")
        if self.reports_aure_stage not in RPS_AUDIT_RECORDER_STATES:
            rps_aure_accred_issues.append(f"RPS-aure-01: invalid stage {self.reports_aure_stage}")
        return len(rps_aure_accred_issues) == 0, rps_aure_accred_issues


class ReportsAuditRecorderAccreditationPackProcessor:
    """Cryptographic Audit Recorder processor for AccreditationPack within Reports (RPS)."""

    RPS_ACCREDITATION_PACK_LIMIT = 89
    RPS_ACCREDITATION_PACK_FACTOR = 1.84

    def __init__(self):
        self._rps_aure_accred_registry: Dict[str, ReportsAuditRecorderAccreditationPackRecord] = {}
        self._rps_aure_accred_audit: List[str] = []

    def upsert_accreditation_pack_aure(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsAuditRecorderAccreditationPackRecord:
        """Create or update AccreditationPack record with cohort_mean in audit_recorder."""
        rps_aure_accred_rec = ReportsAuditRecorderAccreditationPackRecord(
            accreditation_pack_id=rec_id,
            reports_aure_stage=stage,
            cohort_mean_aure=float(value),
        )
        self._rps_aure_accred_registry[rec_id] = rps_aure_accred_rec
        self._rps_aure_accred_audit.append(f"RPS:aure:AccreditationPack:{rec_id}={value:.2f}")
        return rps_aure_accred_rec

    def audit_accreditation_pack_drift(self, rps_aure_accred_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AccreditationPack threshold drift and integrity digest."""
        rps_aure_accred_breaches = [x for x in rps_aure_accred_obs if x < 15.0 or x > 89.0]
        rps_aure_accred_digest_src = f"RPS:aure:AccreditationPack:{len(rps_aure_accred_obs)}:{len(rps_aure_accred_breaches)}"
        rps_aure_accred_digest = hashlib.sha256(rps_aure_accred_digest_src.encode("utf-8")).hexdigest()[:16]
        rps_aure_accred_ratio = round(len(rps_aure_accred_breaches) / float(len(rps_aure_accred_obs)), 4) if rps_aure_accred_obs else 0.0
        return {
            "entity": "AccreditationPack",
            "total": len(rps_aure_accred_obs),
            "breaches": len(rps_aure_accred_breaches),
            "breach_ratio": rps_aure_accred_ratio,
            "digest": rps_aure_accred_digest,
        }

    def filter_accreditation_pack_above_aure(self, min_cohort_mean: float = 15.0) -> List[ReportsAuditRecorderAccreditationPackRecord]:
        """Return AccreditationPack records in audit_recorder where cohort_mean_aure >= threshold."""
        return [r for r in self._rps_aure_accred_registry.values() if r.cohort_mean_aure >= min_cohort_mean]

    def export_accreditation_pack_snapshot_aure(self) -> str:
        """Serialize AccreditationPack audit_recorder registry state as JSON snapshot."""
        rps_aure_accred_rows = [
            {
                "id": r.accreditation_pack_id,
                "stage": r.reports_aure_stage,
                "cohort_mean": r.cohort_mean_aure,
                "score": r.compute_accreditation_pack_score_aure(),
            }
            for r in self._rps_aure_accred_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "audit_recorder", "entity": "AccreditationPack", "rows": rps_aure_accred_rows}, indent=2)

@dataclass
class ReportsAuditRecorderCohortSummaryRecord:
    """Cryptographic Audit Recorder record for CohortSummary in Reports (RPS)."""
    cohort_summary_id: str
    reports_aure_stage: str = "REVIEWED"
    percentile_90_aure: float = 5.0
    rps_aure_cohort_tags: List[str] = field(default_factory=lambda: ["RPS", "aure", "cohort_summary"])
    rps_aure_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_summary_score_aure(self, weight: float = 1.16) -> float:
        """Evaluate aure weighted percentile_90 score for CohortSummary."""
        rps_aure_cohort_raw = (self.percentile_90_aure * weight) + 4.0
        rps_aure_cohort_clamped = max(1.0, min(118.0, rps_aure_cohort_raw))
        return round(rps_aure_cohort_clamped, 4)

    def validate_cohort_summary_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify CohortSummary audit_recorder invariants and percentile_90 bounds [1.0, 118.0]."""
        rps_aure_cohort_issues: List[str] = []
        if not self.cohort_summary_id:
            rps_aure_cohort_issues.append("RPS-aure-02: missing cohort_summary_id")
        if self.percentile_90_aure < 1.0 or self.percentile_90_aure > 118.0:
            rps_aure_cohort_issues.append(f"RPS-aure-02: percentile_90={self.percentile_90_aure} outside [1.0, 118.0]")
        if self.reports_aure_stage not in RPS_AUDIT_RECORDER_STATES:
            rps_aure_cohort_issues.append(f"RPS-aure-02: invalid stage {self.reports_aure_stage}")
        return len(rps_aure_cohort_issues) == 0, rps_aure_cohort_issues


class ReportsAuditRecorderCohortSummaryProcessor:
    """Cryptographic Audit Recorder processor for CohortSummary within Reports (RPS)."""

    RPS_COHORT_SUMMARY_LIMIT = 118
    RPS_COHORT_SUMMARY_FACTOR = 1.16

    def __init__(self):
        self._rps_aure_cohort_registry: Dict[str, ReportsAuditRecorderCohortSummaryRecord] = {}
        self._rps_aure_cohort_audit: List[str] = []

    def upsert_cohort_summary_aure(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsAuditRecorderCohortSummaryRecord:
        """Create or update CohortSummary record with percentile_90 in audit_recorder."""
        rps_aure_cohort_rec = ReportsAuditRecorderCohortSummaryRecord(
            cohort_summary_id=rec_id,
            reports_aure_stage=stage,
            percentile_90_aure=float(value),
        )
        self._rps_aure_cohort_registry[rec_id] = rps_aure_cohort_rec
        self._rps_aure_cohort_audit.append(f"RPS:aure:CohortSummary:{rec_id}={value:.2f}")
        return rps_aure_cohort_rec

    def entropy_cohort_summary_buckets(self, rps_aure_cohort_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CohortSummary."""
        if not rps_aure_cohort_points:
            return {"entity": "CohortSummary", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        rps_aure_cohort_lo, rps_aure_cohort_hi = min(rps_aure_cohort_points), max(rps_aure_cohort_points)
        rps_aure_cohort_span = (rps_aure_cohort_hi - rps_aure_cohort_lo) or 1.0
        rps_aure_cohort_hist = [0] * bins
        for rps_aure_cohort_p in rps_aure_cohort_points:
            rps_aure_cohort_bi = min(bins - 1, int(((rps_aure_cohort_p - rps_aure_cohort_lo) / rps_aure_cohort_span) * bins))
            rps_aure_cohort_hist[rps_aure_cohort_bi] += 1
        rps_aure_cohort_tot = float(len(rps_aure_cohort_points))
        rps_aure_cohort_ent = -sum((c / rps_aure_cohort_tot) * math.log2(c / rps_aure_cohort_tot) for c in rps_aure_cohort_hist if c > 0)
        return {
            "entity": "CohortSummary",
            "bins": rps_aure_cohort_hist,
            "entropy": round(rps_aure_cohort_ent, 4),
        }

    def filter_cohort_summary_above_aure(self, min_percentile_90: float = 4.5) -> List[ReportsAuditRecorderCohortSummaryRecord]:
        """Return CohortSummary records in audit_recorder where percentile_90_aure >= threshold."""
        return [r for r in self._rps_aure_cohort_registry.values() if r.percentile_90_aure >= min_percentile_90]

    def export_cohort_summary_snapshot_aure(self) -> str:
        """Serialize CohortSummary audit_recorder registry state as JSON snapshot."""
        rps_aure_cohort_rows = [
            {
                "id": r.cohort_summary_id,
                "stage": r.reports_aure_stage,
                "percentile_90": r.percentile_90_aure,
                "score": r.compute_cohort_summary_score_aure(),
            }
            for r in self._rps_aure_cohort_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "audit_recorder", "entity": "CohortSummary", "rows": rps_aure_cohort_rows}, indent=2)

@dataclass
class ReportsAuditRecorderGradeHistogramRecord:
    """Cryptographic Audit Recorder record for GradeHistogram in Reports (RPS)."""
    grade_histogram_id: str
    reports_aure_stage: str = "SIGNED"
    variance_val_aure: float = 12.3
    rps_aure_grade__tags: List[str] = field(default_factory=lambda: ["RPS", "aure", "grade_histogram"])
    rps_aure_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_histogram_score_aure(self, weight: float = 1.33) -> float:
        """Evaluate aure weighted variance_val score for GradeHistogram."""
        rps_aure_grade__raw = (self.variance_val_aure * weight) + 0.3
        rps_aure_grade__clamped = max(12.0, min(147.0, rps_aure_grade__raw))
        return round(rps_aure_grade__clamped, 4)

    def validate_grade_histogram_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify GradeHistogram audit_recorder invariants and variance_val bounds [12.0, 147.0]."""
        rps_aure_grade__issues: List[str] = []
        if not self.grade_histogram_id:
            rps_aure_grade__issues.append("RPS-aure-03: missing grade_histogram_id")
        if self.variance_val_aure < 12.0 or self.variance_val_aure > 147.0:
            rps_aure_grade__issues.append(f"RPS-aure-03: variance_val={self.variance_val_aure} outside [12.0, 147.0]")
        if self.reports_aure_stage not in RPS_AUDIT_RECORDER_STATES:
            rps_aure_grade__issues.append(f"RPS-aure-03: invalid stage {self.reports_aure_stage}")
        return len(rps_aure_grade__issues) == 0, rps_aure_grade__issues


class ReportsAuditRecorderGradeHistogramProcessor:
    """Cryptographic Audit Recorder processor for GradeHistogram within Reports (RPS)."""

    RPS_GRADE_HISTOGRAM_LIMIT = 147
    RPS_GRADE_HISTOGRAM_FACTOR = 1.33

    def __init__(self):
        self._rps_aure_grade__registry: Dict[str, ReportsAuditRecorderGradeHistogramRecord] = {}
        self._rps_aure_grade__audit: List[str] = []

    def upsert_grade_histogram_aure(self, rec_id: str, value: float, stage: str = "SIGNED") -> ReportsAuditRecorderGradeHistogramRecord:
        """Create or update GradeHistogram record with variance_val in audit_recorder."""
        rps_aure_grade__rec = ReportsAuditRecorderGradeHistogramRecord(
            grade_histogram_id=rec_id,
            reports_aure_stage=stage,
            variance_val_aure=float(value),
        )
        self._rps_aure_grade__registry[rec_id] = rps_aure_grade__rec
        self._rps_aure_grade__audit.append(f"RPS:aure:GradeHistogram:{rec_id}={value:.2f}")
        return rps_aure_grade__rec

    def evaluate_grade_histogram_cohort(self, rps_aure_grade__samples: List[float]) -> Dict[str, Any]:
        """Compute GradeHistogram cohort dispersion and z-score outlier count."""
        if not rps_aure_grade__samples:
            return {"entity": "GradeHistogram", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        rps_aure_grade__scaled = [round((v * self.RPS_GRADE_HISTOGRAM_FACTOR) + 0.3, 4) for v in rps_aure_grade__samples]
        rps_aure_grade__n = len(rps_aure_grade__scaled)
        rps_aure_grade__mean = sum(rps_aure_grade__scaled) / float(rps_aure_grade__n)
        rps_aure_grade__var = sum((x - rps_aure_grade__mean) ** 2 for x in rps_aure_grade__scaled) / float(rps_aure_grade__n)
        rps_aure_grade__std = math.sqrt(rps_aure_grade__var) or 1e-6
        rps_aure_grade__outliers = sum(1 for x in rps_aure_grade__scaled if abs(x - rps_aure_grade__mean) > 2.0 * rps_aure_grade__std)
        return {
            "entity": "GradeHistogram",
            "metric": "variance_val",
            "count": rps_aure_grade__n,
            "mean": round(rps_aure_grade__mean, 4),
            "std_dev": round(rps_aure_grade__std, 4),
            "outliers": rps_aure_grade__outliers,
        }

    def filter_grade_histogram_above_aure(self, min_variance_val: float = 19.0) -> List[ReportsAuditRecorderGradeHistogramRecord]:
        """Return GradeHistogram records in audit_recorder where variance_val_aure >= threshold."""
        return [r for r in self._rps_aure_grade__registry.values() if r.variance_val_aure >= min_variance_val]

    def export_grade_histogram_snapshot_aure(self) -> str:
        """Serialize GradeHistogram audit_recorder registry state as JSON snapshot."""
        rps_aure_grade__rows = [
            {
                "id": r.grade_histogram_id,
                "stage": r.reports_aure_stage,
                "variance_val": r.variance_val_aure,
                "score": r.compute_grade_histogram_score_aure(),
            }
            for r in self._rps_aure_grade__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "audit_recorder", "entity": "GradeHistogram", "rows": rps_aure_grade__rows}, indent=2)

@dataclass
class ReportsAuditRecorderAuditDigestRecord:
    """Cryptographic Audit Recorder record for AuditDigest in Reports (RPS)."""
    audit_digest_id: str
    reports_aure_stage: str = "DISTRIBUTED"
    page_count_aure: float = 24.3
    rps_aure_audit__tags: List[str] = field(default_factory=lambda: ["RPS", "aure", "audit_digest"])
    rps_aure_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_digest_score_aure(self, weight: float = 1.5) -> float:
        """Evaluate aure weighted page_count score for AuditDigest."""
        rps_aure_audit__raw = (self.page_count_aure * weight) + 1.3
        rps_aure_audit__clamped = max(23.0, min(176.0, rps_aure_audit__raw))
        return round(rps_aure_audit__clamped, 4)

    def validate_audit_digest_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AuditDigest audit_recorder invariants and page_count bounds [23.0, 176.0]."""
        rps_aure_audit__issues: List[str] = []
        if not self.audit_digest_id:
            rps_aure_audit__issues.append("RPS-aure-04: missing audit_digest_id")
        if self.page_count_aure < 23.0 or self.page_count_aure > 176.0:
            rps_aure_audit__issues.append(f"RPS-aure-04: page_count={self.page_count_aure} outside [23.0, 176.0]")
        if self.reports_aure_stage not in RPS_AUDIT_RECORDER_STATES:
            rps_aure_audit__issues.append(f"RPS-aure-04: invalid stage {self.reports_aure_stage}")
        return len(rps_aure_audit__issues) == 0, rps_aure_audit__issues


class ReportsAuditRecorderAuditDigestProcessor:
    """Cryptographic Audit Recorder processor for AuditDigest within Reports (RPS)."""

    RPS_AUDIT_DIGEST_LIMIT = 176
    RPS_AUDIT_DIGEST_FACTOR = 1.5

    def __init__(self):
        self._rps_aure_audit__registry: Dict[str, ReportsAuditRecorderAuditDigestRecord] = {}
        self._rps_aure_audit__audit: List[str] = []

    def upsert_audit_digest_aure(self, rec_id: str, value: float, stage: str = "DISTRIBUTED") -> ReportsAuditRecorderAuditDigestRecord:
        """Create or update AuditDigest record with page_count in audit_recorder."""
        rps_aure_audit__rec = ReportsAuditRecorderAuditDigestRecord(
            audit_digest_id=rec_id,
            reports_aure_stage=stage,
            page_count_aure=float(value),
        )
        self._rps_aure_audit__registry[rec_id] = rps_aure_audit__rec
        self._rps_aure_audit__audit.append(f"RPS:aure:AuditDigest:{rec_id}={value:.2f}")
        return rps_aure_audit__rec

    def smooth_audit_digest_series(self, rps_aure_audit__series: List[float], alpha: float = 0.57) -> Dict[str, Any]:
        """Apply exponential smoothing over AuditDigest page_count time series."""
        if not rps_aure_audit__series:
            return {"entity": "AuditDigest", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        rps_aure_audit__ema = rps_aure_audit__series[0] * self.RPS_AUDIT_DIGEST_FACTOR
        rps_aure_audit__prev = rps_aure_audit__ema
        for rps_aure_audit__pt in rps_aure_audit__series[1:]:
            rps_aure_audit__prev = rps_aure_audit__ema
            rps_aure_audit__adj = (rps_aure_audit__pt * self.RPS_AUDIT_DIGEST_FACTOR) + 1.3
            rps_aure_audit__ema = (alpha * rps_aure_audit__adj) + ((1.0 - alpha) * rps_aure_audit__ema)
        return {
            "entity": "AuditDigest",
            "metric": "page_count",
            "ema": round(rps_aure_audit__ema, 4),
            "slope": round(rps_aure_audit__ema - rps_aure_audit__prev, 4),
        }

    def filter_audit_digest_above_aure(self, min_page_count: float = 33.5) -> List[ReportsAuditRecorderAuditDigestRecord]:
        """Return AuditDigest records in audit_recorder where page_count_aure >= threshold."""
        return [r for r in self._rps_aure_audit__registry.values() if r.page_count_aure >= min_page_count]

    def export_audit_digest_snapshot_aure(self) -> str:
        """Serialize AuditDigest audit_recorder registry state as JSON snapshot."""
        rps_aure_audit__rows = [
            {
                "id": r.audit_digest_id,
                "stage": r.reports_aure_stage,
                "page_count": r.page_count_aure,
                "score": r.compute_audit_digest_score_aure(),
            }
            for r in self._rps_aure_audit__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "audit_recorder", "entity": "AuditDigest", "rows": rps_aure_audit__rows}, indent=2)

@dataclass
class ReportsAuditRecorderDeanBriefingRecord:
    """Cryptographic Audit Recorder record for DeanBriefing in Reports (RPS)."""
    dean_briefing_id: str
    reports_aure_stage: str = "COMPILED"
    cohort_mean_aure: float = 11.3
    rps_aure_dean_b_tags: List[str] = field(default_factory=lambda: ["RPS", "aure", "dean_briefing"])
    rps_aure_dean_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dean_briefing_score_aure(self, weight: float = 1.67) -> float:
        """Evaluate aure weighted cohort_mean score for DeanBriefing."""
        rps_aure_dean_b_raw = (self.cohort_mean_aure * weight) + 2.3
        rps_aure_dean_b_clamped = max(9.0, min(55.0, rps_aure_dean_b_raw))
        return round(rps_aure_dean_b_clamped, 4)

    def validate_dean_briefing_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify DeanBriefing audit_recorder invariants and cohort_mean bounds [9.0, 55.0]."""
        rps_aure_dean_b_issues: List[str] = []
        if not self.dean_briefing_id:
            rps_aure_dean_b_issues.append("RPS-aure-05: missing dean_briefing_id")
        if self.cohort_mean_aure < 9.0 or self.cohort_mean_aure > 55.0:
            rps_aure_dean_b_issues.append(f"RPS-aure-05: cohort_mean={self.cohort_mean_aure} outside [9.0, 55.0]")
        if self.reports_aure_stage not in RPS_AUDIT_RECORDER_STATES:
            rps_aure_dean_b_issues.append(f"RPS-aure-05: invalid stage {self.reports_aure_stage}")
        return len(rps_aure_dean_b_issues) == 0, rps_aure_dean_b_issues


class ReportsAuditRecorderDeanBriefingProcessor:
    """Cryptographic Audit Recorder processor for DeanBriefing within Reports (RPS)."""

    RPS_DEAN_BRIEFING_LIMIT = 55
    RPS_DEAN_BRIEFING_FACTOR = 1.67

    def __init__(self):
        self._rps_aure_dean_b_registry: Dict[str, ReportsAuditRecorderDeanBriefingRecord] = {}
        self._rps_aure_dean_b_audit: List[str] = []

    def upsert_dean_briefing_aure(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsAuditRecorderDeanBriefingRecord:
        """Create or update DeanBriefing record with cohort_mean in audit_recorder."""
        rps_aure_dean_b_rec = ReportsAuditRecorderDeanBriefingRecord(
            dean_briefing_id=rec_id,
            reports_aure_stage=stage,
            cohort_mean_aure=float(value),
        )
        self._rps_aure_dean_b_registry[rec_id] = rps_aure_dean_b_rec
        self._rps_aure_dean_b_audit.append(f"RPS:aure:DeanBriefing:{rec_id}={value:.2f}")
        return rps_aure_dean_b_rec

    def quantiles_dean_briefing_band(self, rps_aure_dean_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DeanBriefing cohort_mean."""
        if not rps_aure_dean_b_values:
            return {"entity": "DeanBriefing", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_aure_dean_b_sorted = sorted(round(v * self.RPS_DEAN_BRIEFING_FACTOR + 2.3, 4) for v in rps_aure_dean_b_values)
        rps_aure_dean_b_k = len(rps_aure_dean_b_sorted) - 1
        rps_aure_dean_b_p25 = rps_aure_dean_b_sorted[int(0.25 * rps_aure_dean_b_k)]
        rps_aure_dean_b_p50 = rps_aure_dean_b_sorted[int(0.50 * rps_aure_dean_b_k)]
        rps_aure_dean_b_p90 = rps_aure_dean_b_sorted[int(0.90 * rps_aure_dean_b_k)]
        return {
            "entity": "DeanBriefing",
            "metric": "cohort_mean",
            "p25": rps_aure_dean_b_p25,
            "p50": rps_aure_dean_b_p50,
            "p90": rps_aure_dean_b_p90,
        }

    def filter_dean_briefing_above_aure(self, min_cohort_mean: float = 23.0) -> List[ReportsAuditRecorderDeanBriefingRecord]:
        """Return DeanBriefing records in audit_recorder where cohort_mean_aure >= threshold."""
        return [r for r in self._rps_aure_dean_b_registry.values() if r.cohort_mean_aure >= min_cohort_mean]

    def export_dean_briefing_snapshot_aure(self) -> str:
        """Serialize DeanBriefing audit_recorder registry state as JSON snapshot."""
        rps_aure_dean_b_rows = [
            {
                "id": r.dean_briefing_id,
                "stage": r.reports_aure_stage,
                "cohort_mean": r.cohort_mean_aure,
                "score": r.compute_dean_briefing_score_aure(),
            }
            for r in self._rps_aure_dean_b_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "audit_recorder", "entity": "DeanBriefing", "rows": rps_aure_dean_b_rows}, indent=2)

@dataclass
class ReportsAuditRecorderExportManifestRecord:
    """Cryptographic Audit Recorder record for ExportManifest in Reports (RPS)."""
    export_manifest_id: str
    reports_aure_stage: str = "REVIEWED"
    percentile_90_aure: float = 23.3
    rps_aure_export_tags: List[str] = field(default_factory=lambda: ["RPS", "aure", "export_manifest"])
    rps_aure_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_manifest_score_aure(self, weight: float = 1.84) -> float:
        """Evaluate aure weighted percentile_90 score for ExportManifest."""
        rps_aure_export_raw = (self.percentile_90_aure * weight) + 3.3
        rps_aure_export_clamped = max(20.0, min(84.0, rps_aure_export_raw))
        return round(rps_aure_export_clamped, 4)

    def validate_export_manifest_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ExportManifest audit_recorder invariants and percentile_90 bounds [20.0, 84.0]."""
        rps_aure_export_issues: List[str] = []
        if not self.export_manifest_id:
            rps_aure_export_issues.append("RPS-aure-06: missing export_manifest_id")
        if self.percentile_90_aure < 20.0 or self.percentile_90_aure > 84.0:
            rps_aure_export_issues.append(f"RPS-aure-06: percentile_90={self.percentile_90_aure} outside [20.0, 84.0]")
        if self.reports_aure_stage not in RPS_AUDIT_RECORDER_STATES:
            rps_aure_export_issues.append(f"RPS-aure-06: invalid stage {self.reports_aure_stage}")
        return len(rps_aure_export_issues) == 0, rps_aure_export_issues


class ReportsAuditRecorderExportManifestProcessor:
    """Cryptographic Audit Recorder processor for ExportManifest within Reports (RPS)."""

    RPS_EXPORT_MANIFEST_LIMIT = 84
    RPS_EXPORT_MANIFEST_FACTOR = 1.84

    def __init__(self):
        self._rps_aure_export_registry: Dict[str, ReportsAuditRecorderExportManifestRecord] = {}
        self._rps_aure_export_audit: List[str] = []

    def upsert_export_manifest_aure(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsAuditRecorderExportManifestRecord:
        """Create or update ExportManifest record with percentile_90 in audit_recorder."""
        rps_aure_export_rec = ReportsAuditRecorderExportManifestRecord(
            export_manifest_id=rec_id,
            reports_aure_stage=stage,
            percentile_90_aure=float(value),
        )
        self._rps_aure_export_registry[rec_id] = rps_aure_export_rec
        self._rps_aure_export_audit.append(f"RPS:aure:ExportManifest:{rec_id}={value:.2f}")
        return rps_aure_export_rec

    def audit_export_manifest_drift(self, rps_aure_export_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExportManifest threshold drift and integrity digest."""
        rps_aure_export_breaches = [x for x in rps_aure_export_obs if x < 20.0 or x > 84.0]
        rps_aure_export_digest_src = f"RPS:aure:ExportManifest:{len(rps_aure_export_obs)}:{len(rps_aure_export_breaches)}"
        rps_aure_export_digest = hashlib.sha256(rps_aure_export_digest_src.encode("utf-8")).hexdigest()[:16]
        rps_aure_export_ratio = round(len(rps_aure_export_breaches) / float(len(rps_aure_export_obs)), 4) if rps_aure_export_obs else 0.0
        return {
            "entity": "ExportManifest",
            "total": len(rps_aure_export_obs),
            "breaches": len(rps_aure_export_breaches),
            "breach_ratio": rps_aure_export_ratio,
            "digest": rps_aure_export_digest,
        }

    def filter_export_manifest_above_aure(self, min_percentile_90: float = 37.5) -> List[ReportsAuditRecorderExportManifestRecord]:
        """Return ExportManifest records in audit_recorder where percentile_90_aure >= threshold."""
        return [r for r in self._rps_aure_export_registry.values() if r.percentile_90_aure >= min_percentile_90]

    def export_export_manifest_snapshot_aure(self) -> str:
        """Serialize ExportManifest audit_recorder registry state as JSON snapshot."""
        rps_aure_export_rows = [
            {
                "id": r.export_manifest_id,
                "stage": r.reports_aure_stage,
                "percentile_90": r.percentile_90_aure,
                "score": r.compute_export_manifest_score_aure(),
            }
            for r in self._rps_aure_export_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "audit_recorder", "entity": "ExportManifest", "rows": rps_aure_export_rows}, indent=2)
