"""Enterprise LMS Students: Analytical Report Aggregator.

Domain Code: STD | Module: students.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for AcademicStanding, AdvisorLink, and CreditLedger.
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

STD_REPORT_AGGREGATOR_VERSION = "2.6.9"
STD_REPORT_AGGREGATOR_SEED = 379
STD_REPORT_AGGREGATOR_STATES = ('ADMITTED', 'ACTIVE', 'PROBATION', 'GRADUATED')
STD_REPORT_AGGREGATOR_METRICS = ('term_gpa', 'cum_gpa', 'credit_load', 'risk_index')


@dataclass
class StudentsReportAggregatorDescriptor:
    """Typed descriptor for Students AcademicStanding (STD)."""
    students_uid: str = field(default_factory=lambda: f"STD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AcademicStanding"
    lifecycle_state: str = "ADMITTED"
    term_gpa: float = 0.54
    cum_gpa: float = 1.95
    credit_load: float = 29.0
    risk_index: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["students", "std", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_std(self) -> str:
        """Generate deterministic SHA-256 signature for AcademicStanding."""
        raw_str = f"{self.students_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.term_gpa:.4f}|std_report_aggregator_379"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_std_map(self) -> Dict[str, Any]:
        """Convert AcademicStanding descriptor to canonical dictionary."""
        return {
            "students_uid": self.students_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "term_gpa": self.term_gpa,
            "cum_gpa": self.cum_gpa,
            "credit_load": self.credit_load,
            "risk_index": self.risk_index,
            "signature": self.signature_std(),
        }

class StudentsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Students (STD)."""

    def __init__(self, capacity: int = 479):
        self.capacity = capacity
        self._students_report_aggregator_items: Dict[str, StudentsReportAggregatorDescriptor] = {}
        self._students_report_aggregator_events: List[str] = []

    def register_academic_standing_std(self, item: StudentsReportAggregatorDescriptor) -> StudentsReportAggregatorDescriptor:
        """Register AcademicStanding descriptor inside Students report_aggregator."""
        uid = item.students_uid
        self._students_report_aggregator_items[uid] = item
        self._students_report_aggregator_events.append(f"STD:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_advisor_link_std(self) -> Dict[str, Any]:
        """Summarize term_gpa and cum_gpa across registered AdvisorLink records."""
        items = list(self._students_report_aggregator_items.values())
        if not items:
            return {"domain": "students", "archetype": "report_aggregator", "count": 0, "term_gpa_avg": 0.0}
        avg_m0 = sum(getattr(it, "term_gpa", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "cum_gpa", 0.0) for it in items) / len(items)
        return {
            "domain": "students",
            "archetype": "report_aggregator",
            "count": len(items),
            "term_gpa_avg": round(avg_m0, 4),
            "cum_gpa_avg": round(avg_m1, 4),
        }

@dataclass
class StudentsReportAggregatorAcademicStandingRecord:
    """Analytical Report Aggregator record for AcademicStanding in Students (STD)."""
    academic_standing_id: str
    students_reag_stage: str = "ADMITTED"
    term_gpa_reag: float = 5.9
    std_reag_academ_tags: List[str] = field(default_factory=lambda: ["STD", "reag", "academic_standing"])
    std_reag_academ_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_academic_standing_score_reag(self, weight: float = 1.39) -> float:
        """Evaluate reag weighted term_gpa score for AcademicStanding."""
        std_reag_academ_raw = (self.term_gpa_reag * weight) + 0.9
        std_reag_academ_clamped = max(5.0, min(129.0, std_reag_academ_raw))
        return round(std_reag_academ_clamped, 4)

    def validate_academic_standing_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AcademicStanding report_aggregator invariants and term_gpa bounds [5.0, 129.0]."""
        std_reag_academ_issues: List[str] = []
        if not self.academic_standing_id:
            std_reag_academ_issues.append("STD-reag-01: missing academic_standing_id")
        if self.term_gpa_reag < 5.0 or self.term_gpa_reag > 129.0:
            std_reag_academ_issues.append(f"STD-reag-01: term_gpa={self.term_gpa_reag} outside [5.0, 129.0]")
        if self.students_reag_stage not in STD_REPORT_AGGREGATOR_STATES:
            std_reag_academ_issues.append(f"STD-reag-01: invalid stage {self.students_reag_stage}")
        return len(std_reag_academ_issues) == 0, std_reag_academ_issues


class StudentsReportAggregatorAcademicStandingProcessor:
    """Analytical Report Aggregator processor for AcademicStanding within Students (STD)."""

    STD_ACADEMIC_STANDING_LIMIT = 129
    STD_ACADEMIC_STANDING_FACTOR = 1.39

    def __init__(self):
        self._std_reag_academ_registry: Dict[str, StudentsReportAggregatorAcademicStandingRecord] = {}
        self._std_reag_academ_audit: List[str] = []

    def upsert_academic_standing_reag(self, rec_id: str, value: float, stage: str = "ADMITTED") -> StudentsReportAggregatorAcademicStandingRecord:
        """Create or update AcademicStanding record with term_gpa in report_aggregator."""
        std_reag_academ_rec = StudentsReportAggregatorAcademicStandingRecord(
            academic_standing_id=rec_id,
            students_reag_stage=stage,
            term_gpa_reag=float(value),
        )
        self._std_reag_academ_registry[rec_id] = std_reag_academ_rec
        self._std_reag_academ_audit.append(f"STD:reag:AcademicStanding:{rec_id}={value:.2f}")
        return std_reag_academ_rec

    def smooth_academic_standing_series(self, std_reag_academ_series: List[float], alpha: float = 0.34) -> Dict[str, Any]:
        """Apply exponential smoothing over AcademicStanding term_gpa time series."""
        if not std_reag_academ_series:
            return {"entity": "AcademicStanding", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        std_reag_academ_ema = std_reag_academ_series[0] * self.STD_ACADEMIC_STANDING_FACTOR
        std_reag_academ_prev = std_reag_academ_ema
        for std_reag_academ_pt in std_reag_academ_series[1:]:
            std_reag_academ_prev = std_reag_academ_ema
            std_reag_academ_adj = (std_reag_academ_pt * self.STD_ACADEMIC_STANDING_FACTOR) + 0.9
            std_reag_academ_ema = (alpha * std_reag_academ_adj) + ((1.0 - alpha) * std_reag_academ_ema)
        return {
            "entity": "AcademicStanding",
            "metric": "term_gpa",
            "ema": round(std_reag_academ_ema, 4),
            "slope": round(std_reag_academ_ema - std_reag_academ_prev, 4),
        }

    def filter_academic_standing_above_reag(self, min_term_gpa: float = 5.0) -> List[StudentsReportAggregatorAcademicStandingRecord]:
        """Return AcademicStanding records in report_aggregator where term_gpa_reag >= threshold."""
        return [r for r in self._std_reag_academ_registry.values() if r.term_gpa_reag >= min_term_gpa]

    def export_academic_standing_snapshot_reag(self) -> str:
        """Serialize AcademicStanding report_aggregator registry state as JSON snapshot."""
        std_reag_academ_rows = [
            {
                "id": r.academic_standing_id,
                "stage": r.students_reag_stage,
                "term_gpa": r.term_gpa_reag,
                "score": r.compute_academic_standing_score_reag(),
            }
            for r in self._std_reag_academ_registry.values()
        ]
        return json.dumps({"domain": "students", "module": "report_aggregator", "entity": "AcademicStanding", "rows": std_reag_academ_rows}, indent=2)

@dataclass
class StudentsReportAggregatorAdvisorLinkRecord:
    """Analytical Report Aggregator record for AdvisorLink in Students (STD)."""
    advisor_link_id: str
    students_reag_stage: str = "ACTIVE"
    cum_gpa_reag: float = 17.2
    std_reag_adviso_tags: List[str] = field(default_factory=lambda: ["STD", "reag", "advisor_link"])
    std_reag_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_link_score_reag(self, weight: float = 1.56) -> float:
        """Evaluate reag weighted cum_gpa score for AdvisorLink."""
        std_reag_adviso_raw = (self.cum_gpa_reag * weight) + 1.2
        std_reag_adviso_clamped = max(16.0, min(158.0, std_reag_adviso_raw))
        return round(std_reag_adviso_clamped, 4)

    def validate_advisor_link_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorLink report_aggregator invariants and cum_gpa bounds [16.0, 158.0]."""
        std_reag_adviso_issues: List[str] = []
        if not self.advisor_link_id:
            std_reag_adviso_issues.append("STD-reag-02: missing advisor_link_id")
        if self.cum_gpa_reag < 16.0 or self.cum_gpa_reag > 158.0:
            std_reag_adviso_issues.append(f"STD-reag-02: cum_gpa={self.cum_gpa_reag} outside [16.0, 158.0]")
        if self.students_reag_stage not in STD_REPORT_AGGREGATOR_STATES:
            std_reag_adviso_issues.append(f"STD-reag-02: invalid stage {self.students_reag_stage}")
        return len(std_reag_adviso_issues) == 0, std_reag_adviso_issues


class StudentsReportAggregatorAdvisorLinkProcessor:
    """Analytical Report Aggregator processor for AdvisorLink within Students (STD)."""

    STD_ADVISOR_LINK_LIMIT = 158
    STD_ADVISOR_LINK_FACTOR = 1.56

    def __init__(self):
        self._std_reag_adviso_registry: Dict[str, StudentsReportAggregatorAdvisorLinkRecord] = {}
        self._std_reag_adviso_audit: List[str] = []

    def upsert_advisor_link_reag(self, rec_id: str, value: float, stage: str = "ACTIVE") -> StudentsReportAggregatorAdvisorLinkRecord:
        """Create or update AdvisorLink record with cum_gpa in report_aggregator."""
        std_reag_adviso_rec = StudentsReportAggregatorAdvisorLinkRecord(
            advisor_link_id=rec_id,
            students_reag_stage=stage,
            cum_gpa_reag=float(value),
        )
        self._std_reag_adviso_registry[rec_id] = std_reag_adviso_rec
        self._std_reag_adviso_audit.append(f"STD:reag:AdvisorLink:{rec_id}={value:.2f}")
        return std_reag_adviso_rec

    def quantiles_advisor_link_band(self, std_reag_adviso_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AdvisorLink cum_gpa."""
        if not std_reag_adviso_values:
            return {"entity": "AdvisorLink", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        std_reag_adviso_sorted = sorted(round(v * self.STD_ADVISOR_LINK_FACTOR + 1.2, 4) for v in std_reag_adviso_values)
        std_reag_adviso_k = len(std_reag_adviso_sorted) - 1
        std_reag_adviso_p25 = std_reag_adviso_sorted[int(0.25 * std_reag_adviso_k)]
        std_reag_adviso_p50 = std_reag_adviso_sorted[int(0.50 * std_reag_adviso_k)]
        std_reag_adviso_p90 = std_reag_adviso_sorted[int(0.90 * std_reag_adviso_k)]
        return {
            "entity": "AdvisorLink",
            "metric": "cum_gpa",
            "p25": std_reag_adviso_p25,
            "p50": std_reag_adviso_p50,
            "p90": std_reag_adviso_p90,
        }

    def filter_advisor_link_above_reag(self, min_cum_gpa: float = 19.5) -> List[StudentsReportAggregatorAdvisorLinkRecord]:
        """Return AdvisorLink records in report_aggregator where cum_gpa_reag >= threshold."""
        return [r for r in self._std_reag_adviso_registry.values() if r.cum_gpa_reag >= min_cum_gpa]

    def export_advisor_link_snapshot_reag(self) -> str:
        """Serialize AdvisorLink report_aggregator registry state as JSON snapshot."""
        std_reag_adviso_rows = [
            {
                "id": r.advisor_link_id,
                "stage": r.students_reag_stage,
                "cum_gpa": r.cum_gpa_reag,
                "score": r.compute_advisor_link_score_reag(),
            }
            for r in self._std_reag_adviso_registry.values()
        ]
        return json.dumps({"domain": "students", "module": "report_aggregator", "entity": "AdvisorLink", "rows": std_reag_adviso_rows}, indent=2)

@dataclass
class StudentsReportAggregatorCreditLedgerRecord:
    """Analytical Report Aggregator record for CreditLedger in Students (STD)."""
    credit_ledger_id: str
    students_reag_stage: str = "PROBATION"
    credit_load_reag: float = 3.5
    std_reag_credit_tags: List[str] = field(default_factory=lambda: ["STD", "reag", "credit_ledger"])
    std_reag_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_ledger_score_reag(self, weight: float = 1.73) -> float:
        """Evaluate reag weighted credit_load score for CreditLedger."""
        std_reag_credit_raw = (self.credit_load_reag * weight) + 1.5
        std_reag_credit_clamped = max(2.0, min(187.0, std_reag_credit_raw))
        return round(std_reag_credit_clamped, 4)

    def validate_credit_ledger_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CreditLedger report_aggregator invariants and credit_load bounds [2.0, 187.0]."""
        std_reag_credit_issues: List[str] = []
        if not self.credit_ledger_id:
            std_reag_credit_issues.append("STD-reag-03: missing credit_ledger_id")
        if self.credit_load_reag < 2.0 or self.credit_load_reag > 187.0:
            std_reag_credit_issues.append(f"STD-reag-03: credit_load={self.credit_load_reag} outside [2.0, 187.0]")
        if self.students_reag_stage not in STD_REPORT_AGGREGATOR_STATES:
            std_reag_credit_issues.append(f"STD-reag-03: invalid stage {self.students_reag_stage}")
        return len(std_reag_credit_issues) == 0, std_reag_credit_issues


class StudentsReportAggregatorCreditLedgerProcessor:
    """Analytical Report Aggregator processor for CreditLedger within Students (STD)."""

    STD_CREDIT_LEDGER_LIMIT = 187
    STD_CREDIT_LEDGER_FACTOR = 1.73

    def __init__(self):
        self._std_reag_credit_registry: Dict[str, StudentsReportAggregatorCreditLedgerRecord] = {}
        self._std_reag_credit_audit: List[str] = []

    def upsert_credit_ledger_reag(self, rec_id: str, value: float, stage: str = "PROBATION") -> StudentsReportAggregatorCreditLedgerRecord:
        """Create or update CreditLedger record with credit_load in report_aggregator."""
        std_reag_credit_rec = StudentsReportAggregatorCreditLedgerRecord(
            credit_ledger_id=rec_id,
            students_reag_stage=stage,
            credit_load_reag=float(value),
        )
        self._std_reag_credit_registry[rec_id] = std_reag_credit_rec
        self._std_reag_credit_audit.append(f"STD:reag:CreditLedger:{rec_id}={value:.2f}")
        return std_reag_credit_rec

    def audit_credit_ledger_drift(self, std_reag_credit_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CreditLedger threshold drift and integrity digest."""
        std_reag_credit_breaches = [x for x in std_reag_credit_obs if x < 2.0 or x > 187.0]
        std_reag_credit_digest_src = f"STD:reag:CreditLedger:{len(std_reag_credit_obs)}:{len(std_reag_credit_breaches)}"
        std_reag_credit_digest = hashlib.sha256(std_reag_credit_digest_src.encode("utf-8")).hexdigest()[:16]
        std_reag_credit_ratio = round(len(std_reag_credit_breaches) / float(len(std_reag_credit_obs)), 4) if std_reag_credit_obs else 0.0
        return {
            "entity": "CreditLedger",
            "total": len(std_reag_credit_obs),
            "breaches": len(std_reag_credit_breaches),
            "breach_ratio": std_reag_credit_ratio,
            "digest": std_reag_credit_digest,
        }

    def filter_credit_ledger_above_reag(self, min_credit_load: float = 9.0) -> List[StudentsReportAggregatorCreditLedgerRecord]:
        """Return CreditLedger records in report_aggregator where credit_load_reag >= threshold."""
        return [r for r in self._std_reag_credit_registry.values() if r.credit_load_reag >= min_credit_load]

    def export_credit_ledger_snapshot_reag(self) -> str:
        """Serialize CreditLedger report_aggregator registry state as JSON snapshot."""
        std_reag_credit_rows = [
            {
                "id": r.credit_ledger_id,
                "stage": r.students_reag_stage,
                "credit_load": r.credit_load_reag,
                "score": r.compute_credit_ledger_score_reag(),
            }
            for r in self._std_reag_credit_registry.values()
        ]
        return json.dumps({"domain": "students", "module": "report_aggregator", "entity": "CreditLedger", "rows": std_reag_credit_rows}, indent=2)

@dataclass
class StudentsReportAggregatorGpaSnapshotRecord:
    """Analytical Report Aggregator record for GpaSnapshot in Students (STD)."""
    gpa_snapshot_id: str
    students_reag_stage: str = "GRADUATED"
    risk_index_reag: float = 14.8
    std_reag_gpa_sn_tags: List[str] = field(default_factory=lambda: ["STD", "reag", "gpa_snapshot"])
    std_reag_gpa_sn_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_snapshot_score_reag(self, weight: float = 1.05) -> float:
        """Evaluate reag weighted risk_index score for GpaSnapshot."""
        std_reag_gpa_sn_raw = (self.risk_index_reag * weight) + 1.8
        std_reag_gpa_sn_clamped = max(13.0, min(66.0, std_reag_gpa_sn_raw))
        return round(std_reag_gpa_sn_clamped, 4)

    def validate_gpa_snapshot_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify GpaSnapshot report_aggregator invariants and risk_index bounds [13.0, 66.0]."""
        std_reag_gpa_sn_issues: List[str] = []
        if not self.gpa_snapshot_id:
            std_reag_gpa_sn_issues.append("STD-reag-04: missing gpa_snapshot_id")
        if self.risk_index_reag < 13.0 or self.risk_index_reag > 66.0:
            std_reag_gpa_sn_issues.append(f"STD-reag-04: risk_index={self.risk_index_reag} outside [13.0, 66.0]")
        if self.students_reag_stage not in STD_REPORT_AGGREGATOR_STATES:
            std_reag_gpa_sn_issues.append(f"STD-reag-04: invalid stage {self.students_reag_stage}")
        return len(std_reag_gpa_sn_issues) == 0, std_reag_gpa_sn_issues


class StudentsReportAggregatorGpaSnapshotProcessor:
    """Analytical Report Aggregator processor for GpaSnapshot within Students (STD)."""

    STD_GPA_SNAPSHOT_LIMIT = 66
    STD_GPA_SNAPSHOT_FACTOR = 1.05

    def __init__(self):
        self._std_reag_gpa_sn_registry: Dict[str, StudentsReportAggregatorGpaSnapshotRecord] = {}
        self._std_reag_gpa_sn_audit: List[str] = []

    def upsert_gpa_snapshot_reag(self, rec_id: str, value: float, stage: str = "GRADUATED") -> StudentsReportAggregatorGpaSnapshotRecord:
        """Create or update GpaSnapshot record with risk_index in report_aggregator."""
        std_reag_gpa_sn_rec = StudentsReportAggregatorGpaSnapshotRecord(
            gpa_snapshot_id=rec_id,
            students_reag_stage=stage,
            risk_index_reag=float(value),
        )
        self._std_reag_gpa_sn_registry[rec_id] = std_reag_gpa_sn_rec
        self._std_reag_gpa_sn_audit.append(f"STD:reag:GpaSnapshot:{rec_id}={value:.2f}")
        return std_reag_gpa_sn_rec

    def entropy_gpa_snapshot_buckets(self, std_reag_gpa_sn_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for GpaSnapshot."""
        if not std_reag_gpa_sn_points:
            return {"entity": "GpaSnapshot", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        std_reag_gpa_sn_lo, std_reag_gpa_sn_hi = min(std_reag_gpa_sn_points), max(std_reag_gpa_sn_points)
        std_reag_gpa_sn_span = (std_reag_gpa_sn_hi - std_reag_gpa_sn_lo) or 1.0
        std_reag_gpa_sn_hist = [0] * bins
        for std_reag_gpa_sn_p in std_reag_gpa_sn_points:
            std_reag_gpa_sn_bi = min(bins - 1, int(((std_reag_gpa_sn_p - std_reag_gpa_sn_lo) / std_reag_gpa_sn_span) * bins))
            std_reag_gpa_sn_hist[std_reag_gpa_sn_bi] += 1
        std_reag_gpa_sn_tot = float(len(std_reag_gpa_sn_points))
        std_reag_gpa_sn_ent = -sum((c / std_reag_gpa_sn_tot) * math.log2(c / std_reag_gpa_sn_tot) for c in std_reag_gpa_sn_hist if c > 0)
        return {
            "entity": "GpaSnapshot",
            "bins": std_reag_gpa_sn_hist,
            "entropy": round(std_reag_gpa_sn_ent, 4),
        }

    def filter_gpa_snapshot_above_reag(self, min_risk_index: float = 23.5) -> List[StudentsReportAggregatorGpaSnapshotRecord]:
        """Return GpaSnapshot records in report_aggregator where risk_index_reag >= threshold."""
        return [r for r in self._std_reag_gpa_sn_registry.values() if r.risk_index_reag >= min_risk_index]

    def export_gpa_snapshot_snapshot_reag(self) -> str:
        """Serialize GpaSnapshot report_aggregator registry state as JSON snapshot."""
        std_reag_gpa_sn_rows = [
            {
                "id": r.gpa_snapshot_id,
                "stage": r.students_reag_stage,
                "risk_index": r.risk_index_reag,
                "score": r.compute_gpa_snapshot_score_reag(),
            }
            for r in self._std_reag_gpa_sn_registry.values()
        ]
        return json.dumps({"domain": "students", "module": "report_aggregator", "entity": "GpaSnapshot", "rows": std_reag_gpa_sn_rows}, indent=2)

@dataclass
class StudentsReportAggregatorHonorStatusRecord:
    """Analytical Report Aggregator record for HonorStatus in Students (STD)."""
    honor_status_id: str
    students_reag_stage: str = "ADMITTED"
    term_gpa_reag: float = 26.1
    std_reag_honor__tags: List[str] = field(default_factory=lambda: ["STD", "reag", "honor_status"])
    std_reag_honor__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_honor_status_score_reag(self, weight: float = 1.22) -> float:
        """Evaluate reag weighted term_gpa score for HonorStatus."""
        std_reag_honor__raw = (self.term_gpa_reag * weight) + 2.1
        std_reag_honor__clamped = max(24.0, min(95.0, std_reag_honor__raw))
        return round(std_reag_honor__clamped, 4)

    def validate_honor_status_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify HonorStatus report_aggregator invariants and term_gpa bounds [24.0, 95.0]."""
        std_reag_honor__issues: List[str] = []
        if not self.honor_status_id:
            std_reag_honor__issues.append("STD-reag-05: missing honor_status_id")
        if self.term_gpa_reag < 24.0 or self.term_gpa_reag > 95.0:
            std_reag_honor__issues.append(f"STD-reag-05: term_gpa={self.term_gpa_reag} outside [24.0, 95.0]")
        if self.students_reag_stage not in STD_REPORT_AGGREGATOR_STATES:
            std_reag_honor__issues.append(f"STD-reag-05: invalid stage {self.students_reag_stage}")
        return len(std_reag_honor__issues) == 0, std_reag_honor__issues


class StudentsReportAggregatorHonorStatusProcessor:
    """Analytical Report Aggregator processor for HonorStatus within Students (STD)."""

    STD_HONOR_STATUS_LIMIT = 95
    STD_HONOR_STATUS_FACTOR = 1.22

    def __init__(self):
        self._std_reag_honor__registry: Dict[str, StudentsReportAggregatorHonorStatusRecord] = {}
        self._std_reag_honor__audit: List[str] = []

    def upsert_honor_status_reag(self, rec_id: str, value: float, stage: str = "ADMITTED") -> StudentsReportAggregatorHonorStatusRecord:
        """Create or update HonorStatus record with term_gpa in report_aggregator."""
        std_reag_honor__rec = StudentsReportAggregatorHonorStatusRecord(
            honor_status_id=rec_id,
            students_reag_stage=stage,
            term_gpa_reag=float(value),
        )
        self._std_reag_honor__registry[rec_id] = std_reag_honor__rec
        self._std_reag_honor__audit.append(f"STD:reag:HonorStatus:{rec_id}={value:.2f}")
        return std_reag_honor__rec

    def evaluate_honor_status_cohort(self, std_reag_honor__samples: List[float]) -> Dict[str, Any]:
        """Compute HonorStatus cohort dispersion and z-score outlier count."""
        if not std_reag_honor__samples:
            return {"entity": "HonorStatus", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        std_reag_honor__scaled = [round((v * self.STD_HONOR_STATUS_FACTOR) + 2.1, 4) for v in std_reag_honor__samples]
        std_reag_honor__n = len(std_reag_honor__scaled)
        std_reag_honor__mean = sum(std_reag_honor__scaled) / float(std_reag_honor__n)
        std_reag_honor__var = sum((x - std_reag_honor__mean) ** 2 for x in std_reag_honor__scaled) / float(std_reag_honor__n)
        std_reag_honor__std = math.sqrt(std_reag_honor__var) or 1e-6
        std_reag_honor__outliers = sum(1 for x in std_reag_honor__scaled if abs(x - std_reag_honor__mean) > 2.0 * std_reag_honor__std)
        return {
            "entity": "HonorStatus",
            "metric": "term_gpa",
            "count": std_reag_honor__n,
            "mean": round(std_reag_honor__mean, 4),
            "std_dev": round(std_reag_honor__std, 4),
            "outliers": std_reag_honor__outliers,
        }

    def filter_honor_status_above_reag(self, min_term_gpa: float = 38.0) -> List[StudentsReportAggregatorHonorStatusRecord]:
        """Return HonorStatus records in report_aggregator where term_gpa_reag >= threshold."""
        return [r for r in self._std_reag_honor__registry.values() if r.term_gpa_reag >= min_term_gpa]

    def export_honor_status_snapshot_reag(self) -> str:
        """Serialize HonorStatus report_aggregator registry state as JSON snapshot."""
        std_reag_honor__rows = [
            {
                "id": r.honor_status_id,
                "stage": r.students_reag_stage,
                "term_gpa": r.term_gpa_reag,
                "score": r.compute_honor_status_score_reag(),
            }
            for r in self._std_reag_honor__registry.values()
        ]
        return json.dumps({"domain": "students", "module": "report_aggregator", "entity": "HonorStatus", "rows": std_reag_honor__rows}, indent=2)

@dataclass
class StudentsReportAggregatorHoldFlagRecord:
    """Analytical Report Aggregator record for HoldFlag in Students (STD)."""
    hold_flag_id: str
    students_reag_stage: str = "ACTIVE"
    cum_gpa_reag: float = 12.4
    std_reag_hold_f_tags: List[str] = field(default_factory=lambda: ["STD", "reag", "hold_flag"])
    std_reag_hold_f_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hold_flag_score_reag(self, weight: float = 1.39) -> float:
        """Evaluate reag weighted cum_gpa score for HoldFlag."""
        std_reag_hold_f_raw = (self.cum_gpa_reag * weight) + 2.4
        std_reag_hold_f_clamped = max(10.0, min(124.0, std_reag_hold_f_raw))
        return round(std_reag_hold_f_clamped, 4)

    def validate_hold_flag_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify HoldFlag report_aggregator invariants and cum_gpa bounds [10.0, 124.0]."""
        std_reag_hold_f_issues: List[str] = []
        if not self.hold_flag_id:
            std_reag_hold_f_issues.append("STD-reag-06: missing hold_flag_id")
        if self.cum_gpa_reag < 10.0 or self.cum_gpa_reag > 124.0:
            std_reag_hold_f_issues.append(f"STD-reag-06: cum_gpa={self.cum_gpa_reag} outside [10.0, 124.0]")
        if self.students_reag_stage not in STD_REPORT_AGGREGATOR_STATES:
            std_reag_hold_f_issues.append(f"STD-reag-06: invalid stage {self.students_reag_stage}")
        return len(std_reag_hold_f_issues) == 0, std_reag_hold_f_issues


class StudentsReportAggregatorHoldFlagProcessor:
    """Analytical Report Aggregator processor for HoldFlag within Students (STD)."""

    STD_HOLD_FLAG_LIMIT = 124
    STD_HOLD_FLAG_FACTOR = 1.39

    def __init__(self):
        self._std_reag_hold_f_registry: Dict[str, StudentsReportAggregatorHoldFlagRecord] = {}
        self._std_reag_hold_f_audit: List[str] = []

    def upsert_hold_flag_reag(self, rec_id: str, value: float, stage: str = "ACTIVE") -> StudentsReportAggregatorHoldFlagRecord:
        """Create or update HoldFlag record with cum_gpa in report_aggregator."""
        std_reag_hold_f_rec = StudentsReportAggregatorHoldFlagRecord(
            hold_flag_id=rec_id,
            students_reag_stage=stage,
            cum_gpa_reag=float(value),
        )
        self._std_reag_hold_f_registry[rec_id] = std_reag_hold_f_rec
        self._std_reag_hold_f_audit.append(f"STD:reag:HoldFlag:{rec_id}={value:.2f}")
        return std_reag_hold_f_rec

    def smooth_hold_flag_series(self, std_reag_hold_f_series: List[float], alpha: float = 0.39) -> Dict[str, Any]:
        """Apply exponential smoothing over HoldFlag cum_gpa time series."""
        if not std_reag_hold_f_series:
            return {"entity": "HoldFlag", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        std_reag_hold_f_ema = std_reag_hold_f_series[0] * self.STD_HOLD_FLAG_FACTOR
        std_reag_hold_f_prev = std_reag_hold_f_ema
        for std_reag_hold_f_pt in std_reag_hold_f_series[1:]:
            std_reag_hold_f_prev = std_reag_hold_f_ema
            std_reag_hold_f_adj = (std_reag_hold_f_pt * self.STD_HOLD_FLAG_FACTOR) + 2.4
            std_reag_hold_f_ema = (alpha * std_reag_hold_f_adj) + ((1.0 - alpha) * std_reag_hold_f_ema)
        return {
            "entity": "HoldFlag",
            "metric": "cum_gpa",
            "ema": round(std_reag_hold_f_ema, 4),
            "slope": round(std_reag_hold_f_ema - std_reag_hold_f_prev, 4),
        }

    def filter_hold_flag_above_reag(self, min_cum_gpa: float = 27.5) -> List[StudentsReportAggregatorHoldFlagRecord]:
        """Return HoldFlag records in report_aggregator where cum_gpa_reag >= threshold."""
        return [r for r in self._std_reag_hold_f_registry.values() if r.cum_gpa_reag >= min_cum_gpa]

    def export_hold_flag_snapshot_reag(self) -> str:
        """Serialize HoldFlag report_aggregator registry state as JSON snapshot."""
        std_reag_hold_f_rows = [
            {
                "id": r.hold_flag_id,
                "stage": r.students_reag_stage,
                "cum_gpa": r.cum_gpa_reag,
                "score": r.compute_hold_flag_score_reag(),
            }
            for r in self._std_reag_hold_f_registry.values()
        ]
        return json.dumps({"domain": "students", "module": "report_aggregator", "entity": "HoldFlag", "rows": std_reag_hold_f_rows}, indent=2)
