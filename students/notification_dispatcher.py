"""Enterprise LMS Students: Alert & Notification Dispatcher.

Domain Code: STD | Module: students.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for AcademicStanding, AdvisorLink, and CreditLedger.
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

STD_NOTIFICATION_DISPATCHER_VERSION = "2.6.6"
STD_NOTIFICATION_DISPATCHER_SEED = 456
STD_NOTIFICATION_DISPATCHER_STATES = ('ADMITTED', 'ACTIVE', 'PROBATION', 'GRADUATED')
STD_NOTIFICATION_DISPATCHER_METRICS = ('term_gpa', 'cum_gpa', 'credit_load', 'risk_index')


@dataclass
class StudentsNotificationDispatcherDescriptor:
    """Typed descriptor for Students AcademicStanding (STD)."""
    students_uid: str = field(default_factory=lambda: f"STD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AcademicStanding"
    lifecycle_state: str = "ADMITTED"
    term_gpa: float = 0.31
    cum_gpa: float = 1.3
    credit_load: float = 16.0
    risk_index: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["students", "std", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_std(self) -> str:
        """Generate deterministic SHA-256 signature for AcademicStanding."""
        raw_str = f"{self.students_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.term_gpa:.4f}|std_notification_dispatcher_456"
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

class StudentsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Students (STD)."""

    def __init__(self, capacity: int = 156):
        self.capacity = capacity
        self._students_notification_dispatcher_items: Dict[str, StudentsNotificationDispatcherDescriptor] = {}
        self._students_notification_dispatcher_events: List[str] = []

    def register_academic_standing_std(self, item: StudentsNotificationDispatcherDescriptor) -> StudentsNotificationDispatcherDescriptor:
        """Register AcademicStanding descriptor inside Students notification_dispatcher."""
        uid = item.students_uid
        self._students_notification_dispatcher_items[uid] = item
        self._students_notification_dispatcher_events.append(f"STD:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_advisor_link_std(self) -> Dict[str, Any]:
        """Summarize term_gpa and cum_gpa across registered AdvisorLink records."""
        items = list(self._students_notification_dispatcher_items.values())
        if not items:
            return {"domain": "students", "archetype": "notification_dispatcher", "count": 0, "term_gpa_avg": 0.0}
        avg_m0 = sum(getattr(it, "term_gpa", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "cum_gpa", 0.0) for it in items) / len(items)
        return {
            "domain": "students",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "term_gpa_avg": round(avg_m0, 4),
            "cum_gpa_avg": round(avg_m1, 4),
        }

@dataclass
class StudentsNotificationDispatcherAcademicStandingRecord:
    """Alert & Notification Dispatcher record for AcademicStanding in Students (STD)."""
    academic_standing_id: str
    students_nodi_stage: str = "ADMITTED"
    term_gpa_nodi: float = 7.5
    std_nodi_academ_tags: List[str] = field(default_factory=lambda: ["STD", "nodi", "academic_standing"])
    std_nodi_academ_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_academic_standing_score_nodi(self, weight: float = 1.31) -> float:
        """Evaluate nodi weighted term_gpa score for AcademicStanding."""
        std_nodi_academ_raw = (self.term_gpa_nodi * weight) + 0.5
        std_nodi_academ_clamped = max(7.0, min(56.0, std_nodi_academ_raw))
        return round(std_nodi_academ_clamped, 4)

    def validate_academic_standing_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AcademicStanding notification_dispatcher invariants and term_gpa bounds [7.0, 56.0]."""
        std_nodi_academ_issues: List[str] = []
        if not self.academic_standing_id:
            std_nodi_academ_issues.append("STD-nodi-01: missing academic_standing_id")
        if self.term_gpa_nodi < 7.0 or self.term_gpa_nodi > 56.0:
            std_nodi_academ_issues.append(f"STD-nodi-01: term_gpa={self.term_gpa_nodi} outside [7.0, 56.0]")
        if self.students_nodi_stage not in STD_NOTIFICATION_DISPATCHER_STATES:
            std_nodi_academ_issues.append(f"STD-nodi-01: invalid stage {self.students_nodi_stage}")
        return len(std_nodi_academ_issues) == 0, std_nodi_academ_issues


class StudentsNotificationDispatcherAcademicStandingProcessor:
    """Alert & Notification Dispatcher processor for AcademicStanding within Students (STD)."""

    STD_ACADEMIC_STANDING_LIMIT = 56
    STD_ACADEMIC_STANDING_FACTOR = 1.31

    def __init__(self):
        self._std_nodi_academ_registry: Dict[str, StudentsNotificationDispatcherAcademicStandingRecord] = {}
        self._std_nodi_academ_audit: List[str] = []

    def upsert_academic_standing_nodi(self, rec_id: str, value: float, stage: str = "ADMITTED") -> StudentsNotificationDispatcherAcademicStandingRecord:
        """Create or update AcademicStanding record with term_gpa in notification_dispatcher."""
        std_nodi_academ_rec = StudentsNotificationDispatcherAcademicStandingRecord(
            academic_standing_id=rec_id,
            students_nodi_stage=stage,
            term_gpa_nodi=float(value),
        )
        self._std_nodi_academ_registry[rec_id] = std_nodi_academ_rec
        self._std_nodi_academ_audit.append(f"STD:nodi:AcademicStanding:{rec_id}={value:.2f}")
        return std_nodi_academ_rec

    def quantiles_academic_standing_band(self, std_nodi_academ_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AcademicStanding term_gpa."""
        if not std_nodi_academ_values:
            return {"entity": "AcademicStanding", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        std_nodi_academ_sorted = sorted(round(v * self.STD_ACADEMIC_STANDING_FACTOR + 0.5, 4) for v in std_nodi_academ_values)
        std_nodi_academ_k = len(std_nodi_academ_sorted) - 1
        std_nodi_academ_p25 = std_nodi_academ_sorted[int(0.25 * std_nodi_academ_k)]
        std_nodi_academ_p50 = std_nodi_academ_sorted[int(0.50 * std_nodi_academ_k)]
        std_nodi_academ_p90 = std_nodi_academ_sorted[int(0.90 * std_nodi_academ_k)]
        return {
            "entity": "AcademicStanding",
            "metric": "term_gpa",
            "p25": std_nodi_academ_p25,
            "p50": std_nodi_academ_p50,
            "p90": std_nodi_academ_p90,
        }

    def filter_academic_standing_above_nodi(self, min_term_gpa: float = 7.0) -> List[StudentsNotificationDispatcherAcademicStandingRecord]:
        """Return AcademicStanding records in notification_dispatcher where term_gpa_nodi >= threshold."""
        return [r for r in self._std_nodi_academ_registry.values() if r.term_gpa_nodi >= min_term_gpa]

    def export_academic_standing_snapshot_nodi(self) -> str:
        """Serialize AcademicStanding notification_dispatcher registry state as JSON snapshot."""
        std_nodi_academ_rows = [
            {
                "id": r.academic_standing_id,
                "stage": r.students_nodi_stage,
                "term_gpa": r.term_gpa_nodi,
                "score": r.compute_academic_standing_score_nodi(),
            }
            for r in self._std_nodi_academ_registry.values()
        ]
        return json.dumps({"domain": "students", "module": "notification_dispatcher", "entity": "AcademicStanding", "rows": std_nodi_academ_rows}, indent=2)

@dataclass
class StudentsNotificationDispatcherAdvisorLinkRecord:
    """Alert & Notification Dispatcher record for AdvisorLink in Students (STD)."""
    advisor_link_id: str
    students_nodi_stage: str = "ACTIVE"
    cum_gpa_nodi: float = 21.8
    std_nodi_adviso_tags: List[str] = field(default_factory=lambda: ["STD", "nodi", "advisor_link"])
    std_nodi_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_link_score_nodi(self, weight: float = 1.48) -> float:
        """Evaluate nodi weighted cum_gpa score for AdvisorLink."""
        std_nodi_adviso_raw = (self.cum_gpa_nodi * weight) + 3.8
        std_nodi_adviso_clamped = max(18.0, min(85.0, std_nodi_adviso_raw))
        return round(std_nodi_adviso_clamped, 4)

    def validate_advisor_link_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorLink notification_dispatcher invariants and cum_gpa bounds [18.0, 85.0]."""
        std_nodi_adviso_issues: List[str] = []
        if not self.advisor_link_id:
            std_nodi_adviso_issues.append("STD-nodi-02: missing advisor_link_id")
        if self.cum_gpa_nodi < 18.0 or self.cum_gpa_nodi > 85.0:
            std_nodi_adviso_issues.append(f"STD-nodi-02: cum_gpa={self.cum_gpa_nodi} outside [18.0, 85.0]")
        if self.students_nodi_stage not in STD_NOTIFICATION_DISPATCHER_STATES:
            std_nodi_adviso_issues.append(f"STD-nodi-02: invalid stage {self.students_nodi_stage}")
        return len(std_nodi_adviso_issues) == 0, std_nodi_adviso_issues


class StudentsNotificationDispatcherAdvisorLinkProcessor:
    """Alert & Notification Dispatcher processor for AdvisorLink within Students (STD)."""

    STD_ADVISOR_LINK_LIMIT = 85
    STD_ADVISOR_LINK_FACTOR = 1.48

    def __init__(self):
        self._std_nodi_adviso_registry: Dict[str, StudentsNotificationDispatcherAdvisorLinkRecord] = {}
        self._std_nodi_adviso_audit: List[str] = []

    def upsert_advisor_link_nodi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> StudentsNotificationDispatcherAdvisorLinkRecord:
        """Create or update AdvisorLink record with cum_gpa in notification_dispatcher."""
        std_nodi_adviso_rec = StudentsNotificationDispatcherAdvisorLinkRecord(
            advisor_link_id=rec_id,
            students_nodi_stage=stage,
            cum_gpa_nodi=float(value),
        )
        self._std_nodi_adviso_registry[rec_id] = std_nodi_adviso_rec
        self._std_nodi_adviso_audit.append(f"STD:nodi:AdvisorLink:{rec_id}={value:.2f}")
        return std_nodi_adviso_rec

    def audit_advisor_link_drift(self, std_nodi_adviso_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AdvisorLink threshold drift and integrity digest."""
        std_nodi_adviso_breaches = [x for x in std_nodi_adviso_obs if x < 18.0 or x > 85.0]
        std_nodi_adviso_digest_src = f"STD:nodi:AdvisorLink:{len(std_nodi_adviso_obs)}:{len(std_nodi_adviso_breaches)}"
        std_nodi_adviso_digest = hashlib.sha256(std_nodi_adviso_digest_src.encode("utf-8")).hexdigest()[:16]
        std_nodi_adviso_ratio = round(len(std_nodi_adviso_breaches) / float(len(std_nodi_adviso_obs)), 4) if std_nodi_adviso_obs else 0.0
        return {
            "entity": "AdvisorLink",
            "total": len(std_nodi_adviso_obs),
            "breaches": len(std_nodi_adviso_breaches),
            "breach_ratio": std_nodi_adviso_ratio,
            "digest": std_nodi_adviso_digest,
        }

    def filter_advisor_link_above_nodi(self, min_cum_gpa: float = 21.5) -> List[StudentsNotificationDispatcherAdvisorLinkRecord]:
        """Return AdvisorLink records in notification_dispatcher where cum_gpa_nodi >= threshold."""
        return [r for r in self._std_nodi_adviso_registry.values() if r.cum_gpa_nodi >= min_cum_gpa]

    def export_advisor_link_snapshot_nodi(self) -> str:
        """Serialize AdvisorLink notification_dispatcher registry state as JSON snapshot."""
        std_nodi_adviso_rows = [
            {
                "id": r.advisor_link_id,
                "stage": r.students_nodi_stage,
                "cum_gpa": r.cum_gpa_nodi,
                "score": r.compute_advisor_link_score_nodi(),
            }
            for r in self._std_nodi_adviso_registry.values()
        ]
        return json.dumps({"domain": "students", "module": "notification_dispatcher", "entity": "AdvisorLink", "rows": std_nodi_adviso_rows}, indent=2)

@dataclass
class StudentsNotificationDispatcherCreditLedgerRecord:
    """Alert & Notification Dispatcher record for CreditLedger in Students (STD)."""
    credit_ledger_id: str
    students_nodi_stage: str = "PROBATION"
    credit_load_nodi: float = 6.4
    std_nodi_credit_tags: List[str] = field(default_factory=lambda: ["STD", "nodi", "credit_ledger"])
    std_nodi_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_ledger_score_nodi(self, weight: float = 1.65) -> float:
        """Evaluate nodi weighted credit_load score for CreditLedger."""
        std_nodi_credit_raw = (self.credit_load_nodi * weight) + 2.4
        std_nodi_credit_clamped = max(4.0, min(114.0, std_nodi_credit_raw))
        return round(std_nodi_credit_clamped, 4)

    def validate_credit_ledger_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CreditLedger notification_dispatcher invariants and credit_load bounds [4.0, 114.0]."""
        std_nodi_credit_issues: List[str] = []
        if not self.credit_ledger_id:
            std_nodi_credit_issues.append("STD-nodi-03: missing credit_ledger_id")
        if self.credit_load_nodi < 4.0 or self.credit_load_nodi > 114.0:
            std_nodi_credit_issues.append(f"STD-nodi-03: credit_load={self.credit_load_nodi} outside [4.0, 114.0]")
        if self.students_nodi_stage not in STD_NOTIFICATION_DISPATCHER_STATES:
            std_nodi_credit_issues.append(f"STD-nodi-03: invalid stage {self.students_nodi_stage}")
        return len(std_nodi_credit_issues) == 0, std_nodi_credit_issues


class StudentsNotificationDispatcherCreditLedgerProcessor:
    """Alert & Notification Dispatcher processor for CreditLedger within Students (STD)."""

    STD_CREDIT_LEDGER_LIMIT = 114
    STD_CREDIT_LEDGER_FACTOR = 1.65

    def __init__(self):
        self._std_nodi_credit_registry: Dict[str, StudentsNotificationDispatcherCreditLedgerRecord] = {}
        self._std_nodi_credit_audit: List[str] = []

    def upsert_credit_ledger_nodi(self, rec_id: str, value: float, stage: str = "PROBATION") -> StudentsNotificationDispatcherCreditLedgerRecord:
        """Create or update CreditLedger record with credit_load in notification_dispatcher."""
        std_nodi_credit_rec = StudentsNotificationDispatcherCreditLedgerRecord(
            credit_ledger_id=rec_id,
            students_nodi_stage=stage,
            credit_load_nodi=float(value),
        )
        self._std_nodi_credit_registry[rec_id] = std_nodi_credit_rec
        self._std_nodi_credit_audit.append(f"STD:nodi:CreditLedger:{rec_id}={value:.2f}")
        return std_nodi_credit_rec

    def entropy_credit_ledger_buckets(self, std_nodi_credit_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for CreditLedger."""
        if not std_nodi_credit_points:
            return {"entity": "CreditLedger", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        std_nodi_credit_lo, std_nodi_credit_hi = min(std_nodi_credit_points), max(std_nodi_credit_points)
        std_nodi_credit_span = (std_nodi_credit_hi - std_nodi_credit_lo) or 1.0
        std_nodi_credit_hist = [0] * bins
        for std_nodi_credit_p in std_nodi_credit_points:
            std_nodi_credit_bi = min(bins - 1, int(((std_nodi_credit_p - std_nodi_credit_lo) / std_nodi_credit_span) * bins))
            std_nodi_credit_hist[std_nodi_credit_bi] += 1
        std_nodi_credit_tot = float(len(std_nodi_credit_points))
        std_nodi_credit_ent = -sum((c / std_nodi_credit_tot) * math.log2(c / std_nodi_credit_tot) for c in std_nodi_credit_hist if c > 0)
        return {
            "entity": "CreditLedger",
            "bins": std_nodi_credit_hist,
            "entropy": round(std_nodi_credit_ent, 4),
        }

    def filter_credit_ledger_above_nodi(self, min_credit_load: float = 11.0) -> List[StudentsNotificationDispatcherCreditLedgerRecord]:
        """Return CreditLedger records in notification_dispatcher where credit_load_nodi >= threshold."""
        return [r for r in self._std_nodi_credit_registry.values() if r.credit_load_nodi >= min_credit_load]

    def export_credit_ledger_snapshot_nodi(self) -> str:
        """Serialize CreditLedger notification_dispatcher registry state as JSON snapshot."""
        std_nodi_credit_rows = [
            {
                "id": r.credit_ledger_id,
                "stage": r.students_nodi_stage,
                "credit_load": r.credit_load_nodi,
                "score": r.compute_credit_ledger_score_nodi(),
            }
            for r in self._std_nodi_credit_registry.values()
        ]
        return json.dumps({"domain": "students", "module": "notification_dispatcher", "entity": "CreditLedger", "rows": std_nodi_credit_rows}, indent=2)

@dataclass
class StudentsNotificationDispatcherGpaSnapshotRecord:
    """Alert & Notification Dispatcher record for GpaSnapshot in Students (STD)."""
    gpa_snapshot_id: str
    students_nodi_stage: str = "GRADUATED"
    risk_index_nodi: float = 16.0
    std_nodi_gpa_sn_tags: List[str] = field(default_factory=lambda: ["STD", "nodi", "gpa_snapshot"])
    std_nodi_gpa_sn_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_snapshot_score_nodi(self, weight: float = 1.82) -> float:
        """Evaluate nodi weighted risk_index score for GpaSnapshot."""
        std_nodi_gpa_sn_raw = (self.risk_index_nodi * weight) + 1.0
        std_nodi_gpa_sn_clamped = max(15.0, min(143.0, std_nodi_gpa_sn_raw))
        return round(std_nodi_gpa_sn_clamped, 4)

    def validate_gpa_snapshot_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify GpaSnapshot notification_dispatcher invariants and risk_index bounds [15.0, 143.0]."""
        std_nodi_gpa_sn_issues: List[str] = []
        if not self.gpa_snapshot_id:
            std_nodi_gpa_sn_issues.append("STD-nodi-04: missing gpa_snapshot_id")
        if self.risk_index_nodi < 15.0 or self.risk_index_nodi > 143.0:
            std_nodi_gpa_sn_issues.append(f"STD-nodi-04: risk_index={self.risk_index_nodi} outside [15.0, 143.0]")
        if self.students_nodi_stage not in STD_NOTIFICATION_DISPATCHER_STATES:
            std_nodi_gpa_sn_issues.append(f"STD-nodi-04: invalid stage {self.students_nodi_stage}")
        return len(std_nodi_gpa_sn_issues) == 0, std_nodi_gpa_sn_issues


class StudentsNotificationDispatcherGpaSnapshotProcessor:
    """Alert & Notification Dispatcher processor for GpaSnapshot within Students (STD)."""

    STD_GPA_SNAPSHOT_LIMIT = 143
    STD_GPA_SNAPSHOT_FACTOR = 1.82

    def __init__(self):
        self._std_nodi_gpa_sn_registry: Dict[str, StudentsNotificationDispatcherGpaSnapshotRecord] = {}
        self._std_nodi_gpa_sn_audit: List[str] = []

    def upsert_gpa_snapshot_nodi(self, rec_id: str, value: float, stage: str = "GRADUATED") -> StudentsNotificationDispatcherGpaSnapshotRecord:
        """Create or update GpaSnapshot record with risk_index in notification_dispatcher."""
        std_nodi_gpa_sn_rec = StudentsNotificationDispatcherGpaSnapshotRecord(
            gpa_snapshot_id=rec_id,
            students_nodi_stage=stage,
            risk_index_nodi=float(value),
        )
        self._std_nodi_gpa_sn_registry[rec_id] = std_nodi_gpa_sn_rec
        self._std_nodi_gpa_sn_audit.append(f"STD:nodi:GpaSnapshot:{rec_id}={value:.2f}")
        return std_nodi_gpa_sn_rec

    def evaluate_gpa_snapshot_cohort(self, std_nodi_gpa_sn_samples: List[float]) -> Dict[str, Any]:
        """Compute GpaSnapshot cohort dispersion and z-score outlier count."""
        if not std_nodi_gpa_sn_samples:
            return {"entity": "GpaSnapshot", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        std_nodi_gpa_sn_scaled = [round((v * self.STD_GPA_SNAPSHOT_FACTOR) + 1.0, 4) for v in std_nodi_gpa_sn_samples]
        std_nodi_gpa_sn_n = len(std_nodi_gpa_sn_scaled)
        std_nodi_gpa_sn_mean = sum(std_nodi_gpa_sn_scaled) / float(std_nodi_gpa_sn_n)
        std_nodi_gpa_sn_var = sum((x - std_nodi_gpa_sn_mean) ** 2 for x in std_nodi_gpa_sn_scaled) / float(std_nodi_gpa_sn_n)
        std_nodi_gpa_sn_std = math.sqrt(std_nodi_gpa_sn_var) or 1e-6
        std_nodi_gpa_sn_outliers = sum(1 for x in std_nodi_gpa_sn_scaled if abs(x - std_nodi_gpa_sn_mean) > 2.0 * std_nodi_gpa_sn_std)
        return {
            "entity": "GpaSnapshot",
            "metric": "risk_index",
            "count": std_nodi_gpa_sn_n,
            "mean": round(std_nodi_gpa_sn_mean, 4),
            "std_dev": round(std_nodi_gpa_sn_std, 4),
            "outliers": std_nodi_gpa_sn_outliers,
        }

    def filter_gpa_snapshot_above_nodi(self, min_risk_index: float = 25.5) -> List[StudentsNotificationDispatcherGpaSnapshotRecord]:
        """Return GpaSnapshot records in notification_dispatcher where risk_index_nodi >= threshold."""
        return [r for r in self._std_nodi_gpa_sn_registry.values() if r.risk_index_nodi >= min_risk_index]

    def export_gpa_snapshot_snapshot_nodi(self) -> str:
        """Serialize GpaSnapshot notification_dispatcher registry state as JSON snapshot."""
        std_nodi_gpa_sn_rows = [
            {
                "id": r.gpa_snapshot_id,
                "stage": r.students_nodi_stage,
                "risk_index": r.risk_index_nodi,
                "score": r.compute_gpa_snapshot_score_nodi(),
            }
            for r in self._std_nodi_gpa_sn_registry.values()
        ]
        return json.dumps({"domain": "students", "module": "notification_dispatcher", "entity": "GpaSnapshot", "rows": std_nodi_gpa_sn_rows}, indent=2)

@dataclass
class StudentsNotificationDispatcherHonorStatusRecord:
    """Alert & Notification Dispatcher record for HonorStatus in Students (STD)."""
    honor_status_id: str
    students_nodi_stage: str = "ADMITTED"
    term_gpa_nodi: float = 5.3
    std_nodi_honor__tags: List[str] = field(default_factory=lambda: ["STD", "nodi", "honor_status"])
    std_nodi_honor__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_honor_status_score_nodi(self, weight: float = 1.14) -> float:
        """Evaluate nodi weighted term_gpa score for HonorStatus."""
        std_nodi_honor__raw = (self.term_gpa_nodi * weight) + 4.3
        std_nodi_honor__clamped = max(1.0, min(172.0, std_nodi_honor__raw))
        return round(std_nodi_honor__clamped, 4)

    def validate_honor_status_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify HonorStatus notification_dispatcher invariants and term_gpa bounds [1.0, 172.0]."""
        std_nodi_honor__issues: List[str] = []
        if not self.honor_status_id:
            std_nodi_honor__issues.append("STD-nodi-05: missing honor_status_id")
        if self.term_gpa_nodi < 1.0 or self.term_gpa_nodi > 172.0:
            std_nodi_honor__issues.append(f"STD-nodi-05: term_gpa={self.term_gpa_nodi} outside [1.0, 172.0]")
        if self.students_nodi_stage not in STD_NOTIFICATION_DISPATCHER_STATES:
            std_nodi_honor__issues.append(f"STD-nodi-05: invalid stage {self.students_nodi_stage}")
        return len(std_nodi_honor__issues) == 0, std_nodi_honor__issues


class StudentsNotificationDispatcherHonorStatusProcessor:
    """Alert & Notification Dispatcher processor for HonorStatus within Students (STD)."""

    STD_HONOR_STATUS_LIMIT = 172
    STD_HONOR_STATUS_FACTOR = 1.14

    def __init__(self):
        self._std_nodi_honor__registry: Dict[str, StudentsNotificationDispatcherHonorStatusRecord] = {}
        self._std_nodi_honor__audit: List[str] = []

    def upsert_honor_status_nodi(self, rec_id: str, value: float, stage: str = "ADMITTED") -> StudentsNotificationDispatcherHonorStatusRecord:
        """Create or update HonorStatus record with term_gpa in notification_dispatcher."""
        std_nodi_honor__rec = StudentsNotificationDispatcherHonorStatusRecord(
            honor_status_id=rec_id,
            students_nodi_stage=stage,
            term_gpa_nodi=float(value),
        )
        self._std_nodi_honor__registry[rec_id] = std_nodi_honor__rec
        self._std_nodi_honor__audit.append(f"STD:nodi:HonorStatus:{rec_id}={value:.2f}")
        return std_nodi_honor__rec

    def smooth_honor_status_series(self, std_nodi_honor__series: List[float], alpha: float = 0.55) -> Dict[str, Any]:
        """Apply exponential smoothing over HonorStatus term_gpa time series."""
        if not std_nodi_honor__series:
            return {"entity": "HonorStatus", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        std_nodi_honor__ema = std_nodi_honor__series[0] * self.STD_HONOR_STATUS_FACTOR
        std_nodi_honor__prev = std_nodi_honor__ema
        for std_nodi_honor__pt in std_nodi_honor__series[1:]:
            std_nodi_honor__prev = std_nodi_honor__ema
            std_nodi_honor__adj = (std_nodi_honor__pt * self.STD_HONOR_STATUS_FACTOR) + 4.3
            std_nodi_honor__ema = (alpha * std_nodi_honor__adj) + ((1.0 - alpha) * std_nodi_honor__ema)
        return {
            "entity": "HonorStatus",
            "metric": "term_gpa",
            "ema": round(std_nodi_honor__ema, 4),
            "slope": round(std_nodi_honor__ema - std_nodi_honor__prev, 4),
        }

    def filter_honor_status_above_nodi(self, min_term_gpa: float = 15.0) -> List[StudentsNotificationDispatcherHonorStatusRecord]:
        """Return HonorStatus records in notification_dispatcher where term_gpa_nodi >= threshold."""
        return [r for r in self._std_nodi_honor__registry.values() if r.term_gpa_nodi >= min_term_gpa]

    def export_honor_status_snapshot_nodi(self) -> str:
        """Serialize HonorStatus notification_dispatcher registry state as JSON snapshot."""
        std_nodi_honor__rows = [
            {
                "id": r.honor_status_id,
                "stage": r.students_nodi_stage,
                "term_gpa": r.term_gpa_nodi,
                "score": r.compute_honor_status_score_nodi(),
            }
            for r in self._std_nodi_honor__registry.values()
        ]
        return json.dumps({"domain": "students", "module": "notification_dispatcher", "entity": "HonorStatus", "rows": std_nodi_honor__rows}, indent=2)

@dataclass
class StudentsNotificationDispatcherHoldFlagRecord:
    """Alert & Notification Dispatcher record for HoldFlag in Students (STD)."""
    hold_flag_id: str
    students_nodi_stage: str = "ACTIVE"
    cum_gpa_nodi: float = 14.9
    std_nodi_hold_f_tags: List[str] = field(default_factory=lambda: ["STD", "nodi", "hold_flag"])
    std_nodi_hold_f_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hold_flag_score_nodi(self, weight: float = 1.31) -> float:
        """Evaluate nodi weighted cum_gpa score for HoldFlag."""
        std_nodi_hold_f_raw = (self.cum_gpa_nodi * weight) + 2.9
        std_nodi_hold_f_clamped = max(12.0, min(51.0, std_nodi_hold_f_raw))
        return round(std_nodi_hold_f_clamped, 4)

    def validate_hold_flag_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify HoldFlag notification_dispatcher invariants and cum_gpa bounds [12.0, 51.0]."""
        std_nodi_hold_f_issues: List[str] = []
        if not self.hold_flag_id:
            std_nodi_hold_f_issues.append("STD-nodi-06: missing hold_flag_id")
        if self.cum_gpa_nodi < 12.0 or self.cum_gpa_nodi > 51.0:
            std_nodi_hold_f_issues.append(f"STD-nodi-06: cum_gpa={self.cum_gpa_nodi} outside [12.0, 51.0]")
        if self.students_nodi_stage not in STD_NOTIFICATION_DISPATCHER_STATES:
            std_nodi_hold_f_issues.append(f"STD-nodi-06: invalid stage {self.students_nodi_stage}")
        return len(std_nodi_hold_f_issues) == 0, std_nodi_hold_f_issues


class StudentsNotificationDispatcherHoldFlagProcessor:
    """Alert & Notification Dispatcher processor for HoldFlag within Students (STD)."""

    STD_HOLD_FLAG_LIMIT = 51
    STD_HOLD_FLAG_FACTOR = 1.31

    def __init__(self):
        self._std_nodi_hold_f_registry: Dict[str, StudentsNotificationDispatcherHoldFlagRecord] = {}
        self._std_nodi_hold_f_audit: List[str] = []

    def upsert_hold_flag_nodi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> StudentsNotificationDispatcherHoldFlagRecord:
        """Create or update HoldFlag record with cum_gpa in notification_dispatcher."""
        std_nodi_hold_f_rec = StudentsNotificationDispatcherHoldFlagRecord(
            hold_flag_id=rec_id,
            students_nodi_stage=stage,
            cum_gpa_nodi=float(value),
        )
        self._std_nodi_hold_f_registry[rec_id] = std_nodi_hold_f_rec
        self._std_nodi_hold_f_audit.append(f"STD:nodi:HoldFlag:{rec_id}={value:.2f}")
        return std_nodi_hold_f_rec

    def quantiles_hold_flag_band(self, std_nodi_hold_f_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for HoldFlag cum_gpa."""
        if not std_nodi_hold_f_values:
            return {"entity": "HoldFlag", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        std_nodi_hold_f_sorted = sorted(round(v * self.STD_HOLD_FLAG_FACTOR + 2.9, 4) for v in std_nodi_hold_f_values)
        std_nodi_hold_f_k = len(std_nodi_hold_f_sorted) - 1
        std_nodi_hold_f_p25 = std_nodi_hold_f_sorted[int(0.25 * std_nodi_hold_f_k)]
        std_nodi_hold_f_p50 = std_nodi_hold_f_sorted[int(0.50 * std_nodi_hold_f_k)]
        std_nodi_hold_f_p90 = std_nodi_hold_f_sorted[int(0.90 * std_nodi_hold_f_k)]
        return {
            "entity": "HoldFlag",
            "metric": "cum_gpa",
            "p25": std_nodi_hold_f_p25,
            "p50": std_nodi_hold_f_p50,
            "p90": std_nodi_hold_f_p90,
        }

    def filter_hold_flag_above_nodi(self, min_cum_gpa: float = 29.5) -> List[StudentsNotificationDispatcherHoldFlagRecord]:
        """Return HoldFlag records in notification_dispatcher where cum_gpa_nodi >= threshold."""
        return [r for r in self._std_nodi_hold_f_registry.values() if r.cum_gpa_nodi >= min_cum_gpa]

    def export_hold_flag_snapshot_nodi(self) -> str:
        """Serialize HoldFlag notification_dispatcher registry state as JSON snapshot."""
        std_nodi_hold_f_rows = [
            {
                "id": r.hold_flag_id,
                "stage": r.students_nodi_stage,
                "cum_gpa": r.cum_gpa_nodi,
                "score": r.compute_hold_flag_score_nodi(),
            }
            for r in self._std_nodi_hold_f_registry.values()
        ]
        return json.dumps({"domain": "students", "module": "notification_dispatcher", "entity": "HoldFlag", "rows": std_nodi_hold_f_rows}, indent=2)
