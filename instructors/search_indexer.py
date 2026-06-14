"""Enterprise LMS Instructors: Full-Text Search Indexer.

Domain Code: INS | Module: instructors.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_SEARCH_INDEXER_VERSION = "2.6.6"
INS_SEARCH_INDEXER_SEED = 316
INS_SEARCH_INDEXER_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_SEARCH_INDEXER_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsSearchIndexerDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.41
    eval_rating: float = 1.8
    response_hrs: float = 56.0
    cohort_size: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_search_indexer_316"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_ins_map(self) -> Dict[str, Any]:
        """Convert FacultyProfile descriptor to canonical dictionary."""
        return {
            "instructors_uid": self.instructors_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "teaching_load": self.teaching_load,
            "eval_rating": self.eval_rating,
            "response_hrs": self.response_hrs,
            "cohort_size": self.cohort_size,
            "signature": self.signature_ins(),
        }

class InstructorsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Instructors (INS)."""

    def __init__(self):
        self._instructors_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_ins(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_faculty_profile(self, doc_id: str, text: str) -> int:
        """Index FacultyProfile document text into inverted postings."""
        tokens = self._tokenize_ins(text)
        self._instructors_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_workload_quota(self, query: str, limit: int = 11) -> List[Tuple[str, float]]:
        """Rank matching WorkloadQuota documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_ins(query)
        n_docs = len(self._instructors_docs)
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
class InstructorsSearchIndexerFacultyProfileRecord:
    """Full-Text Search Indexer record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_sein_stage: str = "ONBOARDED"
    teaching_load_sein: float = 17.8
    ins_sein_facult_tags: List[str] = field(default_factory=lambda: ["INS", "sein", "faculty_profile"])
    ins_sein_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_sein(self, weight: float = 1.61) -> float:
        """Evaluate sein weighted teaching_load score for FacultyProfile."""
        ins_sein_facult_raw = (self.teaching_load_sein * weight) + 0.8
        ins_sein_facult_clamped = max(17.0, min(66.0, ins_sein_facult_raw))
        return round(ins_sein_facult_clamped, 4)

    def validate_faculty_profile_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile search_indexer invariants and teaching_load bounds [17.0, 66.0]."""
        ins_sein_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_sein_facult_issues.append("INS-sein-01: missing faculty_profile_id")
        if self.teaching_load_sein < 17.0 or self.teaching_load_sein > 66.0:
            ins_sein_facult_issues.append(f"INS-sein-01: teaching_load={self.teaching_load_sein} outside [17.0, 66.0]")
        if self.instructors_sein_stage not in INS_SEARCH_INDEXER_STATES:
            ins_sein_facult_issues.append(f"INS-sein-01: invalid stage {self.instructors_sein_stage}")
        return len(ins_sein_facult_issues) == 0, ins_sein_facult_issues


class InstructorsSearchIndexerFacultyProfileProcessor:
    """Full-Text Search Indexer processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 66
    INS_FACULTY_PROFILE_FACTOR = 1.61

    def __init__(self):
        self._ins_sein_facult_registry: Dict[str, InstructorsSearchIndexerFacultyProfileRecord] = {}
        self._ins_sein_facult_audit: List[str] = []

    def upsert_faculty_profile_sein(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsSearchIndexerFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in search_indexer."""
        ins_sein_facult_rec = InstructorsSearchIndexerFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_sein_stage=stage,
            teaching_load_sein=float(value),
        )
        self._ins_sein_facult_registry[rec_id] = ins_sein_facult_rec
        self._ins_sein_facult_audit.append(f"INS:sein:FacultyProfile:{rec_id}={value:.2f}")
        return ins_sein_facult_rec

    def evaluate_faculty_profile_cohort(self, ins_sein_facult_samples: List[float]) -> Dict[str, Any]:
        """Compute FacultyProfile cohort dispersion and z-score outlier count."""
        if not ins_sein_facult_samples:
            return {"entity": "FacultyProfile", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        ins_sein_facult_scaled = [round((v * self.INS_FACULTY_PROFILE_FACTOR) + 0.8, 4) for v in ins_sein_facult_samples]
        ins_sein_facult_n = len(ins_sein_facult_scaled)
        ins_sein_facult_mean = sum(ins_sein_facult_scaled) / float(ins_sein_facult_n)
        ins_sein_facult_var = sum((x - ins_sein_facult_mean) ** 2 for x in ins_sein_facult_scaled) / float(ins_sein_facult_n)
        ins_sein_facult_std = math.sqrt(ins_sein_facult_var) or 1e-6
        ins_sein_facult_outliers = sum(1 for x in ins_sein_facult_scaled if abs(x - ins_sein_facult_mean) > 2.0 * ins_sein_facult_std)
        return {
            "entity": "FacultyProfile",
            "metric": "teaching_load",
            "count": ins_sein_facult_n,
            "mean": round(ins_sein_facult_mean, 4),
            "std_dev": round(ins_sein_facult_std, 4),
            "outliers": ins_sein_facult_outliers,
        }

    def filter_faculty_profile_above_sein(self, min_teaching_load: float = 17.0) -> List[InstructorsSearchIndexerFacultyProfileRecord]:
        """Return FacultyProfile records in search_indexer where teaching_load_sein >= threshold."""
        return [r for r in self._ins_sein_facult_registry.values() if r.teaching_load_sein >= min_teaching_load]

    def export_faculty_profile_snapshot_sein(self) -> str:
        """Serialize FacultyProfile search_indexer registry state as JSON snapshot."""
        ins_sein_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_sein_stage,
                "teaching_load": r.teaching_load_sein,
                "score": r.compute_faculty_profile_score_sein(),
            }
            for r in self._ins_sein_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "search_indexer", "entity": "FacultyProfile", "rows": ins_sein_facult_rows}, indent=2)

@dataclass
class InstructorsSearchIndexerWorkloadQuotaRecord:
    """Full-Text Search Indexer record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_sein_stage: str = "ASSIGNED"
    eval_rating_sein: float = 7.2
    ins_sein_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "sein", "workload_quota"])
    ins_sein_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_sein(self, weight: float = 1.78) -> float:
        """Evaluate sein weighted eval_rating score for WorkloadQuota."""
        ins_sein_worklo_raw = (self.eval_rating_sein * weight) + 4.2
        ins_sein_worklo_clamped = max(3.0, min(95.0, ins_sein_worklo_raw))
        return round(ins_sein_worklo_clamped, 4)

    def validate_workload_quota_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota search_indexer invariants and eval_rating bounds [3.0, 95.0]."""
        ins_sein_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_sein_worklo_issues.append("INS-sein-02: missing workload_quota_id")
        if self.eval_rating_sein < 3.0 or self.eval_rating_sein > 95.0:
            ins_sein_worklo_issues.append(f"INS-sein-02: eval_rating={self.eval_rating_sein} outside [3.0, 95.0]")
        if self.instructors_sein_stage not in INS_SEARCH_INDEXER_STATES:
            ins_sein_worklo_issues.append(f"INS-sein-02: invalid stage {self.instructors_sein_stage}")
        return len(ins_sein_worklo_issues) == 0, ins_sein_worklo_issues


class InstructorsSearchIndexerWorkloadQuotaProcessor:
    """Full-Text Search Indexer processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 95
    INS_WORKLOAD_QUOTA_FACTOR = 1.78

    def __init__(self):
        self._ins_sein_worklo_registry: Dict[str, InstructorsSearchIndexerWorkloadQuotaRecord] = {}
        self._ins_sein_worklo_audit: List[str] = []

    def upsert_workload_quota_sein(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsSearchIndexerWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in search_indexer."""
        ins_sein_worklo_rec = InstructorsSearchIndexerWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_sein_stage=stage,
            eval_rating_sein=float(value),
        )
        self._ins_sein_worklo_registry[rec_id] = ins_sein_worklo_rec
        self._ins_sein_worklo_audit.append(f"INS:sein:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_sein_worklo_rec

    def smooth_workload_quota_series(self, ins_sein_worklo_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over WorkloadQuota eval_rating time series."""
        if not ins_sein_worklo_series:
            return {"entity": "WorkloadQuota", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        ins_sein_worklo_ema = ins_sein_worklo_series[0] * self.INS_WORKLOAD_QUOTA_FACTOR
        ins_sein_worklo_prev = ins_sein_worklo_ema
        for ins_sein_worklo_pt in ins_sein_worklo_series[1:]:
            ins_sein_worklo_prev = ins_sein_worklo_ema
            ins_sein_worklo_adj = (ins_sein_worklo_pt * self.INS_WORKLOAD_QUOTA_FACTOR) + 4.2
            ins_sein_worklo_ema = (alpha * ins_sein_worklo_adj) + ((1.0 - alpha) * ins_sein_worklo_ema)
        return {
            "entity": "WorkloadQuota",
            "metric": "eval_rating",
            "ema": round(ins_sein_worklo_ema, 4),
            "slope": round(ins_sein_worklo_ema - ins_sein_worklo_prev, 4),
        }

    def filter_workload_quota_above_sein(self, min_eval_rating: float = 6.5) -> List[InstructorsSearchIndexerWorkloadQuotaRecord]:
        """Return WorkloadQuota records in search_indexer where eval_rating_sein >= threshold."""
        return [r for r in self._ins_sein_worklo_registry.values() if r.eval_rating_sein >= min_eval_rating]

    def export_workload_quota_snapshot_sein(self) -> str:
        """Serialize WorkloadQuota search_indexer registry state as JSON snapshot."""
        ins_sein_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_sein_stage,
                "eval_rating": r.eval_rating_sein,
                "score": r.compute_workload_quota_score_sein(),
            }
            for r in self._ins_sein_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "search_indexer", "entity": "WorkloadQuota", "rows": ins_sein_worklo_rows}, indent=2)

@dataclass
class InstructorsSearchIndexerOfficeSlotRecord:
    """Full-Text Search Indexer record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_sein_stage: str = "ACTIVE"
    response_hrs_sein: float = 16.9
    ins_sein_office_tags: List[str] = field(default_factory=lambda: ["INS", "sein", "office_slot"])
    ins_sein_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_sein(self, weight: float = 1.1) -> float:
        """Evaluate sein weighted response_hrs score for OfficeSlot."""
        ins_sein_office_raw = (self.response_hrs_sein * weight) + 2.9
        ins_sein_office_clamped = max(14.0, min(124.0, ins_sein_office_raw))
        return round(ins_sein_office_clamped, 4)

    def validate_office_slot_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot search_indexer invariants and response_hrs bounds [14.0, 124.0]."""
        ins_sein_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_sein_office_issues.append("INS-sein-03: missing office_slot_id")
        if self.response_hrs_sein < 14.0 or self.response_hrs_sein > 124.0:
            ins_sein_office_issues.append(f"INS-sein-03: response_hrs={self.response_hrs_sein} outside [14.0, 124.0]")
        if self.instructors_sein_stage not in INS_SEARCH_INDEXER_STATES:
            ins_sein_office_issues.append(f"INS-sein-03: invalid stage {self.instructors_sein_stage}")
        return len(ins_sein_office_issues) == 0, ins_sein_office_issues


class InstructorsSearchIndexerOfficeSlotProcessor:
    """Full-Text Search Indexer processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 124
    INS_OFFICE_SLOT_FACTOR = 1.1

    def __init__(self):
        self._ins_sein_office_registry: Dict[str, InstructorsSearchIndexerOfficeSlotRecord] = {}
        self._ins_sein_office_audit: List[str] = []

    def upsert_office_slot_sein(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsSearchIndexerOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in search_indexer."""
        ins_sein_office_rec = InstructorsSearchIndexerOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_sein_stage=stage,
            response_hrs_sein=float(value),
        )
        self._ins_sein_office_registry[rec_id] = ins_sein_office_rec
        self._ins_sein_office_audit.append(f"INS:sein:OfficeSlot:{rec_id}={value:.2f}")
        return ins_sein_office_rec

    def quantiles_office_slot_band(self, ins_sein_office_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for OfficeSlot response_hrs."""
        if not ins_sein_office_values:
            return {"entity": "OfficeSlot", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_sein_office_sorted = sorted(round(v * self.INS_OFFICE_SLOT_FACTOR + 2.9, 4) for v in ins_sein_office_values)
        ins_sein_office_k = len(ins_sein_office_sorted) - 1
        ins_sein_office_p25 = ins_sein_office_sorted[int(0.25 * ins_sein_office_k)]
        ins_sein_office_p50 = ins_sein_office_sorted[int(0.50 * ins_sein_office_k)]
        ins_sein_office_p90 = ins_sein_office_sorted[int(0.90 * ins_sein_office_k)]
        return {
            "entity": "OfficeSlot",
            "metric": "response_hrs",
            "p25": ins_sein_office_p25,
            "p50": ins_sein_office_p50,
            "p90": ins_sein_office_p90,
        }

    def filter_office_slot_above_sein(self, min_response_hrs: float = 21.0) -> List[InstructorsSearchIndexerOfficeSlotRecord]:
        """Return OfficeSlot records in search_indexer where response_hrs_sein >= threshold."""
        return [r for r in self._ins_sein_office_registry.values() if r.response_hrs_sein >= min_response_hrs]

    def export_office_slot_snapshot_sein(self) -> str:
        """Serialize OfficeSlot search_indexer registry state as JSON snapshot."""
        ins_sein_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_sein_stage,
                "response_hrs": r.response_hrs_sein,
                "score": r.compute_office_slot_score_sein(),
            }
            for r in self._ins_sein_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "search_indexer", "entity": "OfficeSlot", "rows": ins_sein_office_rows}, indent=2)

@dataclass
class InstructorsSearchIndexerPeerEvalRecord:
    """Full-Text Search Indexer record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_sein_stage: str = "SABBATICAL"
    cohort_size_sein: float = 26.6
    ins_sein_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "sein", "peer_eval"])
    ins_sein_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_sein(self, weight: float = 1.27) -> float:
        """Evaluate sein weighted cohort_size score for PeerEval."""
        ins_sein_peer_e_raw = (self.cohort_size_sein * weight) + 1.6
        ins_sein_peer_e_clamped = max(25.0, min(153.0, ins_sein_peer_e_raw))
        return round(ins_sein_peer_e_clamped, 4)

    def validate_peer_eval_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval search_indexer invariants and cohort_size bounds [25.0, 153.0]."""
        ins_sein_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_sein_peer_e_issues.append("INS-sein-04: missing peer_eval_id")
        if self.cohort_size_sein < 25.0 or self.cohort_size_sein > 153.0:
            ins_sein_peer_e_issues.append(f"INS-sein-04: cohort_size={self.cohort_size_sein} outside [25.0, 153.0]")
        if self.instructors_sein_stage not in INS_SEARCH_INDEXER_STATES:
            ins_sein_peer_e_issues.append(f"INS-sein-04: invalid stage {self.instructors_sein_stage}")
        return len(ins_sein_peer_e_issues) == 0, ins_sein_peer_e_issues


class InstructorsSearchIndexerPeerEvalProcessor:
    """Full-Text Search Indexer processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 153
    INS_PEER_EVAL_FACTOR = 1.27

    def __init__(self):
        self._ins_sein_peer_e_registry: Dict[str, InstructorsSearchIndexerPeerEvalRecord] = {}
        self._ins_sein_peer_e_audit: List[str] = []

    def upsert_peer_eval_sein(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsSearchIndexerPeerEvalRecord:
        """Create or update PeerEval record with cohort_size in search_indexer."""
        ins_sein_peer_e_rec = InstructorsSearchIndexerPeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_sein_stage=stage,
            cohort_size_sein=float(value),
        )
        self._ins_sein_peer_e_registry[rec_id] = ins_sein_peer_e_rec
        self._ins_sein_peer_e_audit.append(f"INS:sein:PeerEval:{rec_id}={value:.2f}")
        return ins_sein_peer_e_rec

    def audit_peer_eval_drift(self, ins_sein_peer_e_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PeerEval threshold drift and integrity digest."""
        ins_sein_peer_e_breaches = [x for x in ins_sein_peer_e_obs if x < 25.0 or x > 153.0]
        ins_sein_peer_e_digest_src = f"INS:sein:PeerEval:{len(ins_sein_peer_e_obs)}:{len(ins_sein_peer_e_breaches)}"
        ins_sein_peer_e_digest = hashlib.sha256(ins_sein_peer_e_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_sein_peer_e_ratio = round(len(ins_sein_peer_e_breaches) / float(len(ins_sein_peer_e_obs)), 4) if ins_sein_peer_e_obs else 0.0
        return {
            "entity": "PeerEval",
            "total": len(ins_sein_peer_e_obs),
            "breaches": len(ins_sein_peer_e_breaches),
            "breach_ratio": ins_sein_peer_e_ratio,
            "digest": ins_sein_peer_e_digest,
        }

    def filter_peer_eval_above_sein(self, min_cohort_size: float = 35.5) -> List[InstructorsSearchIndexerPeerEvalRecord]:
        """Return PeerEval records in search_indexer where cohort_size_sein >= threshold."""
        return [r for r in self._ins_sein_peer_e_registry.values() if r.cohort_size_sein >= min_cohort_size]

    def export_peer_eval_snapshot_sein(self) -> str:
        """Serialize PeerEval search_indexer registry state as JSON snapshot."""
        ins_sein_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_sein_stage,
                "cohort_size": r.cohort_size_sein,
                "score": r.compute_peer_eval_score_sein(),
            }
            for r in self._ins_sein_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "search_indexer", "entity": "PeerEval", "rows": ins_sein_peer_e_rows}, indent=2)

@dataclass
class InstructorsSearchIndexerCourseLeadRecord:
    """Full-Text Search Indexer record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_sein_stage: str = "ONBOARDED"
    teaching_load_sein: float = 11.3
    ins_sein_course_tags: List[str] = field(default_factory=lambda: ["INS", "sein", "course_lead"])
    ins_sein_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_sein(self, weight: float = 1.44) -> float:
        """Evaluate sein weighted teaching_load score for CourseLead."""
        ins_sein_course_raw = (self.teaching_load_sein * weight) + 0.3
        ins_sein_course_clamped = max(11.0, min(182.0, ins_sein_course_raw))
        return round(ins_sein_course_clamped, 4)

    def validate_course_lead_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead search_indexer invariants and teaching_load bounds [11.0, 182.0]."""
        ins_sein_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_sein_course_issues.append("INS-sein-05: missing course_lead_id")
        if self.teaching_load_sein < 11.0 or self.teaching_load_sein > 182.0:
            ins_sein_course_issues.append(f"INS-sein-05: teaching_load={self.teaching_load_sein} outside [11.0, 182.0]")
        if self.instructors_sein_stage not in INS_SEARCH_INDEXER_STATES:
            ins_sein_course_issues.append(f"INS-sein-05: invalid stage {self.instructors_sein_stage}")
        return len(ins_sein_course_issues) == 0, ins_sein_course_issues


class InstructorsSearchIndexerCourseLeadProcessor:
    """Full-Text Search Indexer processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 182
    INS_COURSE_LEAD_FACTOR = 1.44

    def __init__(self):
        self._ins_sein_course_registry: Dict[str, InstructorsSearchIndexerCourseLeadRecord] = {}
        self._ins_sein_course_audit: List[str] = []

    def upsert_course_lead_sein(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsSearchIndexerCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in search_indexer."""
        ins_sein_course_rec = InstructorsSearchIndexerCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_sein_stage=stage,
            teaching_load_sein=float(value),
        )
        self._ins_sein_course_registry[rec_id] = ins_sein_course_rec
        self._ins_sein_course_audit.append(f"INS:sein:CourseLead:{rec_id}={value:.2f}")
        return ins_sein_course_rec

    def entropy_course_lead_buckets(self, ins_sein_course_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CourseLead."""
        if not ins_sein_course_points:
            return {"entity": "CourseLead", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        ins_sein_course_lo, ins_sein_course_hi = min(ins_sein_course_points), max(ins_sein_course_points)
        ins_sein_course_span = (ins_sein_course_hi - ins_sein_course_lo) or 1.0
        ins_sein_course_hist = [0] * bins
        for ins_sein_course_p in ins_sein_course_points:
            ins_sein_course_bi = min(bins - 1, int(((ins_sein_course_p - ins_sein_course_lo) / ins_sein_course_span) * bins))
            ins_sein_course_hist[ins_sein_course_bi] += 1
        ins_sein_course_tot = float(len(ins_sein_course_points))
        ins_sein_course_ent = -sum((c / ins_sein_course_tot) * math.log2(c / ins_sein_course_tot) for c in ins_sein_course_hist if c > 0)
        return {
            "entity": "CourseLead",
            "bins": ins_sein_course_hist,
            "entropy": round(ins_sein_course_ent, 4),
        }

    def filter_course_lead_above_sein(self, min_teaching_load: float = 25.0) -> List[InstructorsSearchIndexerCourseLeadRecord]:
        """Return CourseLead records in search_indexer where teaching_load_sein >= threshold."""
        return [r for r in self._ins_sein_course_registry.values() if r.teaching_load_sein >= min_teaching_load]

    def export_course_lead_snapshot_sein(self) -> str:
        """Serialize CourseLead search_indexer registry state as JSON snapshot."""
        ins_sein_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_sein_stage,
                "teaching_load": r.teaching_load_sein,
                "score": r.compute_course_lead_score_sein(),
            }
            for r in self._ins_sein_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "search_indexer", "entity": "CourseLead", "rows": ins_sein_course_rows}, indent=2)

@dataclass
class InstructorsSearchIndexerCredentialRecordRecord:
    """Full-Text Search Indexer record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_sein_stage: str = "ASSIGNED"
    eval_rating_sein: float = 25.7
    ins_sein_creden_tags: List[str] = field(default_factory=lambda: ["INS", "sein", "credential_record"])
    ins_sein_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_sein(self, weight: float = 1.61) -> float:
        """Evaluate sein weighted eval_rating score for CredentialRecord."""
        ins_sein_creden_raw = (self.eval_rating_sein * weight) + 3.7
        ins_sein_creden_clamped = max(22.0, min(61.0, ins_sein_creden_raw))
        return round(ins_sein_creden_clamped, 4)

    def validate_credential_record_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord search_indexer invariants and eval_rating bounds [22.0, 61.0]."""
        ins_sein_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_sein_creden_issues.append("INS-sein-06: missing credential_record_id")
        if self.eval_rating_sein < 22.0 or self.eval_rating_sein > 61.0:
            ins_sein_creden_issues.append(f"INS-sein-06: eval_rating={self.eval_rating_sein} outside [22.0, 61.0]")
        if self.instructors_sein_stage not in INS_SEARCH_INDEXER_STATES:
            ins_sein_creden_issues.append(f"INS-sein-06: invalid stage {self.instructors_sein_stage}")
        return len(ins_sein_creden_issues) == 0, ins_sein_creden_issues


class InstructorsSearchIndexerCredentialRecordProcessor:
    """Full-Text Search Indexer processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 61
    INS_CREDENTIAL_RECORD_FACTOR = 1.61

    def __init__(self):
        self._ins_sein_creden_registry: Dict[str, InstructorsSearchIndexerCredentialRecordRecord] = {}
        self._ins_sein_creden_audit: List[str] = []

    def upsert_credential_record_sein(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsSearchIndexerCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in search_indexer."""
        ins_sein_creden_rec = InstructorsSearchIndexerCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_sein_stage=stage,
            eval_rating_sein=float(value),
        )
        self._ins_sein_creden_registry[rec_id] = ins_sein_creden_rec
        self._ins_sein_creden_audit.append(f"INS:sein:CredentialRecord:{rec_id}={value:.2f}")
        return ins_sein_creden_rec

    def evaluate_credential_record_cohort(self, ins_sein_creden_samples: List[float]) -> Dict[str, Any]:
        """Compute CredentialRecord cohort dispersion and z-score outlier count."""
        if not ins_sein_creden_samples:
            return {"entity": "CredentialRecord", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        ins_sein_creden_scaled = [round((v * self.INS_CREDENTIAL_RECORD_FACTOR) + 3.7, 4) for v in ins_sein_creden_samples]
        ins_sein_creden_n = len(ins_sein_creden_scaled)
        ins_sein_creden_mean = sum(ins_sein_creden_scaled) / float(ins_sein_creden_n)
        ins_sein_creden_var = sum((x - ins_sein_creden_mean) ** 2 for x in ins_sein_creden_scaled) / float(ins_sein_creden_n)
        ins_sein_creden_std = math.sqrt(ins_sein_creden_var) or 1e-6
        ins_sein_creden_outliers = sum(1 for x in ins_sein_creden_scaled if abs(x - ins_sein_creden_mean) > 2.0 * ins_sein_creden_std)
        return {
            "entity": "CredentialRecord",
            "metric": "eval_rating",
            "count": ins_sein_creden_n,
            "mean": round(ins_sein_creden_mean, 4),
            "std_dev": round(ins_sein_creden_std, 4),
            "outliers": ins_sein_creden_outliers,
        }

    def filter_credential_record_above_sein(self, min_eval_rating: float = 39.5) -> List[InstructorsSearchIndexerCredentialRecordRecord]:
        """Return CredentialRecord records in search_indexer where eval_rating_sein >= threshold."""
        return [r for r in self._ins_sein_creden_registry.values() if r.eval_rating_sein >= min_eval_rating]

    def export_credential_record_snapshot_sein(self) -> str:
        """Serialize CredentialRecord search_indexer registry state as JSON snapshot."""
        ins_sein_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_sein_stage,
                "eval_rating": r.eval_rating_sein,
                "score": r.compute_credential_record_score_sein(),
            }
            for r in self._ins_sein_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "search_indexer", "entity": "CredentialRecord", "rows": ins_sein_creden_rows}, indent=2)
