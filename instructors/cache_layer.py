"""Enterprise LMS Instructors: Distributed Cache Adapter.

Domain Code: INS | Module: instructors.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_CACHE_LAYER_VERSION = "2.6.0"
INS_CACHE_LAYER_SEED = 260
INS_CACHE_LAYER_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_CACHE_LAYER_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsCacheLayerDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.35
    eval_rating: float = 2.0
    response_hrs: float = 90.0
    cohort_size: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_cache_layer_260"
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

class InstructorsCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Instructors (INS)."""

    def __init__(self, max_entries: int = 516, default_ttl: float = 200.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._instructors_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_faculty_profile(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store FacultyProfile payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._instructors_store:
            self._instructors_store.move_to_end(key)
        self._instructors_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._instructors_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._instructors_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_faculty_profile(self, key: str, default: Any = None) -> Any:
        """Fetch cached FacultyProfile entry if present and unexpired."""
        entry = self._instructors_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._instructors_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._instructors_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_workload_quota_tag(self, tag: str) -> int:
        """Invalidate all WorkloadQuota keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._instructors_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_ins(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "instructors",
            "entries": len(self._instructors_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class InstructorsCacheLayerFacultyProfileRecord:
    """Distributed Cache Adapter record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_cala_stage: str = "ONBOARDED"
    teaching_load_cala: float = 13.8
    ins_cala_facult_tags: List[str] = field(default_factory=lambda: ["INS", "cala", "faculty_profile"])
    ins_cala_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_cala(self, weight: float = 1.05) -> float:
        """Evaluate cala weighted teaching_load score for FacultyProfile."""
        ins_cala_facult_raw = (self.teaching_load_cala * weight) + 2.8
        ins_cala_facult_clamped = max(11.0, min(160.0, ins_cala_facult_raw))
        return round(ins_cala_facult_clamped, 4)

    def validate_faculty_profile_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile cache_layer invariants and teaching_load bounds [11.0, 160.0]."""
        ins_cala_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_cala_facult_issues.append("INS-cala-01: missing faculty_profile_id")
        if self.teaching_load_cala < 11.0 or self.teaching_load_cala > 160.0:
            ins_cala_facult_issues.append(f"INS-cala-01: teaching_load={self.teaching_load_cala} outside [11.0, 160.0]")
        if self.instructors_cala_stage not in INS_CACHE_LAYER_STATES:
            ins_cala_facult_issues.append(f"INS-cala-01: invalid stage {self.instructors_cala_stage}")
        return len(ins_cala_facult_issues) == 0, ins_cala_facult_issues


class InstructorsCacheLayerFacultyProfileProcessor:
    """Distributed Cache Adapter processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 160
    INS_FACULTY_PROFILE_FACTOR = 1.05

    def __init__(self):
        self._ins_cala_facult_registry: Dict[str, InstructorsCacheLayerFacultyProfileRecord] = {}
        self._ins_cala_facult_audit: List[str] = []

    def upsert_faculty_profile_cala(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsCacheLayerFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in cache_layer."""
        ins_cala_facult_rec = InstructorsCacheLayerFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_cala_stage=stage,
            teaching_load_cala=float(value),
        )
        self._ins_cala_facult_registry[rec_id] = ins_cala_facult_rec
        self._ins_cala_facult_audit.append(f"INS:cala:FacultyProfile:{rec_id}={value:.2f}")
        return ins_cala_facult_rec

    def quantiles_faculty_profile_band(self, ins_cala_facult_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FacultyProfile teaching_load."""
        if not ins_cala_facult_values:
            return {"entity": "FacultyProfile", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_cala_facult_sorted = sorted(round(v * self.INS_FACULTY_PROFILE_FACTOR + 2.8, 4) for v in ins_cala_facult_values)
        ins_cala_facult_k = len(ins_cala_facult_sorted) - 1
        ins_cala_facult_p25 = ins_cala_facult_sorted[int(0.25 * ins_cala_facult_k)]
        ins_cala_facult_p50 = ins_cala_facult_sorted[int(0.50 * ins_cala_facult_k)]
        ins_cala_facult_p90 = ins_cala_facult_sorted[int(0.90 * ins_cala_facult_k)]
        return {
            "entity": "FacultyProfile",
            "metric": "teaching_load",
            "p25": ins_cala_facult_p25,
            "p50": ins_cala_facult_p50,
            "p90": ins_cala_facult_p90,
        }

    def filter_faculty_profile_above_cala(self, min_teaching_load: float = 11.0) -> List[InstructorsCacheLayerFacultyProfileRecord]:
        """Return FacultyProfile records in cache_layer where teaching_load_cala >= threshold."""
        return [r for r in self._ins_cala_facult_registry.values() if r.teaching_load_cala >= min_teaching_load]

    def export_faculty_profile_snapshot_cala(self) -> str:
        """Serialize FacultyProfile cache_layer registry state as JSON snapshot."""
        ins_cala_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_cala_stage,
                "teaching_load": r.teaching_load_cala,
                "score": r.compute_faculty_profile_score_cala(),
            }
            for r in self._ins_cala_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "cache_layer", "entity": "FacultyProfile", "rows": ins_cala_facult_rows}, indent=2)

@dataclass
class InstructorsCacheLayerWorkloadQuotaRecord:
    """Distributed Cache Adapter record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_cala_stage: str = "ASSIGNED"
    eval_rating_cala: float = 22.6
    ins_cala_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "cala", "workload_quota"])
    ins_cala_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_cala(self, weight: float = 1.22) -> float:
        """Evaluate cala weighted eval_rating score for WorkloadQuota."""
        ins_cala_worklo_raw = (self.eval_rating_cala * weight) + 0.6
        ins_cala_worklo_clamped = max(22.0, min(189.0, ins_cala_worklo_raw))
        return round(ins_cala_worklo_clamped, 4)

    def validate_workload_quota_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota cache_layer invariants and eval_rating bounds [22.0, 189.0]."""
        ins_cala_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_cala_worklo_issues.append("INS-cala-02: missing workload_quota_id")
        if self.eval_rating_cala < 22.0 or self.eval_rating_cala > 189.0:
            ins_cala_worklo_issues.append(f"INS-cala-02: eval_rating={self.eval_rating_cala} outside [22.0, 189.0]")
        if self.instructors_cala_stage not in INS_CACHE_LAYER_STATES:
            ins_cala_worklo_issues.append(f"INS-cala-02: invalid stage {self.instructors_cala_stage}")
        return len(ins_cala_worklo_issues) == 0, ins_cala_worklo_issues


class InstructorsCacheLayerWorkloadQuotaProcessor:
    """Distributed Cache Adapter processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 189
    INS_WORKLOAD_QUOTA_FACTOR = 1.22

    def __init__(self):
        self._ins_cala_worklo_registry: Dict[str, InstructorsCacheLayerWorkloadQuotaRecord] = {}
        self._ins_cala_worklo_audit: List[str] = []

    def upsert_workload_quota_cala(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsCacheLayerWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in cache_layer."""
        ins_cala_worklo_rec = InstructorsCacheLayerWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_cala_stage=stage,
            eval_rating_cala=float(value),
        )
        self._ins_cala_worklo_registry[rec_id] = ins_cala_worklo_rec
        self._ins_cala_worklo_audit.append(f"INS:cala:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_cala_worklo_rec

    def audit_workload_quota_drift(self, ins_cala_worklo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WorkloadQuota threshold drift and integrity digest."""
        ins_cala_worklo_breaches = [x for x in ins_cala_worklo_obs if x < 22.0 or x > 189.0]
        ins_cala_worklo_digest_src = f"INS:cala:WorkloadQuota:{len(ins_cala_worklo_obs)}:{len(ins_cala_worklo_breaches)}"
        ins_cala_worklo_digest = hashlib.sha256(ins_cala_worklo_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_cala_worklo_ratio = round(len(ins_cala_worklo_breaches) / float(len(ins_cala_worklo_obs)), 4) if ins_cala_worklo_obs else 0.0
        return {
            "entity": "WorkloadQuota",
            "total": len(ins_cala_worklo_obs),
            "breaches": len(ins_cala_worklo_breaches),
            "breach_ratio": ins_cala_worklo_ratio,
            "digest": ins_cala_worklo_digest,
        }

    def filter_workload_quota_above_cala(self, min_eval_rating: float = 25.5) -> List[InstructorsCacheLayerWorkloadQuotaRecord]:
        """Return WorkloadQuota records in cache_layer where eval_rating_cala >= threshold."""
        return [r for r in self._ins_cala_worklo_registry.values() if r.eval_rating_cala >= min_eval_rating]

    def export_workload_quota_snapshot_cala(self) -> str:
        """Serialize WorkloadQuota cache_layer registry state as JSON snapshot."""
        ins_cala_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_cala_stage,
                "eval_rating": r.eval_rating_cala,
                "score": r.compute_workload_quota_score_cala(),
            }
            for r in self._ins_cala_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "cache_layer", "entity": "WorkloadQuota", "rows": ins_cala_worklo_rows}, indent=2)

@dataclass
class InstructorsCacheLayerOfficeSlotRecord:
    """Distributed Cache Adapter record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_cala_stage: str = "ACTIVE"
    response_hrs_cala: float = 11.1
    ins_cala_office_tags: List[str] = field(default_factory=lambda: ["INS", "cala", "office_slot"])
    ins_cala_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_cala(self, weight: float = 1.39) -> float:
        """Evaluate cala weighted response_hrs score for OfficeSlot."""
        ins_cala_office_raw = (self.response_hrs_cala * weight) + 3.1
        ins_cala_office_clamped = max(8.0, min(68.0, ins_cala_office_raw))
        return round(ins_cala_office_clamped, 4)

    def validate_office_slot_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot cache_layer invariants and response_hrs bounds [8.0, 68.0]."""
        ins_cala_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_cala_office_issues.append("INS-cala-03: missing office_slot_id")
        if self.response_hrs_cala < 8.0 or self.response_hrs_cala > 68.0:
            ins_cala_office_issues.append(f"INS-cala-03: response_hrs={self.response_hrs_cala} outside [8.0, 68.0]")
        if self.instructors_cala_stage not in INS_CACHE_LAYER_STATES:
            ins_cala_office_issues.append(f"INS-cala-03: invalid stage {self.instructors_cala_stage}")
        return len(ins_cala_office_issues) == 0, ins_cala_office_issues


class InstructorsCacheLayerOfficeSlotProcessor:
    """Distributed Cache Adapter processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 68
    INS_OFFICE_SLOT_FACTOR = 1.39

    def __init__(self):
        self._ins_cala_office_registry: Dict[str, InstructorsCacheLayerOfficeSlotRecord] = {}
        self._ins_cala_office_audit: List[str] = []

    def upsert_office_slot_cala(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsCacheLayerOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in cache_layer."""
        ins_cala_office_rec = InstructorsCacheLayerOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_cala_stage=stage,
            response_hrs_cala=float(value),
        )
        self._ins_cala_office_registry[rec_id] = ins_cala_office_rec
        self._ins_cala_office_audit.append(f"INS:cala:OfficeSlot:{rec_id}={value:.2f}")
        return ins_cala_office_rec

    def entropy_office_slot_buckets(self, ins_cala_office_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for OfficeSlot."""
        if not ins_cala_office_points:
            return {"entity": "OfficeSlot", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        ins_cala_office_lo, ins_cala_office_hi = min(ins_cala_office_points), max(ins_cala_office_points)
        ins_cala_office_span = (ins_cala_office_hi - ins_cala_office_lo) or 1.0
        ins_cala_office_hist = [0] * bins
        for ins_cala_office_p in ins_cala_office_points:
            ins_cala_office_bi = min(bins - 1, int(((ins_cala_office_p - ins_cala_office_lo) / ins_cala_office_span) * bins))
            ins_cala_office_hist[ins_cala_office_bi] += 1
        ins_cala_office_tot = float(len(ins_cala_office_points))
        ins_cala_office_ent = -sum((c / ins_cala_office_tot) * math.log2(c / ins_cala_office_tot) for c in ins_cala_office_hist if c > 0)
        return {
            "entity": "OfficeSlot",
            "bins": ins_cala_office_hist,
            "entropy": round(ins_cala_office_ent, 4),
        }

    def filter_office_slot_above_cala(self, min_response_hrs: float = 15.0) -> List[InstructorsCacheLayerOfficeSlotRecord]:
        """Return OfficeSlot records in cache_layer where response_hrs_cala >= threshold."""
        return [r for r in self._ins_cala_office_registry.values() if r.response_hrs_cala >= min_response_hrs]

    def export_office_slot_snapshot_cala(self) -> str:
        """Serialize OfficeSlot cache_layer registry state as JSON snapshot."""
        ins_cala_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_cala_stage,
                "response_hrs": r.response_hrs_cala,
                "score": r.compute_office_slot_score_cala(),
            }
            for r in self._ins_cala_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "cache_layer", "entity": "OfficeSlot", "rows": ins_cala_office_rows}, indent=2)

@dataclass
class InstructorsCacheLayerPeerEvalRecord:
    """Distributed Cache Adapter record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_cala_stage: str = "SABBATICAL"
    cohort_size_cala: float = 19.9
    ins_cala_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "cala", "peer_eval"])
    ins_cala_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_cala(self, weight: float = 1.56) -> float:
        """Evaluate cala weighted cohort_size score for PeerEval."""
        ins_cala_peer_e_raw = (self.cohort_size_cala * weight) + 0.9
        ins_cala_peer_e_clamped = max(19.0, min(97.0, ins_cala_peer_e_raw))
        return round(ins_cala_peer_e_clamped, 4)

    def validate_peer_eval_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval cache_layer invariants and cohort_size bounds [19.0, 97.0]."""
        ins_cala_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_cala_peer_e_issues.append("INS-cala-04: missing peer_eval_id")
        if self.cohort_size_cala < 19.0 or self.cohort_size_cala > 97.0:
            ins_cala_peer_e_issues.append(f"INS-cala-04: cohort_size={self.cohort_size_cala} outside [19.0, 97.0]")
        if self.instructors_cala_stage not in INS_CACHE_LAYER_STATES:
            ins_cala_peer_e_issues.append(f"INS-cala-04: invalid stage {self.instructors_cala_stage}")
        return len(ins_cala_peer_e_issues) == 0, ins_cala_peer_e_issues


class InstructorsCacheLayerPeerEvalProcessor:
    """Distributed Cache Adapter processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 97
    INS_PEER_EVAL_FACTOR = 1.56

    def __init__(self):
        self._ins_cala_peer_e_registry: Dict[str, InstructorsCacheLayerPeerEvalRecord] = {}
        self._ins_cala_peer_e_audit: List[str] = []

    def upsert_peer_eval_cala(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsCacheLayerPeerEvalRecord:
        """Create or update PeerEval record with cohort_size in cache_layer."""
        ins_cala_peer_e_rec = InstructorsCacheLayerPeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_cala_stage=stage,
            cohort_size_cala=float(value),
        )
        self._ins_cala_peer_e_registry[rec_id] = ins_cala_peer_e_rec
        self._ins_cala_peer_e_audit.append(f"INS:cala:PeerEval:{rec_id}={value:.2f}")
        return ins_cala_peer_e_rec

    def evaluate_peer_eval_cohort(self, ins_cala_peer_e_samples: List[float]) -> Dict[str, Any]:
        """Compute PeerEval cohort dispersion and z-score outlier count."""
        if not ins_cala_peer_e_samples:
            return {"entity": "PeerEval", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        ins_cala_peer_e_scaled = [round((v * self.INS_PEER_EVAL_FACTOR) + 0.9, 4) for v in ins_cala_peer_e_samples]
        ins_cala_peer_e_n = len(ins_cala_peer_e_scaled)
        ins_cala_peer_e_mean = sum(ins_cala_peer_e_scaled) / float(ins_cala_peer_e_n)
        ins_cala_peer_e_var = sum((x - ins_cala_peer_e_mean) ** 2 for x in ins_cala_peer_e_scaled) / float(ins_cala_peer_e_n)
        ins_cala_peer_e_std = math.sqrt(ins_cala_peer_e_var) or 1e-6
        ins_cala_peer_e_outliers = sum(1 for x in ins_cala_peer_e_scaled if abs(x - ins_cala_peer_e_mean) > 2.0 * ins_cala_peer_e_std)
        return {
            "entity": "PeerEval",
            "metric": "cohort_size",
            "count": ins_cala_peer_e_n,
            "mean": round(ins_cala_peer_e_mean, 4),
            "std_dev": round(ins_cala_peer_e_std, 4),
            "outliers": ins_cala_peer_e_outliers,
        }

    def filter_peer_eval_above_cala(self, min_cohort_size: float = 29.5) -> List[InstructorsCacheLayerPeerEvalRecord]:
        """Return PeerEval records in cache_layer where cohort_size_cala >= threshold."""
        return [r for r in self._ins_cala_peer_e_registry.values() if r.cohort_size_cala >= min_cohort_size]

    def export_peer_eval_snapshot_cala(self) -> str:
        """Serialize PeerEval cache_layer registry state as JSON snapshot."""
        ins_cala_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_cala_stage,
                "cohort_size": r.cohort_size_cala,
                "score": r.compute_peer_eval_score_cala(),
            }
            for r in self._ins_cala_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "cache_layer", "entity": "PeerEval", "rows": ins_cala_peer_e_rows}, indent=2)

@dataclass
class InstructorsCacheLayerCourseLeadRecord:
    """Distributed Cache Adapter record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_cala_stage: str = "ONBOARDED"
    teaching_load_cala: float = 8.4
    ins_cala_course_tags: List[str] = field(default_factory=lambda: ["INS", "cala", "course_lead"])
    ins_cala_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_cala(self, weight: float = 1.73) -> float:
        """Evaluate cala weighted teaching_load score for CourseLead."""
        ins_cala_course_raw = (self.teaching_load_cala * weight) + 3.4
        ins_cala_course_clamped = max(5.0, min(126.0, ins_cala_course_raw))
        return round(ins_cala_course_clamped, 4)

    def validate_course_lead_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead cache_layer invariants and teaching_load bounds [5.0, 126.0]."""
        ins_cala_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_cala_course_issues.append("INS-cala-05: missing course_lead_id")
        if self.teaching_load_cala < 5.0 or self.teaching_load_cala > 126.0:
            ins_cala_course_issues.append(f"INS-cala-05: teaching_load={self.teaching_load_cala} outside [5.0, 126.0]")
        if self.instructors_cala_stage not in INS_CACHE_LAYER_STATES:
            ins_cala_course_issues.append(f"INS-cala-05: invalid stage {self.instructors_cala_stage}")
        return len(ins_cala_course_issues) == 0, ins_cala_course_issues


class InstructorsCacheLayerCourseLeadProcessor:
    """Distributed Cache Adapter processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 126
    INS_COURSE_LEAD_FACTOR = 1.73

    def __init__(self):
        self._ins_cala_course_registry: Dict[str, InstructorsCacheLayerCourseLeadRecord] = {}
        self._ins_cala_course_audit: List[str] = []

    def upsert_course_lead_cala(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsCacheLayerCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in cache_layer."""
        ins_cala_course_rec = InstructorsCacheLayerCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_cala_stage=stage,
            teaching_load_cala=float(value),
        )
        self._ins_cala_course_registry[rec_id] = ins_cala_course_rec
        self._ins_cala_course_audit.append(f"INS:cala:CourseLead:{rec_id}={value:.2f}")
        return ins_cala_course_rec

    def smooth_course_lead_series(self, ins_cala_course_series: List[float], alpha: float = 0.39) -> Dict[str, Any]:
        """Apply exponential smoothing over CourseLead teaching_load time series."""
        if not ins_cala_course_series:
            return {"entity": "CourseLead", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        ins_cala_course_ema = ins_cala_course_series[0] * self.INS_COURSE_LEAD_FACTOR
        ins_cala_course_prev = ins_cala_course_ema
        for ins_cala_course_pt in ins_cala_course_series[1:]:
            ins_cala_course_prev = ins_cala_course_ema
            ins_cala_course_adj = (ins_cala_course_pt * self.INS_COURSE_LEAD_FACTOR) + 3.4
            ins_cala_course_ema = (alpha * ins_cala_course_adj) + ((1.0 - alpha) * ins_cala_course_ema)
        return {
            "entity": "CourseLead",
            "metric": "teaching_load",
            "ema": round(ins_cala_course_ema, 4),
            "slope": round(ins_cala_course_ema - ins_cala_course_prev, 4),
        }

    def filter_course_lead_above_cala(self, min_teaching_load: float = 19.0) -> List[InstructorsCacheLayerCourseLeadRecord]:
        """Return CourseLead records in cache_layer where teaching_load_cala >= threshold."""
        return [r for r in self._ins_cala_course_registry.values() if r.teaching_load_cala >= min_teaching_load]

    def export_course_lead_snapshot_cala(self) -> str:
        """Serialize CourseLead cache_layer registry state as JSON snapshot."""
        ins_cala_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_cala_stage,
                "teaching_load": r.teaching_load_cala,
                "score": r.compute_course_lead_score_cala(),
            }
            for r in self._ins_cala_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "cache_layer", "entity": "CourseLead", "rows": ins_cala_course_rows}, indent=2)

@dataclass
class InstructorsCacheLayerCredentialRecordRecord:
    """Distributed Cache Adapter record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_cala_stage: str = "ASSIGNED"
    eval_rating_cala: float = 17.2
    ins_cala_creden_tags: List[str] = field(default_factory=lambda: ["INS", "cala", "credential_record"])
    ins_cala_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_cala(self, weight: float = 1.05) -> float:
        """Evaluate cala weighted eval_rating score for CredentialRecord."""
        ins_cala_creden_raw = (self.eval_rating_cala * weight) + 1.2
        ins_cala_creden_clamped = max(16.0, min(155.0, ins_cala_creden_raw))
        return round(ins_cala_creden_clamped, 4)

    def validate_credential_record_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord cache_layer invariants and eval_rating bounds [16.0, 155.0]."""
        ins_cala_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_cala_creden_issues.append("INS-cala-06: missing credential_record_id")
        if self.eval_rating_cala < 16.0 or self.eval_rating_cala > 155.0:
            ins_cala_creden_issues.append(f"INS-cala-06: eval_rating={self.eval_rating_cala} outside [16.0, 155.0]")
        if self.instructors_cala_stage not in INS_CACHE_LAYER_STATES:
            ins_cala_creden_issues.append(f"INS-cala-06: invalid stage {self.instructors_cala_stage}")
        return len(ins_cala_creden_issues) == 0, ins_cala_creden_issues


class InstructorsCacheLayerCredentialRecordProcessor:
    """Distributed Cache Adapter processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 155
    INS_CREDENTIAL_RECORD_FACTOR = 1.05

    def __init__(self):
        self._ins_cala_creden_registry: Dict[str, InstructorsCacheLayerCredentialRecordRecord] = {}
        self._ins_cala_creden_audit: List[str] = []

    def upsert_credential_record_cala(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsCacheLayerCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in cache_layer."""
        ins_cala_creden_rec = InstructorsCacheLayerCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_cala_stage=stage,
            eval_rating_cala=float(value),
        )
        self._ins_cala_creden_registry[rec_id] = ins_cala_creden_rec
        self._ins_cala_creden_audit.append(f"INS:cala:CredentialRecord:{rec_id}={value:.2f}")
        return ins_cala_creden_rec

    def quantiles_credential_record_band(self, ins_cala_creden_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CredentialRecord eval_rating."""
        if not ins_cala_creden_values:
            return {"entity": "CredentialRecord", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_cala_creden_sorted = sorted(round(v * self.INS_CREDENTIAL_RECORD_FACTOR + 1.2, 4) for v in ins_cala_creden_values)
        ins_cala_creden_k = len(ins_cala_creden_sorted) - 1
        ins_cala_creden_p25 = ins_cala_creden_sorted[int(0.25 * ins_cala_creden_k)]
        ins_cala_creden_p50 = ins_cala_creden_sorted[int(0.50 * ins_cala_creden_k)]
        ins_cala_creden_p90 = ins_cala_creden_sorted[int(0.90 * ins_cala_creden_k)]
        return {
            "entity": "CredentialRecord",
            "metric": "eval_rating",
            "p25": ins_cala_creden_p25,
            "p50": ins_cala_creden_p50,
            "p90": ins_cala_creden_p90,
        }

    def filter_credential_record_above_cala(self, min_eval_rating: float = 33.5) -> List[InstructorsCacheLayerCredentialRecordRecord]:
        """Return CredentialRecord records in cache_layer where eval_rating_cala >= threshold."""
        return [r for r in self._ins_cala_creden_registry.values() if r.eval_rating_cala >= min_eval_rating]

    def export_credential_record_snapshot_cala(self) -> str:
        """Serialize CredentialRecord cache_layer registry state as JSON snapshot."""
        ins_cala_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_cala_stage,
                "eval_rating": r.eval_rating_cala,
                "score": r.compute_credential_record_score_cala(),
            }
            for r in self._ins_cala_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "cache_layer", "entity": "CredentialRecord", "rows": ins_cala_creden_rows}, indent=2)
