"""Enterprise LMS Examinations: Full-Text Search Indexer.

Domain Code: EXM | Module: examinations.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_SEARCH_INDEXER_VERSION = "2.6.8"
EXM_SEARCH_INDEXER_SEED = 298
EXM_SEARCH_INDEXER_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_SEARCH_INDEXER_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsSearchIndexerDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.73
    duration_min: float = 2.4
    variant_skew: float = 38.0
    violation_idx: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_search_indexer_298"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_exm_map(self) -> Dict[str, Any]:
        """Convert ExamBlueprint descriptor to canonical dictionary."""
        return {
            "examinations_uid": self.examinations_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "seat_distance": self.seat_distance,
            "duration_min": self.duration_min,
            "variant_skew": self.variant_skew,
            "violation_idx": self.violation_idx,
            "signature": self.signature_exm(),
        }

class ExaminationsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Examinations (EXM)."""

    def __init__(self):
        self._examinations_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_exm(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_exam_blueprint(self, doc_id: str, text: str) -> int:
        """Index ExamBlueprint document text into inverted postings."""
        tokens = self._tokenize_exm(text)
        self._examinations_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_seating_grid(self, query: str, limit: int = 23) -> List[Tuple[str, float]]:
        """Rank matching SeatingGrid documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_exm(query)
        n_docs = len(self._examinations_docs)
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
class ExaminationsSearchIndexerExamBlueprintRecord:
    """Full-Text Search Indexer record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_sein_stage: str = "SCHEDULED"
    seat_distance_sein: float = 24.1
    exm_sein_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "sein", "exam_blueprint"])
    exm_sein_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_sein(self, weight: float = 1.43) -> float:
        """Evaluate sein weighted seat_distance score for ExamBlueprint."""
        exm_sein_exam_b_raw = (self.seat_distance_sein * weight) + 0.1
        exm_sein_exam_b_clamped = max(24.0, min(198.0, exm_sein_exam_b_raw))
        return round(exm_sein_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint search_indexer invariants and seat_distance bounds [24.0, 198.0]."""
        exm_sein_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_sein_exam_b_issues.append("EXM-sein-01: missing exam_blueprint_id")
        if self.seat_distance_sein < 24.0 or self.seat_distance_sein > 198.0:
            exm_sein_exam_b_issues.append(f"EXM-sein-01: seat_distance={self.seat_distance_sein} outside [24.0, 198.0]")
        if self.examinations_sein_stage not in EXM_SEARCH_INDEXER_STATES:
            exm_sein_exam_b_issues.append(f"EXM-sein-01: invalid stage {self.examinations_sein_stage}")
        return len(exm_sein_exam_b_issues) == 0, exm_sein_exam_b_issues


class ExaminationsSearchIndexerExamBlueprintProcessor:
    """Full-Text Search Indexer processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 198
    EXM_EXAM_BLUEPRINT_FACTOR = 1.43

    def __init__(self):
        self._exm_sein_exam_b_registry: Dict[str, ExaminationsSearchIndexerExamBlueprintRecord] = {}
        self._exm_sein_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_sein(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsSearchIndexerExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in search_indexer."""
        exm_sein_exam_b_rec = ExaminationsSearchIndexerExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_sein_stage=stage,
            seat_distance_sein=float(value),
        )
        self._exm_sein_exam_b_registry[rec_id] = exm_sein_exam_b_rec
        self._exm_sein_exam_b_audit.append(f"EXM:sein:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_sein_exam_b_rec

    def evaluate_exam_blueprint_cohort(self, exm_sein_exam_b_samples: List[float]) -> Dict[str, Any]:
        """Compute ExamBlueprint cohort dispersion and z-score outlier count."""
        if not exm_sein_exam_b_samples:
            return {"entity": "ExamBlueprint", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        exm_sein_exam_b_scaled = [round((v * self.EXM_EXAM_BLUEPRINT_FACTOR) + 0.1, 4) for v in exm_sein_exam_b_samples]
        exm_sein_exam_b_n = len(exm_sein_exam_b_scaled)
        exm_sein_exam_b_mean = sum(exm_sein_exam_b_scaled) / float(exm_sein_exam_b_n)
        exm_sein_exam_b_var = sum((x - exm_sein_exam_b_mean) ** 2 for x in exm_sein_exam_b_scaled) / float(exm_sein_exam_b_n)
        exm_sein_exam_b_std = math.sqrt(exm_sein_exam_b_var) or 1e-6
        exm_sein_exam_b_outliers = sum(1 for x in exm_sein_exam_b_scaled if abs(x - exm_sein_exam_b_mean) > 2.0 * exm_sein_exam_b_std)
        return {
            "entity": "ExamBlueprint",
            "metric": "seat_distance",
            "count": exm_sein_exam_b_n,
            "mean": round(exm_sein_exam_b_mean, 4),
            "std_dev": round(exm_sein_exam_b_std, 4),
            "outliers": exm_sein_exam_b_outliers,
        }

    def filter_exam_blueprint_above_sein(self, min_seat_distance: float = 24.0) -> List[ExaminationsSearchIndexerExamBlueprintRecord]:
        """Return ExamBlueprint records in search_indexer where seat_distance_sein >= threshold."""
        return [r for r in self._exm_sein_exam_b_registry.values() if r.seat_distance_sein >= min_seat_distance]

    def export_exam_blueprint_snapshot_sein(self) -> str:
        """Serialize ExamBlueprint search_indexer registry state as JSON snapshot."""
        exm_sein_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_sein_stage,
                "seat_distance": r.seat_distance_sein,
                "score": r.compute_exam_blueprint_score_sein(),
            }
            for r in self._exm_sein_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "search_indexer", "entity": "ExamBlueprint", "rows": exm_sein_exam_b_rows}, indent=2)

@dataclass
class ExaminationsSearchIndexerSeatingGridRecord:
    """Full-Text Search Indexer record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_sein_stage: str = "SEATED"
    duration_min_sein: float = 11.7
    exm_sein_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "sein", "seating_grid"])
    exm_sein_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_sein(self, weight: float = 1.6) -> float:
        """Evaluate sein weighted duration_min score for SeatingGrid."""
        exm_sein_seatin_raw = (self.duration_min_sein * weight) + 1.7
        exm_sein_seatin_clamped = max(10.0, min(77.0, exm_sein_seatin_raw))
        return round(exm_sein_seatin_clamped, 4)

    def validate_seating_grid_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid search_indexer invariants and duration_min bounds [10.0, 77.0]."""
        exm_sein_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_sein_seatin_issues.append("EXM-sein-02: missing seating_grid_id")
        if self.duration_min_sein < 10.0 or self.duration_min_sein > 77.0:
            exm_sein_seatin_issues.append(f"EXM-sein-02: duration_min={self.duration_min_sein} outside [10.0, 77.0]")
        if self.examinations_sein_stage not in EXM_SEARCH_INDEXER_STATES:
            exm_sein_seatin_issues.append(f"EXM-sein-02: invalid stage {self.examinations_sein_stage}")
        return len(exm_sein_seatin_issues) == 0, exm_sein_seatin_issues


class ExaminationsSearchIndexerSeatingGridProcessor:
    """Full-Text Search Indexer processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 77
    EXM_SEATING_GRID_FACTOR = 1.6

    def __init__(self):
        self._exm_sein_seatin_registry: Dict[str, ExaminationsSearchIndexerSeatingGridRecord] = {}
        self._exm_sein_seatin_audit: List[str] = []

    def upsert_seating_grid_sein(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsSearchIndexerSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in search_indexer."""
        exm_sein_seatin_rec = ExaminationsSearchIndexerSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_sein_stage=stage,
            duration_min_sein=float(value),
        )
        self._exm_sein_seatin_registry[rec_id] = exm_sein_seatin_rec
        self._exm_sein_seatin_audit.append(f"EXM:sein:SeatingGrid:{rec_id}={value:.2f}")
        return exm_sein_seatin_rec

    def smooth_seating_grid_series(self, exm_sein_seatin_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over SeatingGrid duration_min time series."""
        if not exm_sein_seatin_series:
            return {"entity": "SeatingGrid", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        exm_sein_seatin_ema = exm_sein_seatin_series[0] * self.EXM_SEATING_GRID_FACTOR
        exm_sein_seatin_prev = exm_sein_seatin_ema
        for exm_sein_seatin_pt in exm_sein_seatin_series[1:]:
            exm_sein_seatin_prev = exm_sein_seatin_ema
            exm_sein_seatin_adj = (exm_sein_seatin_pt * self.EXM_SEATING_GRID_FACTOR) + 1.7
            exm_sein_seatin_ema = (alpha * exm_sein_seatin_adj) + ((1.0 - alpha) * exm_sein_seatin_ema)
        return {
            "entity": "SeatingGrid",
            "metric": "duration_min",
            "ema": round(exm_sein_seatin_ema, 4),
            "slope": round(exm_sein_seatin_ema - exm_sein_seatin_prev, 4),
        }

    def filter_seating_grid_above_sein(self, min_duration_min: float = 13.5) -> List[ExaminationsSearchIndexerSeatingGridRecord]:
        """Return SeatingGrid records in search_indexer where duration_min_sein >= threshold."""
        return [r for r in self._exm_sein_seatin_registry.values() if r.duration_min_sein >= min_duration_min]

    def export_seating_grid_snapshot_sein(self) -> str:
        """Serialize SeatingGrid search_indexer registry state as JSON snapshot."""
        exm_sein_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_sein_stage,
                "duration_min": r.duration_min_sein,
                "score": r.compute_seating_grid_score_sein(),
            }
            for r in self._exm_sein_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "search_indexer", "entity": "SeatingGrid", "rows": exm_sein_seatin_rows}, indent=2)

@dataclass
class ExaminationsSearchIndexerProctorRosterRecord:
    """Full-Text Search Indexer record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_sein_stage: str = "IN_PROGRESS"
    variant_skew_sein: float = 24.3
    exm_sein_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "sein", "proctor_roster"])
    exm_sein_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_sein(self, weight: float = 1.77) -> float:
        """Evaluate sein weighted variant_skew score for ProctorRoster."""
        exm_sein_procto_raw = (self.variant_skew_sein * weight) + 3.3
        exm_sein_procto_clamped = max(21.0, min(106.0, exm_sein_procto_raw))
        return round(exm_sein_procto_clamped, 4)

    def validate_proctor_roster_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster search_indexer invariants and variant_skew bounds [21.0, 106.0]."""
        exm_sein_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_sein_procto_issues.append("EXM-sein-03: missing proctor_roster_id")
        if self.variant_skew_sein < 21.0 or self.variant_skew_sein > 106.0:
            exm_sein_procto_issues.append(f"EXM-sein-03: variant_skew={self.variant_skew_sein} outside [21.0, 106.0]")
        if self.examinations_sein_stage not in EXM_SEARCH_INDEXER_STATES:
            exm_sein_procto_issues.append(f"EXM-sein-03: invalid stage {self.examinations_sein_stage}")
        return len(exm_sein_procto_issues) == 0, exm_sein_procto_issues


class ExaminationsSearchIndexerProctorRosterProcessor:
    """Full-Text Search Indexer processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 106
    EXM_PROCTOR_ROSTER_FACTOR = 1.77

    def __init__(self):
        self._exm_sein_procto_registry: Dict[str, ExaminationsSearchIndexerProctorRosterRecord] = {}
        self._exm_sein_procto_audit: List[str] = []

    def upsert_proctor_roster_sein(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsSearchIndexerProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in search_indexer."""
        exm_sein_procto_rec = ExaminationsSearchIndexerProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_sein_stage=stage,
            variant_skew_sein=float(value),
        )
        self._exm_sein_procto_registry[rec_id] = exm_sein_procto_rec
        self._exm_sein_procto_audit.append(f"EXM:sein:ProctorRoster:{rec_id}={value:.2f}")
        return exm_sein_procto_rec

    def quantiles_proctor_roster_band(self, exm_sein_procto_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ProctorRoster variant_skew."""
        if not exm_sein_procto_values:
            return {"entity": "ProctorRoster", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_sein_procto_sorted = sorted(round(v * self.EXM_PROCTOR_ROSTER_FACTOR + 3.3, 4) for v in exm_sein_procto_values)
        exm_sein_procto_k = len(exm_sein_procto_sorted) - 1
        exm_sein_procto_p25 = exm_sein_procto_sorted[int(0.25 * exm_sein_procto_k)]
        exm_sein_procto_p50 = exm_sein_procto_sorted[int(0.50 * exm_sein_procto_k)]
        exm_sein_procto_p90 = exm_sein_procto_sorted[int(0.90 * exm_sein_procto_k)]
        return {
            "entity": "ProctorRoster",
            "metric": "variant_skew",
            "p25": exm_sein_procto_p25,
            "p50": exm_sein_procto_p50,
            "p90": exm_sein_procto_p90,
        }

    def filter_proctor_roster_above_sein(self, min_variant_skew: float = 28.0) -> List[ExaminationsSearchIndexerProctorRosterRecord]:
        """Return ProctorRoster records in search_indexer where variant_skew_sein >= threshold."""
        return [r for r in self._exm_sein_procto_registry.values() if r.variant_skew_sein >= min_variant_skew]

    def export_proctor_roster_snapshot_sein(self) -> str:
        """Serialize ProctorRoster search_indexer registry state as JSON snapshot."""
        exm_sein_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_sein_stage,
                "variant_skew": r.variant_skew_sein,
                "score": r.compute_proctor_roster_score_sein(),
            }
            for r in self._exm_sein_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "search_indexer", "entity": "ProctorRoster", "rows": exm_sein_procto_rows}, indent=2)

@dataclass
class ExaminationsSearchIndexerTimerLockRecord:
    """Full-Text Search Indexer record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_sein_stage: str = "SUBMITTED"
    violation_idx_sein: float = 7.2
    exm_sein_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "sein", "timer_lock"])
    exm_sein_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_sein(self, weight: float = 1.09) -> float:
        """Evaluate sein weighted violation_idx score for TimerLock."""
        exm_sein_timer__raw = (self.violation_idx_sein * weight) + 0.2
        exm_sein_timer__clamped = max(7.0, min(135.0, exm_sein_timer__raw))
        return round(exm_sein_timer__clamped, 4)

    def validate_timer_lock_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock search_indexer invariants and violation_idx bounds [7.0, 135.0]."""
        exm_sein_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_sein_timer__issues.append("EXM-sein-04: missing timer_lock_id")
        if self.violation_idx_sein < 7.0 or self.violation_idx_sein > 135.0:
            exm_sein_timer__issues.append(f"EXM-sein-04: violation_idx={self.violation_idx_sein} outside [7.0, 135.0]")
        if self.examinations_sein_stage not in EXM_SEARCH_INDEXER_STATES:
            exm_sein_timer__issues.append(f"EXM-sein-04: invalid stage {self.examinations_sein_stage}")
        return len(exm_sein_timer__issues) == 0, exm_sein_timer__issues


class ExaminationsSearchIndexerTimerLockProcessor:
    """Full-Text Search Indexer processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 135
    EXM_TIMER_LOCK_FACTOR = 1.09

    def __init__(self):
        self._exm_sein_timer__registry: Dict[str, ExaminationsSearchIndexerTimerLockRecord] = {}
        self._exm_sein_timer__audit: List[str] = []

    def upsert_timer_lock_sein(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsSearchIndexerTimerLockRecord:
        """Create or update TimerLock record with violation_idx in search_indexer."""
        exm_sein_timer__rec = ExaminationsSearchIndexerTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_sein_stage=stage,
            violation_idx_sein=float(value),
        )
        self._exm_sein_timer__registry[rec_id] = exm_sein_timer__rec
        self._exm_sein_timer__audit.append(f"EXM:sein:TimerLock:{rec_id}={value:.2f}")
        return exm_sein_timer__rec

    def audit_timer_lock_drift(self, exm_sein_timer__obs: List[float]) -> Dict[str, Any]:
        """Evaluate TimerLock threshold drift and integrity digest."""
        exm_sein_timer__breaches = [x for x in exm_sein_timer__obs if x < 7.0 or x > 135.0]
        exm_sein_timer__digest_src = f"EXM:sein:TimerLock:{len(exm_sein_timer__obs)}:{len(exm_sein_timer__breaches)}"
        exm_sein_timer__digest = hashlib.sha256(exm_sein_timer__digest_src.encode("utf-8")).hexdigest()[:16]
        exm_sein_timer__ratio = round(len(exm_sein_timer__breaches) / float(len(exm_sein_timer__obs)), 4) if exm_sein_timer__obs else 0.0
        return {
            "entity": "TimerLock",
            "total": len(exm_sein_timer__obs),
            "breaches": len(exm_sein_timer__breaches),
            "breach_ratio": exm_sein_timer__ratio,
            "digest": exm_sein_timer__digest,
        }

    def filter_timer_lock_above_sein(self, min_violation_idx: float = 17.5) -> List[ExaminationsSearchIndexerTimerLockRecord]:
        """Return TimerLock records in search_indexer where violation_idx_sein >= threshold."""
        return [r for r in self._exm_sein_timer__registry.values() if r.violation_idx_sein >= min_violation_idx]

    def export_timer_lock_snapshot_sein(self) -> str:
        """Serialize TimerLock search_indexer registry state as JSON snapshot."""
        exm_sein_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_sein_stage,
                "violation_idx": r.violation_idx_sein,
                "score": r.compute_timer_lock_score_sein(),
            }
            for r in self._exm_sein_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "search_indexer", "entity": "TimerLock", "rows": exm_sein_timer__rows}, indent=2)

@dataclass
class ExaminationsSearchIndexerIncidentSlipRecord:
    """Full-Text Search Indexer record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_sein_stage: str = "SCHEDULED"
    seat_distance_sein: float = 19.8
    exm_sein_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "sein", "incident_slip"])
    exm_sein_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_sein(self, weight: float = 1.26) -> float:
        """Evaluate sein weighted seat_distance score for IncidentSlip."""
        exm_sein_incide_raw = (self.seat_distance_sein * weight) + 1.8
        exm_sein_incide_clamped = max(18.0, min(164.0, exm_sein_incide_raw))
        return round(exm_sein_incide_clamped, 4)

    def validate_incident_slip_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip search_indexer invariants and seat_distance bounds [18.0, 164.0]."""
        exm_sein_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_sein_incide_issues.append("EXM-sein-05: missing incident_slip_id")
        if self.seat_distance_sein < 18.0 or self.seat_distance_sein > 164.0:
            exm_sein_incide_issues.append(f"EXM-sein-05: seat_distance={self.seat_distance_sein} outside [18.0, 164.0]")
        if self.examinations_sein_stage not in EXM_SEARCH_INDEXER_STATES:
            exm_sein_incide_issues.append(f"EXM-sein-05: invalid stage {self.examinations_sein_stage}")
        return len(exm_sein_incide_issues) == 0, exm_sein_incide_issues


class ExaminationsSearchIndexerIncidentSlipProcessor:
    """Full-Text Search Indexer processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 164
    EXM_INCIDENT_SLIP_FACTOR = 1.26

    def __init__(self):
        self._exm_sein_incide_registry: Dict[str, ExaminationsSearchIndexerIncidentSlipRecord] = {}
        self._exm_sein_incide_audit: List[str] = []

    def upsert_incident_slip_sein(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsSearchIndexerIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in search_indexer."""
        exm_sein_incide_rec = ExaminationsSearchIndexerIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_sein_stage=stage,
            seat_distance_sein=float(value),
        )
        self._exm_sein_incide_registry[rec_id] = exm_sein_incide_rec
        self._exm_sein_incide_audit.append(f"EXM:sein:IncidentSlip:{rec_id}={value:.2f}")
        return exm_sein_incide_rec

    def entropy_incident_slip_buckets(self, exm_sein_incide_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for IncidentSlip."""
        if not exm_sein_incide_points:
            return {"entity": "IncidentSlip", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        exm_sein_incide_lo, exm_sein_incide_hi = min(exm_sein_incide_points), max(exm_sein_incide_points)
        exm_sein_incide_span = (exm_sein_incide_hi - exm_sein_incide_lo) or 1.0
        exm_sein_incide_hist = [0] * bins
        for exm_sein_incide_p in exm_sein_incide_points:
            exm_sein_incide_bi = min(bins - 1, int(((exm_sein_incide_p - exm_sein_incide_lo) / exm_sein_incide_span) * bins))
            exm_sein_incide_hist[exm_sein_incide_bi] += 1
        exm_sein_incide_tot = float(len(exm_sein_incide_points))
        exm_sein_incide_ent = -sum((c / exm_sein_incide_tot) * math.log2(c / exm_sein_incide_tot) for c in exm_sein_incide_hist if c > 0)
        return {
            "entity": "IncidentSlip",
            "bins": exm_sein_incide_hist,
            "entropy": round(exm_sein_incide_ent, 4),
        }

    def filter_incident_slip_above_sein(self, min_seat_distance: float = 32.0) -> List[ExaminationsSearchIndexerIncidentSlipRecord]:
        """Return IncidentSlip records in search_indexer where seat_distance_sein >= threshold."""
        return [r for r in self._exm_sein_incide_registry.values() if r.seat_distance_sein >= min_seat_distance]

    def export_incident_slip_snapshot_sein(self) -> str:
        """Serialize IncidentSlip search_indexer registry state as JSON snapshot."""
        exm_sein_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_sein_stage,
                "seat_distance": r.seat_distance_sein,
                "score": r.compute_incident_slip_score_sein(),
            }
            for r in self._exm_sein_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "search_indexer", "entity": "IncidentSlip", "rows": exm_sein_incide_rows}, indent=2)

@dataclass
class ExaminationsSearchIndexerPaperVariantRecord:
    """Full-Text Search Indexer record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_sein_stage: str = "SEATED"
    duration_min_sein: float = 7.4
    exm_sein_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "sein", "paper_variant"])
    exm_sein_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_sein(self, weight: float = 1.43) -> float:
        """Evaluate sein weighted duration_min score for PaperVariant."""
        exm_sein_paper__raw = (self.duration_min_sein * weight) + 3.4
        exm_sein_paper__clamped = max(4.0, min(193.0, exm_sein_paper__raw))
        return round(exm_sein_paper__clamped, 4)

    def validate_paper_variant_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant search_indexer invariants and duration_min bounds [4.0, 193.0]."""
        exm_sein_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_sein_paper__issues.append("EXM-sein-06: missing paper_variant_id")
        if self.duration_min_sein < 4.0 or self.duration_min_sein > 193.0:
            exm_sein_paper__issues.append(f"EXM-sein-06: duration_min={self.duration_min_sein} outside [4.0, 193.0]")
        if self.examinations_sein_stage not in EXM_SEARCH_INDEXER_STATES:
            exm_sein_paper__issues.append(f"EXM-sein-06: invalid stage {self.examinations_sein_stage}")
        return len(exm_sein_paper__issues) == 0, exm_sein_paper__issues


class ExaminationsSearchIndexerPaperVariantProcessor:
    """Full-Text Search Indexer processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 193
    EXM_PAPER_VARIANT_FACTOR = 1.43

    def __init__(self):
        self._exm_sein_paper__registry: Dict[str, ExaminationsSearchIndexerPaperVariantRecord] = {}
        self._exm_sein_paper__audit: List[str] = []

    def upsert_paper_variant_sein(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsSearchIndexerPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in search_indexer."""
        exm_sein_paper__rec = ExaminationsSearchIndexerPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_sein_stage=stage,
            duration_min_sein=float(value),
        )
        self._exm_sein_paper__registry[rec_id] = exm_sein_paper__rec
        self._exm_sein_paper__audit.append(f"EXM:sein:PaperVariant:{rec_id}={value:.2f}")
        return exm_sein_paper__rec

    def evaluate_paper_variant_cohort(self, exm_sein_paper__samples: List[float]) -> Dict[str, Any]:
        """Compute PaperVariant cohort dispersion and z-score outlier count."""
        if not exm_sein_paper__samples:
            return {"entity": "PaperVariant", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        exm_sein_paper__scaled = [round((v * self.EXM_PAPER_VARIANT_FACTOR) + 3.4, 4) for v in exm_sein_paper__samples]
        exm_sein_paper__n = len(exm_sein_paper__scaled)
        exm_sein_paper__mean = sum(exm_sein_paper__scaled) / float(exm_sein_paper__n)
        exm_sein_paper__var = sum((x - exm_sein_paper__mean) ** 2 for x in exm_sein_paper__scaled) / float(exm_sein_paper__n)
        exm_sein_paper__std = math.sqrt(exm_sein_paper__var) or 1e-6
        exm_sein_paper__outliers = sum(1 for x in exm_sein_paper__scaled if abs(x - exm_sein_paper__mean) > 2.0 * exm_sein_paper__std)
        return {
            "entity": "PaperVariant",
            "metric": "duration_min",
            "count": exm_sein_paper__n,
            "mean": round(exm_sein_paper__mean, 4),
            "std_dev": round(exm_sein_paper__std, 4),
            "outliers": exm_sein_paper__outliers,
        }

    def filter_paper_variant_above_sein(self, min_duration_min: float = 21.5) -> List[ExaminationsSearchIndexerPaperVariantRecord]:
        """Return PaperVariant records in search_indexer where duration_min_sein >= threshold."""
        return [r for r in self._exm_sein_paper__registry.values() if r.duration_min_sein >= min_duration_min]

    def export_paper_variant_snapshot_sein(self) -> str:
        """Serialize PaperVariant search_indexer registry state as JSON snapshot."""
        exm_sein_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_sein_stage,
                "duration_min": r.duration_min_sein,
                "score": r.compute_paper_variant_score_sein(),
            }
            for r in self._exm_sein_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "search_indexer", "entity": "PaperVariant", "rows": exm_sein_paper__rows}, indent=2)
