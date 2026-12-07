"""Enterprise LMS Timetables: Full-Text Search Indexer.

Domain Code: TMT | Module: timetables.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_SEARCH_INDEXER_VERSION = "2.6.4"
TMT_SEARCH_INDEXER_SEED = 454
TMT_SEARCH_INDEXER_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_SEARCH_INDEXER_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesSearchIndexerDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.29
    room_util_pct: float = 1.2
    backtrack_ops: float = 14.0
    slack_min: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_search_indexer_454"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_tmt_map(self) -> Dict[str, Any]:
        """Convert CspVariable descriptor to canonical dictionary."""
        return {
            "timetables_uid": self.timetables_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "clash_count": self.clash_count,
            "room_util_pct": self.room_util_pct,
            "backtrack_ops": self.backtrack_ops,
            "slack_min": self.slack_min,
            "signature": self.signature_tmt(),
        }

class TimetablesSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Timetables (TMT)."""

    def __init__(self):
        self._timetables_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_tmt(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_csp_variable(self, doc_id: str, text: str) -> int:
        """Index CspVariable document text into inverted postings."""
        tokens = self._tokenize_tmt(text)
        self._timetables_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_room_capacity(self, query: str, limit: int = 14) -> List[Tuple[str, float]]:
        """Rank matching RoomCapacity documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_tmt(query)
        n_docs = len(self._timetables_docs)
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
class TimetablesSearchIndexerCspVariableRecord:
    """Full-Text Search Indexer record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_sein_stage: str = "UNBOUND"
    clash_count_sein: float = 9.6
    tmt_sein_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "sein", "csp_variable"])
    tmt_sein_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_sein(self, weight: float = 1.29) -> float:
        """Evaluate sein weighted clash_count score for CspVariable."""
        tmt_sein_csp_va_raw = (self.clash_count_sein * weight) + 4.6
        tmt_sein_csp_va_clamped = max(5.0, min(54.0, tmt_sein_csp_va_raw))
        return round(tmt_sein_csp_va_clamped, 4)

    def validate_csp_variable_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable search_indexer invariants and clash_count bounds [5.0, 54.0]."""
        tmt_sein_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_sein_csp_va_issues.append("TMT-sein-01: missing csp_variable_id")
        if self.clash_count_sein < 5.0 or self.clash_count_sein > 54.0:
            tmt_sein_csp_va_issues.append(f"TMT-sein-01: clash_count={self.clash_count_sein} outside [5.0, 54.0]")
        if self.timetables_sein_stage not in TMT_SEARCH_INDEXER_STATES:
            tmt_sein_csp_va_issues.append(f"TMT-sein-01: invalid stage {self.timetables_sein_stage}")
        return len(tmt_sein_csp_va_issues) == 0, tmt_sein_csp_va_issues


class TimetablesSearchIndexerCspVariableProcessor:
    """Full-Text Search Indexer processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 54
    TMT_CSP_VARIABLE_FACTOR = 1.29

    def __init__(self):
        self._tmt_sein_csp_va_registry: Dict[str, TimetablesSearchIndexerCspVariableRecord] = {}
        self._tmt_sein_csp_va_audit: List[str] = []

    def upsert_csp_variable_sein(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesSearchIndexerCspVariableRecord:
        """Create or update CspVariable record with clash_count in search_indexer."""
        tmt_sein_csp_va_rec = TimetablesSearchIndexerCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_sein_stage=stage,
            clash_count_sein=float(value),
        )
        self._tmt_sein_csp_va_registry[rec_id] = tmt_sein_csp_va_rec
        self._tmt_sein_csp_va_audit.append(f"TMT:sein:CspVariable:{rec_id}={value:.2f}")
        return tmt_sein_csp_va_rec

    def evaluate_csp_variable_cohort(self, tmt_sein_csp_va_samples: List[float]) -> Dict[str, Any]:
        """Compute CspVariable cohort dispersion and z-score outlier count."""
        if not tmt_sein_csp_va_samples:
            return {"entity": "CspVariable", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_sein_csp_va_scaled = [round((v * self.TMT_CSP_VARIABLE_FACTOR) + 4.6, 4) for v in tmt_sein_csp_va_samples]
        tmt_sein_csp_va_n = len(tmt_sein_csp_va_scaled)
        tmt_sein_csp_va_mean = sum(tmt_sein_csp_va_scaled) / float(tmt_sein_csp_va_n)
        tmt_sein_csp_va_var = sum((x - tmt_sein_csp_va_mean) ** 2 for x in tmt_sein_csp_va_scaled) / float(tmt_sein_csp_va_n)
        tmt_sein_csp_va_std = math.sqrt(tmt_sein_csp_va_var) or 1e-6
        tmt_sein_csp_va_outliers = sum(1 for x in tmt_sein_csp_va_scaled if abs(x - tmt_sein_csp_va_mean) > 2.0 * tmt_sein_csp_va_std)
        return {
            "entity": "CspVariable",
            "metric": "clash_count",
            "count": tmt_sein_csp_va_n,
            "mean": round(tmt_sein_csp_va_mean, 4),
            "std_dev": round(tmt_sein_csp_va_std, 4),
            "outliers": tmt_sein_csp_va_outliers,
        }

    def filter_csp_variable_above_sein(self, min_clash_count: float = 5.0) -> List[TimetablesSearchIndexerCspVariableRecord]:
        """Return CspVariable records in search_indexer where clash_count_sein >= threshold."""
        return [r for r in self._tmt_sein_csp_va_registry.values() if r.clash_count_sein >= min_clash_count]

    def export_csp_variable_snapshot_sein(self) -> str:
        """Serialize CspVariable search_indexer registry state as JSON snapshot."""
        tmt_sein_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_sein_stage,
                "clash_count": r.clash_count_sein,
                "score": r.compute_csp_variable_score_sein(),
            }
            for r in self._tmt_sein_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "search_indexer", "entity": "CspVariable", "rows": tmt_sein_csp_va_rows}, indent=2)

@dataclass
class TimetablesSearchIndexerRoomCapacityRecord:
    """Full-Text Search Indexer record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_sein_stage: str = "ASSIGNED"
    room_util_pct_sein: float = 19.0
    tmt_sein_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "sein", "room_capacity"])
    tmt_sein_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_sein(self, weight: float = 1.46) -> float:
        """Evaluate sein weighted room_util_pct score for RoomCapacity."""
        tmt_sein_room_c_raw = (self.room_util_pct_sein * weight) + 3.0
        tmt_sein_room_c_clamped = max(16.0, min(83.0, tmt_sein_room_c_raw))
        return round(tmt_sein_room_c_clamped, 4)

    def validate_room_capacity_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity search_indexer invariants and room_util_pct bounds [16.0, 83.0]."""
        tmt_sein_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_sein_room_c_issues.append("TMT-sein-02: missing room_capacity_id")
        if self.room_util_pct_sein < 16.0 or self.room_util_pct_sein > 83.0:
            tmt_sein_room_c_issues.append(f"TMT-sein-02: room_util_pct={self.room_util_pct_sein} outside [16.0, 83.0]")
        if self.timetables_sein_stage not in TMT_SEARCH_INDEXER_STATES:
            tmt_sein_room_c_issues.append(f"TMT-sein-02: invalid stage {self.timetables_sein_stage}")
        return len(tmt_sein_room_c_issues) == 0, tmt_sein_room_c_issues


class TimetablesSearchIndexerRoomCapacityProcessor:
    """Full-Text Search Indexer processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 83
    TMT_ROOM_CAPACITY_FACTOR = 1.46

    def __init__(self):
        self._tmt_sein_room_c_registry: Dict[str, TimetablesSearchIndexerRoomCapacityRecord] = {}
        self._tmt_sein_room_c_audit: List[str] = []

    def upsert_room_capacity_sein(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesSearchIndexerRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in search_indexer."""
        tmt_sein_room_c_rec = TimetablesSearchIndexerRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_sein_stage=stage,
            room_util_pct_sein=float(value),
        )
        self._tmt_sein_room_c_registry[rec_id] = tmt_sein_room_c_rec
        self._tmt_sein_room_c_audit.append(f"TMT:sein:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_sein_room_c_rec

    def smooth_room_capacity_series(self, tmt_sein_room_c_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over RoomCapacity room_util_pct time series."""
        if not tmt_sein_room_c_series:
            return {"entity": "RoomCapacity", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        tmt_sein_room_c_ema = tmt_sein_room_c_series[0] * self.TMT_ROOM_CAPACITY_FACTOR
        tmt_sein_room_c_prev = tmt_sein_room_c_ema
        for tmt_sein_room_c_pt in tmt_sein_room_c_series[1:]:
            tmt_sein_room_c_prev = tmt_sein_room_c_ema
            tmt_sein_room_c_adj = (tmt_sein_room_c_pt * self.TMT_ROOM_CAPACITY_FACTOR) + 3.0
            tmt_sein_room_c_ema = (alpha * tmt_sein_room_c_adj) + ((1.0 - alpha) * tmt_sein_room_c_ema)
        return {
            "entity": "RoomCapacity",
            "metric": "room_util_pct",
            "ema": round(tmt_sein_room_c_ema, 4),
            "slope": round(tmt_sein_room_c_ema - tmt_sein_room_c_prev, 4),
        }

    def filter_room_capacity_above_sein(self, min_room_util_pct: float = 19.5) -> List[TimetablesSearchIndexerRoomCapacityRecord]:
        """Return RoomCapacity records in search_indexer where room_util_pct_sein >= threshold."""
        return [r for r in self._tmt_sein_room_c_registry.values() if r.room_util_pct_sein >= min_room_util_pct]

    def export_room_capacity_snapshot_sein(self) -> str:
        """Serialize RoomCapacity search_indexer registry state as JSON snapshot."""
        tmt_sein_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_sein_stage,
                "room_util_pct": r.room_util_pct_sein,
                "score": r.compute_room_capacity_score_sein(),
            }
            for r in self._tmt_sein_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "search_indexer", "entity": "RoomCapacity", "rows": tmt_sein_room_c_rows}, indent=2)

@dataclass
class TimetablesSearchIndexerClashEdgeRecord:
    """Full-Text Search Indexer record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_sein_stage: str = "SOLVED"
    backtrack_ops_sein: float = 3.4
    tmt_sein_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "sein", "clash_edge"])
    tmt_sein_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_sein(self, weight: float = 1.63) -> float:
        """Evaluate sein weighted backtrack_ops score for ClashEdge."""
        tmt_sein_clash__raw = (self.backtrack_ops_sein * weight) + 1.4
        tmt_sein_clash__clamped = max(2.0, min(112.0, tmt_sein_clash__raw))
        return round(tmt_sein_clash__clamped, 4)

    def validate_clash_edge_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge search_indexer invariants and backtrack_ops bounds [2.0, 112.0]."""
        tmt_sein_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_sein_clash__issues.append("TMT-sein-03: missing clash_edge_id")
        if self.backtrack_ops_sein < 2.0 or self.backtrack_ops_sein > 112.0:
            tmt_sein_clash__issues.append(f"TMT-sein-03: backtrack_ops={self.backtrack_ops_sein} outside [2.0, 112.0]")
        if self.timetables_sein_stage not in TMT_SEARCH_INDEXER_STATES:
            tmt_sein_clash__issues.append(f"TMT-sein-03: invalid stage {self.timetables_sein_stage}")
        return len(tmt_sein_clash__issues) == 0, tmt_sein_clash__issues


class TimetablesSearchIndexerClashEdgeProcessor:
    """Full-Text Search Indexer processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 112
    TMT_CLASH_EDGE_FACTOR = 1.63

    def __init__(self):
        self._tmt_sein_clash__registry: Dict[str, TimetablesSearchIndexerClashEdgeRecord] = {}
        self._tmt_sein_clash__audit: List[str] = []

    def upsert_clash_edge_sein(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesSearchIndexerClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in search_indexer."""
        tmt_sein_clash__rec = TimetablesSearchIndexerClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_sein_stage=stage,
            backtrack_ops_sein=float(value),
        )
        self._tmt_sein_clash__registry[rec_id] = tmt_sein_clash__rec
        self._tmt_sein_clash__audit.append(f"TMT:sein:ClashEdge:{rec_id}={value:.2f}")
        return tmt_sein_clash__rec

    def quantiles_clash_edge_band(self, tmt_sein_clash__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ClashEdge backtrack_ops."""
        if not tmt_sein_clash__values:
            return {"entity": "ClashEdge", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_sein_clash__sorted = sorted(round(v * self.TMT_CLASH_EDGE_FACTOR + 1.4, 4) for v in tmt_sein_clash__values)
        tmt_sein_clash__k = len(tmt_sein_clash__sorted) - 1
        tmt_sein_clash__p25 = tmt_sein_clash__sorted[int(0.25 * tmt_sein_clash__k)]
        tmt_sein_clash__p50 = tmt_sein_clash__sorted[int(0.50 * tmt_sein_clash__k)]
        tmt_sein_clash__p90 = tmt_sein_clash__sorted[int(0.90 * tmt_sein_clash__k)]
        return {
            "entity": "ClashEdge",
            "metric": "backtrack_ops",
            "p25": tmt_sein_clash__p25,
            "p50": tmt_sein_clash__p50,
            "p90": tmt_sein_clash__p90,
        }

    def filter_clash_edge_above_sein(self, min_backtrack_ops: float = 9.0) -> List[TimetablesSearchIndexerClashEdgeRecord]:
        """Return ClashEdge records in search_indexer where backtrack_ops_sein >= threshold."""
        return [r for r in self._tmt_sein_clash__registry.values() if r.backtrack_ops_sein >= min_backtrack_ops]

    def export_clash_edge_snapshot_sein(self) -> str:
        """Serialize ClashEdge search_indexer registry state as JSON snapshot."""
        tmt_sein_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_sein_stage,
                "backtrack_ops": r.backtrack_ops_sein,
                "score": r.compute_clash_edge_score_sein(),
            }
            for r in self._tmt_sein_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "search_indexer", "entity": "ClashEdge", "rows": tmt_sein_clash__rows}, indent=2)

@dataclass
class TimetablesSearchIndexerTimeSlotGridRecord:
    """Full-Text Search Indexer record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_sein_stage: str = "PUBLISHED"
    slack_min_sein: float = 17.5
    tmt_sein_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "sein", "time_slot_grid"])
    tmt_sein_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_sein(self, weight: float = 1.8) -> float:
        """Evaluate sein weighted slack_min score for TimeSlotGrid."""
        tmt_sein_time_s_raw = (self.slack_min_sein * weight) + 4.5
        tmt_sein_time_s_clamped = max(13.0, min(141.0, tmt_sein_time_s_raw))
        return round(tmt_sein_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid search_indexer invariants and slack_min bounds [13.0, 141.0]."""
        tmt_sein_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_sein_time_s_issues.append("TMT-sein-04: missing time_slot_grid_id")
        if self.slack_min_sein < 13.0 or self.slack_min_sein > 141.0:
            tmt_sein_time_s_issues.append(f"TMT-sein-04: slack_min={self.slack_min_sein} outside [13.0, 141.0]")
        if self.timetables_sein_stage not in TMT_SEARCH_INDEXER_STATES:
            tmt_sein_time_s_issues.append(f"TMT-sein-04: invalid stage {self.timetables_sein_stage}")
        return len(tmt_sein_time_s_issues) == 0, tmt_sein_time_s_issues


class TimetablesSearchIndexerTimeSlotGridProcessor:
    """Full-Text Search Indexer processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 141
    TMT_TIME_SLOT_GRID_FACTOR = 1.8

    def __init__(self):
        self._tmt_sein_time_s_registry: Dict[str, TimetablesSearchIndexerTimeSlotGridRecord] = {}
        self._tmt_sein_time_s_audit: List[str] = []

    def upsert_time_slot_grid_sein(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesSearchIndexerTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in search_indexer."""
        tmt_sein_time_s_rec = TimetablesSearchIndexerTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_sein_stage=stage,
            slack_min_sein=float(value),
        )
        self._tmt_sein_time_s_registry[rec_id] = tmt_sein_time_s_rec
        self._tmt_sein_time_s_audit.append(f"TMT:sein:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_sein_time_s_rec

    def audit_time_slot_grid_drift(self, tmt_sein_time_s_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TimeSlotGrid threshold drift and integrity digest."""
        tmt_sein_time_s_breaches = [x for x in tmt_sein_time_s_obs if x < 13.0 or x > 141.0]
        tmt_sein_time_s_digest_src = f"TMT:sein:TimeSlotGrid:{len(tmt_sein_time_s_obs)}:{len(tmt_sein_time_s_breaches)}"
        tmt_sein_time_s_digest = hashlib.sha256(tmt_sein_time_s_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_sein_time_s_ratio = round(len(tmt_sein_time_s_breaches) / float(len(tmt_sein_time_s_obs)), 4) if tmt_sein_time_s_obs else 0.0
        return {
            "entity": "TimeSlotGrid",
            "total": len(tmt_sein_time_s_obs),
            "breaches": len(tmt_sein_time_s_breaches),
            "breach_ratio": tmt_sein_time_s_ratio,
            "digest": tmt_sein_time_s_digest,
        }

    def filter_time_slot_grid_above_sein(self, min_slack_min: float = 23.5) -> List[TimetablesSearchIndexerTimeSlotGridRecord]:
        """Return TimeSlotGrid records in search_indexer where slack_min_sein >= threshold."""
        return [r for r in self._tmt_sein_time_s_registry.values() if r.slack_min_sein >= min_slack_min]

    def export_time_slot_grid_snapshot_sein(self) -> str:
        """Serialize TimeSlotGrid search_indexer registry state as JSON snapshot."""
        tmt_sein_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_sein_stage,
                "slack_min": r.slack_min_sein,
                "score": r.compute_time_slot_grid_score_sein(),
            }
            for r in self._tmt_sein_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "search_indexer", "entity": "TimeSlotGrid", "rows": tmt_sein_time_s_rows}, indent=2)

@dataclass
class TimetablesSearchIndexerExamBlockRecord:
    """Full-Text Search Indexer record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_sein_stage: str = "UNBOUND"
    clash_count_sein: float = 26.9
    tmt_sein_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "sein", "exam_block"])
    tmt_sein_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_sein(self, weight: float = 1.12) -> float:
        """Evaluate sein weighted clash_count score for ExamBlock."""
        tmt_sein_exam_b_raw = (self.clash_count_sein * weight) + 2.9
        tmt_sein_exam_b_clamped = max(24.0, min(170.0, tmt_sein_exam_b_raw))
        return round(tmt_sein_exam_b_clamped, 4)

    def validate_exam_block_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock search_indexer invariants and clash_count bounds [24.0, 170.0]."""
        tmt_sein_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_sein_exam_b_issues.append("TMT-sein-05: missing exam_block_id")
        if self.clash_count_sein < 24.0 or self.clash_count_sein > 170.0:
            tmt_sein_exam_b_issues.append(f"TMT-sein-05: clash_count={self.clash_count_sein} outside [24.0, 170.0]")
        if self.timetables_sein_stage not in TMT_SEARCH_INDEXER_STATES:
            tmt_sein_exam_b_issues.append(f"TMT-sein-05: invalid stage {self.timetables_sein_stage}")
        return len(tmt_sein_exam_b_issues) == 0, tmt_sein_exam_b_issues


class TimetablesSearchIndexerExamBlockProcessor:
    """Full-Text Search Indexer processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 170
    TMT_EXAM_BLOCK_FACTOR = 1.12

    def __init__(self):
        self._tmt_sein_exam_b_registry: Dict[str, TimetablesSearchIndexerExamBlockRecord] = {}
        self._tmt_sein_exam_b_audit: List[str] = []

    def upsert_exam_block_sein(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesSearchIndexerExamBlockRecord:
        """Create or update ExamBlock record with clash_count in search_indexer."""
        tmt_sein_exam_b_rec = TimetablesSearchIndexerExamBlockRecord(
            exam_block_id=rec_id,
            timetables_sein_stage=stage,
            clash_count_sein=float(value),
        )
        self._tmt_sein_exam_b_registry[rec_id] = tmt_sein_exam_b_rec
        self._tmt_sein_exam_b_audit.append(f"TMT:sein:ExamBlock:{rec_id}={value:.2f}")
        return tmt_sein_exam_b_rec

    def entropy_exam_block_buckets(self, tmt_sein_exam_b_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ExamBlock."""
        if not tmt_sein_exam_b_points:
            return {"entity": "ExamBlock", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        tmt_sein_exam_b_lo, tmt_sein_exam_b_hi = min(tmt_sein_exam_b_points), max(tmt_sein_exam_b_points)
        tmt_sein_exam_b_span = (tmt_sein_exam_b_hi - tmt_sein_exam_b_lo) or 1.0
        tmt_sein_exam_b_hist = [0] * bins
        for tmt_sein_exam_b_p in tmt_sein_exam_b_points:
            tmt_sein_exam_b_bi = min(bins - 1, int(((tmt_sein_exam_b_p - tmt_sein_exam_b_lo) / tmt_sein_exam_b_span) * bins))
            tmt_sein_exam_b_hist[tmt_sein_exam_b_bi] += 1
        tmt_sein_exam_b_tot = float(len(tmt_sein_exam_b_points))
        tmt_sein_exam_b_ent = -sum((c / tmt_sein_exam_b_tot) * math.log2(c / tmt_sein_exam_b_tot) for c in tmt_sein_exam_b_hist if c > 0)
        return {
            "entity": "ExamBlock",
            "bins": tmt_sein_exam_b_hist,
            "entropy": round(tmt_sein_exam_b_ent, 4),
        }

    def filter_exam_block_above_sein(self, min_clash_count: float = 38.0) -> List[TimetablesSearchIndexerExamBlockRecord]:
        """Return ExamBlock records in search_indexer where clash_count_sein >= threshold."""
        return [r for r in self._tmt_sein_exam_b_registry.values() if r.clash_count_sein >= min_clash_count]

    def export_exam_block_snapshot_sein(self) -> str:
        """Serialize ExamBlock search_indexer registry state as JSON snapshot."""
        tmt_sein_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_sein_stage,
                "clash_count": r.clash_count_sein,
                "score": r.compute_exam_block_score_sein(),
            }
            for r in self._tmt_sein_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "search_indexer", "entity": "ExamBlock", "rows": tmt_sein_exam_b_rows}, indent=2)

@dataclass
class TimetablesSearchIndexerSolverTraceRecord:
    """Full-Text Search Indexer record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_sein_stage: str = "ASSIGNED"
    room_util_pct_sein: float = 11.3
    tmt_sein_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "sein", "solver_trace"])
    tmt_sein_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_sein(self, weight: float = 1.29) -> float:
        """Evaluate sein weighted room_util_pct score for SolverTrace."""
        tmt_sein_solver_raw = (self.room_util_pct_sein * weight) + 1.3
        tmt_sein_solver_clamped = max(10.0, min(199.0, tmt_sein_solver_raw))
        return round(tmt_sein_solver_clamped, 4)

    def validate_solver_trace_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace search_indexer invariants and room_util_pct bounds [10.0, 199.0]."""
        tmt_sein_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_sein_solver_issues.append("TMT-sein-06: missing solver_trace_id")
        if self.room_util_pct_sein < 10.0 or self.room_util_pct_sein > 199.0:
            tmt_sein_solver_issues.append(f"TMT-sein-06: room_util_pct={self.room_util_pct_sein} outside [10.0, 199.0]")
        if self.timetables_sein_stage not in TMT_SEARCH_INDEXER_STATES:
            tmt_sein_solver_issues.append(f"TMT-sein-06: invalid stage {self.timetables_sein_stage}")
        return len(tmt_sein_solver_issues) == 0, tmt_sein_solver_issues


class TimetablesSearchIndexerSolverTraceProcessor:
    """Full-Text Search Indexer processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 199
    TMT_SOLVER_TRACE_FACTOR = 1.29

    def __init__(self):
        self._tmt_sein_solver_registry: Dict[str, TimetablesSearchIndexerSolverTraceRecord] = {}
        self._tmt_sein_solver_audit: List[str] = []

    def upsert_solver_trace_sein(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesSearchIndexerSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in search_indexer."""
        tmt_sein_solver_rec = TimetablesSearchIndexerSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_sein_stage=stage,
            room_util_pct_sein=float(value),
        )
        self._tmt_sein_solver_registry[rec_id] = tmt_sein_solver_rec
        self._tmt_sein_solver_audit.append(f"TMT:sein:SolverTrace:{rec_id}={value:.2f}")
        return tmt_sein_solver_rec

    def evaluate_solver_trace_cohort(self, tmt_sein_solver_samples: List[float]) -> Dict[str, Any]:
        """Compute SolverTrace cohort dispersion and z-score outlier count."""
        if not tmt_sein_solver_samples:
            return {"entity": "SolverTrace", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_sein_solver_scaled = [round((v * self.TMT_SOLVER_TRACE_FACTOR) + 1.3, 4) for v in tmt_sein_solver_samples]
        tmt_sein_solver_n = len(tmt_sein_solver_scaled)
        tmt_sein_solver_mean = sum(tmt_sein_solver_scaled) / float(tmt_sein_solver_n)
        tmt_sein_solver_var = sum((x - tmt_sein_solver_mean) ** 2 for x in tmt_sein_solver_scaled) / float(tmt_sein_solver_n)
        tmt_sein_solver_std = math.sqrt(tmt_sein_solver_var) or 1e-6
        tmt_sein_solver_outliers = sum(1 for x in tmt_sein_solver_scaled if abs(x - tmt_sein_solver_mean) > 2.0 * tmt_sein_solver_std)
        return {
            "entity": "SolverTrace",
            "metric": "room_util_pct",
            "count": tmt_sein_solver_n,
            "mean": round(tmt_sein_solver_mean, 4),
            "std_dev": round(tmt_sein_solver_std, 4),
            "outliers": tmt_sein_solver_outliers,
        }

    def filter_solver_trace_above_sein(self, min_room_util_pct: float = 27.5) -> List[TimetablesSearchIndexerSolverTraceRecord]:
        """Return SolverTrace records in search_indexer where room_util_pct_sein >= threshold."""
        return [r for r in self._tmt_sein_solver_registry.values() if r.room_util_pct_sein >= min_room_util_pct]

    def export_solver_trace_snapshot_sein(self) -> str:
        """Serialize SolverTrace search_indexer registry state as JSON snapshot."""
        tmt_sein_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_sein_stage,
                "room_util_pct": r.room_util_pct_sein,
                "score": r.compute_solver_trace_score_sein(),
            }
            for r in self._tmt_sein_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "search_indexer", "entity": "SolverTrace", "rows": tmt_sein_solver_rows}, indent=2)
