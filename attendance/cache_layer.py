"""Enterprise LMS Attendance: Distributed Cache Adapter.

Domain Code: ATT | Module: attendance.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_CACHE_LAYER_VERSION = "2.6.2"
ATT_CACHE_LAYER_SEED = 162
ATT_CACHE_LAYER_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_CACHE_LAYER_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceCacheLayerDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.37
    checkin_latency: float = 1.6
    absence_streak: float = 82.0
    qr_entropy: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_cache_layer_162"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_att_map(self) -> Dict[str, Any]:
        """Convert CheckinToken descriptor to canonical dictionary."""
        return {
            "attendance_uid": self.attendance_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "presence_rate": self.presence_rate,
            "checkin_latency": self.checkin_latency,
            "absence_streak": self.absence_streak,
            "qr_entropy": self.qr_entropy,
            "signature": self.signature_att(),
        }

class AttendanceCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Attendance (ATT)."""

    def __init__(self, max_entries: int = 418, default_ttl: float = 282.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._attendance_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_checkin_token(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store CheckinToken payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._attendance_store:
            self._attendance_store.move_to_end(key)
        self._attendance_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._attendance_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._attendance_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_checkin_token(self, key: str, default: Any = None) -> Any:
        """Fetch cached CheckinToken entry if present and unexpired."""
        entry = self._attendance_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._attendance_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._attendance_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_beacon_signal_tag(self, tag: str) -> int:
        """Invalidate all BeaconSignal keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._attendance_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_att(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "attendance",
            "entries": len(self._attendance_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class AttendanceCacheLayerCheckinTokenRecord:
    """Distributed Cache Adapter record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_cala_stage: str = "OPENED"
    presence_rate_cala: float = 14.6
    att_cala_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "cala", "checkin_token"])
    att_cala_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_cala(self, weight: float = 1.77) -> float:
        """Evaluate cala weighted presence_rate score for CheckinToken."""
        att_cala_checki_raw = (self.presence_rate_cala * weight) + 1.6
        att_cala_checki_clamped = max(13.0, min(62.0, att_cala_checki_raw))
        return round(att_cala_checki_clamped, 4)

    def validate_checkin_token_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken cache_layer invariants and presence_rate bounds [13.0, 62.0]."""
        att_cala_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_cala_checki_issues.append("ATT-cala-01: missing checkin_token_id")
        if self.presence_rate_cala < 13.0 or self.presence_rate_cala > 62.0:
            att_cala_checki_issues.append(f"ATT-cala-01: presence_rate={self.presence_rate_cala} outside [13.0, 62.0]")
        if self.attendance_cala_stage not in ATT_CACHE_LAYER_STATES:
            att_cala_checki_issues.append(f"ATT-cala-01: invalid stage {self.attendance_cala_stage}")
        return len(att_cala_checki_issues) == 0, att_cala_checki_issues


class AttendanceCacheLayerCheckinTokenProcessor:
    """Distributed Cache Adapter processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 62
    ATT_CHECKIN_TOKEN_FACTOR = 1.77

    def __init__(self):
        self._att_cala_checki_registry: Dict[str, AttendanceCacheLayerCheckinTokenRecord] = {}
        self._att_cala_checki_audit: List[str] = []

    def upsert_checkin_token_cala(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceCacheLayerCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in cache_layer."""
        att_cala_checki_rec = AttendanceCacheLayerCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_cala_stage=stage,
            presence_rate_cala=float(value),
        )
        self._att_cala_checki_registry[rec_id] = att_cala_checki_rec
        self._att_cala_checki_audit.append(f"ATT:cala:CheckinToken:{rec_id}={value:.2f}")
        return att_cala_checki_rec

    def quantiles_checkin_token_band(self, att_cala_checki_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CheckinToken presence_rate."""
        if not att_cala_checki_values:
            return {"entity": "CheckinToken", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_cala_checki_sorted = sorted(round(v * self.ATT_CHECKIN_TOKEN_FACTOR + 1.6, 4) for v in att_cala_checki_values)
        att_cala_checki_k = len(att_cala_checki_sorted) - 1
        att_cala_checki_p25 = att_cala_checki_sorted[int(0.25 * att_cala_checki_k)]
        att_cala_checki_p50 = att_cala_checki_sorted[int(0.50 * att_cala_checki_k)]
        att_cala_checki_p90 = att_cala_checki_sorted[int(0.90 * att_cala_checki_k)]
        return {
            "entity": "CheckinToken",
            "metric": "presence_rate",
            "p25": att_cala_checki_p25,
            "p50": att_cala_checki_p50,
            "p90": att_cala_checki_p90,
        }

    def filter_checkin_token_above_cala(self, min_presence_rate: float = 13.0) -> List[AttendanceCacheLayerCheckinTokenRecord]:
        """Return CheckinToken records in cache_layer where presence_rate_cala >= threshold."""
        return [r for r in self._att_cala_checki_registry.values() if r.presence_rate_cala >= min_presence_rate]

    def export_checkin_token_snapshot_cala(self) -> str:
        """Serialize CheckinToken cache_layer registry state as JSON snapshot."""
        att_cala_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_cala_stage,
                "presence_rate": r.presence_rate_cala,
                "score": r.compute_checkin_token_score_cala(),
            }
            for r in self._att_cala_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "cache_layer", "entity": "CheckinToken", "rows": att_cala_checki_rows}, indent=2)

@dataclass
class AttendanceCacheLayerBeaconSignalRecord:
    """Distributed Cache Adapter record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_cala_stage: str = "VERIFIED"
    checkin_latency_cala: float = 27.7
    att_cala_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "cala", "beacon_signal"])
    att_cala_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_cala(self, weight: float = 1.09) -> float:
        """Evaluate cala weighted checkin_latency score for BeaconSignal."""
        att_cala_beacon_raw = (self.checkin_latency_cala * weight) + 3.7
        att_cala_beacon_clamped = max(24.0, min(91.0, att_cala_beacon_raw))
        return round(att_cala_beacon_clamped, 4)

    def validate_beacon_signal_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal cache_layer invariants and checkin_latency bounds [24.0, 91.0]."""
        att_cala_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_cala_beacon_issues.append("ATT-cala-02: missing beacon_signal_id")
        if self.checkin_latency_cala < 24.0 or self.checkin_latency_cala > 91.0:
            att_cala_beacon_issues.append(f"ATT-cala-02: checkin_latency={self.checkin_latency_cala} outside [24.0, 91.0]")
        if self.attendance_cala_stage not in ATT_CACHE_LAYER_STATES:
            att_cala_beacon_issues.append(f"ATT-cala-02: invalid stage {self.attendance_cala_stage}")
        return len(att_cala_beacon_issues) == 0, att_cala_beacon_issues


class AttendanceCacheLayerBeaconSignalProcessor:
    """Distributed Cache Adapter processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 91
    ATT_BEACON_SIGNAL_FACTOR = 1.09

    def __init__(self):
        self._att_cala_beacon_registry: Dict[str, AttendanceCacheLayerBeaconSignalRecord] = {}
        self._att_cala_beacon_audit: List[str] = []

    def upsert_beacon_signal_cala(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceCacheLayerBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in cache_layer."""
        att_cala_beacon_rec = AttendanceCacheLayerBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_cala_stage=stage,
            checkin_latency_cala=float(value),
        )
        self._att_cala_beacon_registry[rec_id] = att_cala_beacon_rec
        self._att_cala_beacon_audit.append(f"ATT:cala:BeaconSignal:{rec_id}={value:.2f}")
        return att_cala_beacon_rec

    def audit_beacon_signal_drift(self, att_cala_beacon_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BeaconSignal threshold drift and integrity digest."""
        att_cala_beacon_breaches = [x for x in att_cala_beacon_obs if x < 24.0 or x > 91.0]
        att_cala_beacon_digest_src = f"ATT:cala:BeaconSignal:{len(att_cala_beacon_obs)}:{len(att_cala_beacon_breaches)}"
        att_cala_beacon_digest = hashlib.sha256(att_cala_beacon_digest_src.encode("utf-8")).hexdigest()[:16]
        att_cala_beacon_ratio = round(len(att_cala_beacon_breaches) / float(len(att_cala_beacon_obs)), 4) if att_cala_beacon_obs else 0.0
        return {
            "entity": "BeaconSignal",
            "total": len(att_cala_beacon_obs),
            "breaches": len(att_cala_beacon_breaches),
            "breach_ratio": att_cala_beacon_ratio,
            "digest": att_cala_beacon_digest,
        }

    def filter_beacon_signal_above_cala(self, min_checkin_latency: float = 27.5) -> List[AttendanceCacheLayerBeaconSignalRecord]:
        """Return BeaconSignal records in cache_layer where checkin_latency_cala >= threshold."""
        return [r for r in self._att_cala_beacon_registry.values() if r.checkin_latency_cala >= min_checkin_latency]

    def export_beacon_signal_snapshot_cala(self) -> str:
        """Serialize BeaconSignal cache_layer registry state as JSON snapshot."""
        att_cala_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_cala_stage,
                "checkin_latency": r.checkin_latency_cala,
                "score": r.compute_beacon_signal_score_cala(),
            }
            for r in self._att_cala_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "cache_layer", "entity": "BeaconSignal", "rows": att_cala_beacon_rows}, indent=2)

@dataclass
class AttendanceCacheLayerLeavePetitionRecord:
    """Distributed Cache Adapter record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_cala_stage: str = "EXCUSED"
    absence_streak_cala: float = 11.1
    att_cala_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "cala", "leave_petition"])
    att_cala_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_cala(self, weight: float = 1.26) -> float:
        """Evaluate cala weighted absence_streak score for LeavePetition."""
        att_cala_leave__raw = (self.absence_streak_cala * weight) + 1.1
        att_cala_leave__clamped = max(10.0, min(120.0, att_cala_leave__raw))
        return round(att_cala_leave__clamped, 4)

    def validate_leave_petition_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition cache_layer invariants and absence_streak bounds [10.0, 120.0]."""
        att_cala_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_cala_leave__issues.append("ATT-cala-03: missing leave_petition_id")
        if self.absence_streak_cala < 10.0 or self.absence_streak_cala > 120.0:
            att_cala_leave__issues.append(f"ATT-cala-03: absence_streak={self.absence_streak_cala} outside [10.0, 120.0]")
        if self.attendance_cala_stage not in ATT_CACHE_LAYER_STATES:
            att_cala_leave__issues.append(f"ATT-cala-03: invalid stage {self.attendance_cala_stage}")
        return len(att_cala_leave__issues) == 0, att_cala_leave__issues


class AttendanceCacheLayerLeavePetitionProcessor:
    """Distributed Cache Adapter processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 120
    ATT_LEAVE_PETITION_FACTOR = 1.26

    def __init__(self):
        self._att_cala_leave__registry: Dict[str, AttendanceCacheLayerLeavePetitionRecord] = {}
        self._att_cala_leave__audit: List[str] = []

    def upsert_leave_petition_cala(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceCacheLayerLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in cache_layer."""
        att_cala_leave__rec = AttendanceCacheLayerLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_cala_stage=stage,
            absence_streak_cala=float(value),
        )
        self._att_cala_leave__registry[rec_id] = att_cala_leave__rec
        self._att_cala_leave__audit.append(f"ATT:cala:LeavePetition:{rec_id}={value:.2f}")
        return att_cala_leave__rec

    def entropy_leave_petition_buckets(self, att_cala_leave__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for LeavePetition."""
        if not att_cala_leave__points:
            return {"entity": "LeavePetition", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        att_cala_leave__lo, att_cala_leave__hi = min(att_cala_leave__points), max(att_cala_leave__points)
        att_cala_leave__span = (att_cala_leave__hi - att_cala_leave__lo) or 1.0
        att_cala_leave__hist = [0] * bins
        for att_cala_leave__p in att_cala_leave__points:
            att_cala_leave__bi = min(bins - 1, int(((att_cala_leave__p - att_cala_leave__lo) / att_cala_leave__span) * bins))
            att_cala_leave__hist[att_cala_leave__bi] += 1
        att_cala_leave__tot = float(len(att_cala_leave__points))
        att_cala_leave__ent = -sum((c / att_cala_leave__tot) * math.log2(c / att_cala_leave__tot) for c in att_cala_leave__hist if c > 0)
        return {
            "entity": "LeavePetition",
            "bins": att_cala_leave__hist,
            "entropy": round(att_cala_leave__ent, 4),
        }

    def filter_leave_petition_above_cala(self, min_absence_streak: float = 17.0) -> List[AttendanceCacheLayerLeavePetitionRecord]:
        """Return LeavePetition records in cache_layer where absence_streak_cala >= threshold."""
        return [r for r in self._att_cala_leave__registry.values() if r.absence_streak_cala >= min_absence_streak]

    def export_leave_petition_snapshot_cala(self) -> str:
        """Serialize LeavePetition cache_layer registry state as JSON snapshot."""
        att_cala_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_cala_stage,
                "absence_streak": r.absence_streak_cala,
                "score": r.compute_leave_petition_score_cala(),
            }
            for r in self._att_cala_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "cache_layer", "entity": "LeavePetition", "rows": att_cala_leave__rows}, indent=2)

@dataclass
class AttendanceCacheLayerRollCallSheetRecord:
    """Distributed Cache Adapter record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_cala_stage: str = "CLOSED"
    qr_entropy_cala: float = 24.2
    att_cala_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "cala", "roll_call_sheet"])
    att_cala_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_cala(self, weight: float = 1.43) -> float:
        """Evaluate cala weighted qr_entropy score for RollCallSheet."""
        att_cala_roll_c_raw = (self.qr_entropy_cala * weight) + 3.2
        att_cala_roll_c_clamped = max(21.0, min(149.0, att_cala_roll_c_raw))
        return round(att_cala_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet cache_layer invariants and qr_entropy bounds [21.0, 149.0]."""
        att_cala_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_cala_roll_c_issues.append("ATT-cala-04: missing roll_call_sheet_id")
        if self.qr_entropy_cala < 21.0 or self.qr_entropy_cala > 149.0:
            att_cala_roll_c_issues.append(f"ATT-cala-04: qr_entropy={self.qr_entropy_cala} outside [21.0, 149.0]")
        if self.attendance_cala_stage not in ATT_CACHE_LAYER_STATES:
            att_cala_roll_c_issues.append(f"ATT-cala-04: invalid stage {self.attendance_cala_stage}")
        return len(att_cala_roll_c_issues) == 0, att_cala_roll_c_issues


class AttendanceCacheLayerRollCallSheetProcessor:
    """Distributed Cache Adapter processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 149
    ATT_ROLL_CALL_SHEET_FACTOR = 1.43

    def __init__(self):
        self._att_cala_roll_c_registry: Dict[str, AttendanceCacheLayerRollCallSheetRecord] = {}
        self._att_cala_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_cala(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceCacheLayerRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in cache_layer."""
        att_cala_roll_c_rec = AttendanceCacheLayerRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_cala_stage=stage,
            qr_entropy_cala=float(value),
        )
        self._att_cala_roll_c_registry[rec_id] = att_cala_roll_c_rec
        self._att_cala_roll_c_audit.append(f"ATT:cala:RollCallSheet:{rec_id}={value:.2f}")
        return att_cala_roll_c_rec

    def evaluate_roll_call_sheet_cohort(self, att_cala_roll_c_samples: List[float]) -> Dict[str, Any]:
        """Compute RollCallSheet cohort dispersion and z-score outlier count."""
        if not att_cala_roll_c_samples:
            return {"entity": "RollCallSheet", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        att_cala_roll_c_scaled = [round((v * self.ATT_ROLL_CALL_SHEET_FACTOR) + 3.2, 4) for v in att_cala_roll_c_samples]
        att_cala_roll_c_n = len(att_cala_roll_c_scaled)
        att_cala_roll_c_mean = sum(att_cala_roll_c_scaled) / float(att_cala_roll_c_n)
        att_cala_roll_c_var = sum((x - att_cala_roll_c_mean) ** 2 for x in att_cala_roll_c_scaled) / float(att_cala_roll_c_n)
        att_cala_roll_c_std = math.sqrt(att_cala_roll_c_var) or 1e-6
        att_cala_roll_c_outliers = sum(1 for x in att_cala_roll_c_scaled if abs(x - att_cala_roll_c_mean) > 2.0 * att_cala_roll_c_std)
        return {
            "entity": "RollCallSheet",
            "metric": "qr_entropy",
            "count": att_cala_roll_c_n,
            "mean": round(att_cala_roll_c_mean, 4),
            "std_dev": round(att_cala_roll_c_std, 4),
            "outliers": att_cala_roll_c_outliers,
        }

    def filter_roll_call_sheet_above_cala(self, min_qr_entropy: float = 31.5) -> List[AttendanceCacheLayerRollCallSheetRecord]:
        """Return RollCallSheet records in cache_layer where qr_entropy_cala >= threshold."""
        return [r for r in self._att_cala_roll_c_registry.values() if r.qr_entropy_cala >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_cala(self) -> str:
        """Serialize RollCallSheet cache_layer registry state as JSON snapshot."""
        att_cala_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_cala_stage,
                "qr_entropy": r.qr_entropy_cala,
                "score": r.compute_roll_call_sheet_score_cala(),
            }
            for r in self._att_cala_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "cache_layer", "entity": "RollCallSheet", "rows": att_cala_roll_c_rows}, indent=2)

@dataclass
class AttendanceCacheLayerPresenceAnomalyRecord:
    """Distributed Cache Adapter record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_cala_stage: str = "OPENED"
    presence_rate_cala: float = 7.6
    att_cala_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "cala", "presence_anomaly"])
    att_cala_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_cala(self, weight: float = 1.6) -> float:
        """Evaluate cala weighted presence_rate score for PresenceAnomaly."""
        att_cala_presen_raw = (self.presence_rate_cala * weight) + 0.6
        att_cala_presen_clamped = max(7.0, min(178.0, att_cala_presen_raw))
        return round(att_cala_presen_clamped, 4)

    def validate_presence_anomaly_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly cache_layer invariants and presence_rate bounds [7.0, 178.0]."""
        att_cala_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_cala_presen_issues.append("ATT-cala-05: missing presence_anomaly_id")
        if self.presence_rate_cala < 7.0 or self.presence_rate_cala > 178.0:
            att_cala_presen_issues.append(f"ATT-cala-05: presence_rate={self.presence_rate_cala} outside [7.0, 178.0]")
        if self.attendance_cala_stage not in ATT_CACHE_LAYER_STATES:
            att_cala_presen_issues.append(f"ATT-cala-05: invalid stage {self.attendance_cala_stage}")
        return len(att_cala_presen_issues) == 0, att_cala_presen_issues


class AttendanceCacheLayerPresenceAnomalyProcessor:
    """Distributed Cache Adapter processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 178
    ATT_PRESENCE_ANOMALY_FACTOR = 1.6

    def __init__(self):
        self._att_cala_presen_registry: Dict[str, AttendanceCacheLayerPresenceAnomalyRecord] = {}
        self._att_cala_presen_audit: List[str] = []

    def upsert_presence_anomaly_cala(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceCacheLayerPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in cache_layer."""
        att_cala_presen_rec = AttendanceCacheLayerPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_cala_stage=stage,
            presence_rate_cala=float(value),
        )
        self._att_cala_presen_registry[rec_id] = att_cala_presen_rec
        self._att_cala_presen_audit.append(f"ATT:cala:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_cala_presen_rec

    def smooth_presence_anomaly_series(self, att_cala_presen_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over PresenceAnomaly presence_rate time series."""
        if not att_cala_presen_series:
            return {"entity": "PresenceAnomaly", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        att_cala_presen_ema = att_cala_presen_series[0] * self.ATT_PRESENCE_ANOMALY_FACTOR
        att_cala_presen_prev = att_cala_presen_ema
        for att_cala_presen_pt in att_cala_presen_series[1:]:
            att_cala_presen_prev = att_cala_presen_ema
            att_cala_presen_adj = (att_cala_presen_pt * self.ATT_PRESENCE_ANOMALY_FACTOR) + 0.6
            att_cala_presen_ema = (alpha * att_cala_presen_adj) + ((1.0 - alpha) * att_cala_presen_ema)
        return {
            "entity": "PresenceAnomaly",
            "metric": "presence_rate",
            "ema": round(att_cala_presen_ema, 4),
            "slope": round(att_cala_presen_ema - att_cala_presen_prev, 4),
        }

    def filter_presence_anomaly_above_cala(self, min_presence_rate: float = 21.0) -> List[AttendanceCacheLayerPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in cache_layer where presence_rate_cala >= threshold."""
        return [r for r in self._att_cala_presen_registry.values() if r.presence_rate_cala >= min_presence_rate]

    def export_presence_anomaly_snapshot_cala(self) -> str:
        """Serialize PresenceAnomaly cache_layer registry state as JSON snapshot."""
        att_cala_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_cala_stage,
                "presence_rate": r.presence_rate_cala,
                "score": r.compute_presence_anomaly_score_cala(),
            }
            for r in self._att_cala_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "cache_layer", "entity": "PresenceAnomaly", "rows": att_cala_presen_rows}, indent=2)

@dataclass
class AttendanceCacheLayerSessionWindowRecord:
    """Distributed Cache Adapter record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_cala_stage: str = "VERIFIED"
    checkin_latency_cala: float = 20.7
    att_cala_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "cala", "session_window"])
    att_cala_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_cala(self, weight: float = 1.77) -> float:
        """Evaluate cala weighted checkin_latency score for SessionWindow."""
        att_cala_sessio_raw = (self.checkin_latency_cala * weight) + 2.7
        att_cala_sessio_clamped = max(18.0, min(57.0, att_cala_sessio_raw))
        return round(att_cala_sessio_clamped, 4)

    def validate_session_window_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow cache_layer invariants and checkin_latency bounds [18.0, 57.0]."""
        att_cala_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_cala_sessio_issues.append("ATT-cala-06: missing session_window_id")
        if self.checkin_latency_cala < 18.0 or self.checkin_latency_cala > 57.0:
            att_cala_sessio_issues.append(f"ATT-cala-06: checkin_latency={self.checkin_latency_cala} outside [18.0, 57.0]")
        if self.attendance_cala_stage not in ATT_CACHE_LAYER_STATES:
            att_cala_sessio_issues.append(f"ATT-cala-06: invalid stage {self.attendance_cala_stage}")
        return len(att_cala_sessio_issues) == 0, att_cala_sessio_issues


class AttendanceCacheLayerSessionWindowProcessor:
    """Distributed Cache Adapter processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 57
    ATT_SESSION_WINDOW_FACTOR = 1.77

    def __init__(self):
        self._att_cala_sessio_registry: Dict[str, AttendanceCacheLayerSessionWindowRecord] = {}
        self._att_cala_sessio_audit: List[str] = []

    def upsert_session_window_cala(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceCacheLayerSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in cache_layer."""
        att_cala_sessio_rec = AttendanceCacheLayerSessionWindowRecord(
            session_window_id=rec_id,
            attendance_cala_stage=stage,
            checkin_latency_cala=float(value),
        )
        self._att_cala_sessio_registry[rec_id] = att_cala_sessio_rec
        self._att_cala_sessio_audit.append(f"ATT:cala:SessionWindow:{rec_id}={value:.2f}")
        return att_cala_sessio_rec

    def quantiles_session_window_band(self, att_cala_sessio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SessionWindow checkin_latency."""
        if not att_cala_sessio_values:
            return {"entity": "SessionWindow", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_cala_sessio_sorted = sorted(round(v * self.ATT_SESSION_WINDOW_FACTOR + 2.7, 4) for v in att_cala_sessio_values)
        att_cala_sessio_k = len(att_cala_sessio_sorted) - 1
        att_cala_sessio_p25 = att_cala_sessio_sorted[int(0.25 * att_cala_sessio_k)]
        att_cala_sessio_p50 = att_cala_sessio_sorted[int(0.50 * att_cala_sessio_k)]
        att_cala_sessio_p90 = att_cala_sessio_sorted[int(0.90 * att_cala_sessio_k)]
        return {
            "entity": "SessionWindow",
            "metric": "checkin_latency",
            "p25": att_cala_sessio_p25,
            "p50": att_cala_sessio_p50,
            "p90": att_cala_sessio_p90,
        }

    def filter_session_window_above_cala(self, min_checkin_latency: float = 35.5) -> List[AttendanceCacheLayerSessionWindowRecord]:
        """Return SessionWindow records in cache_layer where checkin_latency_cala >= threshold."""
        return [r for r in self._att_cala_sessio_registry.values() if r.checkin_latency_cala >= min_checkin_latency]

    def export_session_window_snapshot_cala(self) -> str:
        """Serialize SessionWindow cache_layer registry state as JSON snapshot."""
        att_cala_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_cala_stage,
                "checkin_latency": r.checkin_latency_cala,
                "score": r.compute_session_window_score_cala(),
            }
            for r in self._att_cala_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "cache_layer", "entity": "SessionWindow", "rows": att_cala_sessio_rows}, indent=2)
