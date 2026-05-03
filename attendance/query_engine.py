"""Enterprise LMS Attendance: Advanced Query Engine.

Domain Code: ATT | Module: attendance.query_engine
Implements predicate evaluation, composite sorting, and cursor pagination for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_QUERY_ENGINE_VERSION = "2.6.0"
ATT_QUERY_ENGINE_SEED = 120
ATT_QUERY_ENGINE_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_QUERY_ENGINE_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceQueryEngineDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.45
    checkin_latency: float = 1.0
    absence_streak: float = 40.0
    qr_entropy: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "query_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_query_engine_120"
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

class AttendanceQueryEnginePlanner:
    """Predicate filter, multi-key sorter, and cursor paginator for Attendance (ATT)."""

    def __init__(self, rows: Optional[List[Dict[str, Any]]] = None):
        self._attendance_rows: List[Dict[str, Any]] = list(rows or [])

    def filter_checkin_token_where(self, predicates: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Evaluate exact/callable predicates over CheckinToken records."""
        matched = []
        for row in self._attendance_rows:
            ok = True
            for k, expected in predicates.items():
                val = row.get(k)
                if callable(expected):
                    if not expected(val):
                        ok = False
                        break
                elif val != expected:
                    ok = False
                    break
            if ok:
                matched.append(row)
        return matched

    def paginate_beacon_signal(self, rows: List[Dict[str, Any]], sort_key: str, offset: int = 0, limit: int = 15) -> Dict[str, Any]:
        ordered = sorted(rows, key=lambda r: (r.get(sort_key) is None, r.get(sort_key, "")))
        page = ordered[offset:offset + limit]
        return {"total": len(ordered), "offset": offset, "limit": limit, "items": page}

@dataclass
class AttendanceQueryEngineCheckinTokenRecord:
    """Advanced Query Engine record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_quen_stage: str = "OPENED"
    presence_rate_quen: float = 24.1
    att_quen_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "quen", "checkin_token"])
    att_quen_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_quen(self, weight: float = 1.35) -> float:
        """Evaluate quen weighted presence_rate score for CheckinToken."""
        att_quen_checki_raw = (self.presence_rate_quen * weight) + 3.1
        att_quen_checki_clamped = max(21.0, min(170.0, att_quen_checki_raw))
        return round(att_quen_checki_clamped, 4)

    def validate_checkin_token_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken query_engine invariants and presence_rate bounds [21.0, 170.0]."""
        att_quen_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_quen_checki_issues.append("ATT-quen-01: missing checkin_token_id")
        if self.presence_rate_quen < 21.0 or self.presence_rate_quen > 170.0:
            att_quen_checki_issues.append(f"ATT-quen-01: presence_rate={self.presence_rate_quen} outside [21.0, 170.0]")
        if self.attendance_quen_stage not in ATT_QUERY_ENGINE_STATES:
            att_quen_checki_issues.append(f"ATT-quen-01: invalid stage {self.attendance_quen_stage}")
        return len(att_quen_checki_issues) == 0, att_quen_checki_issues


class AttendanceQueryEngineCheckinTokenProcessor:
    """Advanced Query Engine processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 170
    ATT_CHECKIN_TOKEN_FACTOR = 1.35

    def __init__(self):
        self._att_quen_checki_registry: Dict[str, AttendanceQueryEngineCheckinTokenRecord] = {}
        self._att_quen_checki_audit: List[str] = []

    def upsert_checkin_token_quen(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceQueryEngineCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in query_engine."""
        att_quen_checki_rec = AttendanceQueryEngineCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_quen_stage=stage,
            presence_rate_quen=float(value),
        )
        self._att_quen_checki_registry[rec_id] = att_quen_checki_rec
        self._att_quen_checki_audit.append(f"ATT:quen:CheckinToken:{rec_id}={value:.2f}")
        return att_quen_checki_rec

    def smooth_checkin_token_series(self, att_quen_checki_series: List[float], alpha: float = 0.15) -> Dict[str, Any]:
        """Apply exponential smoothing over CheckinToken presence_rate time series."""
        if not att_quen_checki_series:
            return {"entity": "CheckinToken", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        att_quen_checki_ema = att_quen_checki_series[0] * self.ATT_CHECKIN_TOKEN_FACTOR
        att_quen_checki_prev = att_quen_checki_ema
        for att_quen_checki_pt in att_quen_checki_series[1:]:
            att_quen_checki_prev = att_quen_checki_ema
            att_quen_checki_adj = (att_quen_checki_pt * self.ATT_CHECKIN_TOKEN_FACTOR) + 3.1
            att_quen_checki_ema = (alpha * att_quen_checki_adj) + ((1.0 - alpha) * att_quen_checki_ema)
        return {
            "entity": "CheckinToken",
            "metric": "presence_rate",
            "ema": round(att_quen_checki_ema, 4),
            "slope": round(att_quen_checki_ema - att_quen_checki_prev, 4),
        }

    def filter_checkin_token_above_quen(self, min_presence_rate: float = 21.0) -> List[AttendanceQueryEngineCheckinTokenRecord]:
        """Return CheckinToken records in query_engine where presence_rate_quen >= threshold."""
        return [r for r in self._att_quen_checki_registry.values() if r.presence_rate_quen >= min_presence_rate]

    def export_checkin_token_snapshot_quen(self) -> str:
        """Serialize CheckinToken query_engine registry state as JSON snapshot."""
        att_quen_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_quen_stage,
                "presence_rate": r.presence_rate_quen,
                "score": r.compute_checkin_token_score_quen(),
            }
            for r in self._att_quen_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "query_engine", "entity": "CheckinToken", "rows": att_quen_checki_rows}, indent=2)

@dataclass
class AttendanceQueryEngineBeaconSignalRecord:
    """Advanced Query Engine record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_quen_stage: str = "VERIFIED"
    checkin_latency_quen: float = 8.0
    att_quen_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "quen", "beacon_signal"])
    att_quen_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_quen(self, weight: float = 1.52) -> float:
        """Evaluate quen weighted checkin_latency score for BeaconSignal."""
        att_quen_beacon_raw = (self.checkin_latency_quen * weight) + 1.0
        att_quen_beacon_clamped = max(7.0, min(199.0, att_quen_beacon_raw))
        return round(att_quen_beacon_clamped, 4)

    def validate_beacon_signal_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal query_engine invariants and checkin_latency bounds [7.0, 199.0]."""
        att_quen_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_quen_beacon_issues.append("ATT-quen-02: missing beacon_signal_id")
        if self.checkin_latency_quen < 7.0 or self.checkin_latency_quen > 199.0:
            att_quen_beacon_issues.append(f"ATT-quen-02: checkin_latency={self.checkin_latency_quen} outside [7.0, 199.0]")
        if self.attendance_quen_stage not in ATT_QUERY_ENGINE_STATES:
            att_quen_beacon_issues.append(f"ATT-quen-02: invalid stage {self.attendance_quen_stage}")
        return len(att_quen_beacon_issues) == 0, att_quen_beacon_issues


class AttendanceQueryEngineBeaconSignalProcessor:
    """Advanced Query Engine processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 199
    ATT_BEACON_SIGNAL_FACTOR = 1.52

    def __init__(self):
        self._att_quen_beacon_registry: Dict[str, AttendanceQueryEngineBeaconSignalRecord] = {}
        self._att_quen_beacon_audit: List[str] = []

    def upsert_beacon_signal_quen(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceQueryEngineBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in query_engine."""
        att_quen_beacon_rec = AttendanceQueryEngineBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_quen_stage=stage,
            checkin_latency_quen=float(value),
        )
        self._att_quen_beacon_registry[rec_id] = att_quen_beacon_rec
        self._att_quen_beacon_audit.append(f"ATT:quen:BeaconSignal:{rec_id}={value:.2f}")
        return att_quen_beacon_rec

    def quantiles_beacon_signal_band(self, att_quen_beacon_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BeaconSignal checkin_latency."""
        if not att_quen_beacon_values:
            return {"entity": "BeaconSignal", "mode": "quantile_quen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_quen_beacon_sorted = sorted(round(v * self.ATT_BEACON_SIGNAL_FACTOR + 1.0, 4) for v in att_quen_beacon_values)
        att_quen_beacon_k = len(att_quen_beacon_sorted) - 1
        att_quen_beacon_p25 = att_quen_beacon_sorted[int(0.25 * att_quen_beacon_k)]
        att_quen_beacon_p50 = att_quen_beacon_sorted[int(0.50 * att_quen_beacon_k)]
        att_quen_beacon_p90 = att_quen_beacon_sorted[int(0.90 * att_quen_beacon_k)]
        return {
            "entity": "BeaconSignal",
            "metric": "checkin_latency",
            "p25": att_quen_beacon_p25,
            "p50": att_quen_beacon_p50,
            "p90": att_quen_beacon_p90,
        }

    def filter_beacon_signal_above_quen(self, min_checkin_latency: float = 10.5) -> List[AttendanceQueryEngineBeaconSignalRecord]:
        """Return BeaconSignal records in query_engine where checkin_latency_quen >= threshold."""
        return [r for r in self._att_quen_beacon_registry.values() if r.checkin_latency_quen >= min_checkin_latency]

    def export_beacon_signal_snapshot_quen(self) -> str:
        """Serialize BeaconSignal query_engine registry state as JSON snapshot."""
        att_quen_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_quen_stage,
                "checkin_latency": r.checkin_latency_quen,
                "score": r.compute_beacon_signal_score_quen(),
            }
            for r in self._att_quen_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "query_engine", "entity": "BeaconSignal", "rows": att_quen_beacon_rows}, indent=2)

@dataclass
class AttendanceQueryEngineLeavePetitionRecord:
    """Advanced Query Engine record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_quen_stage: str = "EXCUSED"
    absence_streak_quen: float = 21.6
    att_quen_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "quen", "leave_petition"])
    att_quen_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_quen(self, weight: float = 1.69) -> float:
        """Evaluate quen weighted absence_streak score for LeavePetition."""
        att_quen_leave__raw = (self.absence_streak_quen * weight) + 3.6
        att_quen_leave__clamped = max(18.0, min(78.0, att_quen_leave__raw))
        return round(att_quen_leave__clamped, 4)

    def validate_leave_petition_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition query_engine invariants and absence_streak bounds [18.0, 78.0]."""
        att_quen_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_quen_leave__issues.append("ATT-quen-03: missing leave_petition_id")
        if self.absence_streak_quen < 18.0 or self.absence_streak_quen > 78.0:
            att_quen_leave__issues.append(f"ATT-quen-03: absence_streak={self.absence_streak_quen} outside [18.0, 78.0]")
        if self.attendance_quen_stage not in ATT_QUERY_ENGINE_STATES:
            att_quen_leave__issues.append(f"ATT-quen-03: invalid stage {self.attendance_quen_stage}")
        return len(att_quen_leave__issues) == 0, att_quen_leave__issues


class AttendanceQueryEngineLeavePetitionProcessor:
    """Advanced Query Engine processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 78
    ATT_LEAVE_PETITION_FACTOR = 1.69

    def __init__(self):
        self._att_quen_leave__registry: Dict[str, AttendanceQueryEngineLeavePetitionRecord] = {}
        self._att_quen_leave__audit: List[str] = []

    def upsert_leave_petition_quen(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceQueryEngineLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in query_engine."""
        att_quen_leave__rec = AttendanceQueryEngineLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_quen_stage=stage,
            absence_streak_quen=float(value),
        )
        self._att_quen_leave__registry[rec_id] = att_quen_leave__rec
        self._att_quen_leave__audit.append(f"ATT:quen:LeavePetition:{rec_id}={value:.2f}")
        return att_quen_leave__rec

    def audit_leave_petition_drift(self, att_quen_leave__obs: List[float]) -> Dict[str, Any]:
        """Evaluate LeavePetition threshold drift and integrity digest."""
        att_quen_leave__breaches = [x for x in att_quen_leave__obs if x < 18.0 or x > 78.0]
        att_quen_leave__digest_src = f"ATT:quen:LeavePetition:{len(att_quen_leave__obs)}:{len(att_quen_leave__breaches)}"
        att_quen_leave__digest = hashlib.sha256(att_quen_leave__digest_src.encode("utf-8")).hexdigest()[:16]
        att_quen_leave__ratio = round(len(att_quen_leave__breaches) / float(len(att_quen_leave__obs)), 4) if att_quen_leave__obs else 0.0
        return {
            "entity": "LeavePetition",
            "total": len(att_quen_leave__obs),
            "breaches": len(att_quen_leave__breaches),
            "breach_ratio": att_quen_leave__ratio,
            "digest": att_quen_leave__digest,
        }

    def filter_leave_petition_above_quen(self, min_absence_streak: float = 25.0) -> List[AttendanceQueryEngineLeavePetitionRecord]:
        """Return LeavePetition records in query_engine where absence_streak_quen >= threshold."""
        return [r for r in self._att_quen_leave__registry.values() if r.absence_streak_quen >= min_absence_streak]

    def export_leave_petition_snapshot_quen(self) -> str:
        """Serialize LeavePetition query_engine registry state as JSON snapshot."""
        att_quen_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_quen_stage,
                "absence_streak": r.absence_streak_quen,
                "score": r.compute_leave_petition_score_quen(),
            }
            for r in self._att_quen_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "query_engine", "entity": "LeavePetition", "rows": att_quen_leave__rows}, indent=2)

@dataclass
class AttendanceQueryEngineRollCallSheetRecord:
    """Advanced Query Engine record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_quen_stage: str = "CLOSED"
    qr_entropy_quen: float = 5.5
    att_quen_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "quen", "roll_call_sheet"])
    att_quen_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_quen(self, weight: float = 1.01) -> float:
        """Evaluate quen weighted qr_entropy score for RollCallSheet."""
        att_quen_roll_c_raw = (self.qr_entropy_quen * weight) + 1.5
        att_quen_roll_c_clamped = max(4.0, min(107.0, att_quen_roll_c_raw))
        return round(att_quen_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet query_engine invariants and qr_entropy bounds [4.0, 107.0]."""
        att_quen_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_quen_roll_c_issues.append("ATT-quen-04: missing roll_call_sheet_id")
        if self.qr_entropy_quen < 4.0 or self.qr_entropy_quen > 107.0:
            att_quen_roll_c_issues.append(f"ATT-quen-04: qr_entropy={self.qr_entropy_quen} outside [4.0, 107.0]")
        if self.attendance_quen_stage not in ATT_QUERY_ENGINE_STATES:
            att_quen_roll_c_issues.append(f"ATT-quen-04: invalid stage {self.attendance_quen_stage}")
        return len(att_quen_roll_c_issues) == 0, att_quen_roll_c_issues


class AttendanceQueryEngineRollCallSheetProcessor:
    """Advanced Query Engine processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 107
    ATT_ROLL_CALL_SHEET_FACTOR = 1.01

    def __init__(self):
        self._att_quen_roll_c_registry: Dict[str, AttendanceQueryEngineRollCallSheetRecord] = {}
        self._att_quen_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_quen(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceQueryEngineRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in query_engine."""
        att_quen_roll_c_rec = AttendanceQueryEngineRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_quen_stage=stage,
            qr_entropy_quen=float(value),
        )
        self._att_quen_roll_c_registry[rec_id] = att_quen_roll_c_rec
        self._att_quen_roll_c_audit.append(f"ATT:quen:RollCallSheet:{rec_id}={value:.2f}")
        return att_quen_roll_c_rec

    def entropy_roll_call_sheet_buckets(self, att_quen_roll_c_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for RollCallSheet."""
        if not att_quen_roll_c_points:
            return {"entity": "RollCallSheet", "mode": "entropy_quen", "entropy": 0.0, "bins": bins}
        att_quen_roll_c_lo, att_quen_roll_c_hi = min(att_quen_roll_c_points), max(att_quen_roll_c_points)
        att_quen_roll_c_span = (att_quen_roll_c_hi - att_quen_roll_c_lo) or 1.0
        att_quen_roll_c_hist = [0] * bins
        for att_quen_roll_c_p in att_quen_roll_c_points:
            att_quen_roll_c_bi = min(bins - 1, int(((att_quen_roll_c_p - att_quen_roll_c_lo) / att_quen_roll_c_span) * bins))
            att_quen_roll_c_hist[att_quen_roll_c_bi] += 1
        att_quen_roll_c_tot = float(len(att_quen_roll_c_points))
        att_quen_roll_c_ent = -sum((c / att_quen_roll_c_tot) * math.log2(c / att_quen_roll_c_tot) for c in att_quen_roll_c_hist if c > 0)
        return {
            "entity": "RollCallSheet",
            "bins": att_quen_roll_c_hist,
            "entropy": round(att_quen_roll_c_ent, 4),
        }

    def filter_roll_call_sheet_above_quen(self, min_qr_entropy: float = 14.5) -> List[AttendanceQueryEngineRollCallSheetRecord]:
        """Return RollCallSheet records in query_engine where qr_entropy_quen >= threshold."""
        return [r for r in self._att_quen_roll_c_registry.values() if r.qr_entropy_quen >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_quen(self) -> str:
        """Serialize RollCallSheet query_engine registry state as JSON snapshot."""
        att_quen_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_quen_stage,
                "qr_entropy": r.qr_entropy_quen,
                "score": r.compute_roll_call_sheet_score_quen(),
            }
            for r in self._att_quen_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "query_engine", "entity": "RollCallSheet", "rows": att_quen_roll_c_rows}, indent=2)

@dataclass
class AttendanceQueryEnginePresenceAnomalyRecord:
    """Advanced Query Engine record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_quen_stage: str = "OPENED"
    presence_rate_quen: float = 19.1
    att_quen_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "quen", "presence_anomaly"])
    att_quen_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_quen(self, weight: float = 1.18) -> float:
        """Evaluate quen weighted presence_rate score for PresenceAnomaly."""
        att_quen_presen_raw = (self.presence_rate_quen * weight) + 4.1
        att_quen_presen_clamped = max(15.0, min(136.0, att_quen_presen_raw))
        return round(att_quen_presen_clamped, 4)

    def validate_presence_anomaly_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly query_engine invariants and presence_rate bounds [15.0, 136.0]."""
        att_quen_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_quen_presen_issues.append("ATT-quen-05: missing presence_anomaly_id")
        if self.presence_rate_quen < 15.0 or self.presence_rate_quen > 136.0:
            att_quen_presen_issues.append(f"ATT-quen-05: presence_rate={self.presence_rate_quen} outside [15.0, 136.0]")
        if self.attendance_quen_stage not in ATT_QUERY_ENGINE_STATES:
            att_quen_presen_issues.append(f"ATT-quen-05: invalid stage {self.attendance_quen_stage}")
        return len(att_quen_presen_issues) == 0, att_quen_presen_issues


class AttendanceQueryEnginePresenceAnomalyProcessor:
    """Advanced Query Engine processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 136
    ATT_PRESENCE_ANOMALY_FACTOR = 1.18

    def __init__(self):
        self._att_quen_presen_registry: Dict[str, AttendanceQueryEnginePresenceAnomalyRecord] = {}
        self._att_quen_presen_audit: List[str] = []

    def upsert_presence_anomaly_quen(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceQueryEnginePresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in query_engine."""
        att_quen_presen_rec = AttendanceQueryEnginePresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_quen_stage=stage,
            presence_rate_quen=float(value),
        )
        self._att_quen_presen_registry[rec_id] = att_quen_presen_rec
        self._att_quen_presen_audit.append(f"ATT:quen:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_quen_presen_rec

    def evaluate_presence_anomaly_cohort(self, att_quen_presen_samples: List[float]) -> Dict[str, Any]:
        """Compute PresenceAnomaly cohort dispersion and z-score outlier count."""
        if not att_quen_presen_samples:
            return {"entity": "PresenceAnomaly", "mode": "zscore_quen", "count": 0, "mean": 0.0, "outliers": 0}
        att_quen_presen_scaled = [round((v * self.ATT_PRESENCE_ANOMALY_FACTOR) + 4.1, 4) for v in att_quen_presen_samples]
        att_quen_presen_n = len(att_quen_presen_scaled)
        att_quen_presen_mean = sum(att_quen_presen_scaled) / float(att_quen_presen_n)
        att_quen_presen_var = sum((x - att_quen_presen_mean) ** 2 for x in att_quen_presen_scaled) / float(att_quen_presen_n)
        att_quen_presen_std = math.sqrt(att_quen_presen_var) or 1e-6
        att_quen_presen_outliers = sum(1 for x in att_quen_presen_scaled if abs(x - att_quen_presen_mean) > 2.0 * att_quen_presen_std)
        return {
            "entity": "PresenceAnomaly",
            "metric": "presence_rate",
            "count": att_quen_presen_n,
            "mean": round(att_quen_presen_mean, 4),
            "std_dev": round(att_quen_presen_std, 4),
            "outliers": att_quen_presen_outliers,
        }

    def filter_presence_anomaly_above_quen(self, min_presence_rate: float = 29.0) -> List[AttendanceQueryEnginePresenceAnomalyRecord]:
        """Return PresenceAnomaly records in query_engine where presence_rate_quen >= threshold."""
        return [r for r in self._att_quen_presen_registry.values() if r.presence_rate_quen >= min_presence_rate]

    def export_presence_anomaly_snapshot_quen(self) -> str:
        """Serialize PresenceAnomaly query_engine registry state as JSON snapshot."""
        att_quen_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_quen_stage,
                "presence_rate": r.presence_rate_quen,
                "score": r.compute_presence_anomaly_score_quen(),
            }
            for r in self._att_quen_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "query_engine", "entity": "PresenceAnomaly", "rows": att_quen_presen_rows}, indent=2)

@dataclass
class AttendanceQueryEngineSessionWindowRecord:
    """Advanced Query Engine record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_quen_stage: str = "VERIFIED"
    checkin_latency_quen: float = 3.0
    att_quen_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "quen", "session_window"])
    att_quen_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_quen(self, weight: float = 1.35) -> float:
        """Evaluate quen weighted checkin_latency score for SessionWindow."""
        att_quen_sessio_raw = (self.checkin_latency_quen * weight) + 2.0
        att_quen_sessio_clamped = max(1.0, min(165.0, att_quen_sessio_raw))
        return round(att_quen_sessio_clamped, 4)

    def validate_session_window_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow query_engine invariants and checkin_latency bounds [1.0, 165.0]."""
        att_quen_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_quen_sessio_issues.append("ATT-quen-06: missing session_window_id")
        if self.checkin_latency_quen < 1.0 or self.checkin_latency_quen > 165.0:
            att_quen_sessio_issues.append(f"ATT-quen-06: checkin_latency={self.checkin_latency_quen} outside [1.0, 165.0]")
        if self.attendance_quen_stage not in ATT_QUERY_ENGINE_STATES:
            att_quen_sessio_issues.append(f"ATT-quen-06: invalid stage {self.attendance_quen_stage}")
        return len(att_quen_sessio_issues) == 0, att_quen_sessio_issues


class AttendanceQueryEngineSessionWindowProcessor:
    """Advanced Query Engine processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 165
    ATT_SESSION_WINDOW_FACTOR = 1.35

    def __init__(self):
        self._att_quen_sessio_registry: Dict[str, AttendanceQueryEngineSessionWindowRecord] = {}
        self._att_quen_sessio_audit: List[str] = []

    def upsert_session_window_quen(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceQueryEngineSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in query_engine."""
        att_quen_sessio_rec = AttendanceQueryEngineSessionWindowRecord(
            session_window_id=rec_id,
            attendance_quen_stage=stage,
            checkin_latency_quen=float(value),
        )
        self._att_quen_sessio_registry[rec_id] = att_quen_sessio_rec
        self._att_quen_sessio_audit.append(f"ATT:quen:SessionWindow:{rec_id}={value:.2f}")
        return att_quen_sessio_rec

    def smooth_session_window_series(self, att_quen_sessio_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over SessionWindow checkin_latency time series."""
        if not att_quen_sessio_series:
            return {"entity": "SessionWindow", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        att_quen_sessio_ema = att_quen_sessio_series[0] * self.ATT_SESSION_WINDOW_FACTOR
        att_quen_sessio_prev = att_quen_sessio_ema
        for att_quen_sessio_pt in att_quen_sessio_series[1:]:
            att_quen_sessio_prev = att_quen_sessio_ema
            att_quen_sessio_adj = (att_quen_sessio_pt * self.ATT_SESSION_WINDOW_FACTOR) + 2.0
            att_quen_sessio_ema = (alpha * att_quen_sessio_adj) + ((1.0 - alpha) * att_quen_sessio_ema)
        return {
            "entity": "SessionWindow",
            "metric": "checkin_latency",
            "ema": round(att_quen_sessio_ema, 4),
            "slope": round(att_quen_sessio_ema - att_quen_sessio_prev, 4),
        }

    def filter_session_window_above_quen(self, min_checkin_latency: float = 18.5) -> List[AttendanceQueryEngineSessionWindowRecord]:
        """Return SessionWindow records in query_engine where checkin_latency_quen >= threshold."""
        return [r for r in self._att_quen_sessio_registry.values() if r.checkin_latency_quen >= min_checkin_latency]

    def export_session_window_snapshot_quen(self) -> str:
        """Serialize SessionWindow query_engine registry state as JSON snapshot."""
        att_quen_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_quen_stage,
                "checkin_latency": r.checkin_latency_quen,
                "score": r.compute_session_window_score_quen(),
            }
            for r in self._att_quen_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "query_engine", "entity": "SessionWindow", "rows": att_quen_sessio_rows}, indent=2)
