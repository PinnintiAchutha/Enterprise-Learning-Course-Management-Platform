"""Enterprise LMS Attendance: REST API Endpoint Controller.

Domain Code: ATT | Module: attendance.rest_controller
Implements request validation, route dispatch, and structured response envelopes for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_REST_CONTROLLER_VERSION = "2.6.6"
ATT_REST_CONTROLLER_SEED = 176
ATT_REST_CONTROLLER_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_REST_CONTROLLER_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceRestControllerDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.51
    checkin_latency: float = 2.3
    absence_streak: float = 96.0
    qr_entropy: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_rest_controller_176"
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

class AttendanceRestControllerService:
    """Specialized REST API Endpoint Controller controller for Attendance (ATT)."""

    def __init__(self, capacity: int = 276):
        self.capacity = capacity
        self._attendance_rest_controller_items: Dict[str, AttendanceRestControllerDescriptor] = {}
        self._attendance_rest_controller_events: List[str] = []

    def register_checkin_token_att(self, item: AttendanceRestControllerDescriptor) -> AttendanceRestControllerDescriptor:
        """Register CheckinToken descriptor inside Attendance rest_controller."""
        uid = item.attendance_uid
        self._attendance_rest_controller_items[uid] = item
        self._attendance_rest_controller_events.append(f"ATT:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_beacon_signal_att(self) -> Dict[str, Any]:
        """Summarize presence_rate and checkin_latency across registered BeaconSignal records."""
        items = list(self._attendance_rest_controller_items.values())
        if not items:
            return {"domain": "attendance", "archetype": "rest_controller", "count": 0, "presence_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "presence_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checkin_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "attendance",
            "archetype": "rest_controller",
            "count": len(items),
            "presence_rate_avg": round(avg_m0, 4),
            "checkin_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AttendanceRestControllerCheckinTokenRecord:
    """REST API Endpoint Controller record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_reco_stage: str = "OPENED"
    presence_rate_reco: float = 3.1
    att_reco_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "reco", "checkin_token"])
    att_reco_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_reco(self, weight: float = 1.06) -> float:
        """Evaluate reco weighted presence_rate score for CheckinToken."""
        att_reco_checki_raw = (self.presence_rate_reco * weight) + 1.1
        att_reco_checki_clamped = max(2.0, min(76.0, att_reco_checki_raw))
        return round(att_reco_checki_clamped, 4)

    def validate_checkin_token_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken rest_controller invariants and presence_rate bounds [2.0, 76.0]."""
        att_reco_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_reco_checki_issues.append("ATT-reco-01: missing checkin_token_id")
        if self.presence_rate_reco < 2.0 or self.presence_rate_reco > 76.0:
            att_reco_checki_issues.append(f"ATT-reco-01: presence_rate={self.presence_rate_reco} outside [2.0, 76.0]")
        if self.attendance_reco_stage not in ATT_REST_CONTROLLER_STATES:
            att_reco_checki_issues.append(f"ATT-reco-01: invalid stage {self.attendance_reco_stage}")
        return len(att_reco_checki_issues) == 0, att_reco_checki_issues


class AttendanceRestControllerCheckinTokenProcessor:
    """REST API Endpoint Controller processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 76
    ATT_CHECKIN_TOKEN_FACTOR = 1.06

    def __init__(self):
        self._att_reco_checki_registry: Dict[str, AttendanceRestControllerCheckinTokenRecord] = {}
        self._att_reco_checki_audit: List[str] = []

    def upsert_checkin_token_reco(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceRestControllerCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in rest_controller."""
        att_reco_checki_rec = AttendanceRestControllerCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_reco_stage=stage,
            presence_rate_reco=float(value),
        )
        self._att_reco_checki_registry[rec_id] = att_reco_checki_rec
        self._att_reco_checki_audit.append(f"ATT:reco:CheckinToken:{rec_id}={value:.2f}")
        return att_reco_checki_rec

    def entropy_checkin_token_buckets(self, att_reco_checki_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CheckinToken."""
        if not att_reco_checki_points:
            return {"entity": "CheckinToken", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        att_reco_checki_lo, att_reco_checki_hi = min(att_reco_checki_points), max(att_reco_checki_points)
        att_reco_checki_span = (att_reco_checki_hi - att_reco_checki_lo) or 1.0
        att_reco_checki_hist = [0] * bins
        for att_reco_checki_p in att_reco_checki_points:
            att_reco_checki_bi = min(bins - 1, int(((att_reco_checki_p - att_reco_checki_lo) / att_reco_checki_span) * bins))
            att_reco_checki_hist[att_reco_checki_bi] += 1
        att_reco_checki_tot = float(len(att_reco_checki_points))
        att_reco_checki_ent = -sum((c / att_reco_checki_tot) * math.log2(c / att_reco_checki_tot) for c in att_reco_checki_hist if c > 0)
        return {
            "entity": "CheckinToken",
            "bins": att_reco_checki_hist,
            "entropy": round(att_reco_checki_ent, 4),
        }

    def filter_checkin_token_above_reco(self, min_presence_rate: float = 2.0) -> List[AttendanceRestControllerCheckinTokenRecord]:
        """Return CheckinToken records in rest_controller where presence_rate_reco >= threshold."""
        return [r for r in self._att_reco_checki_registry.values() if r.presence_rate_reco >= min_presence_rate]

    def export_checkin_token_snapshot_reco(self) -> str:
        """Serialize CheckinToken rest_controller registry state as JSON snapshot."""
        att_reco_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_reco_stage,
                "presence_rate": r.presence_rate_reco,
                "score": r.compute_checkin_token_score_reco(),
            }
            for r in self._att_reco_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "rest_controller", "entity": "CheckinToken", "rows": att_reco_checki_rows}, indent=2)

@dataclass
class AttendanceRestControllerBeaconSignalRecord:
    """REST API Endpoint Controller record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_reco_stage: str = "VERIFIED"
    checkin_latency_reco: float = 17.6
    att_reco_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "reco", "beacon_signal"])
    att_reco_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_reco(self, weight: float = 1.23) -> float:
        """Evaluate reco weighted checkin_latency score for BeaconSignal."""
        att_reco_beacon_raw = (self.checkin_latency_reco * weight) + 4.6
        att_reco_beacon_clamped = max(13.0, min(105.0, att_reco_beacon_raw))
        return round(att_reco_beacon_clamped, 4)

    def validate_beacon_signal_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal rest_controller invariants and checkin_latency bounds [13.0, 105.0]."""
        att_reco_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_reco_beacon_issues.append("ATT-reco-02: missing beacon_signal_id")
        if self.checkin_latency_reco < 13.0 or self.checkin_latency_reco > 105.0:
            att_reco_beacon_issues.append(f"ATT-reco-02: checkin_latency={self.checkin_latency_reco} outside [13.0, 105.0]")
        if self.attendance_reco_stage not in ATT_REST_CONTROLLER_STATES:
            att_reco_beacon_issues.append(f"ATT-reco-02: invalid stage {self.attendance_reco_stage}")
        return len(att_reco_beacon_issues) == 0, att_reco_beacon_issues


class AttendanceRestControllerBeaconSignalProcessor:
    """REST API Endpoint Controller processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 105
    ATT_BEACON_SIGNAL_FACTOR = 1.23

    def __init__(self):
        self._att_reco_beacon_registry: Dict[str, AttendanceRestControllerBeaconSignalRecord] = {}
        self._att_reco_beacon_audit: List[str] = []

    def upsert_beacon_signal_reco(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceRestControllerBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in rest_controller."""
        att_reco_beacon_rec = AttendanceRestControllerBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_reco_stage=stage,
            checkin_latency_reco=float(value),
        )
        self._att_reco_beacon_registry[rec_id] = att_reco_beacon_rec
        self._att_reco_beacon_audit.append(f"ATT:reco:BeaconSignal:{rec_id}={value:.2f}")
        return att_reco_beacon_rec

    def evaluate_beacon_signal_cohort(self, att_reco_beacon_samples: List[float]) -> Dict[str, Any]:
        """Compute BeaconSignal cohort dispersion and z-score outlier count."""
        if not att_reco_beacon_samples:
            return {"entity": "BeaconSignal", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        att_reco_beacon_scaled = [round((v * self.ATT_BEACON_SIGNAL_FACTOR) + 4.6, 4) for v in att_reco_beacon_samples]
        att_reco_beacon_n = len(att_reco_beacon_scaled)
        att_reco_beacon_mean = sum(att_reco_beacon_scaled) / float(att_reco_beacon_n)
        att_reco_beacon_var = sum((x - att_reco_beacon_mean) ** 2 for x in att_reco_beacon_scaled) / float(att_reco_beacon_n)
        att_reco_beacon_std = math.sqrt(att_reco_beacon_var) or 1e-6
        att_reco_beacon_outliers = sum(1 for x in att_reco_beacon_scaled if abs(x - att_reco_beacon_mean) > 2.0 * att_reco_beacon_std)
        return {
            "entity": "BeaconSignal",
            "metric": "checkin_latency",
            "count": att_reco_beacon_n,
            "mean": round(att_reco_beacon_mean, 4),
            "std_dev": round(att_reco_beacon_std, 4),
            "outliers": att_reco_beacon_outliers,
        }

    def filter_beacon_signal_above_reco(self, min_checkin_latency: float = 16.5) -> List[AttendanceRestControllerBeaconSignalRecord]:
        """Return BeaconSignal records in rest_controller where checkin_latency_reco >= threshold."""
        return [r for r in self._att_reco_beacon_registry.values() if r.checkin_latency_reco >= min_checkin_latency]

    def export_beacon_signal_snapshot_reco(self) -> str:
        """Serialize BeaconSignal rest_controller registry state as JSON snapshot."""
        att_reco_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_reco_stage,
                "checkin_latency": r.checkin_latency_reco,
                "score": r.compute_beacon_signal_score_reco(),
            }
            for r in self._att_reco_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "rest_controller", "entity": "BeaconSignal", "rows": att_reco_beacon_rows}, indent=2)

@dataclass
class AttendanceRestControllerLeavePetitionRecord:
    """REST API Endpoint Controller record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_reco_stage: str = "EXCUSED"
    absence_streak_reco: float = 27.4
    att_reco_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "reco", "leave_petition"])
    att_reco_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_reco(self, weight: float = 1.4) -> float:
        """Evaluate reco weighted absence_streak score for LeavePetition."""
        att_reco_leave__raw = (self.absence_streak_reco * weight) + 3.4
        att_reco_leave__clamped = max(24.0, min(134.0, att_reco_leave__raw))
        return round(att_reco_leave__clamped, 4)

    def validate_leave_petition_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition rest_controller invariants and absence_streak bounds [24.0, 134.0]."""
        att_reco_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_reco_leave__issues.append("ATT-reco-03: missing leave_petition_id")
        if self.absence_streak_reco < 24.0 or self.absence_streak_reco > 134.0:
            att_reco_leave__issues.append(f"ATT-reco-03: absence_streak={self.absence_streak_reco} outside [24.0, 134.0]")
        if self.attendance_reco_stage not in ATT_REST_CONTROLLER_STATES:
            att_reco_leave__issues.append(f"ATT-reco-03: invalid stage {self.attendance_reco_stage}")
        return len(att_reco_leave__issues) == 0, att_reco_leave__issues


class AttendanceRestControllerLeavePetitionProcessor:
    """REST API Endpoint Controller processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 134
    ATT_LEAVE_PETITION_FACTOR = 1.4

    def __init__(self):
        self._att_reco_leave__registry: Dict[str, AttendanceRestControllerLeavePetitionRecord] = {}
        self._att_reco_leave__audit: List[str] = []

    def upsert_leave_petition_reco(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceRestControllerLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in rest_controller."""
        att_reco_leave__rec = AttendanceRestControllerLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_reco_stage=stage,
            absence_streak_reco=float(value),
        )
        self._att_reco_leave__registry[rec_id] = att_reco_leave__rec
        self._att_reco_leave__audit.append(f"ATT:reco:LeavePetition:{rec_id}={value:.2f}")
        return att_reco_leave__rec

    def smooth_leave_petition_series(self, att_reco_leave__series: List[float], alpha: float = 0.73) -> Dict[str, Any]:
        """Apply exponential smoothing over LeavePetition absence_streak time series."""
        if not att_reco_leave__series:
            return {"entity": "LeavePetition", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        att_reco_leave__ema = att_reco_leave__series[0] * self.ATT_LEAVE_PETITION_FACTOR
        att_reco_leave__prev = att_reco_leave__ema
        for att_reco_leave__pt in att_reco_leave__series[1:]:
            att_reco_leave__prev = att_reco_leave__ema
            att_reco_leave__adj = (att_reco_leave__pt * self.ATT_LEAVE_PETITION_FACTOR) + 3.4
            att_reco_leave__ema = (alpha * att_reco_leave__adj) + ((1.0 - alpha) * att_reco_leave__ema)
        return {
            "entity": "LeavePetition",
            "metric": "absence_streak",
            "ema": round(att_reco_leave__ema, 4),
            "slope": round(att_reco_leave__ema - att_reco_leave__prev, 4),
        }

    def filter_leave_petition_above_reco(self, min_absence_streak: float = 31.0) -> List[AttendanceRestControllerLeavePetitionRecord]:
        """Return LeavePetition records in rest_controller where absence_streak_reco >= threshold."""
        return [r for r in self._att_reco_leave__registry.values() if r.absence_streak_reco >= min_absence_streak]

    def export_leave_petition_snapshot_reco(self) -> str:
        """Serialize LeavePetition rest_controller registry state as JSON snapshot."""
        att_reco_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_reco_stage,
                "absence_streak": r.absence_streak_reco,
                "score": r.compute_leave_petition_score_reco(),
            }
            for r in self._att_reco_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "rest_controller", "entity": "LeavePetition", "rows": att_reco_leave__rows}, indent=2)

@dataclass
class AttendanceRestControllerRollCallSheetRecord:
    """REST API Endpoint Controller record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_reco_stage: str = "CLOSED"
    qr_entropy_reco: float = 12.2
    att_reco_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "reco", "roll_call_sheet"])
    att_reco_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_reco(self, weight: float = 1.57) -> float:
        """Evaluate reco weighted qr_entropy score for RollCallSheet."""
        att_reco_roll_c_raw = (self.qr_entropy_reco * weight) + 2.2
        att_reco_roll_c_clamped = max(10.0, min(163.0, att_reco_roll_c_raw))
        return round(att_reco_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet rest_controller invariants and qr_entropy bounds [10.0, 163.0]."""
        att_reco_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_reco_roll_c_issues.append("ATT-reco-04: missing roll_call_sheet_id")
        if self.qr_entropy_reco < 10.0 or self.qr_entropy_reco > 163.0:
            att_reco_roll_c_issues.append(f"ATT-reco-04: qr_entropy={self.qr_entropy_reco} outside [10.0, 163.0]")
        if self.attendance_reco_stage not in ATT_REST_CONTROLLER_STATES:
            att_reco_roll_c_issues.append(f"ATT-reco-04: invalid stage {self.attendance_reco_stage}")
        return len(att_reco_roll_c_issues) == 0, att_reco_roll_c_issues


class AttendanceRestControllerRollCallSheetProcessor:
    """REST API Endpoint Controller processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 163
    ATT_ROLL_CALL_SHEET_FACTOR = 1.57

    def __init__(self):
        self._att_reco_roll_c_registry: Dict[str, AttendanceRestControllerRollCallSheetRecord] = {}
        self._att_reco_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_reco(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceRestControllerRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in rest_controller."""
        att_reco_roll_c_rec = AttendanceRestControllerRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_reco_stage=stage,
            qr_entropy_reco=float(value),
        )
        self._att_reco_roll_c_registry[rec_id] = att_reco_roll_c_rec
        self._att_reco_roll_c_audit.append(f"ATT:reco:RollCallSheet:{rec_id}={value:.2f}")
        return att_reco_roll_c_rec

    def quantiles_roll_call_sheet_band(self, att_reco_roll_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RollCallSheet qr_entropy."""
        if not att_reco_roll_c_values:
            return {"entity": "RollCallSheet", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_reco_roll_c_sorted = sorted(round(v * self.ATT_ROLL_CALL_SHEET_FACTOR + 2.2, 4) for v in att_reco_roll_c_values)
        att_reco_roll_c_k = len(att_reco_roll_c_sorted) - 1
        att_reco_roll_c_p25 = att_reco_roll_c_sorted[int(0.25 * att_reco_roll_c_k)]
        att_reco_roll_c_p50 = att_reco_roll_c_sorted[int(0.50 * att_reco_roll_c_k)]
        att_reco_roll_c_p90 = att_reco_roll_c_sorted[int(0.90 * att_reco_roll_c_k)]
        return {
            "entity": "RollCallSheet",
            "metric": "qr_entropy",
            "p25": att_reco_roll_c_p25,
            "p50": att_reco_roll_c_p50,
            "p90": att_reco_roll_c_p90,
        }

    def filter_roll_call_sheet_above_reco(self, min_qr_entropy: float = 20.5) -> List[AttendanceRestControllerRollCallSheetRecord]:
        """Return RollCallSheet records in rest_controller where qr_entropy_reco >= threshold."""
        return [r for r in self._att_reco_roll_c_registry.values() if r.qr_entropy_reco >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_reco(self) -> str:
        """Serialize RollCallSheet rest_controller registry state as JSON snapshot."""
        att_reco_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_reco_stage,
                "qr_entropy": r.qr_entropy_reco,
                "score": r.compute_roll_call_sheet_score_reco(),
            }
            for r in self._att_reco_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "rest_controller", "entity": "RollCallSheet", "rows": att_reco_roll_c_rows}, indent=2)

@dataclass
class AttendanceRestControllerPresenceAnomalyRecord:
    """REST API Endpoint Controller record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_reco_stage: str = "OPENED"
    presence_rate_reco: float = 22.0
    att_reco_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "reco", "presence_anomaly"])
    att_reco_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_reco(self, weight: float = 1.74) -> float:
        """Evaluate reco weighted presence_rate score for PresenceAnomaly."""
        att_reco_presen_raw = (self.presence_rate_reco * weight) + 1.0
        att_reco_presen_clamped = max(21.0, min(192.0, att_reco_presen_raw))
        return round(att_reco_presen_clamped, 4)

    def validate_presence_anomaly_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly rest_controller invariants and presence_rate bounds [21.0, 192.0]."""
        att_reco_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_reco_presen_issues.append("ATT-reco-05: missing presence_anomaly_id")
        if self.presence_rate_reco < 21.0 or self.presence_rate_reco > 192.0:
            att_reco_presen_issues.append(f"ATT-reco-05: presence_rate={self.presence_rate_reco} outside [21.0, 192.0]")
        if self.attendance_reco_stage not in ATT_REST_CONTROLLER_STATES:
            att_reco_presen_issues.append(f"ATT-reco-05: invalid stage {self.attendance_reco_stage}")
        return len(att_reco_presen_issues) == 0, att_reco_presen_issues


class AttendanceRestControllerPresenceAnomalyProcessor:
    """REST API Endpoint Controller processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 192
    ATT_PRESENCE_ANOMALY_FACTOR = 1.74

    def __init__(self):
        self._att_reco_presen_registry: Dict[str, AttendanceRestControllerPresenceAnomalyRecord] = {}
        self._att_reco_presen_audit: List[str] = []

    def upsert_presence_anomaly_reco(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceRestControllerPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in rest_controller."""
        att_reco_presen_rec = AttendanceRestControllerPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_reco_stage=stage,
            presence_rate_reco=float(value),
        )
        self._att_reco_presen_registry[rec_id] = att_reco_presen_rec
        self._att_reco_presen_audit.append(f"ATT:reco:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_reco_presen_rec

    def audit_presence_anomaly_drift(self, att_reco_presen_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PresenceAnomaly threshold drift and integrity digest."""
        att_reco_presen_breaches = [x for x in att_reco_presen_obs if x < 21.0 or x > 192.0]
        att_reco_presen_digest_src = f"ATT:reco:PresenceAnomaly:{len(att_reco_presen_obs)}:{len(att_reco_presen_breaches)}"
        att_reco_presen_digest = hashlib.sha256(att_reco_presen_digest_src.encode("utf-8")).hexdigest()[:16]
        att_reco_presen_ratio = round(len(att_reco_presen_breaches) / float(len(att_reco_presen_obs)), 4) if att_reco_presen_obs else 0.0
        return {
            "entity": "PresenceAnomaly",
            "total": len(att_reco_presen_obs),
            "breaches": len(att_reco_presen_breaches),
            "breach_ratio": att_reco_presen_ratio,
            "digest": att_reco_presen_digest,
        }

    def filter_presence_anomaly_above_reco(self, min_presence_rate: float = 35.0) -> List[AttendanceRestControllerPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in rest_controller where presence_rate_reco >= threshold."""
        return [r for r in self._att_reco_presen_registry.values() if r.presence_rate_reco >= min_presence_rate]

    def export_presence_anomaly_snapshot_reco(self) -> str:
        """Serialize PresenceAnomaly rest_controller registry state as JSON snapshot."""
        att_reco_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_reco_stage,
                "presence_rate": r.presence_rate_reco,
                "score": r.compute_presence_anomaly_score_reco(),
            }
            for r in self._att_reco_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "rest_controller", "entity": "PresenceAnomaly", "rows": att_reco_presen_rows}, indent=2)

@dataclass
class AttendanceRestControllerSessionWindowRecord:
    """REST API Endpoint Controller record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_reco_stage: str = "VERIFIED"
    checkin_latency_reco: float = 11.5
    att_reco_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "reco", "session_window"])
    att_reco_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_reco(self, weight: float = 1.06) -> float:
        """Evaluate reco weighted checkin_latency score for SessionWindow."""
        att_reco_sessio_raw = (self.checkin_latency_reco * weight) + 4.5
        att_reco_sessio_clamped = max(7.0, min(71.0, att_reco_sessio_raw))
        return round(att_reco_sessio_clamped, 4)

    def validate_session_window_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow rest_controller invariants and checkin_latency bounds [7.0, 71.0]."""
        att_reco_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_reco_sessio_issues.append("ATT-reco-06: missing session_window_id")
        if self.checkin_latency_reco < 7.0 or self.checkin_latency_reco > 71.0:
            att_reco_sessio_issues.append(f"ATT-reco-06: checkin_latency={self.checkin_latency_reco} outside [7.0, 71.0]")
        if self.attendance_reco_stage not in ATT_REST_CONTROLLER_STATES:
            att_reco_sessio_issues.append(f"ATT-reco-06: invalid stage {self.attendance_reco_stage}")
        return len(att_reco_sessio_issues) == 0, att_reco_sessio_issues


class AttendanceRestControllerSessionWindowProcessor:
    """REST API Endpoint Controller processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 71
    ATT_SESSION_WINDOW_FACTOR = 1.06

    def __init__(self):
        self._att_reco_sessio_registry: Dict[str, AttendanceRestControllerSessionWindowRecord] = {}
        self._att_reco_sessio_audit: List[str] = []

    def upsert_session_window_reco(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceRestControllerSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in rest_controller."""
        att_reco_sessio_rec = AttendanceRestControllerSessionWindowRecord(
            session_window_id=rec_id,
            attendance_reco_stage=stage,
            checkin_latency_reco=float(value),
        )
        self._att_reco_sessio_registry[rec_id] = att_reco_sessio_rec
        self._att_reco_sessio_audit.append(f"ATT:reco:SessionWindow:{rec_id}={value:.2f}")
        return att_reco_sessio_rec

    def entropy_session_window_buckets(self, att_reco_sessio_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for SessionWindow."""
        if not att_reco_sessio_points:
            return {"entity": "SessionWindow", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        att_reco_sessio_lo, att_reco_sessio_hi = min(att_reco_sessio_points), max(att_reco_sessio_points)
        att_reco_sessio_span = (att_reco_sessio_hi - att_reco_sessio_lo) or 1.0
        att_reco_sessio_hist = [0] * bins
        for att_reco_sessio_p in att_reco_sessio_points:
            att_reco_sessio_bi = min(bins - 1, int(((att_reco_sessio_p - att_reco_sessio_lo) / att_reco_sessio_span) * bins))
            att_reco_sessio_hist[att_reco_sessio_bi] += 1
        att_reco_sessio_tot = float(len(att_reco_sessio_points))
        att_reco_sessio_ent = -sum((c / att_reco_sessio_tot) * math.log2(c / att_reco_sessio_tot) for c in att_reco_sessio_hist if c > 0)
        return {
            "entity": "SessionWindow",
            "bins": att_reco_sessio_hist,
            "entropy": round(att_reco_sessio_ent, 4),
        }

    def filter_session_window_above_reco(self, min_checkin_latency: float = 24.5) -> List[AttendanceRestControllerSessionWindowRecord]:
        """Return SessionWindow records in rest_controller where checkin_latency_reco >= threshold."""
        return [r for r in self._att_reco_sessio_registry.values() if r.checkin_latency_reco >= min_checkin_latency]

    def export_session_window_snapshot_reco(self) -> str:
        """Serialize SessionWindow rest_controller registry state as JSON snapshot."""
        att_reco_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_reco_stage,
                "checkin_latency": r.checkin_latency_reco,
                "score": r.compute_session_window_score_reco(),
            }
            for r in self._att_reco_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "rest_controller", "entity": "SessionWindow", "rows": att_reco_sessio_rows}, indent=2)
