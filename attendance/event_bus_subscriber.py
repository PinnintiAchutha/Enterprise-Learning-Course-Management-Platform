"""Enterprise LMS Attendance: Domain Event Bus Subscriber.

Domain Code: ATT | Module: attendance.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.4"
ATT_EVENT_BUS_SUBSCRIBER_SEED = 134
ATT_EVENT_BUS_SUBSCRIBER_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_EVENT_BUS_SUBSCRIBER_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceEventBusSubscriberDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.59
    checkin_latency: float = 1.7
    absence_streak: float = 54.0
    qr_entropy: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_event_bus_subscriber_134"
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

class AttendanceEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Attendance (ATT)."""

    def __init__(self, capacity: int = 234):
        self.capacity = capacity
        self._attendance_event_bus_subscriber_items: Dict[str, AttendanceEventBusSubscriberDescriptor] = {}
        self._attendance_event_bus_subscriber_events: List[str] = []

    def register_checkin_token_att(self, item: AttendanceEventBusSubscriberDescriptor) -> AttendanceEventBusSubscriberDescriptor:
        """Register CheckinToken descriptor inside Attendance event_bus_subscriber."""
        uid = item.attendance_uid
        self._attendance_event_bus_subscriber_items[uid] = item
        self._attendance_event_bus_subscriber_events.append(f"ATT:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_beacon_signal_att(self) -> Dict[str, Any]:
        """Summarize presence_rate and checkin_latency across registered BeaconSignal records."""
        items = list(self._attendance_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "attendance", "archetype": "event_bus_subscriber", "count": 0, "presence_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "presence_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checkin_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "attendance",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "presence_rate_avg": round(avg_m0, 4),
            "checkin_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AttendanceEventBusSubscriberCheckinTokenRecord:
    """Domain Event Bus Subscriber record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_evbusu_stage: str = "OPENED"
    presence_rate_evbusu: float = 12.6
    att_evbusu_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "evbusu", "checkin_token"])
    att_evbusu_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_evbusu(self, weight: float = 1.49) -> float:
        """Evaluate evbusu weighted presence_rate score for CheckinToken."""
        att_evbusu_checki_raw = (self.presence_rate_evbusu * weight) + 2.6
        att_evbusu_checki_clamped = max(10.0, min(184.0, att_evbusu_checki_raw))
        return round(att_evbusu_checki_clamped, 4)

    def validate_checkin_token_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken event_bus_subscriber invariants and presence_rate bounds [10.0, 184.0]."""
        att_evbusu_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_evbusu_checki_issues.append("ATT-evbusu-01: missing checkin_token_id")
        if self.presence_rate_evbusu < 10.0 or self.presence_rate_evbusu > 184.0:
            att_evbusu_checki_issues.append(f"ATT-evbusu-01: presence_rate={self.presence_rate_evbusu} outside [10.0, 184.0]")
        if self.attendance_evbusu_stage not in ATT_EVENT_BUS_SUBSCRIBER_STATES:
            att_evbusu_checki_issues.append(f"ATT-evbusu-01: invalid stage {self.attendance_evbusu_stage}")
        return len(att_evbusu_checki_issues) == 0, att_evbusu_checki_issues


class AttendanceEventBusSubscriberCheckinTokenProcessor:
    """Domain Event Bus Subscriber processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 184
    ATT_CHECKIN_TOKEN_FACTOR = 1.49

    def __init__(self):
        self._att_evbusu_checki_registry: Dict[str, AttendanceEventBusSubscriberCheckinTokenRecord] = {}
        self._att_evbusu_checki_audit: List[str] = []

    def upsert_checkin_token_evbusu(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceEventBusSubscriberCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in event_bus_subscriber."""
        att_evbusu_checki_rec = AttendanceEventBusSubscriberCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_evbusu_stage=stage,
            presence_rate_evbusu=float(value),
        )
        self._att_evbusu_checki_registry[rec_id] = att_evbusu_checki_rec
        self._att_evbusu_checki_audit.append(f"ATT:evbusu:CheckinToken:{rec_id}={value:.2f}")
        return att_evbusu_checki_rec

    def audit_checkin_token_drift(self, att_evbusu_checki_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CheckinToken threshold drift and integrity digest."""
        att_evbusu_checki_breaches = [x for x in att_evbusu_checki_obs if x < 10.0 or x > 184.0]
        att_evbusu_checki_digest_src = f"ATT:evbusu:CheckinToken:{len(att_evbusu_checki_obs)}:{len(att_evbusu_checki_breaches)}"
        att_evbusu_checki_digest = hashlib.sha256(att_evbusu_checki_digest_src.encode("utf-8")).hexdigest()[:16]
        att_evbusu_checki_ratio = round(len(att_evbusu_checki_breaches) / float(len(att_evbusu_checki_obs)), 4) if att_evbusu_checki_obs else 0.0
        return {
            "entity": "CheckinToken",
            "total": len(att_evbusu_checki_obs),
            "breaches": len(att_evbusu_checki_breaches),
            "breach_ratio": att_evbusu_checki_ratio,
            "digest": att_evbusu_checki_digest,
        }

    def filter_checkin_token_above_evbusu(self, min_presence_rate: float = 10.0) -> List[AttendanceEventBusSubscriberCheckinTokenRecord]:
        """Return CheckinToken records in event_bus_subscriber where presence_rate_evbusu >= threshold."""
        return [r for r in self._att_evbusu_checki_registry.values() if r.presence_rate_evbusu >= min_presence_rate]

    def export_checkin_token_snapshot_evbusu(self) -> str:
        """Serialize CheckinToken event_bus_subscriber registry state as JSON snapshot."""
        att_evbusu_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_evbusu_stage,
                "presence_rate": r.presence_rate_evbusu,
                "score": r.compute_checkin_token_score_evbusu(),
            }
            for r in self._att_evbusu_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "event_bus_subscriber", "entity": "CheckinToken", "rows": att_evbusu_checki_rows}, indent=2)

@dataclass
class AttendanceEventBusSubscriberBeaconSignalRecord:
    """Domain Event Bus Subscriber record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_evbusu_stage: str = "VERIFIED"
    checkin_latency_evbusu: float = 22.9
    att_evbusu_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "evbusu", "beacon_signal"])
    att_evbusu_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_evbusu(self, weight: float = 1.66) -> float:
        """Evaluate evbusu weighted checkin_latency score for BeaconSignal."""
        att_evbusu_beacon_raw = (self.checkin_latency_evbusu * weight) + 1.9
        att_evbusu_beacon_clamped = max(21.0, min(63.0, att_evbusu_beacon_raw))
        return round(att_evbusu_beacon_clamped, 4)

    def validate_beacon_signal_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal event_bus_subscriber invariants and checkin_latency bounds [21.0, 63.0]."""
        att_evbusu_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_evbusu_beacon_issues.append("ATT-evbusu-02: missing beacon_signal_id")
        if self.checkin_latency_evbusu < 21.0 or self.checkin_latency_evbusu > 63.0:
            att_evbusu_beacon_issues.append(f"ATT-evbusu-02: checkin_latency={self.checkin_latency_evbusu} outside [21.0, 63.0]")
        if self.attendance_evbusu_stage not in ATT_EVENT_BUS_SUBSCRIBER_STATES:
            att_evbusu_beacon_issues.append(f"ATT-evbusu-02: invalid stage {self.attendance_evbusu_stage}")
        return len(att_evbusu_beacon_issues) == 0, att_evbusu_beacon_issues


class AttendanceEventBusSubscriberBeaconSignalProcessor:
    """Domain Event Bus Subscriber processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 63
    ATT_BEACON_SIGNAL_FACTOR = 1.66

    def __init__(self):
        self._att_evbusu_beacon_registry: Dict[str, AttendanceEventBusSubscriberBeaconSignalRecord] = {}
        self._att_evbusu_beacon_audit: List[str] = []

    def upsert_beacon_signal_evbusu(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceEventBusSubscriberBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in event_bus_subscriber."""
        att_evbusu_beacon_rec = AttendanceEventBusSubscriberBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_evbusu_stage=stage,
            checkin_latency_evbusu=float(value),
        )
        self._att_evbusu_beacon_registry[rec_id] = att_evbusu_beacon_rec
        self._att_evbusu_beacon_audit.append(f"ATT:evbusu:BeaconSignal:{rec_id}={value:.2f}")
        return att_evbusu_beacon_rec

    def entropy_beacon_signal_buckets(self, att_evbusu_beacon_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for BeaconSignal."""
        if not att_evbusu_beacon_points:
            return {"entity": "BeaconSignal", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        att_evbusu_beacon_lo, att_evbusu_beacon_hi = min(att_evbusu_beacon_points), max(att_evbusu_beacon_points)
        att_evbusu_beacon_span = (att_evbusu_beacon_hi - att_evbusu_beacon_lo) or 1.0
        att_evbusu_beacon_hist = [0] * bins
        for att_evbusu_beacon_p in att_evbusu_beacon_points:
            att_evbusu_beacon_bi = min(bins - 1, int(((att_evbusu_beacon_p - att_evbusu_beacon_lo) / att_evbusu_beacon_span) * bins))
            att_evbusu_beacon_hist[att_evbusu_beacon_bi] += 1
        att_evbusu_beacon_tot = float(len(att_evbusu_beacon_points))
        att_evbusu_beacon_ent = -sum((c / att_evbusu_beacon_tot) * math.log2(c / att_evbusu_beacon_tot) for c in att_evbusu_beacon_hist if c > 0)
        return {
            "entity": "BeaconSignal",
            "bins": att_evbusu_beacon_hist,
            "entropy": round(att_evbusu_beacon_ent, 4),
        }

    def filter_beacon_signal_above_evbusu(self, min_checkin_latency: float = 24.5) -> List[AttendanceEventBusSubscriberBeaconSignalRecord]:
        """Return BeaconSignal records in event_bus_subscriber where checkin_latency_evbusu >= threshold."""
        return [r for r in self._att_evbusu_beacon_registry.values() if r.checkin_latency_evbusu >= min_checkin_latency]

    def export_beacon_signal_snapshot_evbusu(self) -> str:
        """Serialize BeaconSignal event_bus_subscriber registry state as JSON snapshot."""
        att_evbusu_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_evbusu_stage,
                "checkin_latency": r.checkin_latency_evbusu,
                "score": r.compute_beacon_signal_score_evbusu(),
            }
            for r in self._att_evbusu_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "event_bus_subscriber", "entity": "BeaconSignal", "rows": att_evbusu_beacon_rows}, indent=2)

@dataclass
class AttendanceEventBusSubscriberLeavePetitionRecord:
    """Domain Event Bus Subscriber record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_evbusu_stage: str = "EXCUSED"
    absence_streak_evbusu: float = 8.2
    att_evbusu_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "evbusu", "leave_petition"])
    att_evbusu_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_evbusu(self, weight: float = 1.83) -> float:
        """Evaluate evbusu weighted absence_streak score for LeavePetition."""
        att_evbusu_leave__raw = (self.absence_streak_evbusu * weight) + 1.2
        att_evbusu_leave__clamped = max(7.0, min(92.0, att_evbusu_leave__raw))
        return round(att_evbusu_leave__clamped, 4)

    def validate_leave_petition_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition event_bus_subscriber invariants and absence_streak bounds [7.0, 92.0]."""
        att_evbusu_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_evbusu_leave__issues.append("ATT-evbusu-03: missing leave_petition_id")
        if self.absence_streak_evbusu < 7.0 or self.absence_streak_evbusu > 92.0:
            att_evbusu_leave__issues.append(f"ATT-evbusu-03: absence_streak={self.absence_streak_evbusu} outside [7.0, 92.0]")
        if self.attendance_evbusu_stage not in ATT_EVENT_BUS_SUBSCRIBER_STATES:
            att_evbusu_leave__issues.append(f"ATT-evbusu-03: invalid stage {self.attendance_evbusu_stage}")
        return len(att_evbusu_leave__issues) == 0, att_evbusu_leave__issues


class AttendanceEventBusSubscriberLeavePetitionProcessor:
    """Domain Event Bus Subscriber processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 92
    ATT_LEAVE_PETITION_FACTOR = 1.83

    def __init__(self):
        self._att_evbusu_leave__registry: Dict[str, AttendanceEventBusSubscriberLeavePetitionRecord] = {}
        self._att_evbusu_leave__audit: List[str] = []

    def upsert_leave_petition_evbusu(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceEventBusSubscriberLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in event_bus_subscriber."""
        att_evbusu_leave__rec = AttendanceEventBusSubscriberLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_evbusu_stage=stage,
            absence_streak_evbusu=float(value),
        )
        self._att_evbusu_leave__registry[rec_id] = att_evbusu_leave__rec
        self._att_evbusu_leave__audit.append(f"ATT:evbusu:LeavePetition:{rec_id}={value:.2f}")
        return att_evbusu_leave__rec

    def evaluate_leave_petition_cohort(self, att_evbusu_leave__samples: List[float]) -> Dict[str, Any]:
        """Compute LeavePetition cohort dispersion and z-score outlier count."""
        if not att_evbusu_leave__samples:
            return {"entity": "LeavePetition", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        att_evbusu_leave__scaled = [round((v * self.ATT_LEAVE_PETITION_FACTOR) + 1.2, 4) for v in att_evbusu_leave__samples]
        att_evbusu_leave__n = len(att_evbusu_leave__scaled)
        att_evbusu_leave__mean = sum(att_evbusu_leave__scaled) / float(att_evbusu_leave__n)
        att_evbusu_leave__var = sum((x - att_evbusu_leave__mean) ** 2 for x in att_evbusu_leave__scaled) / float(att_evbusu_leave__n)
        att_evbusu_leave__std = math.sqrt(att_evbusu_leave__var) or 1e-6
        att_evbusu_leave__outliers = sum(1 for x in att_evbusu_leave__scaled if abs(x - att_evbusu_leave__mean) > 2.0 * att_evbusu_leave__std)
        return {
            "entity": "LeavePetition",
            "metric": "absence_streak",
            "count": att_evbusu_leave__n,
            "mean": round(att_evbusu_leave__mean, 4),
            "std_dev": round(att_evbusu_leave__std, 4),
            "outliers": att_evbusu_leave__outliers,
        }

    def filter_leave_petition_above_evbusu(self, min_absence_streak: float = 14.0) -> List[AttendanceEventBusSubscriberLeavePetitionRecord]:
        """Return LeavePetition records in event_bus_subscriber where absence_streak_evbusu >= threshold."""
        return [r for r in self._att_evbusu_leave__registry.values() if r.absence_streak_evbusu >= min_absence_streak]

    def export_leave_petition_snapshot_evbusu(self) -> str:
        """Serialize LeavePetition event_bus_subscriber registry state as JSON snapshot."""
        att_evbusu_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_evbusu_stage,
                "absence_streak": r.absence_streak_evbusu,
                "score": r.compute_leave_petition_score_evbusu(),
            }
            for r in self._att_evbusu_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "event_bus_subscriber", "entity": "LeavePetition", "rows": att_evbusu_leave__rows}, indent=2)

@dataclass
class AttendanceEventBusSubscriberRollCallSheetRecord:
    """Domain Event Bus Subscriber record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_evbusu_stage: str = "CLOSED"
    qr_entropy_evbusu: float = 18.5
    att_evbusu_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "evbusu", "roll_call_sheet"])
    att_evbusu_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_evbusu(self, weight: float = 1.15) -> float:
        """Evaluate evbusu weighted qr_entropy score for RollCallSheet."""
        att_evbusu_roll_c_raw = (self.qr_entropy_evbusu * weight) + 0.5
        att_evbusu_roll_c_clamped = max(18.0, min(121.0, att_evbusu_roll_c_raw))
        return round(att_evbusu_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet event_bus_subscriber invariants and qr_entropy bounds [18.0, 121.0]."""
        att_evbusu_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_evbusu_roll_c_issues.append("ATT-evbusu-04: missing roll_call_sheet_id")
        if self.qr_entropy_evbusu < 18.0 or self.qr_entropy_evbusu > 121.0:
            att_evbusu_roll_c_issues.append(f"ATT-evbusu-04: qr_entropy={self.qr_entropy_evbusu} outside [18.0, 121.0]")
        if self.attendance_evbusu_stage not in ATT_EVENT_BUS_SUBSCRIBER_STATES:
            att_evbusu_roll_c_issues.append(f"ATT-evbusu-04: invalid stage {self.attendance_evbusu_stage}")
        return len(att_evbusu_roll_c_issues) == 0, att_evbusu_roll_c_issues


class AttendanceEventBusSubscriberRollCallSheetProcessor:
    """Domain Event Bus Subscriber processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 121
    ATT_ROLL_CALL_SHEET_FACTOR = 1.15

    def __init__(self):
        self._att_evbusu_roll_c_registry: Dict[str, AttendanceEventBusSubscriberRollCallSheetRecord] = {}
        self._att_evbusu_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_evbusu(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceEventBusSubscriberRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in event_bus_subscriber."""
        att_evbusu_roll_c_rec = AttendanceEventBusSubscriberRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_evbusu_stage=stage,
            qr_entropy_evbusu=float(value),
        )
        self._att_evbusu_roll_c_registry[rec_id] = att_evbusu_roll_c_rec
        self._att_evbusu_roll_c_audit.append(f"ATT:evbusu:RollCallSheet:{rec_id}={value:.2f}")
        return att_evbusu_roll_c_rec

    def smooth_roll_call_sheet_series(self, att_evbusu_roll_c_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over RollCallSheet qr_entropy time series."""
        if not att_evbusu_roll_c_series:
            return {"entity": "RollCallSheet", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        att_evbusu_roll_c_ema = att_evbusu_roll_c_series[0] * self.ATT_ROLL_CALL_SHEET_FACTOR
        att_evbusu_roll_c_prev = att_evbusu_roll_c_ema
        for att_evbusu_roll_c_pt in att_evbusu_roll_c_series[1:]:
            att_evbusu_roll_c_prev = att_evbusu_roll_c_ema
            att_evbusu_roll_c_adj = (att_evbusu_roll_c_pt * self.ATT_ROLL_CALL_SHEET_FACTOR) + 0.5
            att_evbusu_roll_c_ema = (alpha * att_evbusu_roll_c_adj) + ((1.0 - alpha) * att_evbusu_roll_c_ema)
        return {
            "entity": "RollCallSheet",
            "metric": "qr_entropy",
            "ema": round(att_evbusu_roll_c_ema, 4),
            "slope": round(att_evbusu_roll_c_ema - att_evbusu_roll_c_prev, 4),
        }

    def filter_roll_call_sheet_above_evbusu(self, min_qr_entropy: float = 28.5) -> List[AttendanceEventBusSubscriberRollCallSheetRecord]:
        """Return RollCallSheet records in event_bus_subscriber where qr_entropy_evbusu >= threshold."""
        return [r for r in self._att_evbusu_roll_c_registry.values() if r.qr_entropy_evbusu >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_evbusu(self) -> str:
        """Serialize RollCallSheet event_bus_subscriber registry state as JSON snapshot."""
        att_evbusu_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_evbusu_stage,
                "qr_entropy": r.qr_entropy_evbusu,
                "score": r.compute_roll_call_sheet_score_evbusu(),
            }
            for r in self._att_evbusu_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "event_bus_subscriber", "entity": "RollCallSheet", "rows": att_evbusu_roll_c_rows}, indent=2)

@dataclass
class AttendanceEventBusSubscriberPresenceAnomalyRecord:
    """Domain Event Bus Subscriber record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_evbusu_stage: str = "OPENED"
    presence_rate_evbusu: float = 8.5
    att_evbusu_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "evbusu", "presence_anomaly"])
    att_evbusu_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_evbusu(self, weight: float = 1.32) -> float:
        """Evaluate evbusu weighted presence_rate score for PresenceAnomaly."""
        att_evbusu_presen_raw = (self.presence_rate_evbusu * weight) + 4.5
        att_evbusu_presen_clamped = max(4.0, min(150.0, att_evbusu_presen_raw))
        return round(att_evbusu_presen_clamped, 4)

    def validate_presence_anomaly_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly event_bus_subscriber invariants and presence_rate bounds [4.0, 150.0]."""
        att_evbusu_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_evbusu_presen_issues.append("ATT-evbusu-05: missing presence_anomaly_id")
        if self.presence_rate_evbusu < 4.0 or self.presence_rate_evbusu > 150.0:
            att_evbusu_presen_issues.append(f"ATT-evbusu-05: presence_rate={self.presence_rate_evbusu} outside [4.0, 150.0]")
        if self.attendance_evbusu_stage not in ATT_EVENT_BUS_SUBSCRIBER_STATES:
            att_evbusu_presen_issues.append(f"ATT-evbusu-05: invalid stage {self.attendance_evbusu_stage}")
        return len(att_evbusu_presen_issues) == 0, att_evbusu_presen_issues


class AttendanceEventBusSubscriberPresenceAnomalyProcessor:
    """Domain Event Bus Subscriber processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 150
    ATT_PRESENCE_ANOMALY_FACTOR = 1.32

    def __init__(self):
        self._att_evbusu_presen_registry: Dict[str, AttendanceEventBusSubscriberPresenceAnomalyRecord] = {}
        self._att_evbusu_presen_audit: List[str] = []

    def upsert_presence_anomaly_evbusu(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceEventBusSubscriberPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in event_bus_subscriber."""
        att_evbusu_presen_rec = AttendanceEventBusSubscriberPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_evbusu_stage=stage,
            presence_rate_evbusu=float(value),
        )
        self._att_evbusu_presen_registry[rec_id] = att_evbusu_presen_rec
        self._att_evbusu_presen_audit.append(f"ATT:evbusu:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_evbusu_presen_rec

    def quantiles_presence_anomaly_band(self, att_evbusu_presen_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PresenceAnomaly presence_rate."""
        if not att_evbusu_presen_values:
            return {"entity": "PresenceAnomaly", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_evbusu_presen_sorted = sorted(round(v * self.ATT_PRESENCE_ANOMALY_FACTOR + 4.5, 4) for v in att_evbusu_presen_values)
        att_evbusu_presen_k = len(att_evbusu_presen_sorted) - 1
        att_evbusu_presen_p25 = att_evbusu_presen_sorted[int(0.25 * att_evbusu_presen_k)]
        att_evbusu_presen_p50 = att_evbusu_presen_sorted[int(0.50 * att_evbusu_presen_k)]
        att_evbusu_presen_p90 = att_evbusu_presen_sorted[int(0.90 * att_evbusu_presen_k)]
        return {
            "entity": "PresenceAnomaly",
            "metric": "presence_rate",
            "p25": att_evbusu_presen_p25,
            "p50": att_evbusu_presen_p50,
            "p90": att_evbusu_presen_p90,
        }

    def filter_presence_anomaly_above_evbusu(self, min_presence_rate: float = 18.0) -> List[AttendanceEventBusSubscriberPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in event_bus_subscriber where presence_rate_evbusu >= threshold."""
        return [r for r in self._att_evbusu_presen_registry.values() if r.presence_rate_evbusu >= min_presence_rate]

    def export_presence_anomaly_snapshot_evbusu(self) -> str:
        """Serialize PresenceAnomaly event_bus_subscriber registry state as JSON snapshot."""
        att_evbusu_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_evbusu_stage,
                "presence_rate": r.presence_rate_evbusu,
                "score": r.compute_presence_anomaly_score_evbusu(),
            }
            for r in self._att_evbusu_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "event_bus_subscriber", "entity": "PresenceAnomaly", "rows": att_evbusu_presen_rows}, indent=2)

@dataclass
class AttendanceEventBusSubscriberSessionWindowRecord:
    """Domain Event Bus Subscriber record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_evbusu_stage: str = "VERIFIED"
    checkin_latency_evbusu: float = 18.8
    att_evbusu_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "evbusu", "session_window"])
    att_evbusu_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_evbusu(self, weight: float = 1.49) -> float:
        """Evaluate evbusu weighted checkin_latency score for SessionWindow."""
        att_evbusu_sessio_raw = (self.checkin_latency_evbusu * weight) + 3.8
        att_evbusu_sessio_clamped = max(15.0, min(179.0, att_evbusu_sessio_raw))
        return round(att_evbusu_sessio_clamped, 4)

    def validate_session_window_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow event_bus_subscriber invariants and checkin_latency bounds [15.0, 179.0]."""
        att_evbusu_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_evbusu_sessio_issues.append("ATT-evbusu-06: missing session_window_id")
        if self.checkin_latency_evbusu < 15.0 or self.checkin_latency_evbusu > 179.0:
            att_evbusu_sessio_issues.append(f"ATT-evbusu-06: checkin_latency={self.checkin_latency_evbusu} outside [15.0, 179.0]")
        if self.attendance_evbusu_stage not in ATT_EVENT_BUS_SUBSCRIBER_STATES:
            att_evbusu_sessio_issues.append(f"ATT-evbusu-06: invalid stage {self.attendance_evbusu_stage}")
        return len(att_evbusu_sessio_issues) == 0, att_evbusu_sessio_issues


class AttendanceEventBusSubscriberSessionWindowProcessor:
    """Domain Event Bus Subscriber processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 179
    ATT_SESSION_WINDOW_FACTOR = 1.49

    def __init__(self):
        self._att_evbusu_sessio_registry: Dict[str, AttendanceEventBusSubscriberSessionWindowRecord] = {}
        self._att_evbusu_sessio_audit: List[str] = []

    def upsert_session_window_evbusu(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceEventBusSubscriberSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in event_bus_subscriber."""
        att_evbusu_sessio_rec = AttendanceEventBusSubscriberSessionWindowRecord(
            session_window_id=rec_id,
            attendance_evbusu_stage=stage,
            checkin_latency_evbusu=float(value),
        )
        self._att_evbusu_sessio_registry[rec_id] = att_evbusu_sessio_rec
        self._att_evbusu_sessio_audit.append(f"ATT:evbusu:SessionWindow:{rec_id}={value:.2f}")
        return att_evbusu_sessio_rec

    def audit_session_window_drift(self, att_evbusu_sessio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SessionWindow threshold drift and integrity digest."""
        att_evbusu_sessio_breaches = [x for x in att_evbusu_sessio_obs if x < 15.0 or x > 179.0]
        att_evbusu_sessio_digest_src = f"ATT:evbusu:SessionWindow:{len(att_evbusu_sessio_obs)}:{len(att_evbusu_sessio_breaches)}"
        att_evbusu_sessio_digest = hashlib.sha256(att_evbusu_sessio_digest_src.encode("utf-8")).hexdigest()[:16]
        att_evbusu_sessio_ratio = round(len(att_evbusu_sessio_breaches) / float(len(att_evbusu_sessio_obs)), 4) if att_evbusu_sessio_obs else 0.0
        return {
            "entity": "SessionWindow",
            "total": len(att_evbusu_sessio_obs),
            "breaches": len(att_evbusu_sessio_breaches),
            "breach_ratio": att_evbusu_sessio_ratio,
            "digest": att_evbusu_sessio_digest,
        }

    def filter_session_window_above_evbusu(self, min_checkin_latency: float = 32.5) -> List[AttendanceEventBusSubscriberSessionWindowRecord]:
        """Return SessionWindow records in event_bus_subscriber where checkin_latency_evbusu >= threshold."""
        return [r for r in self._att_evbusu_sessio_registry.values() if r.checkin_latency_evbusu >= min_checkin_latency]

    def export_session_window_snapshot_evbusu(self) -> str:
        """Serialize SessionWindow event_bus_subscriber registry state as JSON snapshot."""
        att_evbusu_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_evbusu_stage,
                "checkin_latency": r.checkin_latency_evbusu,
                "score": r.compute_session_window_score_evbusu(),
            }
            for r in self._att_evbusu_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "event_bus_subscriber", "entity": "SessionWindow", "rows": att_evbusu_sessio_rows}, indent=2)
