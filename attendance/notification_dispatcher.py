"""Enterprise LMS Attendance: Alert & Notification Dispatcher.

Domain Code: ATT | Module: attendance.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_NOTIFICATION_DISPATCHER_VERSION = "2.6.2"
ATT_NOTIFICATION_DISPATCHER_SEED = 232
ATT_NOTIFICATION_DISPATCHER_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_NOTIFICATION_DISPATCHER_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceNotificationDispatcherDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.57
    checkin_latency: float = 2.1
    absence_streak: float = 62.0
    qr_entropy: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_notification_dispatcher_232"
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

class AttendanceNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Attendance (ATT)."""

    def __init__(self, capacity: int = 332):
        self.capacity = capacity
        self._attendance_notification_dispatcher_items: Dict[str, AttendanceNotificationDispatcherDescriptor] = {}
        self._attendance_notification_dispatcher_events: List[str] = []

    def register_checkin_token_att(self, item: AttendanceNotificationDispatcherDescriptor) -> AttendanceNotificationDispatcherDescriptor:
        """Register CheckinToken descriptor inside Attendance notification_dispatcher."""
        uid = item.attendance_uid
        self._attendance_notification_dispatcher_items[uid] = item
        self._attendance_notification_dispatcher_events.append(f"ATT:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_beacon_signal_att(self) -> Dict[str, Any]:
        """Summarize presence_rate and checkin_latency across registered BeaconSignal records."""
        items = list(self._attendance_notification_dispatcher_items.values())
        if not items:
            return {"domain": "attendance", "archetype": "notification_dispatcher", "count": 0, "presence_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "presence_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checkin_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "attendance",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "presence_rate_avg": round(avg_m0, 4),
            "checkin_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AttendanceNotificationDispatcherCheckinTokenRecord:
    """Alert & Notification Dispatcher record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_nodi_stage: str = "OPENED"
    presence_rate_nodi: float = 11.8
    att_nodi_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "nodi", "checkin_token"])
    att_nodi_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_nodi(self, weight: float = 1.62) -> float:
        """Evaluate nodi weighted presence_rate score for CheckinToken."""
        att_nodi_checki_raw = (self.presence_rate_nodi * weight) + 3.8
        att_nodi_checki_clamped = max(8.0, min(132.0, att_nodi_checki_raw))
        return round(att_nodi_checki_clamped, 4)

    def validate_checkin_token_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken notification_dispatcher invariants and presence_rate bounds [8.0, 132.0]."""
        att_nodi_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_nodi_checki_issues.append("ATT-nodi-01: missing checkin_token_id")
        if self.presence_rate_nodi < 8.0 or self.presence_rate_nodi > 132.0:
            att_nodi_checki_issues.append(f"ATT-nodi-01: presence_rate={self.presence_rate_nodi} outside [8.0, 132.0]")
        if self.attendance_nodi_stage not in ATT_NOTIFICATION_DISPATCHER_STATES:
            att_nodi_checki_issues.append(f"ATT-nodi-01: invalid stage {self.attendance_nodi_stage}")
        return len(att_nodi_checki_issues) == 0, att_nodi_checki_issues


class AttendanceNotificationDispatcherCheckinTokenProcessor:
    """Alert & Notification Dispatcher processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 132
    ATT_CHECKIN_TOKEN_FACTOR = 1.62

    def __init__(self):
        self._att_nodi_checki_registry: Dict[str, AttendanceNotificationDispatcherCheckinTokenRecord] = {}
        self._att_nodi_checki_audit: List[str] = []

    def upsert_checkin_token_nodi(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceNotificationDispatcherCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in notification_dispatcher."""
        att_nodi_checki_rec = AttendanceNotificationDispatcherCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_nodi_stage=stage,
            presence_rate_nodi=float(value),
        )
        self._att_nodi_checki_registry[rec_id] = att_nodi_checki_rec
        self._att_nodi_checki_audit.append(f"ATT:nodi:CheckinToken:{rec_id}={value:.2f}")
        return att_nodi_checki_rec

    def quantiles_checkin_token_band(self, att_nodi_checki_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CheckinToken presence_rate."""
        if not att_nodi_checki_values:
            return {"entity": "CheckinToken", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_nodi_checki_sorted = sorted(round(v * self.ATT_CHECKIN_TOKEN_FACTOR + 3.8, 4) for v in att_nodi_checki_values)
        att_nodi_checki_k = len(att_nodi_checki_sorted) - 1
        att_nodi_checki_p25 = att_nodi_checki_sorted[int(0.25 * att_nodi_checki_k)]
        att_nodi_checki_p50 = att_nodi_checki_sorted[int(0.50 * att_nodi_checki_k)]
        att_nodi_checki_p90 = att_nodi_checki_sorted[int(0.90 * att_nodi_checki_k)]
        return {
            "entity": "CheckinToken",
            "metric": "presence_rate",
            "p25": att_nodi_checki_p25,
            "p50": att_nodi_checki_p50,
            "p90": att_nodi_checki_p90,
        }

    def filter_checkin_token_above_nodi(self, min_presence_rate: float = 8.0) -> List[AttendanceNotificationDispatcherCheckinTokenRecord]:
        """Return CheckinToken records in notification_dispatcher where presence_rate_nodi >= threshold."""
        return [r for r in self._att_nodi_checki_registry.values() if r.presence_rate_nodi >= min_presence_rate]

    def export_checkin_token_snapshot_nodi(self) -> str:
        """Serialize CheckinToken notification_dispatcher registry state as JSON snapshot."""
        att_nodi_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_nodi_stage,
                "presence_rate": r.presence_rate_nodi,
                "score": r.compute_checkin_token_score_nodi(),
            }
            for r in self._att_nodi_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "notification_dispatcher", "entity": "CheckinToken", "rows": att_nodi_checki_rows}, indent=2)

@dataclass
class AttendanceNotificationDispatcherBeaconSignalRecord:
    """Alert & Notification Dispatcher record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_nodi_stage: str = "VERIFIED"
    checkin_latency_nodi: float = 22.5
    att_nodi_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "nodi", "beacon_signal"])
    att_nodi_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_nodi(self, weight: float = 1.79) -> float:
        """Evaluate nodi weighted checkin_latency score for BeaconSignal."""
        att_nodi_beacon_raw = (self.checkin_latency_nodi * weight) + 3.5
        att_nodi_beacon_clamped = max(19.0, min(161.0, att_nodi_beacon_raw))
        return round(att_nodi_beacon_clamped, 4)

    def validate_beacon_signal_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal notification_dispatcher invariants and checkin_latency bounds [19.0, 161.0]."""
        att_nodi_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_nodi_beacon_issues.append("ATT-nodi-02: missing beacon_signal_id")
        if self.checkin_latency_nodi < 19.0 or self.checkin_latency_nodi > 161.0:
            att_nodi_beacon_issues.append(f"ATT-nodi-02: checkin_latency={self.checkin_latency_nodi} outside [19.0, 161.0]")
        if self.attendance_nodi_stage not in ATT_NOTIFICATION_DISPATCHER_STATES:
            att_nodi_beacon_issues.append(f"ATT-nodi-02: invalid stage {self.attendance_nodi_stage}")
        return len(att_nodi_beacon_issues) == 0, att_nodi_beacon_issues


class AttendanceNotificationDispatcherBeaconSignalProcessor:
    """Alert & Notification Dispatcher processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 161
    ATT_BEACON_SIGNAL_FACTOR = 1.79

    def __init__(self):
        self._att_nodi_beacon_registry: Dict[str, AttendanceNotificationDispatcherBeaconSignalRecord] = {}
        self._att_nodi_beacon_audit: List[str] = []

    def upsert_beacon_signal_nodi(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceNotificationDispatcherBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in notification_dispatcher."""
        att_nodi_beacon_rec = AttendanceNotificationDispatcherBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_nodi_stage=stage,
            checkin_latency_nodi=float(value),
        )
        self._att_nodi_beacon_registry[rec_id] = att_nodi_beacon_rec
        self._att_nodi_beacon_audit.append(f"ATT:nodi:BeaconSignal:{rec_id}={value:.2f}")
        return att_nodi_beacon_rec

    def audit_beacon_signal_drift(self, att_nodi_beacon_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BeaconSignal threshold drift and integrity digest."""
        att_nodi_beacon_breaches = [x for x in att_nodi_beacon_obs if x < 19.0 or x > 161.0]
        att_nodi_beacon_digest_src = f"ATT:nodi:BeaconSignal:{len(att_nodi_beacon_obs)}:{len(att_nodi_beacon_breaches)}"
        att_nodi_beacon_digest = hashlib.sha256(att_nodi_beacon_digest_src.encode("utf-8")).hexdigest()[:16]
        att_nodi_beacon_ratio = round(len(att_nodi_beacon_breaches) / float(len(att_nodi_beacon_obs)), 4) if att_nodi_beacon_obs else 0.0
        return {
            "entity": "BeaconSignal",
            "total": len(att_nodi_beacon_obs),
            "breaches": len(att_nodi_beacon_breaches),
            "breach_ratio": att_nodi_beacon_ratio,
            "digest": att_nodi_beacon_digest,
        }

    def filter_beacon_signal_above_nodi(self, min_checkin_latency: float = 22.5) -> List[AttendanceNotificationDispatcherBeaconSignalRecord]:
        """Return BeaconSignal records in notification_dispatcher where checkin_latency_nodi >= threshold."""
        return [r for r in self._att_nodi_beacon_registry.values() if r.checkin_latency_nodi >= min_checkin_latency]

    def export_beacon_signal_snapshot_nodi(self) -> str:
        """Serialize BeaconSignal notification_dispatcher registry state as JSON snapshot."""
        att_nodi_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_nodi_stage,
                "checkin_latency": r.checkin_latency_nodi,
                "score": r.compute_beacon_signal_score_nodi(),
            }
            for r in self._att_nodi_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "notification_dispatcher", "entity": "BeaconSignal", "rows": att_nodi_beacon_rows}, indent=2)

@dataclass
class AttendanceNotificationDispatcherLeavePetitionRecord:
    """Alert & Notification Dispatcher record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_nodi_stage: str = "EXCUSED"
    absence_streak_nodi: float = 8.2
    att_nodi_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "nodi", "leave_petition"])
    att_nodi_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_nodi(self, weight: float = 1.11) -> float:
        """Evaluate nodi weighted absence_streak score for LeavePetition."""
        att_nodi_leave__raw = (self.absence_streak_nodi * weight) + 3.2
        att_nodi_leave__clamped = max(5.0, min(190.0, att_nodi_leave__raw))
        return round(att_nodi_leave__clamped, 4)

    def validate_leave_petition_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition notification_dispatcher invariants and absence_streak bounds [5.0, 190.0]."""
        att_nodi_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_nodi_leave__issues.append("ATT-nodi-03: missing leave_petition_id")
        if self.absence_streak_nodi < 5.0 or self.absence_streak_nodi > 190.0:
            att_nodi_leave__issues.append(f"ATT-nodi-03: absence_streak={self.absence_streak_nodi} outside [5.0, 190.0]")
        if self.attendance_nodi_stage not in ATT_NOTIFICATION_DISPATCHER_STATES:
            att_nodi_leave__issues.append(f"ATT-nodi-03: invalid stage {self.attendance_nodi_stage}")
        return len(att_nodi_leave__issues) == 0, att_nodi_leave__issues


class AttendanceNotificationDispatcherLeavePetitionProcessor:
    """Alert & Notification Dispatcher processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 190
    ATT_LEAVE_PETITION_FACTOR = 1.11

    def __init__(self):
        self._att_nodi_leave__registry: Dict[str, AttendanceNotificationDispatcherLeavePetitionRecord] = {}
        self._att_nodi_leave__audit: List[str] = []

    def upsert_leave_petition_nodi(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceNotificationDispatcherLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in notification_dispatcher."""
        att_nodi_leave__rec = AttendanceNotificationDispatcherLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_nodi_stage=stage,
            absence_streak_nodi=float(value),
        )
        self._att_nodi_leave__registry[rec_id] = att_nodi_leave__rec
        self._att_nodi_leave__audit.append(f"ATT:nodi:LeavePetition:{rec_id}={value:.2f}")
        return att_nodi_leave__rec

    def entropy_leave_petition_buckets(self, att_nodi_leave__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for LeavePetition."""
        if not att_nodi_leave__points:
            return {"entity": "LeavePetition", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        att_nodi_leave__lo, att_nodi_leave__hi = min(att_nodi_leave__points), max(att_nodi_leave__points)
        att_nodi_leave__span = (att_nodi_leave__hi - att_nodi_leave__lo) or 1.0
        att_nodi_leave__hist = [0] * bins
        for att_nodi_leave__p in att_nodi_leave__points:
            att_nodi_leave__bi = min(bins - 1, int(((att_nodi_leave__p - att_nodi_leave__lo) / att_nodi_leave__span) * bins))
            att_nodi_leave__hist[att_nodi_leave__bi] += 1
        att_nodi_leave__tot = float(len(att_nodi_leave__points))
        att_nodi_leave__ent = -sum((c / att_nodi_leave__tot) * math.log2(c / att_nodi_leave__tot) for c in att_nodi_leave__hist if c > 0)
        return {
            "entity": "LeavePetition",
            "bins": att_nodi_leave__hist,
            "entropy": round(att_nodi_leave__ent, 4),
        }

    def filter_leave_petition_above_nodi(self, min_absence_streak: float = 12.0) -> List[AttendanceNotificationDispatcherLeavePetitionRecord]:
        """Return LeavePetition records in notification_dispatcher where absence_streak_nodi >= threshold."""
        return [r for r in self._att_nodi_leave__registry.values() if r.absence_streak_nodi >= min_absence_streak]

    def export_leave_petition_snapshot_nodi(self) -> str:
        """Serialize LeavePetition notification_dispatcher registry state as JSON snapshot."""
        att_nodi_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_nodi_stage,
                "absence_streak": r.absence_streak_nodi,
                "score": r.compute_leave_petition_score_nodi(),
            }
            for r in self._att_nodi_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "notification_dispatcher", "entity": "LeavePetition", "rows": att_nodi_leave__rows}, indent=2)

@dataclass
class AttendanceNotificationDispatcherRollCallSheetRecord:
    """Alert & Notification Dispatcher record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_nodi_stage: str = "CLOSED"
    qr_entropy_nodi: float = 18.9
    att_nodi_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "nodi", "roll_call_sheet"])
    att_nodi_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_nodi(self, weight: float = 1.28) -> float:
        """Evaluate nodi weighted qr_entropy score for RollCallSheet."""
        att_nodi_roll_c_raw = (self.qr_entropy_nodi * weight) + 2.9
        att_nodi_roll_c_clamped = max(16.0, min(69.0, att_nodi_roll_c_raw))
        return round(att_nodi_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet notification_dispatcher invariants and qr_entropy bounds [16.0, 69.0]."""
        att_nodi_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_nodi_roll_c_issues.append("ATT-nodi-04: missing roll_call_sheet_id")
        if self.qr_entropy_nodi < 16.0 or self.qr_entropy_nodi > 69.0:
            att_nodi_roll_c_issues.append(f"ATT-nodi-04: qr_entropy={self.qr_entropy_nodi} outside [16.0, 69.0]")
        if self.attendance_nodi_stage not in ATT_NOTIFICATION_DISPATCHER_STATES:
            att_nodi_roll_c_issues.append(f"ATT-nodi-04: invalid stage {self.attendance_nodi_stage}")
        return len(att_nodi_roll_c_issues) == 0, att_nodi_roll_c_issues


class AttendanceNotificationDispatcherRollCallSheetProcessor:
    """Alert & Notification Dispatcher processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 69
    ATT_ROLL_CALL_SHEET_FACTOR = 1.28

    def __init__(self):
        self._att_nodi_roll_c_registry: Dict[str, AttendanceNotificationDispatcherRollCallSheetRecord] = {}
        self._att_nodi_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_nodi(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceNotificationDispatcherRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in notification_dispatcher."""
        att_nodi_roll_c_rec = AttendanceNotificationDispatcherRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_nodi_stage=stage,
            qr_entropy_nodi=float(value),
        )
        self._att_nodi_roll_c_registry[rec_id] = att_nodi_roll_c_rec
        self._att_nodi_roll_c_audit.append(f"ATT:nodi:RollCallSheet:{rec_id}={value:.2f}")
        return att_nodi_roll_c_rec

    def evaluate_roll_call_sheet_cohort(self, att_nodi_roll_c_samples: List[float]) -> Dict[str, Any]:
        """Compute RollCallSheet cohort dispersion and z-score outlier count."""
        if not att_nodi_roll_c_samples:
            return {"entity": "RollCallSheet", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        att_nodi_roll_c_scaled = [round((v * self.ATT_ROLL_CALL_SHEET_FACTOR) + 2.9, 4) for v in att_nodi_roll_c_samples]
        att_nodi_roll_c_n = len(att_nodi_roll_c_scaled)
        att_nodi_roll_c_mean = sum(att_nodi_roll_c_scaled) / float(att_nodi_roll_c_n)
        att_nodi_roll_c_var = sum((x - att_nodi_roll_c_mean) ** 2 for x in att_nodi_roll_c_scaled) / float(att_nodi_roll_c_n)
        att_nodi_roll_c_std = math.sqrt(att_nodi_roll_c_var) or 1e-6
        att_nodi_roll_c_outliers = sum(1 for x in att_nodi_roll_c_scaled if abs(x - att_nodi_roll_c_mean) > 2.0 * att_nodi_roll_c_std)
        return {
            "entity": "RollCallSheet",
            "metric": "qr_entropy",
            "count": att_nodi_roll_c_n,
            "mean": round(att_nodi_roll_c_mean, 4),
            "std_dev": round(att_nodi_roll_c_std, 4),
            "outliers": att_nodi_roll_c_outliers,
        }

    def filter_roll_call_sheet_above_nodi(self, min_qr_entropy: float = 26.5) -> List[AttendanceNotificationDispatcherRollCallSheetRecord]:
        """Return RollCallSheet records in notification_dispatcher where qr_entropy_nodi >= threshold."""
        return [r for r in self._att_nodi_roll_c_registry.values() if r.qr_entropy_nodi >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_nodi(self) -> str:
        """Serialize RollCallSheet notification_dispatcher registry state as JSON snapshot."""
        att_nodi_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_nodi_stage,
                "qr_entropy": r.qr_entropy_nodi,
                "score": r.compute_roll_call_sheet_score_nodi(),
            }
            for r in self._att_nodi_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "notification_dispatcher", "entity": "RollCallSheet", "rows": att_nodi_roll_c_rows}, indent=2)

@dataclass
class AttendanceNotificationDispatcherPresenceAnomalyRecord:
    """Alert & Notification Dispatcher record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_nodi_stage: str = "OPENED"
    presence_rate_nodi: float = 4.6
    att_nodi_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "nodi", "presence_anomaly"])
    att_nodi_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_nodi(self, weight: float = 1.45) -> float:
        """Evaluate nodi weighted presence_rate score for PresenceAnomaly."""
        att_nodi_presen_raw = (self.presence_rate_nodi * weight) + 2.6
        att_nodi_presen_clamped = max(2.0, min(98.0, att_nodi_presen_raw))
        return round(att_nodi_presen_clamped, 4)

    def validate_presence_anomaly_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly notification_dispatcher invariants and presence_rate bounds [2.0, 98.0]."""
        att_nodi_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_nodi_presen_issues.append("ATT-nodi-05: missing presence_anomaly_id")
        if self.presence_rate_nodi < 2.0 or self.presence_rate_nodi > 98.0:
            att_nodi_presen_issues.append(f"ATT-nodi-05: presence_rate={self.presence_rate_nodi} outside [2.0, 98.0]")
        if self.attendance_nodi_stage not in ATT_NOTIFICATION_DISPATCHER_STATES:
            att_nodi_presen_issues.append(f"ATT-nodi-05: invalid stage {self.attendance_nodi_stage}")
        return len(att_nodi_presen_issues) == 0, att_nodi_presen_issues


class AttendanceNotificationDispatcherPresenceAnomalyProcessor:
    """Alert & Notification Dispatcher processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 98
    ATT_PRESENCE_ANOMALY_FACTOR = 1.45

    def __init__(self):
        self._att_nodi_presen_registry: Dict[str, AttendanceNotificationDispatcherPresenceAnomalyRecord] = {}
        self._att_nodi_presen_audit: List[str] = []

    def upsert_presence_anomaly_nodi(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceNotificationDispatcherPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in notification_dispatcher."""
        att_nodi_presen_rec = AttendanceNotificationDispatcherPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_nodi_stage=stage,
            presence_rate_nodi=float(value),
        )
        self._att_nodi_presen_registry[rec_id] = att_nodi_presen_rec
        self._att_nodi_presen_audit.append(f"ATT:nodi:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_nodi_presen_rec

    def smooth_presence_anomaly_series(self, att_nodi_presen_series: List[float], alpha: float = 0.71) -> Dict[str, Any]:
        """Apply exponential smoothing over PresenceAnomaly presence_rate time series."""
        if not att_nodi_presen_series:
            return {"entity": "PresenceAnomaly", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        att_nodi_presen_ema = att_nodi_presen_series[0] * self.ATT_PRESENCE_ANOMALY_FACTOR
        att_nodi_presen_prev = att_nodi_presen_ema
        for att_nodi_presen_pt in att_nodi_presen_series[1:]:
            att_nodi_presen_prev = att_nodi_presen_ema
            att_nodi_presen_adj = (att_nodi_presen_pt * self.ATT_PRESENCE_ANOMALY_FACTOR) + 2.6
            att_nodi_presen_ema = (alpha * att_nodi_presen_adj) + ((1.0 - alpha) * att_nodi_presen_ema)
        return {
            "entity": "PresenceAnomaly",
            "metric": "presence_rate",
            "ema": round(att_nodi_presen_ema, 4),
            "slope": round(att_nodi_presen_ema - att_nodi_presen_prev, 4),
        }

    def filter_presence_anomaly_above_nodi(self, min_presence_rate: float = 16.0) -> List[AttendanceNotificationDispatcherPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in notification_dispatcher where presence_rate_nodi >= threshold."""
        return [r for r in self._att_nodi_presen_registry.values() if r.presence_rate_nodi >= min_presence_rate]

    def export_presence_anomaly_snapshot_nodi(self) -> str:
        """Serialize PresenceAnomaly notification_dispatcher registry state as JSON snapshot."""
        att_nodi_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_nodi_stage,
                "presence_rate": r.presence_rate_nodi,
                "score": r.compute_presence_anomaly_score_nodi(),
            }
            for r in self._att_nodi_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "notification_dispatcher", "entity": "PresenceAnomaly", "rows": att_nodi_presen_rows}, indent=2)

@dataclass
class AttendanceNotificationDispatcherSessionWindowRecord:
    """Alert & Notification Dispatcher record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_nodi_stage: str = "VERIFIED"
    checkin_latency_nodi: float = 15.3
    att_nodi_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "nodi", "session_window"])
    att_nodi_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_nodi(self, weight: float = 1.62) -> float:
        """Evaluate nodi weighted checkin_latency score for SessionWindow."""
        att_nodi_sessio_raw = (self.checkin_latency_nodi * weight) + 2.3
        att_nodi_sessio_clamped = max(13.0, min(127.0, att_nodi_sessio_raw))
        return round(att_nodi_sessio_clamped, 4)

    def validate_session_window_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow notification_dispatcher invariants and checkin_latency bounds [13.0, 127.0]."""
        att_nodi_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_nodi_sessio_issues.append("ATT-nodi-06: missing session_window_id")
        if self.checkin_latency_nodi < 13.0 or self.checkin_latency_nodi > 127.0:
            att_nodi_sessio_issues.append(f"ATT-nodi-06: checkin_latency={self.checkin_latency_nodi} outside [13.0, 127.0]")
        if self.attendance_nodi_stage not in ATT_NOTIFICATION_DISPATCHER_STATES:
            att_nodi_sessio_issues.append(f"ATT-nodi-06: invalid stage {self.attendance_nodi_stage}")
        return len(att_nodi_sessio_issues) == 0, att_nodi_sessio_issues


class AttendanceNotificationDispatcherSessionWindowProcessor:
    """Alert & Notification Dispatcher processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 127
    ATT_SESSION_WINDOW_FACTOR = 1.62

    def __init__(self):
        self._att_nodi_sessio_registry: Dict[str, AttendanceNotificationDispatcherSessionWindowRecord] = {}
        self._att_nodi_sessio_audit: List[str] = []

    def upsert_session_window_nodi(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceNotificationDispatcherSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in notification_dispatcher."""
        att_nodi_sessio_rec = AttendanceNotificationDispatcherSessionWindowRecord(
            session_window_id=rec_id,
            attendance_nodi_stage=stage,
            checkin_latency_nodi=float(value),
        )
        self._att_nodi_sessio_registry[rec_id] = att_nodi_sessio_rec
        self._att_nodi_sessio_audit.append(f"ATT:nodi:SessionWindow:{rec_id}={value:.2f}")
        return att_nodi_sessio_rec

    def quantiles_session_window_band(self, att_nodi_sessio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SessionWindow checkin_latency."""
        if not att_nodi_sessio_values:
            return {"entity": "SessionWindow", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_nodi_sessio_sorted = sorted(round(v * self.ATT_SESSION_WINDOW_FACTOR + 2.3, 4) for v in att_nodi_sessio_values)
        att_nodi_sessio_k = len(att_nodi_sessio_sorted) - 1
        att_nodi_sessio_p25 = att_nodi_sessio_sorted[int(0.25 * att_nodi_sessio_k)]
        att_nodi_sessio_p50 = att_nodi_sessio_sorted[int(0.50 * att_nodi_sessio_k)]
        att_nodi_sessio_p90 = att_nodi_sessio_sorted[int(0.90 * att_nodi_sessio_k)]
        return {
            "entity": "SessionWindow",
            "metric": "checkin_latency",
            "p25": att_nodi_sessio_p25,
            "p50": att_nodi_sessio_p50,
            "p90": att_nodi_sessio_p90,
        }

    def filter_session_window_above_nodi(self, min_checkin_latency: float = 30.5) -> List[AttendanceNotificationDispatcherSessionWindowRecord]:
        """Return SessionWindow records in notification_dispatcher where checkin_latency_nodi >= threshold."""
        return [r for r in self._att_nodi_sessio_registry.values() if r.checkin_latency_nodi >= min_checkin_latency]

    def export_session_window_snapshot_nodi(self) -> str:
        """Serialize SessionWindow notification_dispatcher registry state as JSON snapshot."""
        att_nodi_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_nodi_stage,
                "checkin_latency": r.checkin_latency_nodi,
                "score": r.compute_session_window_score_nodi(),
            }
            for r in self._att_nodi_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "notification_dispatcher", "entity": "SessionWindow", "rows": att_nodi_sessio_rows}, indent=2)
