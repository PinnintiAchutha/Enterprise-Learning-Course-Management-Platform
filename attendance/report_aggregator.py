"""Enterprise LMS Attendance: Analytical Report Aggregator.

Domain Code: ATT | Module: attendance.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_REPORT_AGGREGATOR_VERSION = "2.6.5"
ATT_REPORT_AGGREGATOR_SEED = 155
ATT_REPORT_AGGREGATOR_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_REPORT_AGGREGATOR_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceReportAggregatorDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.3
    checkin_latency: float = 1.25
    absence_streak: float = 75.0
    qr_entropy: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_report_aggregator_155"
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

class AttendanceReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Attendance (ATT)."""

    def __init__(self, capacity: int = 255):
        self.capacity = capacity
        self._attendance_report_aggregator_items: Dict[str, AttendanceReportAggregatorDescriptor] = {}
        self._attendance_report_aggregator_events: List[str] = []

    def register_checkin_token_att(self, item: AttendanceReportAggregatorDescriptor) -> AttendanceReportAggregatorDescriptor:
        """Register CheckinToken descriptor inside Attendance report_aggregator."""
        uid = item.attendance_uid
        self._attendance_report_aggregator_items[uid] = item
        self._attendance_report_aggregator_events.append(f"ATT:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_beacon_signal_att(self) -> Dict[str, Any]:
        """Summarize presence_rate and checkin_latency across registered BeaconSignal records."""
        items = list(self._attendance_report_aggregator_items.values())
        if not items:
            return {"domain": "attendance", "archetype": "report_aggregator", "count": 0, "presence_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "presence_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checkin_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "attendance",
            "archetype": "report_aggregator",
            "count": len(items),
            "presence_rate_avg": round(avg_m0, 4),
            "checkin_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AttendanceReportAggregatorCheckinTokenRecord:
    """Analytical Report Aggregator record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_reag_stage: str = "OPENED"
    presence_rate_reag: float = 10.2
    att_reag_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "reag", "checkin_token"])
    att_reag_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_reag(self, weight: float = 1.7) -> float:
        """Evaluate reag weighted presence_rate score for CheckinToken."""
        att_reag_checki_raw = (self.presence_rate_reag * weight) + 4.2
        att_reag_checki_clamped = max(6.0, min(55.0, att_reag_checki_raw))
        return round(att_reag_checki_clamped, 4)

    def validate_checkin_token_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken report_aggregator invariants and presence_rate bounds [6.0, 55.0]."""
        att_reag_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_reag_checki_issues.append("ATT-reag-01: missing checkin_token_id")
        if self.presence_rate_reag < 6.0 or self.presence_rate_reag > 55.0:
            att_reag_checki_issues.append(f"ATT-reag-01: presence_rate={self.presence_rate_reag} outside [6.0, 55.0]")
        if self.attendance_reag_stage not in ATT_REPORT_AGGREGATOR_STATES:
            att_reag_checki_issues.append(f"ATT-reag-01: invalid stage {self.attendance_reag_stage}")
        return len(att_reag_checki_issues) == 0, att_reag_checki_issues


class AttendanceReportAggregatorCheckinTokenProcessor:
    """Analytical Report Aggregator processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 55
    ATT_CHECKIN_TOKEN_FACTOR = 1.7

    def __init__(self):
        self._att_reag_checki_registry: Dict[str, AttendanceReportAggregatorCheckinTokenRecord] = {}
        self._att_reag_checki_audit: List[str] = []

    def upsert_checkin_token_reag(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceReportAggregatorCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in report_aggregator."""
        att_reag_checki_rec = AttendanceReportAggregatorCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_reag_stage=stage,
            presence_rate_reag=float(value),
        )
        self._att_reag_checki_registry[rec_id] = att_reag_checki_rec
        self._att_reag_checki_audit.append(f"ATT:reag:CheckinToken:{rec_id}={value:.2f}")
        return att_reag_checki_rec

    def smooth_checkin_token_series(self, att_reag_checki_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over CheckinToken presence_rate time series."""
        if not att_reag_checki_series:
            return {"entity": "CheckinToken", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        att_reag_checki_ema = att_reag_checki_series[0] * self.ATT_CHECKIN_TOKEN_FACTOR
        att_reag_checki_prev = att_reag_checki_ema
        for att_reag_checki_pt in att_reag_checki_series[1:]:
            att_reag_checki_prev = att_reag_checki_ema
            att_reag_checki_adj = (att_reag_checki_pt * self.ATT_CHECKIN_TOKEN_FACTOR) + 4.2
            att_reag_checki_ema = (alpha * att_reag_checki_adj) + ((1.0 - alpha) * att_reag_checki_ema)
        return {
            "entity": "CheckinToken",
            "metric": "presence_rate",
            "ema": round(att_reag_checki_ema, 4),
            "slope": round(att_reag_checki_ema - att_reag_checki_prev, 4),
        }

    def filter_checkin_token_above_reag(self, min_presence_rate: float = 6.0) -> List[AttendanceReportAggregatorCheckinTokenRecord]:
        """Return CheckinToken records in report_aggregator where presence_rate_reag >= threshold."""
        return [r for r in self._att_reag_checki_registry.values() if r.presence_rate_reag >= min_presence_rate]

    def export_checkin_token_snapshot_reag(self) -> str:
        """Serialize CheckinToken report_aggregator registry state as JSON snapshot."""
        att_reag_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_reag_stage,
                "presence_rate": r.presence_rate_reag,
                "score": r.compute_checkin_token_score_reag(),
            }
            for r in self._att_reag_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "report_aggregator", "entity": "CheckinToken", "rows": att_reag_checki_rows}, indent=2)

@dataclass
class AttendanceReportAggregatorBeaconSignalRecord:
    """Analytical Report Aggregator record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_reag_stage: str = "VERIFIED"
    checkin_latency_reag: float = 17.9
    att_reag_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "reag", "beacon_signal"])
    att_reag_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_reag(self, weight: float = 1.02) -> float:
        """Evaluate reag weighted checkin_latency score for BeaconSignal."""
        att_reag_beacon_raw = (self.checkin_latency_reag * weight) + 0.9
        att_reag_beacon_clamped = max(17.0, min(84.0, att_reag_beacon_raw))
        return round(att_reag_beacon_clamped, 4)

    def validate_beacon_signal_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal report_aggregator invariants and checkin_latency bounds [17.0, 84.0]."""
        att_reag_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_reag_beacon_issues.append("ATT-reag-02: missing beacon_signal_id")
        if self.checkin_latency_reag < 17.0 or self.checkin_latency_reag > 84.0:
            att_reag_beacon_issues.append(f"ATT-reag-02: checkin_latency={self.checkin_latency_reag} outside [17.0, 84.0]")
        if self.attendance_reag_stage not in ATT_REPORT_AGGREGATOR_STATES:
            att_reag_beacon_issues.append(f"ATT-reag-02: invalid stage {self.attendance_reag_stage}")
        return len(att_reag_beacon_issues) == 0, att_reag_beacon_issues


class AttendanceReportAggregatorBeaconSignalProcessor:
    """Analytical Report Aggregator processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 84
    ATT_BEACON_SIGNAL_FACTOR = 1.02

    def __init__(self):
        self._att_reag_beacon_registry: Dict[str, AttendanceReportAggregatorBeaconSignalRecord] = {}
        self._att_reag_beacon_audit: List[str] = []

    def upsert_beacon_signal_reag(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceReportAggregatorBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in report_aggregator."""
        att_reag_beacon_rec = AttendanceReportAggregatorBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_reag_stage=stage,
            checkin_latency_reag=float(value),
        )
        self._att_reag_beacon_registry[rec_id] = att_reag_beacon_rec
        self._att_reag_beacon_audit.append(f"ATT:reag:BeaconSignal:{rec_id}={value:.2f}")
        return att_reag_beacon_rec

    def quantiles_beacon_signal_band(self, att_reag_beacon_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BeaconSignal checkin_latency."""
        if not att_reag_beacon_values:
            return {"entity": "BeaconSignal", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_reag_beacon_sorted = sorted(round(v * self.ATT_BEACON_SIGNAL_FACTOR + 0.9, 4) for v in att_reag_beacon_values)
        att_reag_beacon_k = len(att_reag_beacon_sorted) - 1
        att_reag_beacon_p25 = att_reag_beacon_sorted[int(0.25 * att_reag_beacon_k)]
        att_reag_beacon_p50 = att_reag_beacon_sorted[int(0.50 * att_reag_beacon_k)]
        att_reag_beacon_p90 = att_reag_beacon_sorted[int(0.90 * att_reag_beacon_k)]
        return {
            "entity": "BeaconSignal",
            "metric": "checkin_latency",
            "p25": att_reag_beacon_p25,
            "p50": att_reag_beacon_p50,
            "p90": att_reag_beacon_p90,
        }

    def filter_beacon_signal_above_reag(self, min_checkin_latency: float = 20.5) -> List[AttendanceReportAggregatorBeaconSignalRecord]:
        """Return BeaconSignal records in report_aggregator where checkin_latency_reag >= threshold."""
        return [r for r in self._att_reag_beacon_registry.values() if r.checkin_latency_reag >= min_checkin_latency]

    def export_beacon_signal_snapshot_reag(self) -> str:
        """Serialize BeaconSignal report_aggregator registry state as JSON snapshot."""
        att_reag_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_reag_stage,
                "checkin_latency": r.checkin_latency_reag,
                "score": r.compute_beacon_signal_score_reag(),
            }
            for r in self._att_reag_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "report_aggregator", "entity": "BeaconSignal", "rows": att_reag_beacon_rows}, indent=2)

@dataclass
class AttendanceReportAggregatorLeavePetitionRecord:
    """Analytical Report Aggregator record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_reag_stage: str = "EXCUSED"
    absence_streak_reag: float = 5.3
    att_reag_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "reag", "leave_petition"])
    att_reag_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_reag(self, weight: float = 1.19) -> float:
        """Evaluate reag weighted absence_streak score for LeavePetition."""
        att_reag_leave__raw = (self.absence_streak_reag * weight) + 2.3
        att_reag_leave__clamped = max(3.0, min(113.0, att_reag_leave__raw))
        return round(att_reag_leave__clamped, 4)

    def validate_leave_petition_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition report_aggregator invariants and absence_streak bounds [3.0, 113.0]."""
        att_reag_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_reag_leave__issues.append("ATT-reag-03: missing leave_petition_id")
        if self.absence_streak_reag < 3.0 or self.absence_streak_reag > 113.0:
            att_reag_leave__issues.append(f"ATT-reag-03: absence_streak={self.absence_streak_reag} outside [3.0, 113.0]")
        if self.attendance_reag_stage not in ATT_REPORT_AGGREGATOR_STATES:
            att_reag_leave__issues.append(f"ATT-reag-03: invalid stage {self.attendance_reag_stage}")
        return len(att_reag_leave__issues) == 0, att_reag_leave__issues


class AttendanceReportAggregatorLeavePetitionProcessor:
    """Analytical Report Aggregator processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 113
    ATT_LEAVE_PETITION_FACTOR = 1.19

    def __init__(self):
        self._att_reag_leave__registry: Dict[str, AttendanceReportAggregatorLeavePetitionRecord] = {}
        self._att_reag_leave__audit: List[str] = []

    def upsert_leave_petition_reag(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceReportAggregatorLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in report_aggregator."""
        att_reag_leave__rec = AttendanceReportAggregatorLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_reag_stage=stage,
            absence_streak_reag=float(value),
        )
        self._att_reag_leave__registry[rec_id] = att_reag_leave__rec
        self._att_reag_leave__audit.append(f"ATT:reag:LeavePetition:{rec_id}={value:.2f}")
        return att_reag_leave__rec

    def audit_leave_petition_drift(self, att_reag_leave__obs: List[float]) -> Dict[str, Any]:
        """Evaluate LeavePetition threshold drift and integrity digest."""
        att_reag_leave__breaches = [x for x in att_reag_leave__obs if x < 3.0 or x > 113.0]
        att_reag_leave__digest_src = f"ATT:reag:LeavePetition:{len(att_reag_leave__obs)}:{len(att_reag_leave__breaches)}"
        att_reag_leave__digest = hashlib.sha256(att_reag_leave__digest_src.encode("utf-8")).hexdigest()[:16]
        att_reag_leave__ratio = round(len(att_reag_leave__breaches) / float(len(att_reag_leave__obs)), 4) if att_reag_leave__obs else 0.0
        return {
            "entity": "LeavePetition",
            "total": len(att_reag_leave__obs),
            "breaches": len(att_reag_leave__breaches),
            "breach_ratio": att_reag_leave__ratio,
            "digest": att_reag_leave__digest,
        }

    def filter_leave_petition_above_reag(self, min_absence_streak: float = 10.0) -> List[AttendanceReportAggregatorLeavePetitionRecord]:
        """Return LeavePetition records in report_aggregator where absence_streak_reag >= threshold."""
        return [r for r in self._att_reag_leave__registry.values() if r.absence_streak_reag >= min_absence_streak]

    def export_leave_petition_snapshot_reag(self) -> str:
        """Serialize LeavePetition report_aggregator registry state as JSON snapshot."""
        att_reag_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_reag_stage,
                "absence_streak": r.absence_streak_reag,
                "score": r.compute_leave_petition_score_reag(),
            }
            for r in self._att_reag_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "report_aggregator", "entity": "LeavePetition", "rows": att_reag_leave__rows}, indent=2)

@dataclass
class AttendanceReportAggregatorRollCallSheetRecord:
    """Analytical Report Aggregator record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_reag_stage: str = "CLOSED"
    qr_entropy_reag: float = 17.7
    att_reag_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "reag", "roll_call_sheet"])
    att_reag_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_reag(self, weight: float = 1.36) -> float:
        """Evaluate reag weighted qr_entropy score for RollCallSheet."""
        att_reag_roll_c_raw = (self.qr_entropy_reag * weight) + 3.7
        att_reag_roll_c_clamped = max(14.0, min(142.0, att_reag_roll_c_raw))
        return round(att_reag_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet report_aggregator invariants and qr_entropy bounds [14.0, 142.0]."""
        att_reag_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_reag_roll_c_issues.append("ATT-reag-04: missing roll_call_sheet_id")
        if self.qr_entropy_reag < 14.0 or self.qr_entropy_reag > 142.0:
            att_reag_roll_c_issues.append(f"ATT-reag-04: qr_entropy={self.qr_entropy_reag} outside [14.0, 142.0]")
        if self.attendance_reag_stage not in ATT_REPORT_AGGREGATOR_STATES:
            att_reag_roll_c_issues.append(f"ATT-reag-04: invalid stage {self.attendance_reag_stage}")
        return len(att_reag_roll_c_issues) == 0, att_reag_roll_c_issues


class AttendanceReportAggregatorRollCallSheetProcessor:
    """Analytical Report Aggregator processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 142
    ATT_ROLL_CALL_SHEET_FACTOR = 1.36

    def __init__(self):
        self._att_reag_roll_c_registry: Dict[str, AttendanceReportAggregatorRollCallSheetRecord] = {}
        self._att_reag_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_reag(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceReportAggregatorRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in report_aggregator."""
        att_reag_roll_c_rec = AttendanceReportAggregatorRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_reag_stage=stage,
            qr_entropy_reag=float(value),
        )
        self._att_reag_roll_c_registry[rec_id] = att_reag_roll_c_rec
        self._att_reag_roll_c_audit.append(f"ATT:reag:RollCallSheet:{rec_id}={value:.2f}")
        return att_reag_roll_c_rec

    def entropy_roll_call_sheet_buckets(self, att_reag_roll_c_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for RollCallSheet."""
        if not att_reag_roll_c_points:
            return {"entity": "RollCallSheet", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        att_reag_roll_c_lo, att_reag_roll_c_hi = min(att_reag_roll_c_points), max(att_reag_roll_c_points)
        att_reag_roll_c_span = (att_reag_roll_c_hi - att_reag_roll_c_lo) or 1.0
        att_reag_roll_c_hist = [0] * bins
        for att_reag_roll_c_p in att_reag_roll_c_points:
            att_reag_roll_c_bi = min(bins - 1, int(((att_reag_roll_c_p - att_reag_roll_c_lo) / att_reag_roll_c_span) * bins))
            att_reag_roll_c_hist[att_reag_roll_c_bi] += 1
        att_reag_roll_c_tot = float(len(att_reag_roll_c_points))
        att_reag_roll_c_ent = -sum((c / att_reag_roll_c_tot) * math.log2(c / att_reag_roll_c_tot) for c in att_reag_roll_c_hist if c > 0)
        return {
            "entity": "RollCallSheet",
            "bins": att_reag_roll_c_hist,
            "entropy": round(att_reag_roll_c_ent, 4),
        }

    def filter_roll_call_sheet_above_reag(self, min_qr_entropy: float = 24.5) -> List[AttendanceReportAggregatorRollCallSheetRecord]:
        """Return RollCallSheet records in report_aggregator where qr_entropy_reag >= threshold."""
        return [r for r in self._att_reag_roll_c_registry.values() if r.qr_entropy_reag >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_reag(self) -> str:
        """Serialize RollCallSheet report_aggregator registry state as JSON snapshot."""
        att_reag_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_reag_stage,
                "qr_entropy": r.qr_entropy_reag,
                "score": r.compute_roll_call_sheet_score_reag(),
            }
            for r in self._att_reag_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "report_aggregator", "entity": "RollCallSheet", "rows": att_reag_roll_c_rows}, indent=2)

@dataclass
class AttendanceReportAggregatorPresenceAnomalyRecord:
    """Analytical Report Aggregator record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_reag_stage: str = "OPENED"
    presence_rate_reag: float = 25.4
    att_reag_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "reag", "presence_anomaly"])
    att_reag_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_reag(self, weight: float = 1.53) -> float:
        """Evaluate reag weighted presence_rate score for PresenceAnomaly."""
        att_reag_presen_raw = (self.presence_rate_reag * weight) + 0.4
        att_reag_presen_clamped = max(25.0, min(171.0, att_reag_presen_raw))
        return round(att_reag_presen_clamped, 4)

    def validate_presence_anomaly_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly report_aggregator invariants and presence_rate bounds [25.0, 171.0]."""
        att_reag_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_reag_presen_issues.append("ATT-reag-05: missing presence_anomaly_id")
        if self.presence_rate_reag < 25.0 or self.presence_rate_reag > 171.0:
            att_reag_presen_issues.append(f"ATT-reag-05: presence_rate={self.presence_rate_reag} outside [25.0, 171.0]")
        if self.attendance_reag_stage not in ATT_REPORT_AGGREGATOR_STATES:
            att_reag_presen_issues.append(f"ATT-reag-05: invalid stage {self.attendance_reag_stage}")
        return len(att_reag_presen_issues) == 0, att_reag_presen_issues


class AttendanceReportAggregatorPresenceAnomalyProcessor:
    """Analytical Report Aggregator processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 171
    ATT_PRESENCE_ANOMALY_FACTOR = 1.53

    def __init__(self):
        self._att_reag_presen_registry: Dict[str, AttendanceReportAggregatorPresenceAnomalyRecord] = {}
        self._att_reag_presen_audit: List[str] = []

    def upsert_presence_anomaly_reag(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceReportAggregatorPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in report_aggregator."""
        att_reag_presen_rec = AttendanceReportAggregatorPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_reag_stage=stage,
            presence_rate_reag=float(value),
        )
        self._att_reag_presen_registry[rec_id] = att_reag_presen_rec
        self._att_reag_presen_audit.append(f"ATT:reag:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_reag_presen_rec

    def evaluate_presence_anomaly_cohort(self, att_reag_presen_samples: List[float]) -> Dict[str, Any]:
        """Compute PresenceAnomaly cohort dispersion and z-score outlier count."""
        if not att_reag_presen_samples:
            return {"entity": "PresenceAnomaly", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        att_reag_presen_scaled = [round((v * self.ATT_PRESENCE_ANOMALY_FACTOR) + 0.4, 4) for v in att_reag_presen_samples]
        att_reag_presen_n = len(att_reag_presen_scaled)
        att_reag_presen_mean = sum(att_reag_presen_scaled) / float(att_reag_presen_n)
        att_reag_presen_var = sum((x - att_reag_presen_mean) ** 2 for x in att_reag_presen_scaled) / float(att_reag_presen_n)
        att_reag_presen_std = math.sqrt(att_reag_presen_var) or 1e-6
        att_reag_presen_outliers = sum(1 for x in att_reag_presen_scaled if abs(x - att_reag_presen_mean) > 2.0 * att_reag_presen_std)
        return {
            "entity": "PresenceAnomaly",
            "metric": "presence_rate",
            "count": att_reag_presen_n,
            "mean": round(att_reag_presen_mean, 4),
            "std_dev": round(att_reag_presen_std, 4),
            "outliers": att_reag_presen_outliers,
        }

    def filter_presence_anomaly_above_reag(self, min_presence_rate: float = 39.0) -> List[AttendanceReportAggregatorPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in report_aggregator where presence_rate_reag >= threshold."""
        return [r for r in self._att_reag_presen_registry.values() if r.presence_rate_reag >= min_presence_rate]

    def export_presence_anomaly_snapshot_reag(self) -> str:
        """Serialize PresenceAnomaly report_aggregator registry state as JSON snapshot."""
        att_reag_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_reag_stage,
                "presence_rate": r.presence_rate_reag,
                "score": r.compute_presence_anomaly_score_reag(),
            }
            for r in self._att_reag_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "report_aggregator", "entity": "PresenceAnomaly", "rows": att_reag_presen_rows}, indent=2)

@dataclass
class AttendanceReportAggregatorSessionWindowRecord:
    """Analytical Report Aggregator record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_reag_stage: str = "VERIFIED"
    checkin_latency_reag: float = 12.8
    att_reag_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "reag", "session_window"])
    att_reag_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_reag(self, weight: float = 1.7) -> float:
        """Evaluate reag weighted checkin_latency score for SessionWindow."""
        att_reag_sessio_raw = (self.checkin_latency_reag * weight) + 1.8
        att_reag_sessio_clamped = max(11.0, min(50.0, att_reag_sessio_raw))
        return round(att_reag_sessio_clamped, 4)

    def validate_session_window_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow report_aggregator invariants and checkin_latency bounds [11.0, 50.0]."""
        att_reag_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_reag_sessio_issues.append("ATT-reag-06: missing session_window_id")
        if self.checkin_latency_reag < 11.0 or self.checkin_latency_reag > 50.0:
            att_reag_sessio_issues.append(f"ATT-reag-06: checkin_latency={self.checkin_latency_reag} outside [11.0, 50.0]")
        if self.attendance_reag_stage not in ATT_REPORT_AGGREGATOR_STATES:
            att_reag_sessio_issues.append(f"ATT-reag-06: invalid stage {self.attendance_reag_stage}")
        return len(att_reag_sessio_issues) == 0, att_reag_sessio_issues


class AttendanceReportAggregatorSessionWindowProcessor:
    """Analytical Report Aggregator processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 50
    ATT_SESSION_WINDOW_FACTOR = 1.7

    def __init__(self):
        self._att_reag_sessio_registry: Dict[str, AttendanceReportAggregatorSessionWindowRecord] = {}
        self._att_reag_sessio_audit: List[str] = []

    def upsert_session_window_reag(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceReportAggregatorSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in report_aggregator."""
        att_reag_sessio_rec = AttendanceReportAggregatorSessionWindowRecord(
            session_window_id=rec_id,
            attendance_reag_stage=stage,
            checkin_latency_reag=float(value),
        )
        self._att_reag_sessio_registry[rec_id] = att_reag_sessio_rec
        self._att_reag_sessio_audit.append(f"ATT:reag:SessionWindow:{rec_id}={value:.2f}")
        return att_reag_sessio_rec

    def smooth_session_window_series(self, att_reag_sessio_series: List[float], alpha: float = 0.55) -> Dict[str, Any]:
        """Apply exponential smoothing over SessionWindow checkin_latency time series."""
        if not att_reag_sessio_series:
            return {"entity": "SessionWindow", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        att_reag_sessio_ema = att_reag_sessio_series[0] * self.ATT_SESSION_WINDOW_FACTOR
        att_reag_sessio_prev = att_reag_sessio_ema
        for att_reag_sessio_pt in att_reag_sessio_series[1:]:
            att_reag_sessio_prev = att_reag_sessio_ema
            att_reag_sessio_adj = (att_reag_sessio_pt * self.ATT_SESSION_WINDOW_FACTOR) + 1.8
            att_reag_sessio_ema = (alpha * att_reag_sessio_adj) + ((1.0 - alpha) * att_reag_sessio_ema)
        return {
            "entity": "SessionWindow",
            "metric": "checkin_latency",
            "ema": round(att_reag_sessio_ema, 4),
            "slope": round(att_reag_sessio_ema - att_reag_sessio_prev, 4),
        }

    def filter_session_window_above_reag(self, min_checkin_latency: float = 28.5) -> List[AttendanceReportAggregatorSessionWindowRecord]:
        """Return SessionWindow records in report_aggregator where checkin_latency_reag >= threshold."""
        return [r for r in self._att_reag_sessio_registry.values() if r.checkin_latency_reag >= min_checkin_latency]

    def export_session_window_snapshot_reag(self) -> str:
        """Serialize SessionWindow report_aggregator registry state as JSON snapshot."""
        att_reag_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_reag_stage,
                "checkin_latency": r.checkin_latency_reag,
                "score": r.compute_session_window_score_reag(),
            }
            for r in self._att_reag_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "report_aggregator", "entity": "SessionWindow", "rows": att_reag_sessio_rows}, indent=2)
