"""Enterprise LMS Attendance: Performance Telemetry Collector.

Domain Code: ATT | Module: attendance.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_TELEMETRY_COLLECTOR_VERSION = "2.6.7"
ATT_TELEMETRY_COLLECTOR_SEED = 197
ATT_TELEMETRY_COLLECTOR_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_TELEMETRY_COLLECTOR_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceTelemetryCollectorDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.72
    checkin_latency: float = 1.85
    absence_streak: float = 27.0
    qr_entropy: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_telemetry_collector_197"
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

class AttendanceTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Attendance (ATT)."""

    def __init__(self, window_limit: int = 397):
        self.window_limit = window_limit
        self._attendance_samples: Dict[str, List[float]] = defaultdict(list)
        self._attendance_counters: Dict[str, int] = defaultdict(int)

    def record_checkin_token_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._attendance_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._attendance_counters[operation] += 1

    def percentiles_beacon_signal(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for BeaconSignal."""
        vals = sorted(self._attendance_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class AttendanceTelemetryCollectorCheckinTokenRecord:
    """Performance Telemetry Collector record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_teco_stage: str = "OPENED"
    presence_rate_teco: float = 25.7
    att_teco_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "teco", "checkin_token"])
    att_teco_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_teco(self, weight: float = 1.27) -> float:
        """Evaluate teco weighted presence_rate score for CheckinToken."""
        att_teco_checki_raw = (self.presence_rate_teco * weight) + 2.7
        att_teco_checki_clamped = max(23.0, min(97.0, att_teco_checki_raw))
        return round(att_teco_checki_clamped, 4)

    def validate_checkin_token_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken telemetry_collector invariants and presence_rate bounds [23.0, 97.0]."""
        att_teco_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_teco_checki_issues.append("ATT-teco-01: missing checkin_token_id")
        if self.presence_rate_teco < 23.0 or self.presence_rate_teco > 97.0:
            att_teco_checki_issues.append(f"ATT-teco-01: presence_rate={self.presence_rate_teco} outside [23.0, 97.0]")
        if self.attendance_teco_stage not in ATT_TELEMETRY_COLLECTOR_STATES:
            att_teco_checki_issues.append(f"ATT-teco-01: invalid stage {self.attendance_teco_stage}")
        return len(att_teco_checki_issues) == 0, att_teco_checki_issues


class AttendanceTelemetryCollectorCheckinTokenProcessor:
    """Performance Telemetry Collector processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 97
    ATT_CHECKIN_TOKEN_FACTOR = 1.27

    def __init__(self):
        self._att_teco_checki_registry: Dict[str, AttendanceTelemetryCollectorCheckinTokenRecord] = {}
        self._att_teco_checki_audit: List[str] = []

    def upsert_checkin_token_teco(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceTelemetryCollectorCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in telemetry_collector."""
        att_teco_checki_rec = AttendanceTelemetryCollectorCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_teco_stage=stage,
            presence_rate_teco=float(value),
        )
        self._att_teco_checki_registry[rec_id] = att_teco_checki_rec
        self._att_teco_checki_audit.append(f"ATT:teco:CheckinToken:{rec_id}={value:.2f}")
        return att_teco_checki_rec

    def quantiles_checkin_token_band(self, att_teco_checki_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CheckinToken presence_rate."""
        if not att_teco_checki_values:
            return {"entity": "CheckinToken", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_teco_checki_sorted = sorted(round(v * self.ATT_CHECKIN_TOKEN_FACTOR + 2.7, 4) for v in att_teco_checki_values)
        att_teco_checki_k = len(att_teco_checki_sorted) - 1
        att_teco_checki_p25 = att_teco_checki_sorted[int(0.25 * att_teco_checki_k)]
        att_teco_checki_p50 = att_teco_checki_sorted[int(0.50 * att_teco_checki_k)]
        att_teco_checki_p90 = att_teco_checki_sorted[int(0.90 * att_teco_checki_k)]
        return {
            "entity": "CheckinToken",
            "metric": "presence_rate",
            "p25": att_teco_checki_p25,
            "p50": att_teco_checki_p50,
            "p90": att_teco_checki_p90,
        }

    def filter_checkin_token_above_teco(self, min_presence_rate: float = 23.0) -> List[AttendanceTelemetryCollectorCheckinTokenRecord]:
        """Return CheckinToken records in telemetry_collector where presence_rate_teco >= threshold."""
        return [r for r in self._att_teco_checki_registry.values() if r.presence_rate_teco >= min_presence_rate]

    def export_checkin_token_snapshot_teco(self) -> str:
        """Serialize CheckinToken telemetry_collector registry state as JSON snapshot."""
        att_teco_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_teco_stage,
                "presence_rate": r.presence_rate_teco,
                "score": r.compute_checkin_token_score_teco(),
            }
            for r in self._att_teco_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "telemetry_collector", "entity": "CheckinToken", "rows": att_teco_checki_rows}, indent=2)

@dataclass
class AttendanceTelemetryCollectorBeaconSignalRecord:
    """Performance Telemetry Collector record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_teco_stage: str = "VERIFIED"
    checkin_latency_teco: float = 12.6
    att_teco_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "teco", "beacon_signal"])
    att_teco_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_teco(self, weight: float = 1.44) -> float:
        """Evaluate teco weighted checkin_latency score for BeaconSignal."""
        att_teco_beacon_raw = (self.checkin_latency_teco * weight) + 3.6
        att_teco_beacon_clamped = max(9.0, min(126.0, att_teco_beacon_raw))
        return round(att_teco_beacon_clamped, 4)

    def validate_beacon_signal_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal telemetry_collector invariants and checkin_latency bounds [9.0, 126.0]."""
        att_teco_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_teco_beacon_issues.append("ATT-teco-02: missing beacon_signal_id")
        if self.checkin_latency_teco < 9.0 or self.checkin_latency_teco > 126.0:
            att_teco_beacon_issues.append(f"ATT-teco-02: checkin_latency={self.checkin_latency_teco} outside [9.0, 126.0]")
        if self.attendance_teco_stage not in ATT_TELEMETRY_COLLECTOR_STATES:
            att_teco_beacon_issues.append(f"ATT-teco-02: invalid stage {self.attendance_teco_stage}")
        return len(att_teco_beacon_issues) == 0, att_teco_beacon_issues


class AttendanceTelemetryCollectorBeaconSignalProcessor:
    """Performance Telemetry Collector processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 126
    ATT_BEACON_SIGNAL_FACTOR = 1.44

    def __init__(self):
        self._att_teco_beacon_registry: Dict[str, AttendanceTelemetryCollectorBeaconSignalRecord] = {}
        self._att_teco_beacon_audit: List[str] = []

    def upsert_beacon_signal_teco(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceTelemetryCollectorBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in telemetry_collector."""
        att_teco_beacon_rec = AttendanceTelemetryCollectorBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_teco_stage=stage,
            checkin_latency_teco=float(value),
        )
        self._att_teco_beacon_registry[rec_id] = att_teco_beacon_rec
        self._att_teco_beacon_audit.append(f"ATT:teco:BeaconSignal:{rec_id}={value:.2f}")
        return att_teco_beacon_rec

    def audit_beacon_signal_drift(self, att_teco_beacon_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BeaconSignal threshold drift and integrity digest."""
        att_teco_beacon_breaches = [x for x in att_teco_beacon_obs if x < 9.0 or x > 126.0]
        att_teco_beacon_digest_src = f"ATT:teco:BeaconSignal:{len(att_teco_beacon_obs)}:{len(att_teco_beacon_breaches)}"
        att_teco_beacon_digest = hashlib.sha256(att_teco_beacon_digest_src.encode("utf-8")).hexdigest()[:16]
        att_teco_beacon_ratio = round(len(att_teco_beacon_breaches) / float(len(att_teco_beacon_obs)), 4) if att_teco_beacon_obs else 0.0
        return {
            "entity": "BeaconSignal",
            "total": len(att_teco_beacon_obs),
            "breaches": len(att_teco_beacon_breaches),
            "breach_ratio": att_teco_beacon_ratio,
            "digest": att_teco_beacon_digest,
        }

    def filter_beacon_signal_above_teco(self, min_checkin_latency: float = 12.5) -> List[AttendanceTelemetryCollectorBeaconSignalRecord]:
        """Return BeaconSignal records in telemetry_collector where checkin_latency_teco >= threshold."""
        return [r for r in self._att_teco_beacon_registry.values() if r.checkin_latency_teco >= min_checkin_latency]

    def export_beacon_signal_snapshot_teco(self) -> str:
        """Serialize BeaconSignal telemetry_collector registry state as JSON snapshot."""
        att_teco_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_teco_stage,
                "checkin_latency": r.checkin_latency_teco,
                "score": r.compute_beacon_signal_score_teco(),
            }
            for r in self._att_teco_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "telemetry_collector", "entity": "BeaconSignal", "rows": att_teco_beacon_rows}, indent=2)

@dataclass
class AttendanceTelemetryCollectorLeavePetitionRecord:
    """Performance Telemetry Collector record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_teco_stage: str = "EXCUSED"
    absence_streak_teco: float = 24.5
    att_teco_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "teco", "leave_petition"])
    att_teco_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_teco(self, weight: float = 1.61) -> float:
        """Evaluate teco weighted absence_streak score for LeavePetition."""
        att_teco_leave__raw = (self.absence_streak_teco * weight) + 4.5
        att_teco_leave__clamped = max(20.0, min(155.0, att_teco_leave__raw))
        return round(att_teco_leave__clamped, 4)

    def validate_leave_petition_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition telemetry_collector invariants and absence_streak bounds [20.0, 155.0]."""
        att_teco_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_teco_leave__issues.append("ATT-teco-03: missing leave_petition_id")
        if self.absence_streak_teco < 20.0 or self.absence_streak_teco > 155.0:
            att_teco_leave__issues.append(f"ATT-teco-03: absence_streak={self.absence_streak_teco} outside [20.0, 155.0]")
        if self.attendance_teco_stage not in ATT_TELEMETRY_COLLECTOR_STATES:
            att_teco_leave__issues.append(f"ATT-teco-03: invalid stage {self.attendance_teco_stage}")
        return len(att_teco_leave__issues) == 0, att_teco_leave__issues


class AttendanceTelemetryCollectorLeavePetitionProcessor:
    """Performance Telemetry Collector processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 155
    ATT_LEAVE_PETITION_FACTOR = 1.61

    def __init__(self):
        self._att_teco_leave__registry: Dict[str, AttendanceTelemetryCollectorLeavePetitionRecord] = {}
        self._att_teco_leave__audit: List[str] = []

    def upsert_leave_petition_teco(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceTelemetryCollectorLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in telemetry_collector."""
        att_teco_leave__rec = AttendanceTelemetryCollectorLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_teco_stage=stage,
            absence_streak_teco=float(value),
        )
        self._att_teco_leave__registry[rec_id] = att_teco_leave__rec
        self._att_teco_leave__audit.append(f"ATT:teco:LeavePetition:{rec_id}={value:.2f}")
        return att_teco_leave__rec

    def entropy_leave_petition_buckets(self, att_teco_leave__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for LeavePetition."""
        if not att_teco_leave__points:
            return {"entity": "LeavePetition", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        att_teco_leave__lo, att_teco_leave__hi = min(att_teco_leave__points), max(att_teco_leave__points)
        att_teco_leave__span = (att_teco_leave__hi - att_teco_leave__lo) or 1.0
        att_teco_leave__hist = [0] * bins
        for att_teco_leave__p in att_teco_leave__points:
            att_teco_leave__bi = min(bins - 1, int(((att_teco_leave__p - att_teco_leave__lo) / att_teco_leave__span) * bins))
            att_teco_leave__hist[att_teco_leave__bi] += 1
        att_teco_leave__tot = float(len(att_teco_leave__points))
        att_teco_leave__ent = -sum((c / att_teco_leave__tot) * math.log2(c / att_teco_leave__tot) for c in att_teco_leave__hist if c > 0)
        return {
            "entity": "LeavePetition",
            "bins": att_teco_leave__hist,
            "entropy": round(att_teco_leave__ent, 4),
        }

    def filter_leave_petition_above_teco(self, min_absence_streak: float = 27.0) -> List[AttendanceTelemetryCollectorLeavePetitionRecord]:
        """Return LeavePetition records in telemetry_collector where absence_streak_teco >= threshold."""
        return [r for r in self._att_teco_leave__registry.values() if r.absence_streak_teco >= min_absence_streak]

    def export_leave_petition_snapshot_teco(self) -> str:
        """Serialize LeavePetition telemetry_collector registry state as JSON snapshot."""
        att_teco_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_teco_stage,
                "absence_streak": r.absence_streak_teco,
                "score": r.compute_leave_petition_score_teco(),
            }
            for r in self._att_teco_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "telemetry_collector", "entity": "LeavePetition", "rows": att_teco_leave__rows}, indent=2)

@dataclass
class AttendanceTelemetryCollectorRollCallSheetRecord:
    """Performance Telemetry Collector record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_teco_stage: str = "CLOSED"
    qr_entropy_teco: float = 6.7
    att_teco_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "teco", "roll_call_sheet"])
    att_teco_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_teco(self, weight: float = 1.78) -> float:
        """Evaluate teco weighted qr_entropy score for RollCallSheet."""
        att_teco_roll_c_raw = (self.qr_entropy_teco * weight) + 0.7
        att_teco_roll_c_clamped = max(6.0, min(184.0, att_teco_roll_c_raw))
        return round(att_teco_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet telemetry_collector invariants and qr_entropy bounds [6.0, 184.0]."""
        att_teco_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_teco_roll_c_issues.append("ATT-teco-04: missing roll_call_sheet_id")
        if self.qr_entropy_teco < 6.0 or self.qr_entropy_teco > 184.0:
            att_teco_roll_c_issues.append(f"ATT-teco-04: qr_entropy={self.qr_entropy_teco} outside [6.0, 184.0]")
        if self.attendance_teco_stage not in ATT_TELEMETRY_COLLECTOR_STATES:
            att_teco_roll_c_issues.append(f"ATT-teco-04: invalid stage {self.attendance_teco_stage}")
        return len(att_teco_roll_c_issues) == 0, att_teco_roll_c_issues


class AttendanceTelemetryCollectorRollCallSheetProcessor:
    """Performance Telemetry Collector processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 184
    ATT_ROLL_CALL_SHEET_FACTOR = 1.78

    def __init__(self):
        self._att_teco_roll_c_registry: Dict[str, AttendanceTelemetryCollectorRollCallSheetRecord] = {}
        self._att_teco_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_teco(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceTelemetryCollectorRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in telemetry_collector."""
        att_teco_roll_c_rec = AttendanceTelemetryCollectorRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_teco_stage=stage,
            qr_entropy_teco=float(value),
        )
        self._att_teco_roll_c_registry[rec_id] = att_teco_roll_c_rec
        self._att_teco_roll_c_audit.append(f"ATT:teco:RollCallSheet:{rec_id}={value:.2f}")
        return att_teco_roll_c_rec

    def evaluate_roll_call_sheet_cohort(self, att_teco_roll_c_samples: List[float]) -> Dict[str, Any]:
        """Compute RollCallSheet cohort dispersion and z-score outlier count."""
        if not att_teco_roll_c_samples:
            return {"entity": "RollCallSheet", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        att_teco_roll_c_scaled = [round((v * self.ATT_ROLL_CALL_SHEET_FACTOR) + 0.7, 4) for v in att_teco_roll_c_samples]
        att_teco_roll_c_n = len(att_teco_roll_c_scaled)
        att_teco_roll_c_mean = sum(att_teco_roll_c_scaled) / float(att_teco_roll_c_n)
        att_teco_roll_c_var = sum((x - att_teco_roll_c_mean) ** 2 for x in att_teco_roll_c_scaled) / float(att_teco_roll_c_n)
        att_teco_roll_c_std = math.sqrt(att_teco_roll_c_var) or 1e-6
        att_teco_roll_c_outliers = sum(1 for x in att_teco_roll_c_scaled if abs(x - att_teco_roll_c_mean) > 2.0 * att_teco_roll_c_std)
        return {
            "entity": "RollCallSheet",
            "metric": "qr_entropy",
            "count": att_teco_roll_c_n,
            "mean": round(att_teco_roll_c_mean, 4),
            "std_dev": round(att_teco_roll_c_std, 4),
            "outliers": att_teco_roll_c_outliers,
        }

    def filter_roll_call_sheet_above_teco(self, min_qr_entropy: float = 16.5) -> List[AttendanceTelemetryCollectorRollCallSheetRecord]:
        """Return RollCallSheet records in telemetry_collector where qr_entropy_teco >= threshold."""
        return [r for r in self._att_teco_roll_c_registry.values() if r.qr_entropy_teco >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_teco(self) -> str:
        """Serialize RollCallSheet telemetry_collector registry state as JSON snapshot."""
        att_teco_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_teco_stage,
                "qr_entropy": r.qr_entropy_teco,
                "score": r.compute_roll_call_sheet_score_teco(),
            }
            for r in self._att_teco_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "telemetry_collector", "entity": "RollCallSheet", "rows": att_teco_roll_c_rows}, indent=2)

@dataclass
class AttendanceTelemetryCollectorPresenceAnomalyRecord:
    """Performance Telemetry Collector record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_teco_stage: str = "OPENED"
    presence_rate_teco: float = 18.6
    att_teco_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "teco", "presence_anomaly"])
    att_teco_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_teco(self, weight: float = 1.1) -> float:
        """Evaluate teco weighted presence_rate score for PresenceAnomaly."""
        att_teco_presen_raw = (self.presence_rate_teco * weight) + 1.6
        att_teco_presen_clamped = max(17.0, min(63.0, att_teco_presen_raw))
        return round(att_teco_presen_clamped, 4)

    def validate_presence_anomaly_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly telemetry_collector invariants and presence_rate bounds [17.0, 63.0]."""
        att_teco_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_teco_presen_issues.append("ATT-teco-05: missing presence_anomaly_id")
        if self.presence_rate_teco < 17.0 or self.presence_rate_teco > 63.0:
            att_teco_presen_issues.append(f"ATT-teco-05: presence_rate={self.presence_rate_teco} outside [17.0, 63.0]")
        if self.attendance_teco_stage not in ATT_TELEMETRY_COLLECTOR_STATES:
            att_teco_presen_issues.append(f"ATT-teco-05: invalid stage {self.attendance_teco_stage}")
        return len(att_teco_presen_issues) == 0, att_teco_presen_issues


class AttendanceTelemetryCollectorPresenceAnomalyProcessor:
    """Performance Telemetry Collector processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 63
    ATT_PRESENCE_ANOMALY_FACTOR = 1.1

    def __init__(self):
        self._att_teco_presen_registry: Dict[str, AttendanceTelemetryCollectorPresenceAnomalyRecord] = {}
        self._att_teco_presen_audit: List[str] = []

    def upsert_presence_anomaly_teco(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceTelemetryCollectorPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in telemetry_collector."""
        att_teco_presen_rec = AttendanceTelemetryCollectorPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_teco_stage=stage,
            presence_rate_teco=float(value),
        )
        self._att_teco_presen_registry[rec_id] = att_teco_presen_rec
        self._att_teco_presen_audit.append(f"ATT:teco:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_teco_presen_rec

    def smooth_presence_anomaly_series(self, att_teco_presen_series: List[float], alpha: float = 0.36) -> Dict[str, Any]:
        """Apply exponential smoothing over PresenceAnomaly presence_rate time series."""
        if not att_teco_presen_series:
            return {"entity": "PresenceAnomaly", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        att_teco_presen_ema = att_teco_presen_series[0] * self.ATT_PRESENCE_ANOMALY_FACTOR
        att_teco_presen_prev = att_teco_presen_ema
        for att_teco_presen_pt in att_teco_presen_series[1:]:
            att_teco_presen_prev = att_teco_presen_ema
            att_teco_presen_adj = (att_teco_presen_pt * self.ATT_PRESENCE_ANOMALY_FACTOR) + 1.6
            att_teco_presen_ema = (alpha * att_teco_presen_adj) + ((1.0 - alpha) * att_teco_presen_ema)
        return {
            "entity": "PresenceAnomaly",
            "metric": "presence_rate",
            "ema": round(att_teco_presen_ema, 4),
            "slope": round(att_teco_presen_ema - att_teco_presen_prev, 4),
        }

    def filter_presence_anomaly_above_teco(self, min_presence_rate: float = 31.0) -> List[AttendanceTelemetryCollectorPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in telemetry_collector where presence_rate_teco >= threshold."""
        return [r for r in self._att_teco_presen_registry.values() if r.presence_rate_teco >= min_presence_rate]

    def export_presence_anomaly_snapshot_teco(self) -> str:
        """Serialize PresenceAnomaly telemetry_collector registry state as JSON snapshot."""
        att_teco_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_teco_stage,
                "presence_rate": r.presence_rate_teco,
                "score": r.compute_presence_anomaly_score_teco(),
            }
            for r in self._att_teco_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "telemetry_collector", "entity": "PresenceAnomaly", "rows": att_teco_presen_rows}, indent=2)

@dataclass
class AttendanceTelemetryCollectorSessionWindowRecord:
    """Performance Telemetry Collector record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_teco_stage: str = "VERIFIED"
    checkin_latency_teco: float = 5.5
    att_teco_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "teco", "session_window"])
    att_teco_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_teco(self, weight: float = 1.27) -> float:
        """Evaluate teco weighted checkin_latency score for SessionWindow."""
        att_teco_sessio_raw = (self.checkin_latency_teco * weight) + 2.5
        att_teco_sessio_clamped = max(3.0, min(92.0, att_teco_sessio_raw))
        return round(att_teco_sessio_clamped, 4)

    def validate_session_window_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow telemetry_collector invariants and checkin_latency bounds [3.0, 92.0]."""
        att_teco_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_teco_sessio_issues.append("ATT-teco-06: missing session_window_id")
        if self.checkin_latency_teco < 3.0 or self.checkin_latency_teco > 92.0:
            att_teco_sessio_issues.append(f"ATT-teco-06: checkin_latency={self.checkin_latency_teco} outside [3.0, 92.0]")
        if self.attendance_teco_stage not in ATT_TELEMETRY_COLLECTOR_STATES:
            att_teco_sessio_issues.append(f"ATT-teco-06: invalid stage {self.attendance_teco_stage}")
        return len(att_teco_sessio_issues) == 0, att_teco_sessio_issues


class AttendanceTelemetryCollectorSessionWindowProcessor:
    """Performance Telemetry Collector processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 92
    ATT_SESSION_WINDOW_FACTOR = 1.27

    def __init__(self):
        self._att_teco_sessio_registry: Dict[str, AttendanceTelemetryCollectorSessionWindowRecord] = {}
        self._att_teco_sessio_audit: List[str] = []

    def upsert_session_window_teco(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceTelemetryCollectorSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in telemetry_collector."""
        att_teco_sessio_rec = AttendanceTelemetryCollectorSessionWindowRecord(
            session_window_id=rec_id,
            attendance_teco_stage=stage,
            checkin_latency_teco=float(value),
        )
        self._att_teco_sessio_registry[rec_id] = att_teco_sessio_rec
        self._att_teco_sessio_audit.append(f"ATT:teco:SessionWindow:{rec_id}={value:.2f}")
        return att_teco_sessio_rec

    def quantiles_session_window_band(self, att_teco_sessio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SessionWindow checkin_latency."""
        if not att_teco_sessio_values:
            return {"entity": "SessionWindow", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_teco_sessio_sorted = sorted(round(v * self.ATT_SESSION_WINDOW_FACTOR + 2.5, 4) for v in att_teco_sessio_values)
        att_teco_sessio_k = len(att_teco_sessio_sorted) - 1
        att_teco_sessio_p25 = att_teco_sessio_sorted[int(0.25 * att_teco_sessio_k)]
        att_teco_sessio_p50 = att_teco_sessio_sorted[int(0.50 * att_teco_sessio_k)]
        att_teco_sessio_p90 = att_teco_sessio_sorted[int(0.90 * att_teco_sessio_k)]
        return {
            "entity": "SessionWindow",
            "metric": "checkin_latency",
            "p25": att_teco_sessio_p25,
            "p50": att_teco_sessio_p50,
            "p90": att_teco_sessio_p90,
        }

    def filter_session_window_above_teco(self, min_checkin_latency: float = 20.5) -> List[AttendanceTelemetryCollectorSessionWindowRecord]:
        """Return SessionWindow records in telemetry_collector where checkin_latency_teco >= threshold."""
        return [r for r in self._att_teco_sessio_registry.values() if r.checkin_latency_teco >= min_checkin_latency]

    def export_session_window_snapshot_teco(self) -> str:
        """Serialize SessionWindow telemetry_collector registry state as JSON snapshot."""
        att_teco_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_teco_stage,
                "checkin_latency": r.checkin_latency_teco,
                "score": r.compute_session_window_score_teco(),
            }
            for r in self._att_teco_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "telemetry_collector", "entity": "SessionWindow", "rows": att_teco_sessio_rows}, indent=2)
