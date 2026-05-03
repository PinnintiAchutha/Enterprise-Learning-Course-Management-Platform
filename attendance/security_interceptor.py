"""Enterprise LMS Attendance: Security Boundary Interceptor.

Domain Code: ATT | Module: attendance.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_SECURITY_INTERCEPTOR_VERSION = "2.6.1"
ATT_SECURITY_INTERCEPTOR_SEED = 211
ATT_SECURITY_INTERCEPTOR_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_SECURITY_INTERCEPTOR_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceSecurityInterceptorDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.36
    checkin_latency: float = 1.05
    absence_streak: float = 41.0
    qr_entropy: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_security_interceptor_211"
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

class AttendanceSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Attendance (ATT)."""

    def __init__(self, capacity: float = 31.0, refill_per_sec: float = 3.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._attendance_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_checkin_token_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for CheckinToken actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._attendance_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._attendance_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._attendance_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_beacon_signal_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from BeaconSignal input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class AttendanceSecurityInterceptorCheckinTokenRecord:
    """Security Boundary Interceptor record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_sein_stage: str = "OPENED"
    presence_rate_sein: float = 14.2
    att_sein_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "sein", "checkin_token"])
    att_sein_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_sein(self, weight: float = 1.41) -> float:
        """Evaluate sein weighted presence_rate score for CheckinToken."""
        att_sein_checki_raw = (self.presence_rate_sein * weight) + 2.2
        att_sein_checki_clamped = max(12.0, min(111.0, att_sein_checki_raw))
        return round(att_sein_checki_clamped, 4)

    def validate_checkin_token_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken security_interceptor invariants and presence_rate bounds [12.0, 111.0]."""
        att_sein_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_sein_checki_issues.append("ATT-sein-01: missing checkin_token_id")
        if self.presence_rate_sein < 12.0 or self.presence_rate_sein > 111.0:
            att_sein_checki_issues.append(f"ATT-sein-01: presence_rate={self.presence_rate_sein} outside [12.0, 111.0]")
        if self.attendance_sein_stage not in ATT_SECURITY_INTERCEPTOR_STATES:
            att_sein_checki_issues.append(f"ATT-sein-01: invalid stage {self.attendance_sein_stage}")
        return len(att_sein_checki_issues) == 0, att_sein_checki_issues


class AttendanceSecurityInterceptorCheckinTokenProcessor:
    """Security Boundary Interceptor processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 111
    ATT_CHECKIN_TOKEN_FACTOR = 1.41

    def __init__(self):
        self._att_sein_checki_registry: Dict[str, AttendanceSecurityInterceptorCheckinTokenRecord] = {}
        self._att_sein_checki_audit: List[str] = []

    def upsert_checkin_token_sein(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceSecurityInterceptorCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in security_interceptor."""
        att_sein_checki_rec = AttendanceSecurityInterceptorCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_sein_stage=stage,
            presence_rate_sein=float(value),
        )
        self._att_sein_checki_registry[rec_id] = att_sein_checki_rec
        self._att_sein_checki_audit.append(f"ATT:sein:CheckinToken:{rec_id}={value:.2f}")
        return att_sein_checki_rec

    def entropy_checkin_token_buckets(self, att_sein_checki_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CheckinToken."""
        if not att_sein_checki_points:
            return {"entity": "CheckinToken", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        att_sein_checki_lo, att_sein_checki_hi = min(att_sein_checki_points), max(att_sein_checki_points)
        att_sein_checki_span = (att_sein_checki_hi - att_sein_checki_lo) or 1.0
        att_sein_checki_hist = [0] * bins
        for att_sein_checki_p in att_sein_checki_points:
            att_sein_checki_bi = min(bins - 1, int(((att_sein_checki_p - att_sein_checki_lo) / att_sein_checki_span) * bins))
            att_sein_checki_hist[att_sein_checki_bi] += 1
        att_sein_checki_tot = float(len(att_sein_checki_points))
        att_sein_checki_ent = -sum((c / att_sein_checki_tot) * math.log2(c / att_sein_checki_tot) for c in att_sein_checki_hist if c > 0)
        return {
            "entity": "CheckinToken",
            "bins": att_sein_checki_hist,
            "entropy": round(att_sein_checki_ent, 4),
        }

    def filter_checkin_token_above_sein(self, min_presence_rate: float = 12.0) -> List[AttendanceSecurityInterceptorCheckinTokenRecord]:
        """Return CheckinToken records in security_interceptor where presence_rate_sein >= threshold."""
        return [r for r in self._att_sein_checki_registry.values() if r.presence_rate_sein >= min_presence_rate]

    def export_checkin_token_snapshot_sein(self) -> str:
        """Serialize CheckinToken security_interceptor registry state as JSON snapshot."""
        att_sein_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_sein_stage,
                "presence_rate": r.presence_rate_sein,
                "score": r.compute_checkin_token_score_sein(),
            }
            for r in self._att_sein_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "security_interceptor", "entity": "CheckinToken", "rows": att_sein_checki_rows}, indent=2)

@dataclass
class AttendanceSecurityInterceptorBeaconSignalRecord:
    """Security Boundary Interceptor record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_sein_stage: str = "VERIFIED"
    checkin_latency_sein: float = 27.5
    att_sein_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "sein", "beacon_signal"])
    att_sein_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_sein(self, weight: float = 1.58) -> float:
        """Evaluate sein weighted checkin_latency score for BeaconSignal."""
        att_sein_beacon_raw = (self.checkin_latency_sein * weight) + 4.5
        att_sein_beacon_clamped = max(23.0, min(140.0, att_sein_beacon_raw))
        return round(att_sein_beacon_clamped, 4)

    def validate_beacon_signal_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal security_interceptor invariants and checkin_latency bounds [23.0, 140.0]."""
        att_sein_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_sein_beacon_issues.append("ATT-sein-02: missing beacon_signal_id")
        if self.checkin_latency_sein < 23.0 or self.checkin_latency_sein > 140.0:
            att_sein_beacon_issues.append(f"ATT-sein-02: checkin_latency={self.checkin_latency_sein} outside [23.0, 140.0]")
        if self.attendance_sein_stage not in ATT_SECURITY_INTERCEPTOR_STATES:
            att_sein_beacon_issues.append(f"ATT-sein-02: invalid stage {self.attendance_sein_stage}")
        return len(att_sein_beacon_issues) == 0, att_sein_beacon_issues


class AttendanceSecurityInterceptorBeaconSignalProcessor:
    """Security Boundary Interceptor processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 140
    ATT_BEACON_SIGNAL_FACTOR = 1.58

    def __init__(self):
        self._att_sein_beacon_registry: Dict[str, AttendanceSecurityInterceptorBeaconSignalRecord] = {}
        self._att_sein_beacon_audit: List[str] = []

    def upsert_beacon_signal_sein(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceSecurityInterceptorBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in security_interceptor."""
        att_sein_beacon_rec = AttendanceSecurityInterceptorBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_sein_stage=stage,
            checkin_latency_sein=float(value),
        )
        self._att_sein_beacon_registry[rec_id] = att_sein_beacon_rec
        self._att_sein_beacon_audit.append(f"ATT:sein:BeaconSignal:{rec_id}={value:.2f}")
        return att_sein_beacon_rec

    def evaluate_beacon_signal_cohort(self, att_sein_beacon_samples: List[float]) -> Dict[str, Any]:
        """Compute BeaconSignal cohort dispersion and z-score outlier count."""
        if not att_sein_beacon_samples:
            return {"entity": "BeaconSignal", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        att_sein_beacon_scaled = [round((v * self.ATT_BEACON_SIGNAL_FACTOR) + 4.5, 4) for v in att_sein_beacon_samples]
        att_sein_beacon_n = len(att_sein_beacon_scaled)
        att_sein_beacon_mean = sum(att_sein_beacon_scaled) / float(att_sein_beacon_n)
        att_sein_beacon_var = sum((x - att_sein_beacon_mean) ** 2 for x in att_sein_beacon_scaled) / float(att_sein_beacon_n)
        att_sein_beacon_std = math.sqrt(att_sein_beacon_var) or 1e-6
        att_sein_beacon_outliers = sum(1 for x in att_sein_beacon_scaled if abs(x - att_sein_beacon_mean) > 2.0 * att_sein_beacon_std)
        return {
            "entity": "BeaconSignal",
            "metric": "checkin_latency",
            "count": att_sein_beacon_n,
            "mean": round(att_sein_beacon_mean, 4),
            "std_dev": round(att_sein_beacon_std, 4),
            "outliers": att_sein_beacon_outliers,
        }

    def filter_beacon_signal_above_sein(self, min_checkin_latency: float = 26.5) -> List[AttendanceSecurityInterceptorBeaconSignalRecord]:
        """Return BeaconSignal records in security_interceptor where checkin_latency_sein >= threshold."""
        return [r for r in self._att_sein_beacon_registry.values() if r.checkin_latency_sein >= min_checkin_latency]

    def export_beacon_signal_snapshot_sein(self) -> str:
        """Serialize BeaconSignal security_interceptor registry state as JSON snapshot."""
        att_sein_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_sein_stage,
                "checkin_latency": r.checkin_latency_sein,
                "score": r.compute_beacon_signal_score_sein(),
            }
            for r in self._att_sein_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "security_interceptor", "entity": "BeaconSignal", "rows": att_sein_beacon_rows}, indent=2)

@dataclass
class AttendanceSecurityInterceptorLeavePetitionRecord:
    """Security Boundary Interceptor record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_sein_stage: str = "EXCUSED"
    absence_streak_sein: float = 11.1
    att_sein_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "sein", "leave_petition"])
    att_sein_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_sein(self, weight: float = 1.75) -> float:
        """Evaluate sein weighted absence_streak score for LeavePetition."""
        att_sein_leave__raw = (self.absence_streak_sein * weight) + 2.1
        att_sein_leave__clamped = max(9.0, min(169.0, att_sein_leave__raw))
        return round(att_sein_leave__clamped, 4)

    def validate_leave_petition_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition security_interceptor invariants and absence_streak bounds [9.0, 169.0]."""
        att_sein_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_sein_leave__issues.append("ATT-sein-03: missing leave_petition_id")
        if self.absence_streak_sein < 9.0 or self.absence_streak_sein > 169.0:
            att_sein_leave__issues.append(f"ATT-sein-03: absence_streak={self.absence_streak_sein} outside [9.0, 169.0]")
        if self.attendance_sein_stage not in ATT_SECURITY_INTERCEPTOR_STATES:
            att_sein_leave__issues.append(f"ATT-sein-03: invalid stage {self.attendance_sein_stage}")
        return len(att_sein_leave__issues) == 0, att_sein_leave__issues


class AttendanceSecurityInterceptorLeavePetitionProcessor:
    """Security Boundary Interceptor processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 169
    ATT_LEAVE_PETITION_FACTOR = 1.75

    def __init__(self):
        self._att_sein_leave__registry: Dict[str, AttendanceSecurityInterceptorLeavePetitionRecord] = {}
        self._att_sein_leave__audit: List[str] = []

    def upsert_leave_petition_sein(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceSecurityInterceptorLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in security_interceptor."""
        att_sein_leave__rec = AttendanceSecurityInterceptorLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_sein_stage=stage,
            absence_streak_sein=float(value),
        )
        self._att_sein_leave__registry[rec_id] = att_sein_leave__rec
        self._att_sein_leave__audit.append(f"ATT:sein:LeavePetition:{rec_id}={value:.2f}")
        return att_sein_leave__rec

    def smooth_leave_petition_series(self, att_sein_leave__series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over LeavePetition absence_streak time series."""
        if not att_sein_leave__series:
            return {"entity": "LeavePetition", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        att_sein_leave__ema = att_sein_leave__series[0] * self.ATT_LEAVE_PETITION_FACTOR
        att_sein_leave__prev = att_sein_leave__ema
        for att_sein_leave__pt in att_sein_leave__series[1:]:
            att_sein_leave__prev = att_sein_leave__ema
            att_sein_leave__adj = (att_sein_leave__pt * self.ATT_LEAVE_PETITION_FACTOR) + 2.1
            att_sein_leave__ema = (alpha * att_sein_leave__adj) + ((1.0 - alpha) * att_sein_leave__ema)
        return {
            "entity": "LeavePetition",
            "metric": "absence_streak",
            "ema": round(att_sein_leave__ema, 4),
            "slope": round(att_sein_leave__ema - att_sein_leave__prev, 4),
        }

    def filter_leave_petition_above_sein(self, min_absence_streak: float = 16.0) -> List[AttendanceSecurityInterceptorLeavePetitionRecord]:
        """Return LeavePetition records in security_interceptor where absence_streak_sein >= threshold."""
        return [r for r in self._att_sein_leave__registry.values() if r.absence_streak_sein >= min_absence_streak]

    def export_leave_petition_snapshot_sein(self) -> str:
        """Serialize LeavePetition security_interceptor registry state as JSON snapshot."""
        att_sein_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_sein_stage,
                "absence_streak": r.absence_streak_sein,
                "score": r.compute_leave_petition_score_sein(),
            }
            for r in self._att_sein_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "security_interceptor", "entity": "LeavePetition", "rows": att_sein_leave__rows}, indent=2)

@dataclass
class AttendanceSecurityInterceptorRollCallSheetRecord:
    """Security Boundary Interceptor record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_sein_stage: str = "CLOSED"
    qr_entropy_sein: float = 24.4
    att_sein_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "sein", "roll_call_sheet"])
    att_sein_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_sein(self, weight: float = 1.07) -> float:
        """Evaluate sein weighted qr_entropy score for RollCallSheet."""
        att_sein_roll_c_raw = (self.qr_entropy_sein * weight) + 4.4
        att_sein_roll_c_clamped = max(20.0, min(198.0, att_sein_roll_c_raw))
        return round(att_sein_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet security_interceptor invariants and qr_entropy bounds [20.0, 198.0]."""
        att_sein_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_sein_roll_c_issues.append("ATT-sein-04: missing roll_call_sheet_id")
        if self.qr_entropy_sein < 20.0 or self.qr_entropy_sein > 198.0:
            att_sein_roll_c_issues.append(f"ATT-sein-04: qr_entropy={self.qr_entropy_sein} outside [20.0, 198.0]")
        if self.attendance_sein_stage not in ATT_SECURITY_INTERCEPTOR_STATES:
            att_sein_roll_c_issues.append(f"ATT-sein-04: invalid stage {self.attendance_sein_stage}")
        return len(att_sein_roll_c_issues) == 0, att_sein_roll_c_issues


class AttendanceSecurityInterceptorRollCallSheetProcessor:
    """Security Boundary Interceptor processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 198
    ATT_ROLL_CALL_SHEET_FACTOR = 1.07

    def __init__(self):
        self._att_sein_roll_c_registry: Dict[str, AttendanceSecurityInterceptorRollCallSheetRecord] = {}
        self._att_sein_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_sein(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceSecurityInterceptorRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in security_interceptor."""
        att_sein_roll_c_rec = AttendanceSecurityInterceptorRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_sein_stage=stage,
            qr_entropy_sein=float(value),
        )
        self._att_sein_roll_c_registry[rec_id] = att_sein_roll_c_rec
        self._att_sein_roll_c_audit.append(f"ATT:sein:RollCallSheet:{rec_id}={value:.2f}")
        return att_sein_roll_c_rec

    def quantiles_roll_call_sheet_band(self, att_sein_roll_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RollCallSheet qr_entropy."""
        if not att_sein_roll_c_values:
            return {"entity": "RollCallSheet", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_sein_roll_c_sorted = sorted(round(v * self.ATT_ROLL_CALL_SHEET_FACTOR + 4.4, 4) for v in att_sein_roll_c_values)
        att_sein_roll_c_k = len(att_sein_roll_c_sorted) - 1
        att_sein_roll_c_p25 = att_sein_roll_c_sorted[int(0.25 * att_sein_roll_c_k)]
        att_sein_roll_c_p50 = att_sein_roll_c_sorted[int(0.50 * att_sein_roll_c_k)]
        att_sein_roll_c_p90 = att_sein_roll_c_sorted[int(0.90 * att_sein_roll_c_k)]
        return {
            "entity": "RollCallSheet",
            "metric": "qr_entropy",
            "p25": att_sein_roll_c_p25,
            "p50": att_sein_roll_c_p50,
            "p90": att_sein_roll_c_p90,
        }

    def filter_roll_call_sheet_above_sein(self, min_qr_entropy: float = 30.5) -> List[AttendanceSecurityInterceptorRollCallSheetRecord]:
        """Return RollCallSheet records in security_interceptor where qr_entropy_sein >= threshold."""
        return [r for r in self._att_sein_roll_c_registry.values() if r.qr_entropy_sein >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_sein(self) -> str:
        """Serialize RollCallSheet security_interceptor registry state as JSON snapshot."""
        att_sein_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_sein_stage,
                "qr_entropy": r.qr_entropy_sein,
                "score": r.compute_roll_call_sheet_score_sein(),
            }
            for r in self._att_sein_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "security_interceptor", "entity": "RollCallSheet", "rows": att_sein_roll_c_rows}, indent=2)

@dataclass
class AttendanceSecurityInterceptorPresenceAnomalyRecord:
    """Security Boundary Interceptor record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_sein_stage: str = "OPENED"
    presence_rate_sein: float = 8.0
    att_sein_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "sein", "presence_anomaly"])
    att_sein_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_sein(self, weight: float = 1.24) -> float:
        """Evaluate sein weighted presence_rate score for PresenceAnomaly."""
        att_sein_presen_raw = (self.presence_rate_sein * weight) + 2.0
        att_sein_presen_clamped = max(6.0, min(77.0, att_sein_presen_raw))
        return round(att_sein_presen_clamped, 4)

    def validate_presence_anomaly_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly security_interceptor invariants and presence_rate bounds [6.0, 77.0]."""
        att_sein_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_sein_presen_issues.append("ATT-sein-05: missing presence_anomaly_id")
        if self.presence_rate_sein < 6.0 or self.presence_rate_sein > 77.0:
            att_sein_presen_issues.append(f"ATT-sein-05: presence_rate={self.presence_rate_sein} outside [6.0, 77.0]")
        if self.attendance_sein_stage not in ATT_SECURITY_INTERCEPTOR_STATES:
            att_sein_presen_issues.append(f"ATT-sein-05: invalid stage {self.attendance_sein_stage}")
        return len(att_sein_presen_issues) == 0, att_sein_presen_issues


class AttendanceSecurityInterceptorPresenceAnomalyProcessor:
    """Security Boundary Interceptor processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 77
    ATT_PRESENCE_ANOMALY_FACTOR = 1.24

    def __init__(self):
        self._att_sein_presen_registry: Dict[str, AttendanceSecurityInterceptorPresenceAnomalyRecord] = {}
        self._att_sein_presen_audit: List[str] = []

    def upsert_presence_anomaly_sein(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceSecurityInterceptorPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in security_interceptor."""
        att_sein_presen_rec = AttendanceSecurityInterceptorPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_sein_stage=stage,
            presence_rate_sein=float(value),
        )
        self._att_sein_presen_registry[rec_id] = att_sein_presen_rec
        self._att_sein_presen_audit.append(f"ATT:sein:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_sein_presen_rec

    def audit_presence_anomaly_drift(self, att_sein_presen_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PresenceAnomaly threshold drift and integrity digest."""
        att_sein_presen_breaches = [x for x in att_sein_presen_obs if x < 6.0 or x > 77.0]
        att_sein_presen_digest_src = f"ATT:sein:PresenceAnomaly:{len(att_sein_presen_obs)}:{len(att_sein_presen_breaches)}"
        att_sein_presen_digest = hashlib.sha256(att_sein_presen_digest_src.encode("utf-8")).hexdigest()[:16]
        att_sein_presen_ratio = round(len(att_sein_presen_breaches) / float(len(att_sein_presen_obs)), 4) if att_sein_presen_obs else 0.0
        return {
            "entity": "PresenceAnomaly",
            "total": len(att_sein_presen_obs),
            "breaches": len(att_sein_presen_breaches),
            "breach_ratio": att_sein_presen_ratio,
            "digest": att_sein_presen_digest,
        }

    def filter_presence_anomaly_above_sein(self, min_presence_rate: float = 20.0) -> List[AttendanceSecurityInterceptorPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in security_interceptor where presence_rate_sein >= threshold."""
        return [r for r in self._att_sein_presen_registry.values() if r.presence_rate_sein >= min_presence_rate]

    def export_presence_anomaly_snapshot_sein(self) -> str:
        """Serialize PresenceAnomaly security_interceptor registry state as JSON snapshot."""
        att_sein_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_sein_stage,
                "presence_rate": r.presence_rate_sein,
                "score": r.compute_presence_anomaly_score_sein(),
            }
            for r in self._att_sein_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "security_interceptor", "entity": "PresenceAnomaly", "rows": att_sein_presen_rows}, indent=2)

@dataclass
class AttendanceSecurityInterceptorSessionWindowRecord:
    """Security Boundary Interceptor record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_sein_stage: str = "VERIFIED"
    checkin_latency_sein: float = 21.3
    att_sein_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "sein", "session_window"])
    att_sein_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_sein(self, weight: float = 1.41) -> float:
        """Evaluate sein weighted checkin_latency score for SessionWindow."""
        att_sein_sessio_raw = (self.checkin_latency_sein * weight) + 4.3
        att_sein_sessio_clamped = max(17.0, min(106.0, att_sein_sessio_raw))
        return round(att_sein_sessio_clamped, 4)

    def validate_session_window_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow security_interceptor invariants and checkin_latency bounds [17.0, 106.0]."""
        att_sein_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_sein_sessio_issues.append("ATT-sein-06: missing session_window_id")
        if self.checkin_latency_sein < 17.0 or self.checkin_latency_sein > 106.0:
            att_sein_sessio_issues.append(f"ATT-sein-06: checkin_latency={self.checkin_latency_sein} outside [17.0, 106.0]")
        if self.attendance_sein_stage not in ATT_SECURITY_INTERCEPTOR_STATES:
            att_sein_sessio_issues.append(f"ATT-sein-06: invalid stage {self.attendance_sein_stage}")
        return len(att_sein_sessio_issues) == 0, att_sein_sessio_issues


class AttendanceSecurityInterceptorSessionWindowProcessor:
    """Security Boundary Interceptor processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 106
    ATT_SESSION_WINDOW_FACTOR = 1.41

    def __init__(self):
        self._att_sein_sessio_registry: Dict[str, AttendanceSecurityInterceptorSessionWindowRecord] = {}
        self._att_sein_sessio_audit: List[str] = []

    def upsert_session_window_sein(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceSecurityInterceptorSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in security_interceptor."""
        att_sein_sessio_rec = AttendanceSecurityInterceptorSessionWindowRecord(
            session_window_id=rec_id,
            attendance_sein_stage=stage,
            checkin_latency_sein=float(value),
        )
        self._att_sein_sessio_registry[rec_id] = att_sein_sessio_rec
        self._att_sein_sessio_audit.append(f"ATT:sein:SessionWindow:{rec_id}={value:.2f}")
        return att_sein_sessio_rec

    def entropy_session_window_buckets(self, att_sein_sessio_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for SessionWindow."""
        if not att_sein_sessio_points:
            return {"entity": "SessionWindow", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        att_sein_sessio_lo, att_sein_sessio_hi = min(att_sein_sessio_points), max(att_sein_sessio_points)
        att_sein_sessio_span = (att_sein_sessio_hi - att_sein_sessio_lo) or 1.0
        att_sein_sessio_hist = [0] * bins
        for att_sein_sessio_p in att_sein_sessio_points:
            att_sein_sessio_bi = min(bins - 1, int(((att_sein_sessio_p - att_sein_sessio_lo) / att_sein_sessio_span) * bins))
            att_sein_sessio_hist[att_sein_sessio_bi] += 1
        att_sein_sessio_tot = float(len(att_sein_sessio_points))
        att_sein_sessio_ent = -sum((c / att_sein_sessio_tot) * math.log2(c / att_sein_sessio_tot) for c in att_sein_sessio_hist if c > 0)
        return {
            "entity": "SessionWindow",
            "bins": att_sein_sessio_hist,
            "entropy": round(att_sein_sessio_ent, 4),
        }

    def filter_session_window_above_sein(self, min_checkin_latency: float = 34.5) -> List[AttendanceSecurityInterceptorSessionWindowRecord]:
        """Return SessionWindow records in security_interceptor where checkin_latency_sein >= threshold."""
        return [r for r in self._att_sein_sessio_registry.values() if r.checkin_latency_sein >= min_checkin_latency]

    def export_session_window_snapshot_sein(self) -> str:
        """Serialize SessionWindow security_interceptor registry state as JSON snapshot."""
        att_sein_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_sein_stage,
                "checkin_latency": r.checkin_latency_sein,
                "score": r.compute_session_window_score_sein(),
            }
            for r in self._att_sein_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "security_interceptor", "entity": "SessionWindow", "rows": att_sein_sessio_rows}, indent=2)
