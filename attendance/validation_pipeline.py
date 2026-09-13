"""Enterprise LMS Attendance: Business Invariant Validator.

Domain Code: ATT | Module: attendance.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_VALIDATION_PIPELINE_VERSION = "2.6.1"
ATT_VALIDATION_PIPELINE_SEED = 141
ATT_VALIDATION_PIPELINE_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_VALIDATION_PIPELINE_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceValidationPipelineDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.66
    checkin_latency: float = 2.05
    absence_streak: float = 61.0
    qr_entropy: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_validation_pipeline_141"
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

class AttendanceValidationPipelineService:
    """Specialized Business Invariant Validator controller for Attendance (ATT)."""

    def __init__(self, capacity: int = 241):
        self.capacity = capacity
        self._attendance_validation_pipeline_items: Dict[str, AttendanceValidationPipelineDescriptor] = {}
        self._attendance_validation_pipeline_events: List[str] = []

    def register_checkin_token_att(self, item: AttendanceValidationPipelineDescriptor) -> AttendanceValidationPipelineDescriptor:
        """Register CheckinToken descriptor inside Attendance validation_pipeline."""
        uid = item.attendance_uid
        self._attendance_validation_pipeline_items[uid] = item
        self._attendance_validation_pipeline_events.append(f"ATT:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_beacon_signal_att(self) -> Dict[str, Any]:
        """Summarize presence_rate and checkin_latency across registered BeaconSignal records."""
        items = list(self._attendance_validation_pipeline_items.values())
        if not items:
            return {"domain": "attendance", "archetype": "validation_pipeline", "count": 0, "presence_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "presence_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checkin_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "attendance",
            "archetype": "validation_pipeline",
            "count": len(items),
            "presence_rate_avg": round(avg_m0, 4),
            "checkin_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AttendanceValidationPipelineCheckinTokenRecord:
    """Business Invariant Validator record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_vapi_stage: str = "OPENED"
    presence_rate_vapi: float = 17.0
    att_vapi_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "vapi", "checkin_token"])
    att_vapi_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_vapi(self, weight: float = 1.56) -> float:
        """Evaluate vapi weighted presence_rate score for CheckinToken."""
        att_vapi_checki_raw = (self.presence_rate_vapi * weight) + 0.0
        att_vapi_checki_clamped = max(17.0, min(191.0, att_vapi_checki_raw))
        return round(att_vapi_checki_clamped, 4)

    def validate_checkin_token_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken validation_pipeline invariants and presence_rate bounds [17.0, 191.0]."""
        att_vapi_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_vapi_checki_issues.append("ATT-vapi-01: missing checkin_token_id")
        if self.presence_rate_vapi < 17.0 or self.presence_rate_vapi > 191.0:
            att_vapi_checki_issues.append(f"ATT-vapi-01: presence_rate={self.presence_rate_vapi} outside [17.0, 191.0]")
        if self.attendance_vapi_stage not in ATT_VALIDATION_PIPELINE_STATES:
            att_vapi_checki_issues.append(f"ATT-vapi-01: invalid stage {self.attendance_vapi_stage}")
        return len(att_vapi_checki_issues) == 0, att_vapi_checki_issues


class AttendanceValidationPipelineCheckinTokenProcessor:
    """Business Invariant Validator processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 191
    ATT_CHECKIN_TOKEN_FACTOR = 1.56

    def __init__(self):
        self._att_vapi_checki_registry: Dict[str, AttendanceValidationPipelineCheckinTokenRecord] = {}
        self._att_vapi_checki_audit: List[str] = []

    def upsert_checkin_token_vapi(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceValidationPipelineCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in validation_pipeline."""
        att_vapi_checki_rec = AttendanceValidationPipelineCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_vapi_stage=stage,
            presence_rate_vapi=float(value),
        )
        self._att_vapi_checki_registry[rec_id] = att_vapi_checki_rec
        self._att_vapi_checki_audit.append(f"ATT:vapi:CheckinToken:{rec_id}={value:.2f}")
        return att_vapi_checki_rec

    def entropy_checkin_token_buckets(self, att_vapi_checki_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CheckinToken."""
        if not att_vapi_checki_points:
            return {"entity": "CheckinToken", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        att_vapi_checki_lo, att_vapi_checki_hi = min(att_vapi_checki_points), max(att_vapi_checki_points)
        att_vapi_checki_span = (att_vapi_checki_hi - att_vapi_checki_lo) or 1.0
        att_vapi_checki_hist = [0] * bins
        for att_vapi_checki_p in att_vapi_checki_points:
            att_vapi_checki_bi = min(bins - 1, int(((att_vapi_checki_p - att_vapi_checki_lo) / att_vapi_checki_span) * bins))
            att_vapi_checki_hist[att_vapi_checki_bi] += 1
        att_vapi_checki_tot = float(len(att_vapi_checki_points))
        att_vapi_checki_ent = -sum((c / att_vapi_checki_tot) * math.log2(c / att_vapi_checki_tot) for c in att_vapi_checki_hist if c > 0)
        return {
            "entity": "CheckinToken",
            "bins": att_vapi_checki_hist,
            "entropy": round(att_vapi_checki_ent, 4),
        }

    def filter_checkin_token_above_vapi(self, min_presence_rate: float = 17.0) -> List[AttendanceValidationPipelineCheckinTokenRecord]:
        """Return CheckinToken records in validation_pipeline where presence_rate_vapi >= threshold."""
        return [r for r in self._att_vapi_checki_registry.values() if r.presence_rate_vapi >= min_presence_rate]

    def export_checkin_token_snapshot_vapi(self) -> str:
        """Serialize CheckinToken validation_pipeline registry state as JSON snapshot."""
        att_vapi_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_vapi_stage,
                "presence_rate": r.presence_rate_vapi,
                "score": r.compute_checkin_token_score_vapi(),
            }
            for r in self._att_vapi_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "validation_pipeline", "entity": "CheckinToken", "rows": att_vapi_checki_rows}, indent=2)

@dataclass
class AttendanceValidationPipelineBeaconSignalRecord:
    """Business Invariant Validator record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_vapi_stage: str = "VERIFIED"
    checkin_latency_vapi: float = 3.0
    att_vapi_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "vapi", "beacon_signal"])
    att_vapi_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_vapi(self, weight: float = 1.73) -> float:
        """Evaluate vapi weighted checkin_latency score for BeaconSignal."""
        att_vapi_beacon_raw = (self.checkin_latency_vapi * weight) + 0.0
        att_vapi_beacon_clamped = max(3.0, min(70.0, att_vapi_beacon_raw))
        return round(att_vapi_beacon_clamped, 4)

    def validate_beacon_signal_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal validation_pipeline invariants and checkin_latency bounds [3.0, 70.0]."""
        att_vapi_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_vapi_beacon_issues.append("ATT-vapi-02: missing beacon_signal_id")
        if self.checkin_latency_vapi < 3.0 or self.checkin_latency_vapi > 70.0:
            att_vapi_beacon_issues.append(f"ATT-vapi-02: checkin_latency={self.checkin_latency_vapi} outside [3.0, 70.0]")
        if self.attendance_vapi_stage not in ATT_VALIDATION_PIPELINE_STATES:
            att_vapi_beacon_issues.append(f"ATT-vapi-02: invalid stage {self.attendance_vapi_stage}")
        return len(att_vapi_beacon_issues) == 0, att_vapi_beacon_issues


class AttendanceValidationPipelineBeaconSignalProcessor:
    """Business Invariant Validator processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 70
    ATT_BEACON_SIGNAL_FACTOR = 1.73

    def __init__(self):
        self._att_vapi_beacon_registry: Dict[str, AttendanceValidationPipelineBeaconSignalRecord] = {}
        self._att_vapi_beacon_audit: List[str] = []

    def upsert_beacon_signal_vapi(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceValidationPipelineBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in validation_pipeline."""
        att_vapi_beacon_rec = AttendanceValidationPipelineBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_vapi_stage=stage,
            checkin_latency_vapi=float(value),
        )
        self._att_vapi_beacon_registry[rec_id] = att_vapi_beacon_rec
        self._att_vapi_beacon_audit.append(f"ATT:vapi:BeaconSignal:{rec_id}={value:.2f}")
        return att_vapi_beacon_rec

    def evaluate_beacon_signal_cohort(self, att_vapi_beacon_samples: List[float]) -> Dict[str, Any]:
        """Compute BeaconSignal cohort dispersion and z-score outlier count."""
        if not att_vapi_beacon_samples:
            return {"entity": "BeaconSignal", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        att_vapi_beacon_scaled = [round((v * self.ATT_BEACON_SIGNAL_FACTOR) + 0.0, 4) for v in att_vapi_beacon_samples]
        att_vapi_beacon_n = len(att_vapi_beacon_scaled)
        att_vapi_beacon_mean = sum(att_vapi_beacon_scaled) / float(att_vapi_beacon_n)
        att_vapi_beacon_var = sum((x - att_vapi_beacon_mean) ** 2 for x in att_vapi_beacon_scaled) / float(att_vapi_beacon_n)
        att_vapi_beacon_std = math.sqrt(att_vapi_beacon_var) or 1e-6
        att_vapi_beacon_outliers = sum(1 for x in att_vapi_beacon_scaled if abs(x - att_vapi_beacon_mean) > 2.0 * att_vapi_beacon_std)
        return {
            "entity": "BeaconSignal",
            "metric": "checkin_latency",
            "count": att_vapi_beacon_n,
            "mean": round(att_vapi_beacon_mean, 4),
            "std_dev": round(att_vapi_beacon_std, 4),
            "outliers": att_vapi_beacon_outliers,
        }

    def filter_beacon_signal_above_vapi(self, min_checkin_latency: float = 6.5) -> List[AttendanceValidationPipelineBeaconSignalRecord]:
        """Return BeaconSignal records in validation_pipeline where checkin_latency_vapi >= threshold."""
        return [r for r in self._att_vapi_beacon_registry.values() if r.checkin_latency_vapi >= min_checkin_latency]

    def export_beacon_signal_snapshot_vapi(self) -> str:
        """Serialize BeaconSignal validation_pipeline registry state as JSON snapshot."""
        att_vapi_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_vapi_stage,
                "checkin_latency": r.checkin_latency_vapi,
                "score": r.compute_beacon_signal_score_vapi(),
            }
            for r in self._att_vapi_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "validation_pipeline", "entity": "BeaconSignal", "rows": att_vapi_beacon_rows}, indent=2)

@dataclass
class AttendanceValidationPipelineLeavePetitionRecord:
    """Business Invariant Validator record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_vapi_stage: str = "EXCUSED"
    absence_streak_vapi: float = 14.0
    att_vapi_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "vapi", "leave_petition"])
    att_vapi_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_vapi(self, weight: float = 1.05) -> float:
        """Evaluate vapi weighted absence_streak score for LeavePetition."""
        att_vapi_leave__raw = (self.absence_streak_vapi * weight) + 0.0
        att_vapi_leave__clamped = max(14.0, min(99.0, att_vapi_leave__raw))
        return round(att_vapi_leave__clamped, 4)

    def validate_leave_petition_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition validation_pipeline invariants and absence_streak bounds [14.0, 99.0]."""
        att_vapi_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_vapi_leave__issues.append("ATT-vapi-03: missing leave_petition_id")
        if self.absence_streak_vapi < 14.0 or self.absence_streak_vapi > 99.0:
            att_vapi_leave__issues.append(f"ATT-vapi-03: absence_streak={self.absence_streak_vapi} outside [14.0, 99.0]")
        if self.attendance_vapi_stage not in ATT_VALIDATION_PIPELINE_STATES:
            att_vapi_leave__issues.append(f"ATT-vapi-03: invalid stage {self.attendance_vapi_stage}")
        return len(att_vapi_leave__issues) == 0, att_vapi_leave__issues


class AttendanceValidationPipelineLeavePetitionProcessor:
    """Business Invariant Validator processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 99
    ATT_LEAVE_PETITION_FACTOR = 1.05

    def __init__(self):
        self._att_vapi_leave__registry: Dict[str, AttendanceValidationPipelineLeavePetitionRecord] = {}
        self._att_vapi_leave__audit: List[str] = []

    def upsert_leave_petition_vapi(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceValidationPipelineLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in validation_pipeline."""
        att_vapi_leave__rec = AttendanceValidationPipelineLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_vapi_stage=stage,
            absence_streak_vapi=float(value),
        )
        self._att_vapi_leave__registry[rec_id] = att_vapi_leave__rec
        self._att_vapi_leave__audit.append(f"ATT:vapi:LeavePetition:{rec_id}={value:.2f}")
        return att_vapi_leave__rec

    def smooth_leave_petition_series(self, att_vapi_leave__series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over LeavePetition absence_streak time series."""
        if not att_vapi_leave__series:
            return {"entity": "LeavePetition", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        att_vapi_leave__ema = att_vapi_leave__series[0] * self.ATT_LEAVE_PETITION_FACTOR
        att_vapi_leave__prev = att_vapi_leave__ema
        for att_vapi_leave__pt in att_vapi_leave__series[1:]:
            att_vapi_leave__prev = att_vapi_leave__ema
            att_vapi_leave__adj = (att_vapi_leave__pt * self.ATT_LEAVE_PETITION_FACTOR) + 0.0
            att_vapi_leave__ema = (alpha * att_vapi_leave__adj) + ((1.0 - alpha) * att_vapi_leave__ema)
        return {
            "entity": "LeavePetition",
            "metric": "absence_streak",
            "ema": round(att_vapi_leave__ema, 4),
            "slope": round(att_vapi_leave__ema - att_vapi_leave__prev, 4),
        }

    def filter_leave_petition_above_vapi(self, min_absence_streak: float = 21.0) -> List[AttendanceValidationPipelineLeavePetitionRecord]:
        """Return LeavePetition records in validation_pipeline where absence_streak_vapi >= threshold."""
        return [r for r in self._att_vapi_leave__registry.values() if r.absence_streak_vapi >= min_absence_streak]

    def export_leave_petition_snapshot_vapi(self) -> str:
        """Serialize LeavePetition validation_pipeline registry state as JSON snapshot."""
        att_vapi_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_vapi_stage,
                "absence_streak": r.absence_streak_vapi,
                "score": r.compute_leave_petition_score_vapi(),
            }
            for r in self._att_vapi_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "validation_pipeline", "entity": "LeavePetition", "rows": att_vapi_leave__rows}, indent=2)

@dataclass
class AttendanceValidationPipelineRollCallSheetRecord:
    """Business Invariant Validator record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_vapi_stage: str = "CLOSED"
    qr_entropy_vapi: float = 25.0
    att_vapi_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "vapi", "roll_call_sheet"])
    att_vapi_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_vapi(self, weight: float = 1.22) -> float:
        """Evaluate vapi weighted qr_entropy score for RollCallSheet."""
        att_vapi_roll_c_raw = (self.qr_entropy_vapi * weight) + 0.0
        att_vapi_roll_c_clamped = max(25.0, min(128.0, att_vapi_roll_c_raw))
        return round(att_vapi_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet validation_pipeline invariants and qr_entropy bounds [25.0, 128.0]."""
        att_vapi_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_vapi_roll_c_issues.append("ATT-vapi-04: missing roll_call_sheet_id")
        if self.qr_entropy_vapi < 25.0 or self.qr_entropy_vapi > 128.0:
            att_vapi_roll_c_issues.append(f"ATT-vapi-04: qr_entropy={self.qr_entropy_vapi} outside [25.0, 128.0]")
        if self.attendance_vapi_stage not in ATT_VALIDATION_PIPELINE_STATES:
            att_vapi_roll_c_issues.append(f"ATT-vapi-04: invalid stage {self.attendance_vapi_stage}")
        return len(att_vapi_roll_c_issues) == 0, att_vapi_roll_c_issues


class AttendanceValidationPipelineRollCallSheetProcessor:
    """Business Invariant Validator processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 128
    ATT_ROLL_CALL_SHEET_FACTOR = 1.22

    def __init__(self):
        self._att_vapi_roll_c_registry: Dict[str, AttendanceValidationPipelineRollCallSheetRecord] = {}
        self._att_vapi_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_vapi(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceValidationPipelineRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in validation_pipeline."""
        att_vapi_roll_c_rec = AttendanceValidationPipelineRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_vapi_stage=stage,
            qr_entropy_vapi=float(value),
        )
        self._att_vapi_roll_c_registry[rec_id] = att_vapi_roll_c_rec
        self._att_vapi_roll_c_audit.append(f"ATT:vapi:RollCallSheet:{rec_id}={value:.2f}")
        return att_vapi_roll_c_rec

    def quantiles_roll_call_sheet_band(self, att_vapi_roll_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RollCallSheet qr_entropy."""
        if not att_vapi_roll_c_values:
            return {"entity": "RollCallSheet", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_vapi_roll_c_sorted = sorted(round(v * self.ATT_ROLL_CALL_SHEET_FACTOR + 0.0, 4) for v in att_vapi_roll_c_values)
        att_vapi_roll_c_k = len(att_vapi_roll_c_sorted) - 1
        att_vapi_roll_c_p25 = att_vapi_roll_c_sorted[int(0.25 * att_vapi_roll_c_k)]
        att_vapi_roll_c_p50 = att_vapi_roll_c_sorted[int(0.50 * att_vapi_roll_c_k)]
        att_vapi_roll_c_p90 = att_vapi_roll_c_sorted[int(0.90 * att_vapi_roll_c_k)]
        return {
            "entity": "RollCallSheet",
            "metric": "qr_entropy",
            "p25": att_vapi_roll_c_p25,
            "p50": att_vapi_roll_c_p50,
            "p90": att_vapi_roll_c_p90,
        }

    def filter_roll_call_sheet_above_vapi(self, min_qr_entropy: float = 35.5) -> List[AttendanceValidationPipelineRollCallSheetRecord]:
        """Return RollCallSheet records in validation_pipeline where qr_entropy_vapi >= threshold."""
        return [r for r in self._att_vapi_roll_c_registry.values() if r.qr_entropy_vapi >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_vapi(self) -> str:
        """Serialize RollCallSheet validation_pipeline registry state as JSON snapshot."""
        att_vapi_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_vapi_stage,
                "qr_entropy": r.qr_entropy_vapi,
                "score": r.compute_roll_call_sheet_score_vapi(),
            }
            for r in self._att_vapi_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "validation_pipeline", "entity": "RollCallSheet", "rows": att_vapi_roll_c_rows}, indent=2)

@dataclass
class AttendanceValidationPipelinePresenceAnomalyRecord:
    """Business Invariant Validator record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_vapi_stage: str = "OPENED"
    presence_rate_vapi: float = 11.0
    att_vapi_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "vapi", "presence_anomaly"])
    att_vapi_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_vapi(self, weight: float = 1.39) -> float:
        """Evaluate vapi weighted presence_rate score for PresenceAnomaly."""
        att_vapi_presen_raw = (self.presence_rate_vapi * weight) + 0.0
        att_vapi_presen_clamped = max(11.0, min(157.0, att_vapi_presen_raw))
        return round(att_vapi_presen_clamped, 4)

    def validate_presence_anomaly_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly validation_pipeline invariants and presence_rate bounds [11.0, 157.0]."""
        att_vapi_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_vapi_presen_issues.append("ATT-vapi-05: missing presence_anomaly_id")
        if self.presence_rate_vapi < 11.0 or self.presence_rate_vapi > 157.0:
            att_vapi_presen_issues.append(f"ATT-vapi-05: presence_rate={self.presence_rate_vapi} outside [11.0, 157.0]")
        if self.attendance_vapi_stage not in ATT_VALIDATION_PIPELINE_STATES:
            att_vapi_presen_issues.append(f"ATT-vapi-05: invalid stage {self.attendance_vapi_stage}")
        return len(att_vapi_presen_issues) == 0, att_vapi_presen_issues


class AttendanceValidationPipelinePresenceAnomalyProcessor:
    """Business Invariant Validator processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 157
    ATT_PRESENCE_ANOMALY_FACTOR = 1.39

    def __init__(self):
        self._att_vapi_presen_registry: Dict[str, AttendanceValidationPipelinePresenceAnomalyRecord] = {}
        self._att_vapi_presen_audit: List[str] = []

    def upsert_presence_anomaly_vapi(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceValidationPipelinePresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in validation_pipeline."""
        att_vapi_presen_rec = AttendanceValidationPipelinePresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_vapi_stage=stage,
            presence_rate_vapi=float(value),
        )
        self._att_vapi_presen_registry[rec_id] = att_vapi_presen_rec
        self._att_vapi_presen_audit.append(f"ATT:vapi:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_vapi_presen_rec

    def audit_presence_anomaly_drift(self, att_vapi_presen_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PresenceAnomaly threshold drift and integrity digest."""
        att_vapi_presen_breaches = [x for x in att_vapi_presen_obs if x < 11.0 or x > 157.0]
        att_vapi_presen_digest_src = f"ATT:vapi:PresenceAnomaly:{len(att_vapi_presen_obs)}:{len(att_vapi_presen_breaches)}"
        att_vapi_presen_digest = hashlib.sha256(att_vapi_presen_digest_src.encode("utf-8")).hexdigest()[:16]
        att_vapi_presen_ratio = round(len(att_vapi_presen_breaches) / float(len(att_vapi_presen_obs)), 4) if att_vapi_presen_obs else 0.0
        return {
            "entity": "PresenceAnomaly",
            "total": len(att_vapi_presen_obs),
            "breaches": len(att_vapi_presen_breaches),
            "breach_ratio": att_vapi_presen_ratio,
            "digest": att_vapi_presen_digest,
        }

    def filter_presence_anomaly_above_vapi(self, min_presence_rate: float = 25.0) -> List[AttendanceValidationPipelinePresenceAnomalyRecord]:
        """Return PresenceAnomaly records in validation_pipeline where presence_rate_vapi >= threshold."""
        return [r for r in self._att_vapi_presen_registry.values() if r.presence_rate_vapi >= min_presence_rate]

    def export_presence_anomaly_snapshot_vapi(self) -> str:
        """Serialize PresenceAnomaly validation_pipeline registry state as JSON snapshot."""
        att_vapi_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_vapi_stage,
                "presence_rate": r.presence_rate_vapi,
                "score": r.compute_presence_anomaly_score_vapi(),
            }
            for r in self._att_vapi_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "validation_pipeline", "entity": "PresenceAnomaly", "rows": att_vapi_presen_rows}, indent=2)

@dataclass
class AttendanceValidationPipelineSessionWindowRecord:
    """Business Invariant Validator record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_vapi_stage: str = "VERIFIED"
    checkin_latency_vapi: float = 22.0
    att_vapi_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "vapi", "session_window"])
    att_vapi_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_vapi(self, weight: float = 1.56) -> float:
        """Evaluate vapi weighted checkin_latency score for SessionWindow."""
        att_vapi_sessio_raw = (self.checkin_latency_vapi * weight) + 0.0
        att_vapi_sessio_clamped = max(22.0, min(186.0, att_vapi_sessio_raw))
        return round(att_vapi_sessio_clamped, 4)

    def validate_session_window_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow validation_pipeline invariants and checkin_latency bounds [22.0, 186.0]."""
        att_vapi_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_vapi_sessio_issues.append("ATT-vapi-06: missing session_window_id")
        if self.checkin_latency_vapi < 22.0 or self.checkin_latency_vapi > 186.0:
            att_vapi_sessio_issues.append(f"ATT-vapi-06: checkin_latency={self.checkin_latency_vapi} outside [22.0, 186.0]")
        if self.attendance_vapi_stage not in ATT_VALIDATION_PIPELINE_STATES:
            att_vapi_sessio_issues.append(f"ATT-vapi-06: invalid stage {self.attendance_vapi_stage}")
        return len(att_vapi_sessio_issues) == 0, att_vapi_sessio_issues


class AttendanceValidationPipelineSessionWindowProcessor:
    """Business Invariant Validator processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 186
    ATT_SESSION_WINDOW_FACTOR = 1.56

    def __init__(self):
        self._att_vapi_sessio_registry: Dict[str, AttendanceValidationPipelineSessionWindowRecord] = {}
        self._att_vapi_sessio_audit: List[str] = []

    def upsert_session_window_vapi(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceValidationPipelineSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in validation_pipeline."""
        att_vapi_sessio_rec = AttendanceValidationPipelineSessionWindowRecord(
            session_window_id=rec_id,
            attendance_vapi_stage=stage,
            checkin_latency_vapi=float(value),
        )
        self._att_vapi_sessio_registry[rec_id] = att_vapi_sessio_rec
        self._att_vapi_sessio_audit.append(f"ATT:vapi:SessionWindow:{rec_id}={value:.2f}")
        return att_vapi_sessio_rec

    def entropy_session_window_buckets(self, att_vapi_sessio_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for SessionWindow."""
        if not att_vapi_sessio_points:
            return {"entity": "SessionWindow", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        att_vapi_sessio_lo, att_vapi_sessio_hi = min(att_vapi_sessio_points), max(att_vapi_sessio_points)
        att_vapi_sessio_span = (att_vapi_sessio_hi - att_vapi_sessio_lo) or 1.0
        att_vapi_sessio_hist = [0] * bins
        for att_vapi_sessio_p in att_vapi_sessio_points:
            att_vapi_sessio_bi = min(bins - 1, int(((att_vapi_sessio_p - att_vapi_sessio_lo) / att_vapi_sessio_span) * bins))
            att_vapi_sessio_hist[att_vapi_sessio_bi] += 1
        att_vapi_sessio_tot = float(len(att_vapi_sessio_points))
        att_vapi_sessio_ent = -sum((c / att_vapi_sessio_tot) * math.log2(c / att_vapi_sessio_tot) for c in att_vapi_sessio_hist if c > 0)
        return {
            "entity": "SessionWindow",
            "bins": att_vapi_sessio_hist,
            "entropy": round(att_vapi_sessio_ent, 4),
        }

    def filter_session_window_above_vapi(self, min_checkin_latency: float = 39.5) -> List[AttendanceValidationPipelineSessionWindowRecord]:
        """Return SessionWindow records in validation_pipeline where checkin_latency_vapi >= threshold."""
        return [r for r in self._att_vapi_sessio_registry.values() if r.checkin_latency_vapi >= min_checkin_latency]

    def export_session_window_snapshot_vapi(self) -> str:
        """Serialize SessionWindow validation_pipeline registry state as JSON snapshot."""
        att_vapi_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_vapi_stage,
                "checkin_latency": r.checkin_latency_vapi,
                "score": r.compute_session_window_score_vapi(),
            }
            for r in self._att_vapi_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "validation_pipeline", "entity": "SessionWindow", "rows": att_vapi_sessio_rows}, indent=2)
