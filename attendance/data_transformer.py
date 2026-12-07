"""Enterprise LMS Attendance: ETL Data Transformer.

Domain Code: ATT | Module: attendance.data_transformer
Implements field normalization, enrichment mapping, and schema projection for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_DATA_TRANSFORMER_VERSION = "2.6.8"
ATT_DATA_TRANSFORMER_SEED = 148
ATT_DATA_TRANSFORMER_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_DATA_TRANSFORMER_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceDataTransformerDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.73
    checkin_latency: float = 2.4
    absence_streak: float = 68.0
    qr_entropy: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_data_transformer_148"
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

class AttendanceDataTransformerService:
    """Specialized ETL Data Transformer controller for Attendance (ATT)."""

    def __init__(self, capacity: int = 248):
        self.capacity = capacity
        self._attendance_data_transformer_items: Dict[str, AttendanceDataTransformerDescriptor] = {}
        self._attendance_data_transformer_events: List[str] = []

    def register_checkin_token_att(self, item: AttendanceDataTransformerDescriptor) -> AttendanceDataTransformerDescriptor:
        """Register CheckinToken descriptor inside Attendance data_transformer."""
        uid = item.attendance_uid
        self._attendance_data_transformer_items[uid] = item
        self._attendance_data_transformer_events.append(f"ATT:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_beacon_signal_att(self) -> Dict[str, Any]:
        """Summarize presence_rate and checkin_latency across registered BeaconSignal records."""
        items = list(self._attendance_data_transformer_items.values())
        if not items:
            return {"domain": "attendance", "archetype": "data_transformer", "count": 0, "presence_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "presence_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checkin_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "attendance",
            "archetype": "data_transformer",
            "count": len(items),
            "presence_rate_avg": round(avg_m0, 4),
            "checkin_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AttendanceDataTransformerCheckinTokenRecord:
    """ETL Data Transformer record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_datr_stage: str = "OPENED"
    presence_rate_datr: float = 26.1
    att_datr_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "datr", "checkin_token"])
    att_datr_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_datr(self, weight: float = 1.63) -> float:
        """Evaluate datr weighted presence_rate score for CheckinToken."""
        att_datr_checki_raw = (self.presence_rate_datr * weight) + 2.1
        att_datr_checki_clamped = max(24.0, min(198.0, att_datr_checki_raw))
        return round(att_datr_checki_clamped, 4)

    def validate_checkin_token_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken data_transformer invariants and presence_rate bounds [24.0, 198.0]."""
        att_datr_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_datr_checki_issues.append("ATT-datr-01: missing checkin_token_id")
        if self.presence_rate_datr < 24.0 or self.presence_rate_datr > 198.0:
            att_datr_checki_issues.append(f"ATT-datr-01: presence_rate={self.presence_rate_datr} outside [24.0, 198.0]")
        if self.attendance_datr_stage not in ATT_DATA_TRANSFORMER_STATES:
            att_datr_checki_issues.append(f"ATT-datr-01: invalid stage {self.attendance_datr_stage}")
        return len(att_datr_checki_issues) == 0, att_datr_checki_issues


class AttendanceDataTransformerCheckinTokenProcessor:
    """ETL Data Transformer processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 198
    ATT_CHECKIN_TOKEN_FACTOR = 1.63

    def __init__(self):
        self._att_datr_checki_registry: Dict[str, AttendanceDataTransformerCheckinTokenRecord] = {}
        self._att_datr_checki_audit: List[str] = []

    def upsert_checkin_token_datr(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceDataTransformerCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in data_transformer."""
        att_datr_checki_rec = AttendanceDataTransformerCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_datr_stage=stage,
            presence_rate_datr=float(value),
        )
        self._att_datr_checki_registry[rec_id] = att_datr_checki_rec
        self._att_datr_checki_audit.append(f"ATT:datr:CheckinToken:{rec_id}={value:.2f}")
        return att_datr_checki_rec

    def evaluate_checkin_token_cohort(self, att_datr_checki_samples: List[float]) -> Dict[str, Any]:
        """Compute CheckinToken cohort dispersion and z-score outlier count."""
        if not att_datr_checki_samples:
            return {"entity": "CheckinToken", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        att_datr_checki_scaled = [round((v * self.ATT_CHECKIN_TOKEN_FACTOR) + 2.1, 4) for v in att_datr_checki_samples]
        att_datr_checki_n = len(att_datr_checki_scaled)
        att_datr_checki_mean = sum(att_datr_checki_scaled) / float(att_datr_checki_n)
        att_datr_checki_var = sum((x - att_datr_checki_mean) ** 2 for x in att_datr_checki_scaled) / float(att_datr_checki_n)
        att_datr_checki_std = math.sqrt(att_datr_checki_var) or 1e-6
        att_datr_checki_outliers = sum(1 for x in att_datr_checki_scaled if abs(x - att_datr_checki_mean) > 2.0 * att_datr_checki_std)
        return {
            "entity": "CheckinToken",
            "metric": "presence_rate",
            "count": att_datr_checki_n,
            "mean": round(att_datr_checki_mean, 4),
            "std_dev": round(att_datr_checki_std, 4),
            "outliers": att_datr_checki_outliers,
        }

    def filter_checkin_token_above_datr(self, min_presence_rate: float = 24.0) -> List[AttendanceDataTransformerCheckinTokenRecord]:
        """Return CheckinToken records in data_transformer where presence_rate_datr >= threshold."""
        return [r for r in self._att_datr_checki_registry.values() if r.presence_rate_datr >= min_presence_rate]

    def export_checkin_token_snapshot_datr(self) -> str:
        """Serialize CheckinToken data_transformer registry state as JSON snapshot."""
        att_datr_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_datr_stage,
                "presence_rate": r.presence_rate_datr,
                "score": r.compute_checkin_token_score_datr(),
            }
            for r in self._att_datr_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "data_transformer", "entity": "CheckinToken", "rows": att_datr_checki_rows}, indent=2)

@dataclass
class AttendanceDataTransformerBeaconSignalRecord:
    """ETL Data Transformer record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_datr_stage: str = "VERIFIED"
    checkin_latency_datr: float = 12.8
    att_datr_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "datr", "beacon_signal"])
    att_datr_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_datr(self, weight: float = 1.8) -> float:
        """Evaluate datr weighted checkin_latency score for BeaconSignal."""
        att_datr_beacon_raw = (self.checkin_latency_datr * weight) + 2.8
        att_datr_beacon_clamped = max(10.0, min(77.0, att_datr_beacon_raw))
        return round(att_datr_beacon_clamped, 4)

    def validate_beacon_signal_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal data_transformer invariants and checkin_latency bounds [10.0, 77.0]."""
        att_datr_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_datr_beacon_issues.append("ATT-datr-02: missing beacon_signal_id")
        if self.checkin_latency_datr < 10.0 or self.checkin_latency_datr > 77.0:
            att_datr_beacon_issues.append(f"ATT-datr-02: checkin_latency={self.checkin_latency_datr} outside [10.0, 77.0]")
        if self.attendance_datr_stage not in ATT_DATA_TRANSFORMER_STATES:
            att_datr_beacon_issues.append(f"ATT-datr-02: invalid stage {self.attendance_datr_stage}")
        return len(att_datr_beacon_issues) == 0, att_datr_beacon_issues


class AttendanceDataTransformerBeaconSignalProcessor:
    """ETL Data Transformer processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 77
    ATT_BEACON_SIGNAL_FACTOR = 1.8

    def __init__(self):
        self._att_datr_beacon_registry: Dict[str, AttendanceDataTransformerBeaconSignalRecord] = {}
        self._att_datr_beacon_audit: List[str] = []

    def upsert_beacon_signal_datr(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceDataTransformerBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in data_transformer."""
        att_datr_beacon_rec = AttendanceDataTransformerBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_datr_stage=stage,
            checkin_latency_datr=float(value),
        )
        self._att_datr_beacon_registry[rec_id] = att_datr_beacon_rec
        self._att_datr_beacon_audit.append(f"ATT:datr:BeaconSignal:{rec_id}={value:.2f}")
        return att_datr_beacon_rec

    def smooth_beacon_signal_series(self, att_datr_beacon_series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over BeaconSignal checkin_latency time series."""
        if not att_datr_beacon_series:
            return {"entity": "BeaconSignal", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        att_datr_beacon_ema = att_datr_beacon_series[0] * self.ATT_BEACON_SIGNAL_FACTOR
        att_datr_beacon_prev = att_datr_beacon_ema
        for att_datr_beacon_pt in att_datr_beacon_series[1:]:
            att_datr_beacon_prev = att_datr_beacon_ema
            att_datr_beacon_adj = (att_datr_beacon_pt * self.ATT_BEACON_SIGNAL_FACTOR) + 2.8
            att_datr_beacon_ema = (alpha * att_datr_beacon_adj) + ((1.0 - alpha) * att_datr_beacon_ema)
        return {
            "entity": "BeaconSignal",
            "metric": "checkin_latency",
            "ema": round(att_datr_beacon_ema, 4),
            "slope": round(att_datr_beacon_ema - att_datr_beacon_prev, 4),
        }

    def filter_beacon_signal_above_datr(self, min_checkin_latency: float = 13.5) -> List[AttendanceDataTransformerBeaconSignalRecord]:
        """Return BeaconSignal records in data_transformer where checkin_latency_datr >= threshold."""
        return [r for r in self._att_datr_beacon_registry.values() if r.checkin_latency_datr >= min_checkin_latency]

    def export_beacon_signal_snapshot_datr(self) -> str:
        """Serialize BeaconSignal data_transformer registry state as JSON snapshot."""
        att_datr_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_datr_stage,
                "checkin_latency": r.checkin_latency_datr,
                "score": r.compute_beacon_signal_score_datr(),
            }
            for r in self._att_datr_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "data_transformer", "entity": "BeaconSignal", "rows": att_datr_beacon_rows}, indent=2)

@dataclass
class AttendanceDataTransformerLeavePetitionRecord:
    """ETL Data Transformer record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_datr_stage: str = "EXCUSED"
    absence_streak_datr: float = 24.5
    att_datr_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "datr", "leave_petition"])
    att_datr_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_datr(self, weight: float = 1.12) -> float:
        """Evaluate datr weighted absence_streak score for LeavePetition."""
        att_datr_leave__raw = (self.absence_streak_datr * weight) + 3.5
        att_datr_leave__clamped = max(21.0, min(106.0, att_datr_leave__raw))
        return round(att_datr_leave__clamped, 4)

    def validate_leave_petition_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition data_transformer invariants and absence_streak bounds [21.0, 106.0]."""
        att_datr_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_datr_leave__issues.append("ATT-datr-03: missing leave_petition_id")
        if self.absence_streak_datr < 21.0 or self.absence_streak_datr > 106.0:
            att_datr_leave__issues.append(f"ATT-datr-03: absence_streak={self.absence_streak_datr} outside [21.0, 106.0]")
        if self.attendance_datr_stage not in ATT_DATA_TRANSFORMER_STATES:
            att_datr_leave__issues.append(f"ATT-datr-03: invalid stage {self.attendance_datr_stage}")
        return len(att_datr_leave__issues) == 0, att_datr_leave__issues


class AttendanceDataTransformerLeavePetitionProcessor:
    """ETL Data Transformer processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 106
    ATT_LEAVE_PETITION_FACTOR = 1.12

    def __init__(self):
        self._att_datr_leave__registry: Dict[str, AttendanceDataTransformerLeavePetitionRecord] = {}
        self._att_datr_leave__audit: List[str] = []

    def upsert_leave_petition_datr(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceDataTransformerLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in data_transformer."""
        att_datr_leave__rec = AttendanceDataTransformerLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_datr_stage=stage,
            absence_streak_datr=float(value),
        )
        self._att_datr_leave__registry[rec_id] = att_datr_leave__rec
        self._att_datr_leave__audit.append(f"ATT:datr:LeavePetition:{rec_id}={value:.2f}")
        return att_datr_leave__rec

    def quantiles_leave_petition_band(self, att_datr_leave__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LeavePetition absence_streak."""
        if not att_datr_leave__values:
            return {"entity": "LeavePetition", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_datr_leave__sorted = sorted(round(v * self.ATT_LEAVE_PETITION_FACTOR + 3.5, 4) for v in att_datr_leave__values)
        att_datr_leave__k = len(att_datr_leave__sorted) - 1
        att_datr_leave__p25 = att_datr_leave__sorted[int(0.25 * att_datr_leave__k)]
        att_datr_leave__p50 = att_datr_leave__sorted[int(0.50 * att_datr_leave__k)]
        att_datr_leave__p90 = att_datr_leave__sorted[int(0.90 * att_datr_leave__k)]
        return {
            "entity": "LeavePetition",
            "metric": "absence_streak",
            "p25": att_datr_leave__p25,
            "p50": att_datr_leave__p50,
            "p90": att_datr_leave__p90,
        }

    def filter_leave_petition_above_datr(self, min_absence_streak: float = 28.0) -> List[AttendanceDataTransformerLeavePetitionRecord]:
        """Return LeavePetition records in data_transformer where absence_streak_datr >= threshold."""
        return [r for r in self._att_datr_leave__registry.values() if r.absence_streak_datr >= min_absence_streak]

    def export_leave_petition_snapshot_datr(self) -> str:
        """Serialize LeavePetition data_transformer registry state as JSON snapshot."""
        att_datr_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_datr_stage,
                "absence_streak": r.absence_streak_datr,
                "score": r.compute_leave_petition_score_datr(),
            }
            for r in self._att_datr_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "data_transformer", "entity": "LeavePetition", "rows": att_datr_leave__rows}, indent=2)

@dataclass
class AttendanceDataTransformerRollCallSheetRecord:
    """ETL Data Transformer record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_datr_stage: str = "CLOSED"
    qr_entropy_datr: float = 11.2
    att_datr_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "datr", "roll_call_sheet"])
    att_datr_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_datr(self, weight: float = 1.29) -> float:
        """Evaluate datr weighted qr_entropy score for RollCallSheet."""
        att_datr_roll_c_raw = (self.qr_entropy_datr * weight) + 4.2
        att_datr_roll_c_clamped = max(7.0, min(135.0, att_datr_roll_c_raw))
        return round(att_datr_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet data_transformer invariants and qr_entropy bounds [7.0, 135.0]."""
        att_datr_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_datr_roll_c_issues.append("ATT-datr-04: missing roll_call_sheet_id")
        if self.qr_entropy_datr < 7.0 or self.qr_entropy_datr > 135.0:
            att_datr_roll_c_issues.append(f"ATT-datr-04: qr_entropy={self.qr_entropy_datr} outside [7.0, 135.0]")
        if self.attendance_datr_stage not in ATT_DATA_TRANSFORMER_STATES:
            att_datr_roll_c_issues.append(f"ATT-datr-04: invalid stage {self.attendance_datr_stage}")
        return len(att_datr_roll_c_issues) == 0, att_datr_roll_c_issues


class AttendanceDataTransformerRollCallSheetProcessor:
    """ETL Data Transformer processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 135
    ATT_ROLL_CALL_SHEET_FACTOR = 1.29

    def __init__(self):
        self._att_datr_roll_c_registry: Dict[str, AttendanceDataTransformerRollCallSheetRecord] = {}
        self._att_datr_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_datr(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceDataTransformerRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in data_transformer."""
        att_datr_roll_c_rec = AttendanceDataTransformerRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_datr_stage=stage,
            qr_entropy_datr=float(value),
        )
        self._att_datr_roll_c_registry[rec_id] = att_datr_roll_c_rec
        self._att_datr_roll_c_audit.append(f"ATT:datr:RollCallSheet:{rec_id}={value:.2f}")
        return att_datr_roll_c_rec

    def audit_roll_call_sheet_drift(self, att_datr_roll_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RollCallSheet threshold drift and integrity digest."""
        att_datr_roll_c_breaches = [x for x in att_datr_roll_c_obs if x < 7.0 or x > 135.0]
        att_datr_roll_c_digest_src = f"ATT:datr:RollCallSheet:{len(att_datr_roll_c_obs)}:{len(att_datr_roll_c_breaches)}"
        att_datr_roll_c_digest = hashlib.sha256(att_datr_roll_c_digest_src.encode("utf-8")).hexdigest()[:16]
        att_datr_roll_c_ratio = round(len(att_datr_roll_c_breaches) / float(len(att_datr_roll_c_obs)), 4) if att_datr_roll_c_obs else 0.0
        return {
            "entity": "RollCallSheet",
            "total": len(att_datr_roll_c_obs),
            "breaches": len(att_datr_roll_c_breaches),
            "breach_ratio": att_datr_roll_c_ratio,
            "digest": att_datr_roll_c_digest,
        }

    def filter_roll_call_sheet_above_datr(self, min_qr_entropy: float = 17.5) -> List[AttendanceDataTransformerRollCallSheetRecord]:
        """Return RollCallSheet records in data_transformer where qr_entropy_datr >= threshold."""
        return [r for r in self._att_datr_roll_c_registry.values() if r.qr_entropy_datr >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_datr(self) -> str:
        """Serialize RollCallSheet data_transformer registry state as JSON snapshot."""
        att_datr_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_datr_stage,
                "qr_entropy": r.qr_entropy_datr,
                "score": r.compute_roll_call_sheet_score_datr(),
            }
            for r in self._att_datr_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "data_transformer", "entity": "RollCallSheet", "rows": att_datr_roll_c_rows}, indent=2)

@dataclass
class AttendanceDataTransformerPresenceAnomalyRecord:
    """ETL Data Transformer record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_datr_stage: str = "OPENED"
    presence_rate_datr: float = 18.2
    att_datr_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "datr", "presence_anomaly"])
    att_datr_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_datr(self, weight: float = 1.46) -> float:
        """Evaluate datr weighted presence_rate score for PresenceAnomaly."""
        att_datr_presen_raw = (self.presence_rate_datr * weight) + 0.2
        att_datr_presen_clamped = max(18.0, min(164.0, att_datr_presen_raw))
        return round(att_datr_presen_clamped, 4)

    def validate_presence_anomaly_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly data_transformer invariants and presence_rate bounds [18.0, 164.0]."""
        att_datr_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_datr_presen_issues.append("ATT-datr-05: missing presence_anomaly_id")
        if self.presence_rate_datr < 18.0 or self.presence_rate_datr > 164.0:
            att_datr_presen_issues.append(f"ATT-datr-05: presence_rate={self.presence_rate_datr} outside [18.0, 164.0]")
        if self.attendance_datr_stage not in ATT_DATA_TRANSFORMER_STATES:
            att_datr_presen_issues.append(f"ATT-datr-05: invalid stage {self.attendance_datr_stage}")
        return len(att_datr_presen_issues) == 0, att_datr_presen_issues


class AttendanceDataTransformerPresenceAnomalyProcessor:
    """ETL Data Transformer processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 164
    ATT_PRESENCE_ANOMALY_FACTOR = 1.46

    def __init__(self):
        self._att_datr_presen_registry: Dict[str, AttendanceDataTransformerPresenceAnomalyRecord] = {}
        self._att_datr_presen_audit: List[str] = []

    def upsert_presence_anomaly_datr(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceDataTransformerPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in data_transformer."""
        att_datr_presen_rec = AttendanceDataTransformerPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_datr_stage=stage,
            presence_rate_datr=float(value),
        )
        self._att_datr_presen_registry[rec_id] = att_datr_presen_rec
        self._att_datr_presen_audit.append(f"ATT:datr:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_datr_presen_rec

    def entropy_presence_anomaly_buckets(self, att_datr_presen_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for PresenceAnomaly."""
        if not att_datr_presen_points:
            return {"entity": "PresenceAnomaly", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        att_datr_presen_lo, att_datr_presen_hi = min(att_datr_presen_points), max(att_datr_presen_points)
        att_datr_presen_span = (att_datr_presen_hi - att_datr_presen_lo) or 1.0
        att_datr_presen_hist = [0] * bins
        for att_datr_presen_p in att_datr_presen_points:
            att_datr_presen_bi = min(bins - 1, int(((att_datr_presen_p - att_datr_presen_lo) / att_datr_presen_span) * bins))
            att_datr_presen_hist[att_datr_presen_bi] += 1
        att_datr_presen_tot = float(len(att_datr_presen_points))
        att_datr_presen_ent = -sum((c / att_datr_presen_tot) * math.log2(c / att_datr_presen_tot) for c in att_datr_presen_hist if c > 0)
        return {
            "entity": "PresenceAnomaly",
            "bins": att_datr_presen_hist,
            "entropy": round(att_datr_presen_ent, 4),
        }

    def filter_presence_anomaly_above_datr(self, min_presence_rate: float = 32.0) -> List[AttendanceDataTransformerPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in data_transformer where presence_rate_datr >= threshold."""
        return [r for r in self._att_datr_presen_registry.values() if r.presence_rate_datr >= min_presence_rate]

    def export_presence_anomaly_snapshot_datr(self) -> str:
        """Serialize PresenceAnomaly data_transformer registry state as JSON snapshot."""
        att_datr_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_datr_stage,
                "presence_rate": r.presence_rate_datr,
                "score": r.compute_presence_anomaly_score_datr(),
            }
            for r in self._att_datr_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "data_transformer", "entity": "PresenceAnomaly", "rows": att_datr_presen_rows}, indent=2)

@dataclass
class AttendanceDataTransformerSessionWindowRecord:
    """ETL Data Transformer record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_datr_stage: str = "VERIFIED"
    checkin_latency_datr: float = 4.9
    att_datr_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "datr", "session_window"])
    att_datr_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_datr(self, weight: float = 1.63) -> float:
        """Evaluate datr weighted checkin_latency score for SessionWindow."""
        att_datr_sessio_raw = (self.checkin_latency_datr * weight) + 0.9
        att_datr_sessio_clamped = max(4.0, min(193.0, att_datr_sessio_raw))
        return round(att_datr_sessio_clamped, 4)

    def validate_session_window_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow data_transformer invariants and checkin_latency bounds [4.0, 193.0]."""
        att_datr_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_datr_sessio_issues.append("ATT-datr-06: missing session_window_id")
        if self.checkin_latency_datr < 4.0 or self.checkin_latency_datr > 193.0:
            att_datr_sessio_issues.append(f"ATT-datr-06: checkin_latency={self.checkin_latency_datr} outside [4.0, 193.0]")
        if self.attendance_datr_stage not in ATT_DATA_TRANSFORMER_STATES:
            att_datr_sessio_issues.append(f"ATT-datr-06: invalid stage {self.attendance_datr_stage}")
        return len(att_datr_sessio_issues) == 0, att_datr_sessio_issues


class AttendanceDataTransformerSessionWindowProcessor:
    """ETL Data Transformer processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 193
    ATT_SESSION_WINDOW_FACTOR = 1.63

    def __init__(self):
        self._att_datr_sessio_registry: Dict[str, AttendanceDataTransformerSessionWindowRecord] = {}
        self._att_datr_sessio_audit: List[str] = []

    def upsert_session_window_datr(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceDataTransformerSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in data_transformer."""
        att_datr_sessio_rec = AttendanceDataTransformerSessionWindowRecord(
            session_window_id=rec_id,
            attendance_datr_stage=stage,
            checkin_latency_datr=float(value),
        )
        self._att_datr_sessio_registry[rec_id] = att_datr_sessio_rec
        self._att_datr_sessio_audit.append(f"ATT:datr:SessionWindow:{rec_id}={value:.2f}")
        return att_datr_sessio_rec

    def evaluate_session_window_cohort(self, att_datr_sessio_samples: List[float]) -> Dict[str, Any]:
        """Compute SessionWindow cohort dispersion and z-score outlier count."""
        if not att_datr_sessio_samples:
            return {"entity": "SessionWindow", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        att_datr_sessio_scaled = [round((v * self.ATT_SESSION_WINDOW_FACTOR) + 0.9, 4) for v in att_datr_sessio_samples]
        att_datr_sessio_n = len(att_datr_sessio_scaled)
        att_datr_sessio_mean = sum(att_datr_sessio_scaled) / float(att_datr_sessio_n)
        att_datr_sessio_var = sum((x - att_datr_sessio_mean) ** 2 for x in att_datr_sessio_scaled) / float(att_datr_sessio_n)
        att_datr_sessio_std = math.sqrt(att_datr_sessio_var) or 1e-6
        att_datr_sessio_outliers = sum(1 for x in att_datr_sessio_scaled if abs(x - att_datr_sessio_mean) > 2.0 * att_datr_sessio_std)
        return {
            "entity": "SessionWindow",
            "metric": "checkin_latency",
            "count": att_datr_sessio_n,
            "mean": round(att_datr_sessio_mean, 4),
            "std_dev": round(att_datr_sessio_std, 4),
            "outliers": att_datr_sessio_outliers,
        }

    def filter_session_window_above_datr(self, min_checkin_latency: float = 21.5) -> List[AttendanceDataTransformerSessionWindowRecord]:
        """Return SessionWindow records in data_transformer where checkin_latency_datr >= threshold."""
        return [r for r in self._att_datr_sessio_registry.values() if r.checkin_latency_datr >= min_checkin_latency]

    def export_session_window_snapshot_datr(self) -> str:
        """Serialize SessionWindow data_transformer registry state as JSON snapshot."""
        att_datr_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_datr_stage,
                "checkin_latency": r.checkin_latency_datr,
                "score": r.compute_session_window_score_datr(),
            }
            for r in self._att_datr_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "data_transformer", "entity": "SessionWindow", "rows": att_datr_sessio_rows}, indent=2)
