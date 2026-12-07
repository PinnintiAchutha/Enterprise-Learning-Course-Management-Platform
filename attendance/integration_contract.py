"""Enterprise LMS Attendance: API Integration Contract.

Domain Code: ATT | Module: attendance.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_INTEGRATION_CONTRACT_VERSION = "2.6.6"
ATT_INTEGRATION_CONTRACT_SEED = 246
ATT_INTEGRATION_CONTRACT_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_INTEGRATION_CONTRACT_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceIntegrationContractDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.71
    checkin_latency: float = 1.3
    absence_streak: float = 76.0
    qr_entropy: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_integration_contract_246"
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

class AttendanceIntegrationContractService:
    """Specialized API Integration Contract controller for Attendance (ATT)."""

    def __init__(self, capacity: int = 346):
        self.capacity = capacity
        self._attendance_integration_contract_items: Dict[str, AttendanceIntegrationContractDescriptor] = {}
        self._attendance_integration_contract_events: List[str] = []

    def register_checkin_token_att(self, item: AttendanceIntegrationContractDescriptor) -> AttendanceIntegrationContractDescriptor:
        """Register CheckinToken descriptor inside Attendance integration_contract."""
        uid = item.attendance_uid
        self._attendance_integration_contract_items[uid] = item
        self._attendance_integration_contract_events.append(f"ATT:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_beacon_signal_att(self) -> Dict[str, Any]:
        """Summarize presence_rate and checkin_latency across registered BeaconSignal records."""
        items = list(self._attendance_integration_contract_items.values())
        if not items:
            return {"domain": "attendance", "archetype": "integration_contract", "count": 0, "presence_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "presence_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checkin_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "attendance",
            "archetype": "integration_contract",
            "count": len(items),
            "presence_rate_avg": round(avg_m0, 4),
            "checkin_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AttendanceIntegrationContractCheckinTokenRecord:
    """API Integration Contract record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_inco_stage: str = "OPENED"
    presence_rate_inco: float = 25.3
    att_inco_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "inco", "checkin_token"])
    att_inco_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_inco(self, weight: float = 1.76) -> float:
        """Evaluate inco weighted presence_rate score for CheckinToken."""
        att_inco_checki_raw = (self.presence_rate_inco * weight) + 3.3
        att_inco_checki_clamped = max(22.0, min(146.0, att_inco_checki_raw))
        return round(att_inco_checki_clamped, 4)

    def validate_checkin_token_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken integration_contract invariants and presence_rate bounds [22.0, 146.0]."""
        att_inco_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_inco_checki_issues.append("ATT-inco-01: missing checkin_token_id")
        if self.presence_rate_inco < 22.0 or self.presence_rate_inco > 146.0:
            att_inco_checki_issues.append(f"ATT-inco-01: presence_rate={self.presence_rate_inco} outside [22.0, 146.0]")
        if self.attendance_inco_stage not in ATT_INTEGRATION_CONTRACT_STATES:
            att_inco_checki_issues.append(f"ATT-inco-01: invalid stage {self.attendance_inco_stage}")
        return len(att_inco_checki_issues) == 0, att_inco_checki_issues


class AttendanceIntegrationContractCheckinTokenProcessor:
    """API Integration Contract processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 146
    ATT_CHECKIN_TOKEN_FACTOR = 1.76

    def __init__(self):
        self._att_inco_checki_registry: Dict[str, AttendanceIntegrationContractCheckinTokenRecord] = {}
        self._att_inco_checki_audit: List[str] = []

    def upsert_checkin_token_inco(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceIntegrationContractCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in integration_contract."""
        att_inco_checki_rec = AttendanceIntegrationContractCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_inco_stage=stage,
            presence_rate_inco=float(value),
        )
        self._att_inco_checki_registry[rec_id] = att_inco_checki_rec
        self._att_inco_checki_audit.append(f"ATT:inco:CheckinToken:{rec_id}={value:.2f}")
        return att_inco_checki_rec

    def entropy_checkin_token_buckets(self, att_inco_checki_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CheckinToken."""
        if not att_inco_checki_points:
            return {"entity": "CheckinToken", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        att_inco_checki_lo, att_inco_checki_hi = min(att_inco_checki_points), max(att_inco_checki_points)
        att_inco_checki_span = (att_inco_checki_hi - att_inco_checki_lo) or 1.0
        att_inco_checki_hist = [0] * bins
        for att_inco_checki_p in att_inco_checki_points:
            att_inco_checki_bi = min(bins - 1, int(((att_inco_checki_p - att_inco_checki_lo) / att_inco_checki_span) * bins))
            att_inco_checki_hist[att_inco_checki_bi] += 1
        att_inco_checki_tot = float(len(att_inco_checki_points))
        att_inco_checki_ent = -sum((c / att_inco_checki_tot) * math.log2(c / att_inco_checki_tot) for c in att_inco_checki_hist if c > 0)
        return {
            "entity": "CheckinToken",
            "bins": att_inco_checki_hist,
            "entropy": round(att_inco_checki_ent, 4),
        }

    def filter_checkin_token_above_inco(self, min_presence_rate: float = 22.0) -> List[AttendanceIntegrationContractCheckinTokenRecord]:
        """Return CheckinToken records in integration_contract where presence_rate_inco >= threshold."""
        return [r for r in self._att_inco_checki_registry.values() if r.presence_rate_inco >= min_presence_rate]

    def export_checkin_token_snapshot_inco(self) -> str:
        """Serialize CheckinToken integration_contract registry state as JSON snapshot."""
        att_inco_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_inco_stage,
                "presence_rate": r.presence_rate_inco,
                "score": r.compute_checkin_token_score_inco(),
            }
            for r in self._att_inco_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "integration_contract", "entity": "CheckinToken", "rows": att_inco_checki_rows}, indent=2)

@dataclass
class AttendanceIntegrationContractBeaconSignalRecord:
    """API Integration Contract record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_inco_stage: str = "VERIFIED"
    checkin_latency_inco: float = 12.4
    att_inco_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "inco", "beacon_signal"])
    att_inco_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_inco(self, weight: float = 1.08) -> float:
        """Evaluate inco weighted checkin_latency score for BeaconSignal."""
        att_inco_beacon_raw = (self.checkin_latency_inco * weight) + 4.4
        att_inco_beacon_clamped = max(8.0, min(175.0, att_inco_beacon_raw))
        return round(att_inco_beacon_clamped, 4)

    def validate_beacon_signal_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal integration_contract invariants and checkin_latency bounds [8.0, 175.0]."""
        att_inco_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_inco_beacon_issues.append("ATT-inco-02: missing beacon_signal_id")
        if self.checkin_latency_inco < 8.0 or self.checkin_latency_inco > 175.0:
            att_inco_beacon_issues.append(f"ATT-inco-02: checkin_latency={self.checkin_latency_inco} outside [8.0, 175.0]")
        if self.attendance_inco_stage not in ATT_INTEGRATION_CONTRACT_STATES:
            att_inco_beacon_issues.append(f"ATT-inco-02: invalid stage {self.attendance_inco_stage}")
        return len(att_inco_beacon_issues) == 0, att_inco_beacon_issues


class AttendanceIntegrationContractBeaconSignalProcessor:
    """API Integration Contract processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 175
    ATT_BEACON_SIGNAL_FACTOR = 1.08

    def __init__(self):
        self._att_inco_beacon_registry: Dict[str, AttendanceIntegrationContractBeaconSignalRecord] = {}
        self._att_inco_beacon_audit: List[str] = []

    def upsert_beacon_signal_inco(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceIntegrationContractBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in integration_contract."""
        att_inco_beacon_rec = AttendanceIntegrationContractBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_inco_stage=stage,
            checkin_latency_inco=float(value),
        )
        self._att_inco_beacon_registry[rec_id] = att_inco_beacon_rec
        self._att_inco_beacon_audit.append(f"ATT:inco:BeaconSignal:{rec_id}={value:.2f}")
        return att_inco_beacon_rec

    def evaluate_beacon_signal_cohort(self, att_inco_beacon_samples: List[float]) -> Dict[str, Any]:
        """Compute BeaconSignal cohort dispersion and z-score outlier count."""
        if not att_inco_beacon_samples:
            return {"entity": "BeaconSignal", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        att_inco_beacon_scaled = [round((v * self.ATT_BEACON_SIGNAL_FACTOR) + 4.4, 4) for v in att_inco_beacon_samples]
        att_inco_beacon_n = len(att_inco_beacon_scaled)
        att_inco_beacon_mean = sum(att_inco_beacon_scaled) / float(att_inco_beacon_n)
        att_inco_beacon_var = sum((x - att_inco_beacon_mean) ** 2 for x in att_inco_beacon_scaled) / float(att_inco_beacon_n)
        att_inco_beacon_std = math.sqrt(att_inco_beacon_var) or 1e-6
        att_inco_beacon_outliers = sum(1 for x in att_inco_beacon_scaled if abs(x - att_inco_beacon_mean) > 2.0 * att_inco_beacon_std)
        return {
            "entity": "BeaconSignal",
            "metric": "checkin_latency",
            "count": att_inco_beacon_n,
            "mean": round(att_inco_beacon_mean, 4),
            "std_dev": round(att_inco_beacon_std, 4),
            "outliers": att_inco_beacon_outliers,
        }

    def filter_beacon_signal_above_inco(self, min_checkin_latency: float = 11.5) -> List[AttendanceIntegrationContractBeaconSignalRecord]:
        """Return BeaconSignal records in integration_contract where checkin_latency_inco >= threshold."""
        return [r for r in self._att_inco_beacon_registry.values() if r.checkin_latency_inco >= min_checkin_latency]

    def export_beacon_signal_snapshot_inco(self) -> str:
        """Serialize BeaconSignal integration_contract registry state as JSON snapshot."""
        att_inco_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_inco_stage,
                "checkin_latency": r.checkin_latency_inco,
                "score": r.compute_beacon_signal_score_inco(),
            }
            for r in self._att_inco_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "integration_contract", "entity": "BeaconSignal", "rows": att_inco_beacon_rows}, indent=2)

@dataclass
class AttendanceIntegrationContractLeavePetitionRecord:
    """API Integration Contract record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_inco_stage: str = "EXCUSED"
    absence_streak_inco: float = 19.8
    att_inco_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "inco", "leave_petition"])
    att_inco_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_inco(self, weight: float = 1.25) -> float:
        """Evaluate inco weighted absence_streak score for LeavePetition."""
        att_inco_leave__raw = (self.absence_streak_inco * weight) + 0.8
        att_inco_leave__clamped = max(19.0, min(54.0, att_inco_leave__raw))
        return round(att_inco_leave__clamped, 4)

    def validate_leave_petition_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition integration_contract invariants and absence_streak bounds [19.0, 54.0]."""
        att_inco_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_inco_leave__issues.append("ATT-inco-03: missing leave_petition_id")
        if self.absence_streak_inco < 19.0 or self.absence_streak_inco > 54.0:
            att_inco_leave__issues.append(f"ATT-inco-03: absence_streak={self.absence_streak_inco} outside [19.0, 54.0]")
        if self.attendance_inco_stage not in ATT_INTEGRATION_CONTRACT_STATES:
            att_inco_leave__issues.append(f"ATT-inco-03: invalid stage {self.attendance_inco_stage}")
        return len(att_inco_leave__issues) == 0, att_inco_leave__issues


class AttendanceIntegrationContractLeavePetitionProcessor:
    """API Integration Contract processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 54
    ATT_LEAVE_PETITION_FACTOR = 1.25

    def __init__(self):
        self._att_inco_leave__registry: Dict[str, AttendanceIntegrationContractLeavePetitionRecord] = {}
        self._att_inco_leave__audit: List[str] = []

    def upsert_leave_petition_inco(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceIntegrationContractLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in integration_contract."""
        att_inco_leave__rec = AttendanceIntegrationContractLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_inco_stage=stage,
            absence_streak_inco=float(value),
        )
        self._att_inco_leave__registry[rec_id] = att_inco_leave__rec
        self._att_inco_leave__audit.append(f"ATT:inco:LeavePetition:{rec_id}={value:.2f}")
        return att_inco_leave__rec

    def smooth_leave_petition_series(self, att_inco_leave__series: List[float], alpha: float = 0.23) -> Dict[str, Any]:
        """Apply exponential smoothing over LeavePetition absence_streak time series."""
        if not att_inco_leave__series:
            return {"entity": "LeavePetition", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        att_inco_leave__ema = att_inco_leave__series[0] * self.ATT_LEAVE_PETITION_FACTOR
        att_inco_leave__prev = att_inco_leave__ema
        for att_inco_leave__pt in att_inco_leave__series[1:]:
            att_inco_leave__prev = att_inco_leave__ema
            att_inco_leave__adj = (att_inco_leave__pt * self.ATT_LEAVE_PETITION_FACTOR) + 0.8
            att_inco_leave__ema = (alpha * att_inco_leave__adj) + ((1.0 - alpha) * att_inco_leave__ema)
        return {
            "entity": "LeavePetition",
            "metric": "absence_streak",
            "ema": round(att_inco_leave__ema, 4),
            "slope": round(att_inco_leave__ema - att_inco_leave__prev, 4),
        }

    def filter_leave_petition_above_inco(self, min_absence_streak: float = 26.0) -> List[AttendanceIntegrationContractLeavePetitionRecord]:
        """Return LeavePetition records in integration_contract where absence_streak_inco >= threshold."""
        return [r for r in self._att_inco_leave__registry.values() if r.absence_streak_inco >= min_absence_streak]

    def export_leave_petition_snapshot_inco(self) -> str:
        """Serialize LeavePetition integration_contract registry state as JSON snapshot."""
        att_inco_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_inco_stage,
                "absence_streak": r.absence_streak_inco,
                "score": r.compute_leave_petition_score_inco(),
            }
            for r in self._att_inco_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "integration_contract", "entity": "LeavePetition", "rows": att_inco_leave__rows}, indent=2)

@dataclass
class AttendanceIntegrationContractRollCallSheetRecord:
    """API Integration Contract record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_inco_stage: str = "CLOSED"
    qr_entropy_inco: float = 6.9
    att_inco_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "inco", "roll_call_sheet"])
    att_inco_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_inco(self, weight: float = 1.42) -> float:
        """Evaluate inco weighted qr_entropy score for RollCallSheet."""
        att_inco_roll_c_raw = (self.qr_entropy_inco * weight) + 1.9
        att_inco_roll_c_clamped = max(5.0, min(83.0, att_inco_roll_c_raw))
        return round(att_inco_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet integration_contract invariants and qr_entropy bounds [5.0, 83.0]."""
        att_inco_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_inco_roll_c_issues.append("ATT-inco-04: missing roll_call_sheet_id")
        if self.qr_entropy_inco < 5.0 or self.qr_entropy_inco > 83.0:
            att_inco_roll_c_issues.append(f"ATT-inco-04: qr_entropy={self.qr_entropy_inco} outside [5.0, 83.0]")
        if self.attendance_inco_stage not in ATT_INTEGRATION_CONTRACT_STATES:
            att_inco_roll_c_issues.append(f"ATT-inco-04: invalid stage {self.attendance_inco_stage}")
        return len(att_inco_roll_c_issues) == 0, att_inco_roll_c_issues


class AttendanceIntegrationContractRollCallSheetProcessor:
    """API Integration Contract processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 83
    ATT_ROLL_CALL_SHEET_FACTOR = 1.42

    def __init__(self):
        self._att_inco_roll_c_registry: Dict[str, AttendanceIntegrationContractRollCallSheetRecord] = {}
        self._att_inco_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_inco(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceIntegrationContractRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in integration_contract."""
        att_inco_roll_c_rec = AttendanceIntegrationContractRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_inco_stage=stage,
            qr_entropy_inco=float(value),
        )
        self._att_inco_roll_c_registry[rec_id] = att_inco_roll_c_rec
        self._att_inco_roll_c_audit.append(f"ATT:inco:RollCallSheet:{rec_id}={value:.2f}")
        return att_inco_roll_c_rec

    def quantiles_roll_call_sheet_band(self, att_inco_roll_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RollCallSheet qr_entropy."""
        if not att_inco_roll_c_values:
            return {"entity": "RollCallSheet", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_inco_roll_c_sorted = sorted(round(v * self.ATT_ROLL_CALL_SHEET_FACTOR + 1.9, 4) for v in att_inco_roll_c_values)
        att_inco_roll_c_k = len(att_inco_roll_c_sorted) - 1
        att_inco_roll_c_p25 = att_inco_roll_c_sorted[int(0.25 * att_inco_roll_c_k)]
        att_inco_roll_c_p50 = att_inco_roll_c_sorted[int(0.50 * att_inco_roll_c_k)]
        att_inco_roll_c_p90 = att_inco_roll_c_sorted[int(0.90 * att_inco_roll_c_k)]
        return {
            "entity": "RollCallSheet",
            "metric": "qr_entropy",
            "p25": att_inco_roll_c_p25,
            "p50": att_inco_roll_c_p50,
            "p90": att_inco_roll_c_p90,
        }

    def filter_roll_call_sheet_above_inco(self, min_qr_entropy: float = 15.5) -> List[AttendanceIntegrationContractRollCallSheetRecord]:
        """Return RollCallSheet records in integration_contract where qr_entropy_inco >= threshold."""
        return [r for r in self._att_inco_roll_c_registry.values() if r.qr_entropy_inco >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_inco(self) -> str:
        """Serialize RollCallSheet integration_contract registry state as JSON snapshot."""
        att_inco_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_inco_stage,
                "qr_entropy": r.qr_entropy_inco,
                "score": r.compute_roll_call_sheet_score_inco(),
            }
            for r in self._att_inco_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "integration_contract", "entity": "RollCallSheet", "rows": att_inco_roll_c_rows}, indent=2)

@dataclass
class AttendanceIntegrationContractPresenceAnomalyRecord:
    """API Integration Contract record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_inco_stage: str = "OPENED"
    presence_rate_inco: float = 19.0
    att_inco_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "inco", "presence_anomaly"])
    att_inco_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_inco(self, weight: float = 1.59) -> float:
        """Evaluate inco weighted presence_rate score for PresenceAnomaly."""
        att_inco_presen_raw = (self.presence_rate_inco * weight) + 3.0
        att_inco_presen_clamped = max(16.0, min(112.0, att_inco_presen_raw))
        return round(att_inco_presen_clamped, 4)

    def validate_presence_anomaly_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly integration_contract invariants and presence_rate bounds [16.0, 112.0]."""
        att_inco_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_inco_presen_issues.append("ATT-inco-05: missing presence_anomaly_id")
        if self.presence_rate_inco < 16.0 or self.presence_rate_inco > 112.0:
            att_inco_presen_issues.append(f"ATT-inco-05: presence_rate={self.presence_rate_inco} outside [16.0, 112.0]")
        if self.attendance_inco_stage not in ATT_INTEGRATION_CONTRACT_STATES:
            att_inco_presen_issues.append(f"ATT-inco-05: invalid stage {self.attendance_inco_stage}")
        return len(att_inco_presen_issues) == 0, att_inco_presen_issues


class AttendanceIntegrationContractPresenceAnomalyProcessor:
    """API Integration Contract processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 112
    ATT_PRESENCE_ANOMALY_FACTOR = 1.59

    def __init__(self):
        self._att_inco_presen_registry: Dict[str, AttendanceIntegrationContractPresenceAnomalyRecord] = {}
        self._att_inco_presen_audit: List[str] = []

    def upsert_presence_anomaly_inco(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceIntegrationContractPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in integration_contract."""
        att_inco_presen_rec = AttendanceIntegrationContractPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_inco_stage=stage,
            presence_rate_inco=float(value),
        )
        self._att_inco_presen_registry[rec_id] = att_inco_presen_rec
        self._att_inco_presen_audit.append(f"ATT:inco:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_inco_presen_rec

    def audit_presence_anomaly_drift(self, att_inco_presen_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PresenceAnomaly threshold drift and integrity digest."""
        att_inco_presen_breaches = [x for x in att_inco_presen_obs if x < 16.0 or x > 112.0]
        att_inco_presen_digest_src = f"ATT:inco:PresenceAnomaly:{len(att_inco_presen_obs)}:{len(att_inco_presen_breaches)}"
        att_inco_presen_digest = hashlib.sha256(att_inco_presen_digest_src.encode("utf-8")).hexdigest()[:16]
        att_inco_presen_ratio = round(len(att_inco_presen_breaches) / float(len(att_inco_presen_obs)), 4) if att_inco_presen_obs else 0.0
        return {
            "entity": "PresenceAnomaly",
            "total": len(att_inco_presen_obs),
            "breaches": len(att_inco_presen_breaches),
            "breach_ratio": att_inco_presen_ratio,
            "digest": att_inco_presen_digest,
        }

    def filter_presence_anomaly_above_inco(self, min_presence_rate: float = 30.0) -> List[AttendanceIntegrationContractPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in integration_contract where presence_rate_inco >= threshold."""
        return [r for r in self._att_inco_presen_registry.values() if r.presence_rate_inco >= min_presence_rate]

    def export_presence_anomaly_snapshot_inco(self) -> str:
        """Serialize PresenceAnomaly integration_contract registry state as JSON snapshot."""
        att_inco_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_inco_stage,
                "presence_rate": r.presence_rate_inco,
                "score": r.compute_presence_anomaly_score_inco(),
            }
            for r in self._att_inco_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "integration_contract", "entity": "PresenceAnomaly", "rows": att_inco_presen_rows}, indent=2)

@dataclass
class AttendanceIntegrationContractSessionWindowRecord:
    """API Integration Contract record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_inco_stage: str = "VERIFIED"
    checkin_latency_inco: float = 6.1
    att_inco_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "inco", "session_window"])
    att_inco_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_inco(self, weight: float = 1.76) -> float:
        """Evaluate inco weighted checkin_latency score for SessionWindow."""
        att_inco_sessio_raw = (self.checkin_latency_inco * weight) + 4.1
        att_inco_sessio_clamped = max(2.0, min(141.0, att_inco_sessio_raw))
        return round(att_inco_sessio_clamped, 4)

    def validate_session_window_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow integration_contract invariants and checkin_latency bounds [2.0, 141.0]."""
        att_inco_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_inco_sessio_issues.append("ATT-inco-06: missing session_window_id")
        if self.checkin_latency_inco < 2.0 or self.checkin_latency_inco > 141.0:
            att_inco_sessio_issues.append(f"ATT-inco-06: checkin_latency={self.checkin_latency_inco} outside [2.0, 141.0]")
        if self.attendance_inco_stage not in ATT_INTEGRATION_CONTRACT_STATES:
            att_inco_sessio_issues.append(f"ATT-inco-06: invalid stage {self.attendance_inco_stage}")
        return len(att_inco_sessio_issues) == 0, att_inco_sessio_issues


class AttendanceIntegrationContractSessionWindowProcessor:
    """API Integration Contract processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 141
    ATT_SESSION_WINDOW_FACTOR = 1.76

    def __init__(self):
        self._att_inco_sessio_registry: Dict[str, AttendanceIntegrationContractSessionWindowRecord] = {}
        self._att_inco_sessio_audit: List[str] = []

    def upsert_session_window_inco(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceIntegrationContractSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in integration_contract."""
        att_inco_sessio_rec = AttendanceIntegrationContractSessionWindowRecord(
            session_window_id=rec_id,
            attendance_inco_stage=stage,
            checkin_latency_inco=float(value),
        )
        self._att_inco_sessio_registry[rec_id] = att_inco_sessio_rec
        self._att_inco_sessio_audit.append(f"ATT:inco:SessionWindow:{rec_id}={value:.2f}")
        return att_inco_sessio_rec

    def entropy_session_window_buckets(self, att_inco_sessio_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for SessionWindow."""
        if not att_inco_sessio_points:
            return {"entity": "SessionWindow", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        att_inco_sessio_lo, att_inco_sessio_hi = min(att_inco_sessio_points), max(att_inco_sessio_points)
        att_inco_sessio_span = (att_inco_sessio_hi - att_inco_sessio_lo) or 1.0
        att_inco_sessio_hist = [0] * bins
        for att_inco_sessio_p in att_inco_sessio_points:
            att_inco_sessio_bi = min(bins - 1, int(((att_inco_sessio_p - att_inco_sessio_lo) / att_inco_sessio_span) * bins))
            att_inco_sessio_hist[att_inco_sessio_bi] += 1
        att_inco_sessio_tot = float(len(att_inco_sessio_points))
        att_inco_sessio_ent = -sum((c / att_inco_sessio_tot) * math.log2(c / att_inco_sessio_tot) for c in att_inco_sessio_hist if c > 0)
        return {
            "entity": "SessionWindow",
            "bins": att_inco_sessio_hist,
            "entropy": round(att_inco_sessio_ent, 4),
        }

    def filter_session_window_above_inco(self, min_checkin_latency: float = 19.5) -> List[AttendanceIntegrationContractSessionWindowRecord]:
        """Return SessionWindow records in integration_contract where checkin_latency_inco >= threshold."""
        return [r for r in self._att_inco_sessio_registry.values() if r.checkin_latency_inco >= min_checkin_latency]

    def export_session_window_snapshot_inco(self) -> str:
        """Serialize SessionWindow integration_contract registry state as JSON snapshot."""
        att_inco_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_inco_stage,
                "checkin_latency": r.checkin_latency_inco,
                "score": r.compute_session_window_score_inco(),
            }
            for r in self._att_inco_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "integration_contract", "entity": "SessionWindow", "rows": att_inco_sessio_rows}, indent=2)
