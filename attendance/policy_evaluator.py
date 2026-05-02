"""Enterprise LMS Attendance: Institutional Policy Evaluator.

Domain Code: ATT | Module: attendance.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_POLICY_EVALUATOR_VERSION = "2.6.0"
ATT_POLICY_EVALUATOR_SEED = 190
ATT_POLICY_EVALUATOR_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_POLICY_EVALUATOR_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendancePolicyEvaluatorDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.65
    checkin_latency: float = 1.5
    absence_streak: float = 20.0
    qr_entropy: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_policy_evaluator_190"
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

class AttendancePolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Attendance (ATT)."""

    def __init__(self, capacity: int = 290):
        self.capacity = capacity
        self._attendance_policy_evaluator_items: Dict[str, AttendancePolicyEvaluatorDescriptor] = {}
        self._attendance_policy_evaluator_events: List[str] = []

    def register_checkin_token_att(self, item: AttendancePolicyEvaluatorDescriptor) -> AttendancePolicyEvaluatorDescriptor:
        """Register CheckinToken descriptor inside Attendance policy_evaluator."""
        uid = item.attendance_uid
        self._attendance_policy_evaluator_items[uid] = item
        self._attendance_policy_evaluator_events.append(f"ATT:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_beacon_signal_att(self) -> Dict[str, Any]:
        """Summarize presence_rate and checkin_latency across registered BeaconSignal records."""
        items = list(self._attendance_policy_evaluator_items.values())
        if not items:
            return {"domain": "attendance", "archetype": "policy_evaluator", "count": 0, "presence_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "presence_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checkin_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "attendance",
            "archetype": "policy_evaluator",
            "count": len(items),
            "presence_rate_avg": round(avg_m0, 4),
            "checkin_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AttendancePolicyEvaluatorCheckinTokenRecord:
    """Institutional Policy Evaluator record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_poev_stage: str = "OPENED"
    presence_rate_poev: float = 16.6
    att_poev_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "poev", "checkin_token"])
    att_poev_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_poev(self, weight: float = 1.2) -> float:
        """Evaluate poev weighted presence_rate score for CheckinToken."""
        att_poev_checki_raw = (self.presence_rate_poev * weight) + 0.6
        att_poev_checki_clamped = max(16.0, min(90.0, att_poev_checki_raw))
        return round(att_poev_checki_clamped, 4)

    def validate_checkin_token_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken policy_evaluator invariants and presence_rate bounds [16.0, 90.0]."""
        att_poev_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_poev_checki_issues.append("ATT-poev-01: missing checkin_token_id")
        if self.presence_rate_poev < 16.0 or self.presence_rate_poev > 90.0:
            att_poev_checki_issues.append(f"ATT-poev-01: presence_rate={self.presence_rate_poev} outside [16.0, 90.0]")
        if self.attendance_poev_stage not in ATT_POLICY_EVALUATOR_STATES:
            att_poev_checki_issues.append(f"ATT-poev-01: invalid stage {self.attendance_poev_stage}")
        return len(att_poev_checki_issues) == 0, att_poev_checki_issues


class AttendancePolicyEvaluatorCheckinTokenProcessor:
    """Institutional Policy Evaluator processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 90
    ATT_CHECKIN_TOKEN_FACTOR = 1.2

    def __init__(self):
        self._att_poev_checki_registry: Dict[str, AttendancePolicyEvaluatorCheckinTokenRecord] = {}
        self._att_poev_checki_audit: List[str] = []

    def upsert_checkin_token_poev(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendancePolicyEvaluatorCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in policy_evaluator."""
        att_poev_checki_rec = AttendancePolicyEvaluatorCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_poev_stage=stage,
            presence_rate_poev=float(value),
        )
        self._att_poev_checki_registry[rec_id] = att_poev_checki_rec
        self._att_poev_checki_audit.append(f"ATT:poev:CheckinToken:{rec_id}={value:.2f}")
        return att_poev_checki_rec

    def smooth_checkin_token_series(self, att_poev_checki_series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over CheckinToken presence_rate time series."""
        if not att_poev_checki_series:
            return {"entity": "CheckinToken", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        att_poev_checki_ema = att_poev_checki_series[0] * self.ATT_CHECKIN_TOKEN_FACTOR
        att_poev_checki_prev = att_poev_checki_ema
        for att_poev_checki_pt in att_poev_checki_series[1:]:
            att_poev_checki_prev = att_poev_checki_ema
            att_poev_checki_adj = (att_poev_checki_pt * self.ATT_CHECKIN_TOKEN_FACTOR) + 0.6
            att_poev_checki_ema = (alpha * att_poev_checki_adj) + ((1.0 - alpha) * att_poev_checki_ema)
        return {
            "entity": "CheckinToken",
            "metric": "presence_rate",
            "ema": round(att_poev_checki_ema, 4),
            "slope": round(att_poev_checki_ema - att_poev_checki_prev, 4),
        }

    def filter_checkin_token_above_poev(self, min_presence_rate: float = 16.0) -> List[AttendancePolicyEvaluatorCheckinTokenRecord]:
        """Return CheckinToken records in policy_evaluator where presence_rate_poev >= threshold."""
        return [r for r in self._att_poev_checki_registry.values() if r.presence_rate_poev >= min_presence_rate]

    def export_checkin_token_snapshot_poev(self) -> str:
        """Serialize CheckinToken policy_evaluator registry state as JSON snapshot."""
        att_poev_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_poev_stage,
                "presence_rate": r.presence_rate_poev,
                "score": r.compute_checkin_token_score_poev(),
            }
            for r in self._att_poev_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "policy_evaluator", "entity": "CheckinToken", "rows": att_poev_checki_rows}, indent=2)

@dataclass
class AttendancePolicyEvaluatorBeaconSignalRecord:
    """Institutional Policy Evaluator record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_poev_stage: str = "VERIFIED"
    checkin_latency_poev: float = 2.8
    att_poev_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "poev", "beacon_signal"])
    att_poev_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_poev(self, weight: float = 1.37) -> float:
        """Evaluate poev weighted checkin_latency score for BeaconSignal."""
        att_poev_beacon_raw = (self.checkin_latency_poev * weight) + 0.8
        att_poev_beacon_clamped = max(2.0, min(119.0, att_poev_beacon_raw))
        return round(att_poev_beacon_clamped, 4)

    def validate_beacon_signal_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal policy_evaluator invariants and checkin_latency bounds [2.0, 119.0]."""
        att_poev_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_poev_beacon_issues.append("ATT-poev-02: missing beacon_signal_id")
        if self.checkin_latency_poev < 2.0 or self.checkin_latency_poev > 119.0:
            att_poev_beacon_issues.append(f"ATT-poev-02: checkin_latency={self.checkin_latency_poev} outside [2.0, 119.0]")
        if self.attendance_poev_stage not in ATT_POLICY_EVALUATOR_STATES:
            att_poev_beacon_issues.append(f"ATT-poev-02: invalid stage {self.attendance_poev_stage}")
        return len(att_poev_beacon_issues) == 0, att_poev_beacon_issues


class AttendancePolicyEvaluatorBeaconSignalProcessor:
    """Institutional Policy Evaluator processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 119
    ATT_BEACON_SIGNAL_FACTOR = 1.37

    def __init__(self):
        self._att_poev_beacon_registry: Dict[str, AttendancePolicyEvaluatorBeaconSignalRecord] = {}
        self._att_poev_beacon_audit: List[str] = []

    def upsert_beacon_signal_poev(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendancePolicyEvaluatorBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in policy_evaluator."""
        att_poev_beacon_rec = AttendancePolicyEvaluatorBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_poev_stage=stage,
            checkin_latency_poev=float(value),
        )
        self._att_poev_beacon_registry[rec_id] = att_poev_beacon_rec
        self._att_poev_beacon_audit.append(f"ATT:poev:BeaconSignal:{rec_id}={value:.2f}")
        return att_poev_beacon_rec

    def quantiles_beacon_signal_band(self, att_poev_beacon_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BeaconSignal checkin_latency."""
        if not att_poev_beacon_values:
            return {"entity": "BeaconSignal", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_poev_beacon_sorted = sorted(round(v * self.ATT_BEACON_SIGNAL_FACTOR + 0.8, 4) for v in att_poev_beacon_values)
        att_poev_beacon_k = len(att_poev_beacon_sorted) - 1
        att_poev_beacon_p25 = att_poev_beacon_sorted[int(0.25 * att_poev_beacon_k)]
        att_poev_beacon_p50 = att_poev_beacon_sorted[int(0.50 * att_poev_beacon_k)]
        att_poev_beacon_p90 = att_poev_beacon_sorted[int(0.90 * att_poev_beacon_k)]
        return {
            "entity": "BeaconSignal",
            "metric": "checkin_latency",
            "p25": att_poev_beacon_p25,
            "p50": att_poev_beacon_p50,
            "p90": att_poev_beacon_p90,
        }

    def filter_beacon_signal_above_poev(self, min_checkin_latency: float = 5.5) -> List[AttendancePolicyEvaluatorBeaconSignalRecord]:
        """Return BeaconSignal records in policy_evaluator where checkin_latency_poev >= threshold."""
        return [r for r in self._att_poev_beacon_registry.values() if r.checkin_latency_poev >= min_checkin_latency]

    def export_beacon_signal_snapshot_poev(self) -> str:
        """Serialize BeaconSignal policy_evaluator registry state as JSON snapshot."""
        att_poev_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_poev_stage,
                "checkin_latency": r.checkin_latency_poev,
                "score": r.compute_beacon_signal_score_poev(),
            }
            for r in self._att_poev_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "policy_evaluator", "entity": "BeaconSignal", "rows": att_poev_beacon_rows}, indent=2)

@dataclass
class AttendancePolicyEvaluatorLeavePetitionRecord:
    """Institutional Policy Evaluator record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_poev_stage: str = "EXCUSED"
    absence_streak_poev: float = 14.0
    att_poev_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "poev", "leave_petition"])
    att_poev_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_poev(self, weight: float = 1.54) -> float:
        """Evaluate poev weighted absence_streak score for LeavePetition."""
        att_poev_leave__raw = (self.absence_streak_poev * weight) + 1.0
        att_poev_leave__clamped = max(13.0, min(148.0, att_poev_leave__raw))
        return round(att_poev_leave__clamped, 4)

    def validate_leave_petition_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition policy_evaluator invariants and absence_streak bounds [13.0, 148.0]."""
        att_poev_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_poev_leave__issues.append("ATT-poev-03: missing leave_petition_id")
        if self.absence_streak_poev < 13.0 or self.absence_streak_poev > 148.0:
            att_poev_leave__issues.append(f"ATT-poev-03: absence_streak={self.absence_streak_poev} outside [13.0, 148.0]")
        if self.attendance_poev_stage not in ATT_POLICY_EVALUATOR_STATES:
            att_poev_leave__issues.append(f"ATT-poev-03: invalid stage {self.attendance_poev_stage}")
        return len(att_poev_leave__issues) == 0, att_poev_leave__issues


class AttendancePolicyEvaluatorLeavePetitionProcessor:
    """Institutional Policy Evaluator processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 148
    ATT_LEAVE_PETITION_FACTOR = 1.54

    def __init__(self):
        self._att_poev_leave__registry: Dict[str, AttendancePolicyEvaluatorLeavePetitionRecord] = {}
        self._att_poev_leave__audit: List[str] = []

    def upsert_leave_petition_poev(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendancePolicyEvaluatorLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in policy_evaluator."""
        att_poev_leave__rec = AttendancePolicyEvaluatorLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_poev_stage=stage,
            absence_streak_poev=float(value),
        )
        self._att_poev_leave__registry[rec_id] = att_poev_leave__rec
        self._att_poev_leave__audit.append(f"ATT:poev:LeavePetition:{rec_id}={value:.2f}")
        return att_poev_leave__rec

    def audit_leave_petition_drift(self, att_poev_leave__obs: List[float]) -> Dict[str, Any]:
        """Evaluate LeavePetition threshold drift and integrity digest."""
        att_poev_leave__breaches = [x for x in att_poev_leave__obs if x < 13.0 or x > 148.0]
        att_poev_leave__digest_src = f"ATT:poev:LeavePetition:{len(att_poev_leave__obs)}:{len(att_poev_leave__breaches)}"
        att_poev_leave__digest = hashlib.sha256(att_poev_leave__digest_src.encode("utf-8")).hexdigest()[:16]
        att_poev_leave__ratio = round(len(att_poev_leave__breaches) / float(len(att_poev_leave__obs)), 4) if att_poev_leave__obs else 0.0
        return {
            "entity": "LeavePetition",
            "total": len(att_poev_leave__obs),
            "breaches": len(att_poev_leave__breaches),
            "breach_ratio": att_poev_leave__ratio,
            "digest": att_poev_leave__digest,
        }

    def filter_leave_petition_above_poev(self, min_absence_streak: float = 20.0) -> List[AttendancePolicyEvaluatorLeavePetitionRecord]:
        """Return LeavePetition records in policy_evaluator where absence_streak_poev >= threshold."""
        return [r for r in self._att_poev_leave__registry.values() if r.absence_streak_poev >= min_absence_streak]

    def export_leave_petition_snapshot_poev(self) -> str:
        """Serialize LeavePetition policy_evaluator registry state as JSON snapshot."""
        att_poev_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_poev_stage,
                "absence_streak": r.absence_streak_poev,
                "score": r.compute_leave_petition_score_poev(),
            }
            for r in self._att_poev_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "policy_evaluator", "entity": "LeavePetition", "rows": att_poev_leave__rows}, indent=2)

@dataclass
class AttendancePolicyEvaluatorRollCallSheetRecord:
    """Institutional Policy Evaluator record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_poev_stage: str = "CLOSED"
    qr_entropy_poev: float = 25.2
    att_poev_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "poev", "roll_call_sheet"])
    att_poev_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_poev(self, weight: float = 1.71) -> float:
        """Evaluate poev weighted qr_entropy score for RollCallSheet."""
        att_poev_roll_c_raw = (self.qr_entropy_poev * weight) + 1.2
        att_poev_roll_c_clamped = max(24.0, min(177.0, att_poev_roll_c_raw))
        return round(att_poev_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet policy_evaluator invariants and qr_entropy bounds [24.0, 177.0]."""
        att_poev_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_poev_roll_c_issues.append("ATT-poev-04: missing roll_call_sheet_id")
        if self.qr_entropy_poev < 24.0 or self.qr_entropy_poev > 177.0:
            att_poev_roll_c_issues.append(f"ATT-poev-04: qr_entropy={self.qr_entropy_poev} outside [24.0, 177.0]")
        if self.attendance_poev_stage not in ATT_POLICY_EVALUATOR_STATES:
            att_poev_roll_c_issues.append(f"ATT-poev-04: invalid stage {self.attendance_poev_stage}")
        return len(att_poev_roll_c_issues) == 0, att_poev_roll_c_issues


class AttendancePolicyEvaluatorRollCallSheetProcessor:
    """Institutional Policy Evaluator processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 177
    ATT_ROLL_CALL_SHEET_FACTOR = 1.71

    def __init__(self):
        self._att_poev_roll_c_registry: Dict[str, AttendancePolicyEvaluatorRollCallSheetRecord] = {}
        self._att_poev_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_poev(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendancePolicyEvaluatorRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in policy_evaluator."""
        att_poev_roll_c_rec = AttendancePolicyEvaluatorRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_poev_stage=stage,
            qr_entropy_poev=float(value),
        )
        self._att_poev_roll_c_registry[rec_id] = att_poev_roll_c_rec
        self._att_poev_roll_c_audit.append(f"ATT:poev:RollCallSheet:{rec_id}={value:.2f}")
        return att_poev_roll_c_rec

    def entropy_roll_call_sheet_buckets(self, att_poev_roll_c_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for RollCallSheet."""
        if not att_poev_roll_c_points:
            return {"entity": "RollCallSheet", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        att_poev_roll_c_lo, att_poev_roll_c_hi = min(att_poev_roll_c_points), max(att_poev_roll_c_points)
        att_poev_roll_c_span = (att_poev_roll_c_hi - att_poev_roll_c_lo) or 1.0
        att_poev_roll_c_hist = [0] * bins
        for att_poev_roll_c_p in att_poev_roll_c_points:
            att_poev_roll_c_bi = min(bins - 1, int(((att_poev_roll_c_p - att_poev_roll_c_lo) / att_poev_roll_c_span) * bins))
            att_poev_roll_c_hist[att_poev_roll_c_bi] += 1
        att_poev_roll_c_tot = float(len(att_poev_roll_c_points))
        att_poev_roll_c_ent = -sum((c / att_poev_roll_c_tot) * math.log2(c / att_poev_roll_c_tot) for c in att_poev_roll_c_hist if c > 0)
        return {
            "entity": "RollCallSheet",
            "bins": att_poev_roll_c_hist,
            "entropy": round(att_poev_roll_c_ent, 4),
        }

    def filter_roll_call_sheet_above_poev(self, min_qr_entropy: float = 34.5) -> List[AttendancePolicyEvaluatorRollCallSheetRecord]:
        """Return RollCallSheet records in policy_evaluator where qr_entropy_poev >= threshold."""
        return [r for r in self._att_poev_roll_c_registry.values() if r.qr_entropy_poev >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_poev(self) -> str:
        """Serialize RollCallSheet policy_evaluator registry state as JSON snapshot."""
        att_poev_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_poev_stage,
                "qr_entropy": r.qr_entropy_poev,
                "score": r.compute_roll_call_sheet_score_poev(),
            }
            for r in self._att_poev_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "policy_evaluator", "entity": "RollCallSheet", "rows": att_poev_roll_c_rows}, indent=2)

@dataclass
class AttendancePolicyEvaluatorPresenceAnomalyRecord:
    """Institutional Policy Evaluator record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_poev_stage: str = "OPENED"
    presence_rate_poev: float = 11.4
    att_poev_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "poev", "presence_anomaly"])
    att_poev_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_poev(self, weight: float = 1.03) -> float:
        """Evaluate poev weighted presence_rate score for PresenceAnomaly."""
        att_poev_presen_raw = (self.presence_rate_poev * weight) + 1.4
        att_poev_presen_clamped = max(10.0, min(56.0, att_poev_presen_raw))
        return round(att_poev_presen_clamped, 4)

    def validate_presence_anomaly_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly policy_evaluator invariants and presence_rate bounds [10.0, 56.0]."""
        att_poev_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_poev_presen_issues.append("ATT-poev-05: missing presence_anomaly_id")
        if self.presence_rate_poev < 10.0 or self.presence_rate_poev > 56.0:
            att_poev_presen_issues.append(f"ATT-poev-05: presence_rate={self.presence_rate_poev} outside [10.0, 56.0]")
        if self.attendance_poev_stage not in ATT_POLICY_EVALUATOR_STATES:
            att_poev_presen_issues.append(f"ATT-poev-05: invalid stage {self.attendance_poev_stage}")
        return len(att_poev_presen_issues) == 0, att_poev_presen_issues


class AttendancePolicyEvaluatorPresenceAnomalyProcessor:
    """Institutional Policy Evaluator processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 56
    ATT_PRESENCE_ANOMALY_FACTOR = 1.03

    def __init__(self):
        self._att_poev_presen_registry: Dict[str, AttendancePolicyEvaluatorPresenceAnomalyRecord] = {}
        self._att_poev_presen_audit: List[str] = []

    def upsert_presence_anomaly_poev(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendancePolicyEvaluatorPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in policy_evaluator."""
        att_poev_presen_rec = AttendancePolicyEvaluatorPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_poev_stage=stage,
            presence_rate_poev=float(value),
        )
        self._att_poev_presen_registry[rec_id] = att_poev_presen_rec
        self._att_poev_presen_audit.append(f"ATT:poev:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_poev_presen_rec

    def evaluate_presence_anomaly_cohort(self, att_poev_presen_samples: List[float]) -> Dict[str, Any]:
        """Compute PresenceAnomaly cohort dispersion and z-score outlier count."""
        if not att_poev_presen_samples:
            return {"entity": "PresenceAnomaly", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        att_poev_presen_scaled = [round((v * self.ATT_PRESENCE_ANOMALY_FACTOR) + 1.4, 4) for v in att_poev_presen_samples]
        att_poev_presen_n = len(att_poev_presen_scaled)
        att_poev_presen_mean = sum(att_poev_presen_scaled) / float(att_poev_presen_n)
        att_poev_presen_var = sum((x - att_poev_presen_mean) ** 2 for x in att_poev_presen_scaled) / float(att_poev_presen_n)
        att_poev_presen_std = math.sqrt(att_poev_presen_var) or 1e-6
        att_poev_presen_outliers = sum(1 for x in att_poev_presen_scaled if abs(x - att_poev_presen_mean) > 2.0 * att_poev_presen_std)
        return {
            "entity": "PresenceAnomaly",
            "metric": "presence_rate",
            "count": att_poev_presen_n,
            "mean": round(att_poev_presen_mean, 4),
            "std_dev": round(att_poev_presen_std, 4),
            "outliers": att_poev_presen_outliers,
        }

    def filter_presence_anomaly_above_poev(self, min_presence_rate: float = 24.0) -> List[AttendancePolicyEvaluatorPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in policy_evaluator where presence_rate_poev >= threshold."""
        return [r for r in self._att_poev_presen_registry.values() if r.presence_rate_poev >= min_presence_rate]

    def export_presence_anomaly_snapshot_poev(self) -> str:
        """Serialize PresenceAnomaly policy_evaluator registry state as JSON snapshot."""
        att_poev_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_poev_stage,
                "presence_rate": r.presence_rate_poev,
                "score": r.compute_presence_anomaly_score_poev(),
            }
            for r in self._att_poev_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "policy_evaluator", "entity": "PresenceAnomaly", "rows": att_poev_presen_rows}, indent=2)

@dataclass
class AttendancePolicyEvaluatorSessionWindowRecord:
    """Institutional Policy Evaluator record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_poev_stage: str = "VERIFIED"
    checkin_latency_poev: float = 22.6
    att_poev_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "poev", "session_window"])
    att_poev_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_poev(self, weight: float = 1.2) -> float:
        """Evaluate poev weighted checkin_latency score for SessionWindow."""
        att_poev_sessio_raw = (self.checkin_latency_poev * weight) + 1.6
        att_poev_sessio_clamped = max(21.0, min(85.0, att_poev_sessio_raw))
        return round(att_poev_sessio_clamped, 4)

    def validate_session_window_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow policy_evaluator invariants and checkin_latency bounds [21.0, 85.0]."""
        att_poev_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_poev_sessio_issues.append("ATT-poev-06: missing session_window_id")
        if self.checkin_latency_poev < 21.0 or self.checkin_latency_poev > 85.0:
            att_poev_sessio_issues.append(f"ATT-poev-06: checkin_latency={self.checkin_latency_poev} outside [21.0, 85.0]")
        if self.attendance_poev_stage not in ATT_POLICY_EVALUATOR_STATES:
            att_poev_sessio_issues.append(f"ATT-poev-06: invalid stage {self.attendance_poev_stage}")
        return len(att_poev_sessio_issues) == 0, att_poev_sessio_issues


class AttendancePolicyEvaluatorSessionWindowProcessor:
    """Institutional Policy Evaluator processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 85
    ATT_SESSION_WINDOW_FACTOR = 1.2

    def __init__(self):
        self._att_poev_sessio_registry: Dict[str, AttendancePolicyEvaluatorSessionWindowRecord] = {}
        self._att_poev_sessio_audit: List[str] = []

    def upsert_session_window_poev(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendancePolicyEvaluatorSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in policy_evaluator."""
        att_poev_sessio_rec = AttendancePolicyEvaluatorSessionWindowRecord(
            session_window_id=rec_id,
            attendance_poev_stage=stage,
            checkin_latency_poev=float(value),
        )
        self._att_poev_sessio_registry[rec_id] = att_poev_sessio_rec
        self._att_poev_sessio_audit.append(f"ATT:poev:SessionWindow:{rec_id}={value:.2f}")
        return att_poev_sessio_rec

    def smooth_session_window_series(self, att_poev_sessio_series: List[float], alpha: float = 0.3) -> Dict[str, Any]:
        """Apply exponential smoothing over SessionWindow checkin_latency time series."""
        if not att_poev_sessio_series:
            return {"entity": "SessionWindow", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        att_poev_sessio_ema = att_poev_sessio_series[0] * self.ATT_SESSION_WINDOW_FACTOR
        att_poev_sessio_prev = att_poev_sessio_ema
        for att_poev_sessio_pt in att_poev_sessio_series[1:]:
            att_poev_sessio_prev = att_poev_sessio_ema
            att_poev_sessio_adj = (att_poev_sessio_pt * self.ATT_SESSION_WINDOW_FACTOR) + 1.6
            att_poev_sessio_ema = (alpha * att_poev_sessio_adj) + ((1.0 - alpha) * att_poev_sessio_ema)
        return {
            "entity": "SessionWindow",
            "metric": "checkin_latency",
            "ema": round(att_poev_sessio_ema, 4),
            "slope": round(att_poev_sessio_ema - att_poev_sessio_prev, 4),
        }

    def filter_session_window_above_poev(self, min_checkin_latency: float = 38.5) -> List[AttendancePolicyEvaluatorSessionWindowRecord]:
        """Return SessionWindow records in policy_evaluator where checkin_latency_poev >= threshold."""
        return [r for r in self._att_poev_sessio_registry.values() if r.checkin_latency_poev >= min_checkin_latency]

    def export_session_window_snapshot_poev(self) -> str:
        """Serialize SessionWindow policy_evaluator registry state as JSON snapshot."""
        att_poev_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_poev_stage,
                "checkin_latency": r.checkin_latency_poev,
                "score": r.compute_session_window_score_poev(),
            }
            for r in self._att_poev_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "policy_evaluator", "entity": "SessionWindow", "rows": att_poev_sessio_rows}, indent=2)
