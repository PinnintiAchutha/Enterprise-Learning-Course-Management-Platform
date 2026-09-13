"""Enterprise LMS Attendance: Finite State Machine Engine.

Domain Code: ATT | Module: attendance.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_WORKFLOW_STATE_MACHINE_VERSION = "2.6.5"
ATT_WORKFLOW_STATE_MACHINE_SEED = 225
ATT_WORKFLOW_STATE_MACHINE_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_WORKFLOW_STATE_MACHINE_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceWorkflowStateMachineDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.5
    checkin_latency: float = 1.75
    absence_streak: float = 55.0
    qr_entropy: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_workflow_state_machine_225"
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

class AttendanceWorkflowStateMachineMachine:
    """Deterministic finite state machine for Attendance (ATT)."""

    TRANSITIONS_ATT: Dict[str, Set[str]] = {
        "OPENED": {"VERIFIED", "CLOSED"},
        "VERIFIED": {"EXCUSED", "CLOSED"},
        "EXCUSED": {"CLOSED", "VERIFIED"},
        "CLOSED": set(),
    }

    def __init__(self):
        self._attendance_states: Dict[str, str] = {}
        self._attendance_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_checkin_token_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_beacon_signal(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for BeaconSignal to target_state."""
        current = self._attendance_states.get(entity_id, "OPENED")
        allowed = self.TRANSITIONS_ATT.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed attendance transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked attendance transition {current} -> {target_state}"
        self._attendance_states[entity_id] = target_state
        self._attendance_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class AttendanceWorkflowStateMachineCheckinTokenRecord:
    """Finite State Machine Engine record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_wostma_stage: str = "OPENED"
    presence_rate_wostma: float = 2.7
    att_wostma_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "wostma", "checkin_token"])
    att_wostma_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_wostma(self, weight: float = 1.55) -> float:
        """Evaluate wostma weighted presence_rate score for CheckinToken."""
        att_wostma_checki_raw = (self.presence_rate_wostma * weight) + 1.7
        att_wostma_checki_clamped = max(1.0, min(125.0, att_wostma_checki_raw))
        return round(att_wostma_checki_clamped, 4)

    def validate_checkin_token_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken workflow_state_machine invariants and presence_rate bounds [1.0, 125.0]."""
        att_wostma_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_wostma_checki_issues.append("ATT-wostma-01: missing checkin_token_id")
        if self.presence_rate_wostma < 1.0 or self.presence_rate_wostma > 125.0:
            att_wostma_checki_issues.append(f"ATT-wostma-01: presence_rate={self.presence_rate_wostma} outside [1.0, 125.0]")
        if self.attendance_wostma_stage not in ATT_WORKFLOW_STATE_MACHINE_STATES:
            att_wostma_checki_issues.append(f"ATT-wostma-01: invalid stage {self.attendance_wostma_stage}")
        return len(att_wostma_checki_issues) == 0, att_wostma_checki_issues


class AttendanceWorkflowStateMachineCheckinTokenProcessor:
    """Finite State Machine Engine processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 125
    ATT_CHECKIN_TOKEN_FACTOR = 1.55

    def __init__(self):
        self._att_wostma_checki_registry: Dict[str, AttendanceWorkflowStateMachineCheckinTokenRecord] = {}
        self._att_wostma_checki_audit: List[str] = []

    def upsert_checkin_token_wostma(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceWorkflowStateMachineCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in workflow_state_machine."""
        att_wostma_checki_rec = AttendanceWorkflowStateMachineCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_wostma_stage=stage,
            presence_rate_wostma=float(value),
        )
        self._att_wostma_checki_registry[rec_id] = att_wostma_checki_rec
        self._att_wostma_checki_audit.append(f"ATT:wostma:CheckinToken:{rec_id}={value:.2f}")
        return att_wostma_checki_rec

    def smooth_checkin_token_series(self, att_wostma_checki_series: List[float], alpha: float = 0.6) -> Dict[str, Any]:
        """Apply exponential smoothing over CheckinToken presence_rate time series."""
        if not att_wostma_checki_series:
            return {"entity": "CheckinToken", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        att_wostma_checki_ema = att_wostma_checki_series[0] * self.ATT_CHECKIN_TOKEN_FACTOR
        att_wostma_checki_prev = att_wostma_checki_ema
        for att_wostma_checki_pt in att_wostma_checki_series[1:]:
            att_wostma_checki_prev = att_wostma_checki_ema
            att_wostma_checki_adj = (att_wostma_checki_pt * self.ATT_CHECKIN_TOKEN_FACTOR) + 1.7
            att_wostma_checki_ema = (alpha * att_wostma_checki_adj) + ((1.0 - alpha) * att_wostma_checki_ema)
        return {
            "entity": "CheckinToken",
            "metric": "presence_rate",
            "ema": round(att_wostma_checki_ema, 4),
            "slope": round(att_wostma_checki_ema - att_wostma_checki_prev, 4),
        }

    def filter_checkin_token_above_wostma(self, min_presence_rate: float = 1.0) -> List[AttendanceWorkflowStateMachineCheckinTokenRecord]:
        """Return CheckinToken records in workflow_state_machine where presence_rate_wostma >= threshold."""
        return [r for r in self._att_wostma_checki_registry.values() if r.presence_rate_wostma >= min_presence_rate]

    def export_checkin_token_snapshot_wostma(self) -> str:
        """Serialize CheckinToken workflow_state_machine registry state as JSON snapshot."""
        att_wostma_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_wostma_stage,
                "presence_rate": r.presence_rate_wostma,
                "score": r.compute_checkin_token_score_wostma(),
            }
            for r in self._att_wostma_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "workflow_state_machine", "entity": "CheckinToken", "rows": att_wostma_checki_rows}, indent=2)

@dataclass
class AttendanceWorkflowStateMachineBeaconSignalRecord:
    """Finite State Machine Engine record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_wostma_stage: str = "VERIFIED"
    checkin_latency_wostma: float = 12.7
    att_wostma_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "wostma", "beacon_signal"])
    att_wostma_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_wostma(self, weight: float = 1.72) -> float:
        """Evaluate wostma weighted checkin_latency score for BeaconSignal."""
        att_wostma_beacon_raw = (self.checkin_latency_wostma * weight) + 0.7
        att_wostma_beacon_clamped = max(12.0, min(154.0, att_wostma_beacon_raw))
        return round(att_wostma_beacon_clamped, 4)

    def validate_beacon_signal_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal workflow_state_machine invariants and checkin_latency bounds [12.0, 154.0]."""
        att_wostma_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_wostma_beacon_issues.append("ATT-wostma-02: missing beacon_signal_id")
        if self.checkin_latency_wostma < 12.0 or self.checkin_latency_wostma > 154.0:
            att_wostma_beacon_issues.append(f"ATT-wostma-02: checkin_latency={self.checkin_latency_wostma} outside [12.0, 154.0]")
        if self.attendance_wostma_stage not in ATT_WORKFLOW_STATE_MACHINE_STATES:
            att_wostma_beacon_issues.append(f"ATT-wostma-02: invalid stage {self.attendance_wostma_stage}")
        return len(att_wostma_beacon_issues) == 0, att_wostma_beacon_issues


class AttendanceWorkflowStateMachineBeaconSignalProcessor:
    """Finite State Machine Engine processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 154
    ATT_BEACON_SIGNAL_FACTOR = 1.72

    def __init__(self):
        self._att_wostma_beacon_registry: Dict[str, AttendanceWorkflowStateMachineBeaconSignalRecord] = {}
        self._att_wostma_beacon_audit: List[str] = []

    def upsert_beacon_signal_wostma(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceWorkflowStateMachineBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in workflow_state_machine."""
        att_wostma_beacon_rec = AttendanceWorkflowStateMachineBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_wostma_stage=stage,
            checkin_latency_wostma=float(value),
        )
        self._att_wostma_beacon_registry[rec_id] = att_wostma_beacon_rec
        self._att_wostma_beacon_audit.append(f"ATT:wostma:BeaconSignal:{rec_id}={value:.2f}")
        return att_wostma_beacon_rec

    def quantiles_beacon_signal_band(self, att_wostma_beacon_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BeaconSignal checkin_latency."""
        if not att_wostma_beacon_values:
            return {"entity": "BeaconSignal", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_wostma_beacon_sorted = sorted(round(v * self.ATT_BEACON_SIGNAL_FACTOR + 0.7, 4) for v in att_wostma_beacon_values)
        att_wostma_beacon_k = len(att_wostma_beacon_sorted) - 1
        att_wostma_beacon_p25 = att_wostma_beacon_sorted[int(0.25 * att_wostma_beacon_k)]
        att_wostma_beacon_p50 = att_wostma_beacon_sorted[int(0.50 * att_wostma_beacon_k)]
        att_wostma_beacon_p90 = att_wostma_beacon_sorted[int(0.90 * att_wostma_beacon_k)]
        return {
            "entity": "BeaconSignal",
            "metric": "checkin_latency",
            "p25": att_wostma_beacon_p25,
            "p50": att_wostma_beacon_p50,
            "p90": att_wostma_beacon_p90,
        }

    def filter_beacon_signal_above_wostma(self, min_checkin_latency: float = 15.5) -> List[AttendanceWorkflowStateMachineBeaconSignalRecord]:
        """Return BeaconSignal records in workflow_state_machine where checkin_latency_wostma >= threshold."""
        return [r for r in self._att_wostma_beacon_registry.values() if r.checkin_latency_wostma >= min_checkin_latency]

    def export_beacon_signal_snapshot_wostma(self) -> str:
        """Serialize BeaconSignal workflow_state_machine registry state as JSON snapshot."""
        att_wostma_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_wostma_stage,
                "checkin_latency": r.checkin_latency_wostma,
                "score": r.compute_beacon_signal_score_wostma(),
            }
            for r in self._att_wostma_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "workflow_state_machine", "entity": "BeaconSignal", "rows": att_wostma_beacon_rows}, indent=2)

@dataclass
class AttendanceWorkflowStateMachineLeavePetitionRecord:
    """Finite State Machine Engine record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_wostma_stage: str = "EXCUSED"
    absence_streak_wostma: float = 27.4
    att_wostma_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "wostma", "leave_petition"])
    att_wostma_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_wostma(self, weight: float = 1.04) -> float:
        """Evaluate wostma weighted absence_streak score for LeavePetition."""
        att_wostma_leave__raw = (self.absence_streak_wostma * weight) + 4.4
        att_wostma_leave__clamped = max(23.0, min(183.0, att_wostma_leave__raw))
        return round(att_wostma_leave__clamped, 4)

    def validate_leave_petition_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition workflow_state_machine invariants and absence_streak bounds [23.0, 183.0]."""
        att_wostma_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_wostma_leave__issues.append("ATT-wostma-03: missing leave_petition_id")
        if self.absence_streak_wostma < 23.0 or self.absence_streak_wostma > 183.0:
            att_wostma_leave__issues.append(f"ATT-wostma-03: absence_streak={self.absence_streak_wostma} outside [23.0, 183.0]")
        if self.attendance_wostma_stage not in ATT_WORKFLOW_STATE_MACHINE_STATES:
            att_wostma_leave__issues.append(f"ATT-wostma-03: invalid stage {self.attendance_wostma_stage}")
        return len(att_wostma_leave__issues) == 0, att_wostma_leave__issues


class AttendanceWorkflowStateMachineLeavePetitionProcessor:
    """Finite State Machine Engine processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 183
    ATT_LEAVE_PETITION_FACTOR = 1.04

    def __init__(self):
        self._att_wostma_leave__registry: Dict[str, AttendanceWorkflowStateMachineLeavePetitionRecord] = {}
        self._att_wostma_leave__audit: List[str] = []

    def upsert_leave_petition_wostma(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceWorkflowStateMachineLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in workflow_state_machine."""
        att_wostma_leave__rec = AttendanceWorkflowStateMachineLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_wostma_stage=stage,
            absence_streak_wostma=float(value),
        )
        self._att_wostma_leave__registry[rec_id] = att_wostma_leave__rec
        self._att_wostma_leave__audit.append(f"ATT:wostma:LeavePetition:{rec_id}={value:.2f}")
        return att_wostma_leave__rec

    def audit_leave_petition_drift(self, att_wostma_leave__obs: List[float]) -> Dict[str, Any]:
        """Evaluate LeavePetition threshold drift and integrity digest."""
        att_wostma_leave__breaches = [x for x in att_wostma_leave__obs if x < 23.0 or x > 183.0]
        att_wostma_leave__digest_src = f"ATT:wostma:LeavePetition:{len(att_wostma_leave__obs)}:{len(att_wostma_leave__breaches)}"
        att_wostma_leave__digest = hashlib.sha256(att_wostma_leave__digest_src.encode("utf-8")).hexdigest()[:16]
        att_wostma_leave__ratio = round(len(att_wostma_leave__breaches) / float(len(att_wostma_leave__obs)), 4) if att_wostma_leave__obs else 0.0
        return {
            "entity": "LeavePetition",
            "total": len(att_wostma_leave__obs),
            "breaches": len(att_wostma_leave__breaches),
            "breach_ratio": att_wostma_leave__ratio,
            "digest": att_wostma_leave__digest,
        }

    def filter_leave_petition_above_wostma(self, min_absence_streak: float = 30.0) -> List[AttendanceWorkflowStateMachineLeavePetitionRecord]:
        """Return LeavePetition records in workflow_state_machine where absence_streak_wostma >= threshold."""
        return [r for r in self._att_wostma_leave__registry.values() if r.absence_streak_wostma >= min_absence_streak]

    def export_leave_petition_snapshot_wostma(self) -> str:
        """Serialize LeavePetition workflow_state_machine registry state as JSON snapshot."""
        att_wostma_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_wostma_stage,
                "absence_streak": r.absence_streak_wostma,
                "score": r.compute_leave_petition_score_wostma(),
            }
            for r in self._att_wostma_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "workflow_state_machine", "entity": "LeavePetition", "rows": att_wostma_leave__rows}, indent=2)

@dataclass
class AttendanceWorkflowStateMachineRollCallSheetRecord:
    """Finite State Machine Engine record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_wostma_stage: str = "CLOSED"
    qr_entropy_wostma: float = 12.4
    att_wostma_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "wostma", "roll_call_sheet"])
    att_wostma_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_wostma(self, weight: float = 1.21) -> float:
        """Evaluate wostma weighted qr_entropy score for RollCallSheet."""
        att_wostma_roll_c_raw = (self.qr_entropy_wostma * weight) + 3.4
        att_wostma_roll_c_clamped = max(9.0, min(62.0, att_wostma_roll_c_raw))
        return round(att_wostma_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet workflow_state_machine invariants and qr_entropy bounds [9.0, 62.0]."""
        att_wostma_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_wostma_roll_c_issues.append("ATT-wostma-04: missing roll_call_sheet_id")
        if self.qr_entropy_wostma < 9.0 or self.qr_entropy_wostma > 62.0:
            att_wostma_roll_c_issues.append(f"ATT-wostma-04: qr_entropy={self.qr_entropy_wostma} outside [9.0, 62.0]")
        if self.attendance_wostma_stage not in ATT_WORKFLOW_STATE_MACHINE_STATES:
            att_wostma_roll_c_issues.append(f"ATT-wostma-04: invalid stage {self.attendance_wostma_stage}")
        return len(att_wostma_roll_c_issues) == 0, att_wostma_roll_c_issues


class AttendanceWorkflowStateMachineRollCallSheetProcessor:
    """Finite State Machine Engine processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 62
    ATT_ROLL_CALL_SHEET_FACTOR = 1.21

    def __init__(self):
        self._att_wostma_roll_c_registry: Dict[str, AttendanceWorkflowStateMachineRollCallSheetRecord] = {}
        self._att_wostma_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_wostma(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceWorkflowStateMachineRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in workflow_state_machine."""
        att_wostma_roll_c_rec = AttendanceWorkflowStateMachineRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_wostma_stage=stage,
            qr_entropy_wostma=float(value),
        )
        self._att_wostma_roll_c_registry[rec_id] = att_wostma_roll_c_rec
        self._att_wostma_roll_c_audit.append(f"ATT:wostma:RollCallSheet:{rec_id}={value:.2f}")
        return att_wostma_roll_c_rec

    def entropy_roll_call_sheet_buckets(self, att_wostma_roll_c_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for RollCallSheet."""
        if not att_wostma_roll_c_points:
            return {"entity": "RollCallSheet", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        att_wostma_roll_c_lo, att_wostma_roll_c_hi = min(att_wostma_roll_c_points), max(att_wostma_roll_c_points)
        att_wostma_roll_c_span = (att_wostma_roll_c_hi - att_wostma_roll_c_lo) or 1.0
        att_wostma_roll_c_hist = [0] * bins
        for att_wostma_roll_c_p in att_wostma_roll_c_points:
            att_wostma_roll_c_bi = min(bins - 1, int(((att_wostma_roll_c_p - att_wostma_roll_c_lo) / att_wostma_roll_c_span) * bins))
            att_wostma_roll_c_hist[att_wostma_roll_c_bi] += 1
        att_wostma_roll_c_tot = float(len(att_wostma_roll_c_points))
        att_wostma_roll_c_ent = -sum((c / att_wostma_roll_c_tot) * math.log2(c / att_wostma_roll_c_tot) for c in att_wostma_roll_c_hist if c > 0)
        return {
            "entity": "RollCallSheet",
            "bins": att_wostma_roll_c_hist,
            "entropy": round(att_wostma_roll_c_ent, 4),
        }

    def filter_roll_call_sheet_above_wostma(self, min_qr_entropy: float = 19.5) -> List[AttendanceWorkflowStateMachineRollCallSheetRecord]:
        """Return RollCallSheet records in workflow_state_machine where qr_entropy_wostma >= threshold."""
        return [r for r in self._att_wostma_roll_c_registry.values() if r.qr_entropy_wostma >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_wostma(self) -> str:
        """Serialize RollCallSheet workflow_state_machine registry state as JSON snapshot."""
        att_wostma_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_wostma_stage,
                "qr_entropy": r.qr_entropy_wostma,
                "score": r.compute_roll_call_sheet_score_wostma(),
            }
            for r in self._att_wostma_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "workflow_state_machine", "entity": "RollCallSheet", "rows": att_wostma_roll_c_rows}, indent=2)

@dataclass
class AttendanceWorkflowStateMachinePresenceAnomalyRecord:
    """Finite State Machine Engine record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_wostma_stage: str = "OPENED"
    presence_rate_wostma: float = 22.4
    att_wostma_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "wostma", "presence_anomaly"])
    att_wostma_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_wostma(self, weight: float = 1.38) -> float:
        """Evaluate wostma weighted presence_rate score for PresenceAnomaly."""
        att_wostma_presen_raw = (self.presence_rate_wostma * weight) + 2.4
        att_wostma_presen_clamped = max(20.0, min(91.0, att_wostma_presen_raw))
        return round(att_wostma_presen_clamped, 4)

    def validate_presence_anomaly_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly workflow_state_machine invariants and presence_rate bounds [20.0, 91.0]."""
        att_wostma_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_wostma_presen_issues.append("ATT-wostma-05: missing presence_anomaly_id")
        if self.presence_rate_wostma < 20.0 or self.presence_rate_wostma > 91.0:
            att_wostma_presen_issues.append(f"ATT-wostma-05: presence_rate={self.presence_rate_wostma} outside [20.0, 91.0]")
        if self.attendance_wostma_stage not in ATT_WORKFLOW_STATE_MACHINE_STATES:
            att_wostma_presen_issues.append(f"ATT-wostma-05: invalid stage {self.attendance_wostma_stage}")
        return len(att_wostma_presen_issues) == 0, att_wostma_presen_issues


class AttendanceWorkflowStateMachinePresenceAnomalyProcessor:
    """Finite State Machine Engine processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 91
    ATT_PRESENCE_ANOMALY_FACTOR = 1.38

    def __init__(self):
        self._att_wostma_presen_registry: Dict[str, AttendanceWorkflowStateMachinePresenceAnomalyRecord] = {}
        self._att_wostma_presen_audit: List[str] = []

    def upsert_presence_anomaly_wostma(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceWorkflowStateMachinePresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in workflow_state_machine."""
        att_wostma_presen_rec = AttendanceWorkflowStateMachinePresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_wostma_stage=stage,
            presence_rate_wostma=float(value),
        )
        self._att_wostma_presen_registry[rec_id] = att_wostma_presen_rec
        self._att_wostma_presen_audit.append(f"ATT:wostma:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_wostma_presen_rec

    def evaluate_presence_anomaly_cohort(self, att_wostma_presen_samples: List[float]) -> Dict[str, Any]:
        """Compute PresenceAnomaly cohort dispersion and z-score outlier count."""
        if not att_wostma_presen_samples:
            return {"entity": "PresenceAnomaly", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        att_wostma_presen_scaled = [round((v * self.ATT_PRESENCE_ANOMALY_FACTOR) + 2.4, 4) for v in att_wostma_presen_samples]
        att_wostma_presen_n = len(att_wostma_presen_scaled)
        att_wostma_presen_mean = sum(att_wostma_presen_scaled) / float(att_wostma_presen_n)
        att_wostma_presen_var = sum((x - att_wostma_presen_mean) ** 2 for x in att_wostma_presen_scaled) / float(att_wostma_presen_n)
        att_wostma_presen_std = math.sqrt(att_wostma_presen_var) or 1e-6
        att_wostma_presen_outliers = sum(1 for x in att_wostma_presen_scaled if abs(x - att_wostma_presen_mean) > 2.0 * att_wostma_presen_std)
        return {
            "entity": "PresenceAnomaly",
            "metric": "presence_rate",
            "count": att_wostma_presen_n,
            "mean": round(att_wostma_presen_mean, 4),
            "std_dev": round(att_wostma_presen_std, 4),
            "outliers": att_wostma_presen_outliers,
        }

    def filter_presence_anomaly_above_wostma(self, min_presence_rate: float = 34.0) -> List[AttendanceWorkflowStateMachinePresenceAnomalyRecord]:
        """Return PresenceAnomaly records in workflow_state_machine where presence_rate_wostma >= threshold."""
        return [r for r in self._att_wostma_presen_registry.values() if r.presence_rate_wostma >= min_presence_rate]

    def export_presence_anomaly_snapshot_wostma(self) -> str:
        """Serialize PresenceAnomaly workflow_state_machine registry state as JSON snapshot."""
        att_wostma_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_wostma_stage,
                "presence_rate": r.presence_rate_wostma,
                "score": r.compute_presence_anomaly_score_wostma(),
            }
            for r in self._att_wostma_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "workflow_state_machine", "entity": "PresenceAnomaly", "rows": att_wostma_presen_rows}, indent=2)

@dataclass
class AttendanceWorkflowStateMachineSessionWindowRecord:
    """Finite State Machine Engine record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_wostma_stage: str = "VERIFIED"
    checkin_latency_wostma: float = 7.4
    att_wostma_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "wostma", "session_window"])
    att_wostma_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_wostma(self, weight: float = 1.55) -> float:
        """Evaluate wostma weighted checkin_latency score for SessionWindow."""
        att_wostma_sessio_raw = (self.checkin_latency_wostma * weight) + 1.4
        att_wostma_sessio_clamped = max(6.0, min(120.0, att_wostma_sessio_raw))
        return round(att_wostma_sessio_clamped, 4)

    def validate_session_window_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow workflow_state_machine invariants and checkin_latency bounds [6.0, 120.0]."""
        att_wostma_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_wostma_sessio_issues.append("ATT-wostma-06: missing session_window_id")
        if self.checkin_latency_wostma < 6.0 or self.checkin_latency_wostma > 120.0:
            att_wostma_sessio_issues.append(f"ATT-wostma-06: checkin_latency={self.checkin_latency_wostma} outside [6.0, 120.0]")
        if self.attendance_wostma_stage not in ATT_WORKFLOW_STATE_MACHINE_STATES:
            att_wostma_sessio_issues.append(f"ATT-wostma-06: invalid stage {self.attendance_wostma_stage}")
        return len(att_wostma_sessio_issues) == 0, att_wostma_sessio_issues


class AttendanceWorkflowStateMachineSessionWindowProcessor:
    """Finite State Machine Engine processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 120
    ATT_SESSION_WINDOW_FACTOR = 1.55

    def __init__(self):
        self._att_wostma_sessio_registry: Dict[str, AttendanceWorkflowStateMachineSessionWindowRecord] = {}
        self._att_wostma_sessio_audit: List[str] = []

    def upsert_session_window_wostma(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceWorkflowStateMachineSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in workflow_state_machine."""
        att_wostma_sessio_rec = AttendanceWorkflowStateMachineSessionWindowRecord(
            session_window_id=rec_id,
            attendance_wostma_stage=stage,
            checkin_latency_wostma=float(value),
        )
        self._att_wostma_sessio_registry[rec_id] = att_wostma_sessio_rec
        self._att_wostma_sessio_audit.append(f"ATT:wostma:SessionWindow:{rec_id}={value:.2f}")
        return att_wostma_sessio_rec

    def smooth_session_window_series(self, att_wostma_sessio_series: List[float], alpha: float = 0.65) -> Dict[str, Any]:
        """Apply exponential smoothing over SessionWindow checkin_latency time series."""
        if not att_wostma_sessio_series:
            return {"entity": "SessionWindow", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        att_wostma_sessio_ema = att_wostma_sessio_series[0] * self.ATT_SESSION_WINDOW_FACTOR
        att_wostma_sessio_prev = att_wostma_sessio_ema
        for att_wostma_sessio_pt in att_wostma_sessio_series[1:]:
            att_wostma_sessio_prev = att_wostma_sessio_ema
            att_wostma_sessio_adj = (att_wostma_sessio_pt * self.ATT_SESSION_WINDOW_FACTOR) + 1.4
            att_wostma_sessio_ema = (alpha * att_wostma_sessio_adj) + ((1.0 - alpha) * att_wostma_sessio_ema)
        return {
            "entity": "SessionWindow",
            "metric": "checkin_latency",
            "ema": round(att_wostma_sessio_ema, 4),
            "slope": round(att_wostma_sessio_ema - att_wostma_sessio_prev, 4),
        }

    def filter_session_window_above_wostma(self, min_checkin_latency: float = 23.5) -> List[AttendanceWorkflowStateMachineSessionWindowRecord]:
        """Return SessionWindow records in workflow_state_machine where checkin_latency_wostma >= threshold."""
        return [r for r in self._att_wostma_sessio_registry.values() if r.checkin_latency_wostma >= min_checkin_latency]

    def export_session_window_snapshot_wostma(self) -> str:
        """Serialize SessionWindow workflow_state_machine registry state as JSON snapshot."""
        att_wostma_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_wostma_stage,
                "checkin_latency": r.checkin_latency_wostma,
                "score": r.compute_session_window_score_wostma(),
            }
            for r in self._att_wostma_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "workflow_state_machine", "entity": "SessionWindow", "rows": att_wostma_sessio_rows}, indent=2)
