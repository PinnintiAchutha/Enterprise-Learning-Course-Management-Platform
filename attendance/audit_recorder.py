"""Enterprise LMS Attendance: Cryptographic Audit Recorder.

Domain Code: ATT | Module: attendance.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_AUDIT_RECORDER_VERSION = "2.6.9"
ATT_AUDIT_RECORDER_SEED = 169
ATT_AUDIT_RECORDER_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_AUDIT_RECORDER_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceAuditRecorderDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.44
    checkin_latency: float = 1.95
    absence_streak: float = 89.0
    qr_entropy: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_audit_recorder_169"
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

class AttendanceAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Attendance (ATT)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"att_audit_recorder_169_genesis").hexdigest()
        self._attendance_blocks: List[Dict[str, Any]] = []

    def append_checkin_token_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable CheckinToken audit block linked to previous SHA-256 digest."""
        prev = self._attendance_blocks[-1]["block_hash"] if self._attendance_blocks else self._genesis
        seq = len(self._attendance_blocks) + 1
        body = {
            "seq": seq,
            "domain": "attendance",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._attendance_blocks.append(body)
        return body

    def verify_beacon_signal_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full BeaconSignal ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._attendance_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class AttendanceAuditRecorderCheckinTokenRecord:
    """Cryptographic Audit Recorder record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_aure_stage: str = "OPENED"
    presence_rate_aure: float = 23.7
    att_aure_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "aure", "checkin_token"])
    att_aure_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_aure(self, weight: float = 1.84) -> float:
        """Evaluate aure weighted presence_rate score for CheckinToken."""
        att_aure_checki_raw = (self.presence_rate_aure * weight) + 3.7
        att_aure_checki_clamped = max(20.0, min(69.0, att_aure_checki_raw))
        return round(att_aure_checki_clamped, 4)

    def validate_checkin_token_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken audit_recorder invariants and presence_rate bounds [20.0, 69.0]."""
        att_aure_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_aure_checki_issues.append("ATT-aure-01: missing checkin_token_id")
        if self.presence_rate_aure < 20.0 or self.presence_rate_aure > 69.0:
            att_aure_checki_issues.append(f"ATT-aure-01: presence_rate={self.presence_rate_aure} outside [20.0, 69.0]")
        if self.attendance_aure_stage not in ATT_AUDIT_RECORDER_STATES:
            att_aure_checki_issues.append(f"ATT-aure-01: invalid stage {self.attendance_aure_stage}")
        return len(att_aure_checki_issues) == 0, att_aure_checki_issues


class AttendanceAuditRecorderCheckinTokenProcessor:
    """Cryptographic Audit Recorder processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 69
    ATT_CHECKIN_TOKEN_FACTOR = 1.84

    def __init__(self):
        self._att_aure_checki_registry: Dict[str, AttendanceAuditRecorderCheckinTokenRecord] = {}
        self._att_aure_checki_audit: List[str] = []

    def upsert_checkin_token_aure(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceAuditRecorderCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in audit_recorder."""
        att_aure_checki_rec = AttendanceAuditRecorderCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_aure_stage=stage,
            presence_rate_aure=float(value),
        )
        self._att_aure_checki_registry[rec_id] = att_aure_checki_rec
        self._att_aure_checki_audit.append(f"ATT:aure:CheckinToken:{rec_id}={value:.2f}")
        return att_aure_checki_rec

    def audit_checkin_token_drift(self, att_aure_checki_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CheckinToken threshold drift and integrity digest."""
        att_aure_checki_breaches = [x for x in att_aure_checki_obs if x < 20.0 or x > 69.0]
        att_aure_checki_digest_src = f"ATT:aure:CheckinToken:{len(att_aure_checki_obs)}:{len(att_aure_checki_breaches)}"
        att_aure_checki_digest = hashlib.sha256(att_aure_checki_digest_src.encode("utf-8")).hexdigest()[:16]
        att_aure_checki_ratio = round(len(att_aure_checki_breaches) / float(len(att_aure_checki_obs)), 4) if att_aure_checki_obs else 0.0
        return {
            "entity": "CheckinToken",
            "total": len(att_aure_checki_obs),
            "breaches": len(att_aure_checki_breaches),
            "breach_ratio": att_aure_checki_ratio,
            "digest": att_aure_checki_digest,
        }

    def filter_checkin_token_above_aure(self, min_presence_rate: float = 20.0) -> List[AttendanceAuditRecorderCheckinTokenRecord]:
        """Return CheckinToken records in audit_recorder where presence_rate_aure >= threshold."""
        return [r for r in self._att_aure_checki_registry.values() if r.presence_rate_aure >= min_presence_rate]

    def export_checkin_token_snapshot_aure(self) -> str:
        """Serialize CheckinToken audit_recorder registry state as JSON snapshot."""
        att_aure_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_aure_stage,
                "presence_rate": r.presence_rate_aure,
                "score": r.compute_checkin_token_score_aure(),
            }
            for r in self._att_aure_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "audit_recorder", "entity": "CheckinToken", "rows": att_aure_checki_rows}, indent=2)

@dataclass
class AttendanceAuditRecorderBeaconSignalRecord:
    """Cryptographic Audit Recorder record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_aure_stage: str = "VERIFIED"
    checkin_latency_aure: float = 7.8
    att_aure_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "aure", "beacon_signal"])
    att_aure_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_aure(self, weight: float = 1.16) -> float:
        """Evaluate aure weighted checkin_latency score for BeaconSignal."""
        att_aure_beacon_raw = (self.checkin_latency_aure * weight) + 1.8
        att_aure_beacon_clamped = max(6.0, min(98.0, att_aure_beacon_raw))
        return round(att_aure_beacon_clamped, 4)

    def validate_beacon_signal_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal audit_recorder invariants and checkin_latency bounds [6.0, 98.0]."""
        att_aure_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_aure_beacon_issues.append("ATT-aure-02: missing beacon_signal_id")
        if self.checkin_latency_aure < 6.0 or self.checkin_latency_aure > 98.0:
            att_aure_beacon_issues.append(f"ATT-aure-02: checkin_latency={self.checkin_latency_aure} outside [6.0, 98.0]")
        if self.attendance_aure_stage not in ATT_AUDIT_RECORDER_STATES:
            att_aure_beacon_issues.append(f"ATT-aure-02: invalid stage {self.attendance_aure_stage}")
        return len(att_aure_beacon_issues) == 0, att_aure_beacon_issues


class AttendanceAuditRecorderBeaconSignalProcessor:
    """Cryptographic Audit Recorder processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 98
    ATT_BEACON_SIGNAL_FACTOR = 1.16

    def __init__(self):
        self._att_aure_beacon_registry: Dict[str, AttendanceAuditRecorderBeaconSignalRecord] = {}
        self._att_aure_beacon_audit: List[str] = []

    def upsert_beacon_signal_aure(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceAuditRecorderBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in audit_recorder."""
        att_aure_beacon_rec = AttendanceAuditRecorderBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_aure_stage=stage,
            checkin_latency_aure=float(value),
        )
        self._att_aure_beacon_registry[rec_id] = att_aure_beacon_rec
        self._att_aure_beacon_audit.append(f"ATT:aure:BeaconSignal:{rec_id}={value:.2f}")
        return att_aure_beacon_rec

    def entropy_beacon_signal_buckets(self, att_aure_beacon_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for BeaconSignal."""
        if not att_aure_beacon_points:
            return {"entity": "BeaconSignal", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        att_aure_beacon_lo, att_aure_beacon_hi = min(att_aure_beacon_points), max(att_aure_beacon_points)
        att_aure_beacon_span = (att_aure_beacon_hi - att_aure_beacon_lo) or 1.0
        att_aure_beacon_hist = [0] * bins
        for att_aure_beacon_p in att_aure_beacon_points:
            att_aure_beacon_bi = min(bins - 1, int(((att_aure_beacon_p - att_aure_beacon_lo) / att_aure_beacon_span) * bins))
            att_aure_beacon_hist[att_aure_beacon_bi] += 1
        att_aure_beacon_tot = float(len(att_aure_beacon_points))
        att_aure_beacon_ent = -sum((c / att_aure_beacon_tot) * math.log2(c / att_aure_beacon_tot) for c in att_aure_beacon_hist if c > 0)
        return {
            "entity": "BeaconSignal",
            "bins": att_aure_beacon_hist,
            "entropy": round(att_aure_beacon_ent, 4),
        }

    def filter_beacon_signal_above_aure(self, min_checkin_latency: float = 9.5) -> List[AttendanceAuditRecorderBeaconSignalRecord]:
        """Return BeaconSignal records in audit_recorder where checkin_latency_aure >= threshold."""
        return [r for r in self._att_aure_beacon_registry.values() if r.checkin_latency_aure >= min_checkin_latency]

    def export_beacon_signal_snapshot_aure(self) -> str:
        """Serialize BeaconSignal audit_recorder registry state as JSON snapshot."""
        att_aure_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_aure_stage,
                "checkin_latency": r.checkin_latency_aure,
                "score": r.compute_beacon_signal_score_aure(),
            }
            for r in self._att_aure_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "audit_recorder", "entity": "BeaconSignal", "rows": att_aure_beacon_rows}, indent=2)

@dataclass
class AttendanceAuditRecorderLeavePetitionRecord:
    """Cryptographic Audit Recorder record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_aure_stage: str = "EXCUSED"
    absence_streak_aure: float = 21.6
    att_aure_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "aure", "leave_petition"])
    att_aure_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_aure(self, weight: float = 1.33) -> float:
        """Evaluate aure weighted absence_streak score for LeavePetition."""
        att_aure_leave__raw = (self.absence_streak_aure * weight) + 4.6
        att_aure_leave__clamped = max(17.0, min(127.0, att_aure_leave__raw))
        return round(att_aure_leave__clamped, 4)

    def validate_leave_petition_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition audit_recorder invariants and absence_streak bounds [17.0, 127.0]."""
        att_aure_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_aure_leave__issues.append("ATT-aure-03: missing leave_petition_id")
        if self.absence_streak_aure < 17.0 or self.absence_streak_aure > 127.0:
            att_aure_leave__issues.append(f"ATT-aure-03: absence_streak={self.absence_streak_aure} outside [17.0, 127.0]")
        if self.attendance_aure_stage not in ATT_AUDIT_RECORDER_STATES:
            att_aure_leave__issues.append(f"ATT-aure-03: invalid stage {self.attendance_aure_stage}")
        return len(att_aure_leave__issues) == 0, att_aure_leave__issues


class AttendanceAuditRecorderLeavePetitionProcessor:
    """Cryptographic Audit Recorder processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 127
    ATT_LEAVE_PETITION_FACTOR = 1.33

    def __init__(self):
        self._att_aure_leave__registry: Dict[str, AttendanceAuditRecorderLeavePetitionRecord] = {}
        self._att_aure_leave__audit: List[str] = []

    def upsert_leave_petition_aure(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceAuditRecorderLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in audit_recorder."""
        att_aure_leave__rec = AttendanceAuditRecorderLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_aure_stage=stage,
            absence_streak_aure=float(value),
        )
        self._att_aure_leave__registry[rec_id] = att_aure_leave__rec
        self._att_aure_leave__audit.append(f"ATT:aure:LeavePetition:{rec_id}={value:.2f}")
        return att_aure_leave__rec

    def evaluate_leave_petition_cohort(self, att_aure_leave__samples: List[float]) -> Dict[str, Any]:
        """Compute LeavePetition cohort dispersion and z-score outlier count."""
        if not att_aure_leave__samples:
            return {"entity": "LeavePetition", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        att_aure_leave__scaled = [round((v * self.ATT_LEAVE_PETITION_FACTOR) + 4.6, 4) for v in att_aure_leave__samples]
        att_aure_leave__n = len(att_aure_leave__scaled)
        att_aure_leave__mean = sum(att_aure_leave__scaled) / float(att_aure_leave__n)
        att_aure_leave__var = sum((x - att_aure_leave__mean) ** 2 for x in att_aure_leave__scaled) / float(att_aure_leave__n)
        att_aure_leave__std = math.sqrt(att_aure_leave__var) or 1e-6
        att_aure_leave__outliers = sum(1 for x in att_aure_leave__scaled if abs(x - att_aure_leave__mean) > 2.0 * att_aure_leave__std)
        return {
            "entity": "LeavePetition",
            "metric": "absence_streak",
            "count": att_aure_leave__n,
            "mean": round(att_aure_leave__mean, 4),
            "std_dev": round(att_aure_leave__std, 4),
            "outliers": att_aure_leave__outliers,
        }

    def filter_leave_petition_above_aure(self, min_absence_streak: float = 24.0) -> List[AttendanceAuditRecorderLeavePetitionRecord]:
        """Return LeavePetition records in audit_recorder where absence_streak_aure >= threshold."""
        return [r for r in self._att_aure_leave__registry.values() if r.absence_streak_aure >= min_absence_streak]

    def export_leave_petition_snapshot_aure(self) -> str:
        """Serialize LeavePetition audit_recorder registry state as JSON snapshot."""
        att_aure_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_aure_stage,
                "absence_streak": r.absence_streak_aure,
                "score": r.compute_leave_petition_score_aure(),
            }
            for r in self._att_aure_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "audit_recorder", "entity": "LeavePetition", "rows": att_aure_leave__rows}, indent=2)

@dataclass
class AttendanceAuditRecorderRollCallSheetRecord:
    """Cryptographic Audit Recorder record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_aure_stage: str = "CLOSED"
    qr_entropy_aure: float = 5.7
    att_aure_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "aure", "roll_call_sheet"])
    att_aure_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_aure(self, weight: float = 1.5) -> float:
        """Evaluate aure weighted qr_entropy score for RollCallSheet."""
        att_aure_roll_c_raw = (self.qr_entropy_aure * weight) + 2.7
        att_aure_roll_c_clamped = max(3.0, min(156.0, att_aure_roll_c_raw))
        return round(att_aure_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet audit_recorder invariants and qr_entropy bounds [3.0, 156.0]."""
        att_aure_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_aure_roll_c_issues.append("ATT-aure-04: missing roll_call_sheet_id")
        if self.qr_entropy_aure < 3.0 or self.qr_entropy_aure > 156.0:
            att_aure_roll_c_issues.append(f"ATT-aure-04: qr_entropy={self.qr_entropy_aure} outside [3.0, 156.0]")
        if self.attendance_aure_stage not in ATT_AUDIT_RECORDER_STATES:
            att_aure_roll_c_issues.append(f"ATT-aure-04: invalid stage {self.attendance_aure_stage}")
        return len(att_aure_roll_c_issues) == 0, att_aure_roll_c_issues


class AttendanceAuditRecorderRollCallSheetProcessor:
    """Cryptographic Audit Recorder processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 156
    ATT_ROLL_CALL_SHEET_FACTOR = 1.5

    def __init__(self):
        self._att_aure_roll_c_registry: Dict[str, AttendanceAuditRecorderRollCallSheetRecord] = {}
        self._att_aure_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_aure(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceAuditRecorderRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in audit_recorder."""
        att_aure_roll_c_rec = AttendanceAuditRecorderRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_aure_stage=stage,
            qr_entropy_aure=float(value),
        )
        self._att_aure_roll_c_registry[rec_id] = att_aure_roll_c_rec
        self._att_aure_roll_c_audit.append(f"ATT:aure:RollCallSheet:{rec_id}={value:.2f}")
        return att_aure_roll_c_rec

    def smooth_roll_call_sheet_series(self, att_aure_roll_c_series: List[float], alpha: float = 0.67) -> Dict[str, Any]:
        """Apply exponential smoothing over RollCallSheet qr_entropy time series."""
        if not att_aure_roll_c_series:
            return {"entity": "RollCallSheet", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        att_aure_roll_c_ema = att_aure_roll_c_series[0] * self.ATT_ROLL_CALL_SHEET_FACTOR
        att_aure_roll_c_prev = att_aure_roll_c_ema
        for att_aure_roll_c_pt in att_aure_roll_c_series[1:]:
            att_aure_roll_c_prev = att_aure_roll_c_ema
            att_aure_roll_c_adj = (att_aure_roll_c_pt * self.ATT_ROLL_CALL_SHEET_FACTOR) + 2.7
            att_aure_roll_c_ema = (alpha * att_aure_roll_c_adj) + ((1.0 - alpha) * att_aure_roll_c_ema)
        return {
            "entity": "RollCallSheet",
            "metric": "qr_entropy",
            "ema": round(att_aure_roll_c_ema, 4),
            "slope": round(att_aure_roll_c_ema - att_aure_roll_c_prev, 4),
        }

    def filter_roll_call_sheet_above_aure(self, min_qr_entropy: float = 13.5) -> List[AttendanceAuditRecorderRollCallSheetRecord]:
        """Return RollCallSheet records in audit_recorder where qr_entropy_aure >= threshold."""
        return [r for r in self._att_aure_roll_c_registry.values() if r.qr_entropy_aure >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_aure(self) -> str:
        """Serialize RollCallSheet audit_recorder registry state as JSON snapshot."""
        att_aure_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_aure_stage,
                "qr_entropy": r.qr_entropy_aure,
                "score": r.compute_roll_call_sheet_score_aure(),
            }
            for r in self._att_aure_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "audit_recorder", "entity": "RollCallSheet", "rows": att_aure_roll_c_rows}, indent=2)

@dataclass
class AttendanceAuditRecorderPresenceAnomalyRecord:
    """Cryptographic Audit Recorder record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_aure_stage: str = "OPENED"
    presence_rate_aure: float = 14.8
    att_aure_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "aure", "presence_anomaly"])
    att_aure_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_aure(self, weight: float = 1.67) -> float:
        """Evaluate aure weighted presence_rate score for PresenceAnomaly."""
        att_aure_presen_raw = (self.presence_rate_aure * weight) + 0.8
        att_aure_presen_clamped = max(14.0, min(185.0, att_aure_presen_raw))
        return round(att_aure_presen_clamped, 4)

    def validate_presence_anomaly_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly audit_recorder invariants and presence_rate bounds [14.0, 185.0]."""
        att_aure_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_aure_presen_issues.append("ATT-aure-05: missing presence_anomaly_id")
        if self.presence_rate_aure < 14.0 or self.presence_rate_aure > 185.0:
            att_aure_presen_issues.append(f"ATT-aure-05: presence_rate={self.presence_rate_aure} outside [14.0, 185.0]")
        if self.attendance_aure_stage not in ATT_AUDIT_RECORDER_STATES:
            att_aure_presen_issues.append(f"ATT-aure-05: invalid stage {self.attendance_aure_stage}")
        return len(att_aure_presen_issues) == 0, att_aure_presen_issues


class AttendanceAuditRecorderPresenceAnomalyProcessor:
    """Cryptographic Audit Recorder processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 185
    ATT_PRESENCE_ANOMALY_FACTOR = 1.67

    def __init__(self):
        self._att_aure_presen_registry: Dict[str, AttendanceAuditRecorderPresenceAnomalyRecord] = {}
        self._att_aure_presen_audit: List[str] = []

    def upsert_presence_anomaly_aure(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceAuditRecorderPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in audit_recorder."""
        att_aure_presen_rec = AttendanceAuditRecorderPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_aure_stage=stage,
            presence_rate_aure=float(value),
        )
        self._att_aure_presen_registry[rec_id] = att_aure_presen_rec
        self._att_aure_presen_audit.append(f"ATT:aure:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_aure_presen_rec

    def quantiles_presence_anomaly_band(self, att_aure_presen_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PresenceAnomaly presence_rate."""
        if not att_aure_presen_values:
            return {"entity": "PresenceAnomaly", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_aure_presen_sorted = sorted(round(v * self.ATT_PRESENCE_ANOMALY_FACTOR + 0.8, 4) for v in att_aure_presen_values)
        att_aure_presen_k = len(att_aure_presen_sorted) - 1
        att_aure_presen_p25 = att_aure_presen_sorted[int(0.25 * att_aure_presen_k)]
        att_aure_presen_p50 = att_aure_presen_sorted[int(0.50 * att_aure_presen_k)]
        att_aure_presen_p90 = att_aure_presen_sorted[int(0.90 * att_aure_presen_k)]
        return {
            "entity": "PresenceAnomaly",
            "metric": "presence_rate",
            "p25": att_aure_presen_p25,
            "p50": att_aure_presen_p50,
            "p90": att_aure_presen_p90,
        }

    def filter_presence_anomaly_above_aure(self, min_presence_rate: float = 28.0) -> List[AttendanceAuditRecorderPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in audit_recorder where presence_rate_aure >= threshold."""
        return [r for r in self._att_aure_presen_registry.values() if r.presence_rate_aure >= min_presence_rate]

    def export_presence_anomaly_snapshot_aure(self) -> str:
        """Serialize PresenceAnomaly audit_recorder registry state as JSON snapshot."""
        att_aure_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_aure_stage,
                "presence_rate": r.presence_rate_aure,
                "score": r.compute_presence_anomaly_score_aure(),
            }
            for r in self._att_aure_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "audit_recorder", "entity": "PresenceAnomaly", "rows": att_aure_presen_rows}, indent=2)

@dataclass
class AttendanceAuditRecorderSessionWindowRecord:
    """Cryptographic Audit Recorder record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_aure_stage: str = "VERIFIED"
    checkin_latency_aure: float = 28.6
    att_aure_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "aure", "session_window"])
    att_aure_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_aure(self, weight: float = 1.84) -> float:
        """Evaluate aure weighted checkin_latency score for SessionWindow."""
        att_aure_sessio_raw = (self.checkin_latency_aure * weight) + 3.6
        att_aure_sessio_clamped = max(25.0, min(64.0, att_aure_sessio_raw))
        return round(att_aure_sessio_clamped, 4)

    def validate_session_window_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow audit_recorder invariants and checkin_latency bounds [25.0, 64.0]."""
        att_aure_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_aure_sessio_issues.append("ATT-aure-06: missing session_window_id")
        if self.checkin_latency_aure < 25.0 or self.checkin_latency_aure > 64.0:
            att_aure_sessio_issues.append(f"ATT-aure-06: checkin_latency={self.checkin_latency_aure} outside [25.0, 64.0]")
        if self.attendance_aure_stage not in ATT_AUDIT_RECORDER_STATES:
            att_aure_sessio_issues.append(f"ATT-aure-06: invalid stage {self.attendance_aure_stage}")
        return len(att_aure_sessio_issues) == 0, att_aure_sessio_issues


class AttendanceAuditRecorderSessionWindowProcessor:
    """Cryptographic Audit Recorder processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 64
    ATT_SESSION_WINDOW_FACTOR = 1.84

    def __init__(self):
        self._att_aure_sessio_registry: Dict[str, AttendanceAuditRecorderSessionWindowRecord] = {}
        self._att_aure_sessio_audit: List[str] = []

    def upsert_session_window_aure(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceAuditRecorderSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in audit_recorder."""
        att_aure_sessio_rec = AttendanceAuditRecorderSessionWindowRecord(
            session_window_id=rec_id,
            attendance_aure_stage=stage,
            checkin_latency_aure=float(value),
        )
        self._att_aure_sessio_registry[rec_id] = att_aure_sessio_rec
        self._att_aure_sessio_audit.append(f"ATT:aure:SessionWindow:{rec_id}={value:.2f}")
        return att_aure_sessio_rec

    def audit_session_window_drift(self, att_aure_sessio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SessionWindow threshold drift and integrity digest."""
        att_aure_sessio_breaches = [x for x in att_aure_sessio_obs if x < 25.0 or x > 64.0]
        att_aure_sessio_digest_src = f"ATT:aure:SessionWindow:{len(att_aure_sessio_obs)}:{len(att_aure_sessio_breaches)}"
        att_aure_sessio_digest = hashlib.sha256(att_aure_sessio_digest_src.encode("utf-8")).hexdigest()[:16]
        att_aure_sessio_ratio = round(len(att_aure_sessio_breaches) / float(len(att_aure_sessio_obs)), 4) if att_aure_sessio_obs else 0.0
        return {
            "entity": "SessionWindow",
            "total": len(att_aure_sessio_obs),
            "breaches": len(att_aure_sessio_breaches),
            "breach_ratio": att_aure_sessio_ratio,
            "digest": att_aure_sessio_digest,
        }

    def filter_session_window_above_aure(self, min_checkin_latency: float = 42.5) -> List[AttendanceAuditRecorderSessionWindowRecord]:
        """Return SessionWindow records in audit_recorder where checkin_latency_aure >= threshold."""
        return [r for r in self._att_aure_sessio_registry.values() if r.checkin_latency_aure >= min_checkin_latency]

    def export_session_window_snapshot_aure(self) -> str:
        """Serialize SessionWindow audit_recorder registry state as JSON snapshot."""
        att_aure_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_aure_stage,
                "checkin_latency": r.checkin_latency_aure,
                "score": r.compute_session_window_score_aure(),
            }
            for r in self._att_aure_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "audit_recorder", "entity": "SessionWindow", "rows": att_aure_sessio_rows}, indent=2)
