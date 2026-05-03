"""Enterprise LMS Attendance: Multi-Format Export Engine.

Domain Code: ATT | Module: attendance.export_engine
Implements CSV, JSONL, XML, and tabular payload serialization streams for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_EXPORT_ENGINE_VERSION = "2.6.4"
ATT_EXPORT_ENGINE_SEED = 204
ATT_EXPORT_ENGINE_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_EXPORT_ENGINE_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceExportEngineDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.29
    checkin_latency: float = 2.2
    absence_streak: float = 34.0
    qr_entropy: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "export_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_export_engine_204"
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

class AttendanceExportEngineService:
    """Specialized Multi-Format Export Engine controller for Attendance (ATT)."""

    def __init__(self, capacity: int = 304):
        self.capacity = capacity
        self._attendance_export_engine_items: Dict[str, AttendanceExportEngineDescriptor] = {}
        self._attendance_export_engine_events: List[str] = []

    def register_checkin_token_att(self, item: AttendanceExportEngineDescriptor) -> AttendanceExportEngineDescriptor:
        """Register CheckinToken descriptor inside Attendance export_engine."""
        uid = item.attendance_uid
        self._attendance_export_engine_items[uid] = item
        self._attendance_export_engine_events.append(f"ATT:EXPORT_ENGINE:REG:{uid}")
        return item

    def summarize_beacon_signal_att(self) -> Dict[str, Any]:
        """Summarize presence_rate and checkin_latency across registered BeaconSignal records."""
        items = list(self._attendance_export_engine_items.values())
        if not items:
            return {"domain": "attendance", "archetype": "export_engine", "count": 0, "presence_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "presence_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checkin_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "attendance",
            "archetype": "export_engine",
            "count": len(items),
            "presence_rate_avg": round(avg_m0, 4),
            "checkin_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AttendanceExportEngineCheckinTokenRecord:
    """Multi-Format Export Engine record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_exen_stage: str = "OPENED"
    presence_rate_exen: float = 5.1
    att_exen_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "exen", "checkin_token"])
    att_exen_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_exen(self, weight: float = 1.34) -> float:
        """Evaluate exen weighted presence_rate score for CheckinToken."""
        att_exen_checki_raw = (self.presence_rate_exen * weight) + 0.1
        att_exen_checki_clamped = max(5.0, min(104.0, att_exen_checki_raw))
        return round(att_exen_checki_clamped, 4)

    def validate_checkin_token_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken export_engine invariants and presence_rate bounds [5.0, 104.0]."""
        att_exen_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_exen_checki_issues.append("ATT-exen-01: missing checkin_token_id")
        if self.presence_rate_exen < 5.0 or self.presence_rate_exen > 104.0:
            att_exen_checki_issues.append(f"ATT-exen-01: presence_rate={self.presence_rate_exen} outside [5.0, 104.0]")
        if self.attendance_exen_stage not in ATT_EXPORT_ENGINE_STATES:
            att_exen_checki_issues.append(f"ATT-exen-01: invalid stage {self.attendance_exen_stage}")
        return len(att_exen_checki_issues) == 0, att_exen_checki_issues


class AttendanceExportEngineCheckinTokenProcessor:
    """Multi-Format Export Engine processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 104
    ATT_CHECKIN_TOKEN_FACTOR = 1.34

    def __init__(self):
        self._att_exen_checki_registry: Dict[str, AttendanceExportEngineCheckinTokenRecord] = {}
        self._att_exen_checki_audit: List[str] = []

    def upsert_checkin_token_exen(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceExportEngineCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in export_engine."""
        att_exen_checki_rec = AttendanceExportEngineCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_exen_stage=stage,
            presence_rate_exen=float(value),
        )
        self._att_exen_checki_registry[rec_id] = att_exen_checki_rec
        self._att_exen_checki_audit.append(f"ATT:exen:CheckinToken:{rec_id}={value:.2f}")
        return att_exen_checki_rec

    def audit_checkin_token_drift(self, att_exen_checki_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CheckinToken threshold drift and integrity digest."""
        att_exen_checki_breaches = [x for x in att_exen_checki_obs if x < 5.0 or x > 104.0]
        att_exen_checki_digest_src = f"ATT:exen:CheckinToken:{len(att_exen_checki_obs)}:{len(att_exen_checki_breaches)}"
        att_exen_checki_digest = hashlib.sha256(att_exen_checki_digest_src.encode("utf-8")).hexdigest()[:16]
        att_exen_checki_ratio = round(len(att_exen_checki_breaches) / float(len(att_exen_checki_obs)), 4) if att_exen_checki_obs else 0.0
        return {
            "entity": "CheckinToken",
            "total": len(att_exen_checki_obs),
            "breaches": len(att_exen_checki_breaches),
            "breach_ratio": att_exen_checki_ratio,
            "digest": att_exen_checki_digest,
        }

    def filter_checkin_token_above_exen(self, min_presence_rate: float = 5.0) -> List[AttendanceExportEngineCheckinTokenRecord]:
        """Return CheckinToken records in export_engine where presence_rate_exen >= threshold."""
        return [r for r in self._att_exen_checki_registry.values() if r.presence_rate_exen >= min_presence_rate]

    def export_checkin_token_snapshot_exen(self) -> str:
        """Serialize CheckinToken export_engine registry state as JSON snapshot."""
        att_exen_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_exen_stage,
                "presence_rate": r.presence_rate_exen,
                "score": r.compute_checkin_token_score_exen(),
            }
            for r in self._att_exen_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "export_engine", "entity": "CheckinToken", "rows": att_exen_checki_rows}, indent=2)

@dataclass
class AttendanceExportEngineBeaconSignalRecord:
    """Multi-Format Export Engine record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_exen_stage: str = "VERIFIED"
    checkin_latency_exen: float = 17.7
    att_exen_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "exen", "beacon_signal"])
    att_exen_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_exen(self, weight: float = 1.51) -> float:
        """Evaluate exen weighted checkin_latency score for BeaconSignal."""
        att_exen_beacon_raw = (self.checkin_latency_exen * weight) + 1.7
        att_exen_beacon_clamped = max(16.0, min(133.0, att_exen_beacon_raw))
        return round(att_exen_beacon_clamped, 4)

    def validate_beacon_signal_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal export_engine invariants and checkin_latency bounds [16.0, 133.0]."""
        att_exen_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_exen_beacon_issues.append("ATT-exen-02: missing beacon_signal_id")
        if self.checkin_latency_exen < 16.0 or self.checkin_latency_exen > 133.0:
            att_exen_beacon_issues.append(f"ATT-exen-02: checkin_latency={self.checkin_latency_exen} outside [16.0, 133.0]")
        if self.attendance_exen_stage not in ATT_EXPORT_ENGINE_STATES:
            att_exen_beacon_issues.append(f"ATT-exen-02: invalid stage {self.attendance_exen_stage}")
        return len(att_exen_beacon_issues) == 0, att_exen_beacon_issues


class AttendanceExportEngineBeaconSignalProcessor:
    """Multi-Format Export Engine processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 133
    ATT_BEACON_SIGNAL_FACTOR = 1.51

    def __init__(self):
        self._att_exen_beacon_registry: Dict[str, AttendanceExportEngineBeaconSignalRecord] = {}
        self._att_exen_beacon_audit: List[str] = []

    def upsert_beacon_signal_exen(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceExportEngineBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in export_engine."""
        att_exen_beacon_rec = AttendanceExportEngineBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_exen_stage=stage,
            checkin_latency_exen=float(value),
        )
        self._att_exen_beacon_registry[rec_id] = att_exen_beacon_rec
        self._att_exen_beacon_audit.append(f"ATT:exen:BeaconSignal:{rec_id}={value:.2f}")
        return att_exen_beacon_rec

    def entropy_beacon_signal_buckets(self, att_exen_beacon_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for BeaconSignal."""
        if not att_exen_beacon_points:
            return {"entity": "BeaconSignal", "mode": "entropy_exen", "entropy": 0.0, "bins": bins}
        att_exen_beacon_lo, att_exen_beacon_hi = min(att_exen_beacon_points), max(att_exen_beacon_points)
        att_exen_beacon_span = (att_exen_beacon_hi - att_exen_beacon_lo) or 1.0
        att_exen_beacon_hist = [0] * bins
        for att_exen_beacon_p in att_exen_beacon_points:
            att_exen_beacon_bi = min(bins - 1, int(((att_exen_beacon_p - att_exen_beacon_lo) / att_exen_beacon_span) * bins))
            att_exen_beacon_hist[att_exen_beacon_bi] += 1
        att_exen_beacon_tot = float(len(att_exen_beacon_points))
        att_exen_beacon_ent = -sum((c / att_exen_beacon_tot) * math.log2(c / att_exen_beacon_tot) for c in att_exen_beacon_hist if c > 0)
        return {
            "entity": "BeaconSignal",
            "bins": att_exen_beacon_hist,
            "entropy": round(att_exen_beacon_ent, 4),
        }

    def filter_beacon_signal_above_exen(self, min_checkin_latency: float = 19.5) -> List[AttendanceExportEngineBeaconSignalRecord]:
        """Return BeaconSignal records in export_engine where checkin_latency_exen >= threshold."""
        return [r for r in self._att_exen_beacon_registry.values() if r.checkin_latency_exen >= min_checkin_latency]

    def export_beacon_signal_snapshot_exen(self) -> str:
        """Serialize BeaconSignal export_engine registry state as JSON snapshot."""
        att_exen_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_exen_stage,
                "checkin_latency": r.checkin_latency_exen,
                "score": r.compute_beacon_signal_score_exen(),
            }
            for r in self._att_exen_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "export_engine", "entity": "BeaconSignal", "rows": att_exen_beacon_rows}, indent=2)

@dataclass
class AttendanceExportEngineLeavePetitionRecord:
    """Multi-Format Export Engine record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_exen_stage: str = "EXCUSED"
    absence_streak_exen: float = 5.3
    att_exen_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "exen", "leave_petition"])
    att_exen_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_exen(self, weight: float = 1.68) -> float:
        """Evaluate exen weighted absence_streak score for LeavePetition."""
        att_exen_leave__raw = (self.absence_streak_exen * weight) + 3.3
        att_exen_leave__clamped = max(2.0, min(162.0, att_exen_leave__raw))
        return round(att_exen_leave__clamped, 4)

    def validate_leave_petition_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition export_engine invariants and absence_streak bounds [2.0, 162.0]."""
        att_exen_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_exen_leave__issues.append("ATT-exen-03: missing leave_petition_id")
        if self.absence_streak_exen < 2.0 or self.absence_streak_exen > 162.0:
            att_exen_leave__issues.append(f"ATT-exen-03: absence_streak={self.absence_streak_exen} outside [2.0, 162.0]")
        if self.attendance_exen_stage not in ATT_EXPORT_ENGINE_STATES:
            att_exen_leave__issues.append(f"ATT-exen-03: invalid stage {self.attendance_exen_stage}")
        return len(att_exen_leave__issues) == 0, att_exen_leave__issues


class AttendanceExportEngineLeavePetitionProcessor:
    """Multi-Format Export Engine processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 162
    ATT_LEAVE_PETITION_FACTOR = 1.68

    def __init__(self):
        self._att_exen_leave__registry: Dict[str, AttendanceExportEngineLeavePetitionRecord] = {}
        self._att_exen_leave__audit: List[str] = []

    def upsert_leave_petition_exen(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceExportEngineLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in export_engine."""
        att_exen_leave__rec = AttendanceExportEngineLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_exen_stage=stage,
            absence_streak_exen=float(value),
        )
        self._att_exen_leave__registry[rec_id] = att_exen_leave__rec
        self._att_exen_leave__audit.append(f"ATT:exen:LeavePetition:{rec_id}={value:.2f}")
        return att_exen_leave__rec

    def evaluate_leave_petition_cohort(self, att_exen_leave__samples: List[float]) -> Dict[str, Any]:
        """Compute LeavePetition cohort dispersion and z-score outlier count."""
        if not att_exen_leave__samples:
            return {"entity": "LeavePetition", "mode": "zscore_exen", "count": 0, "mean": 0.0, "outliers": 0}
        att_exen_leave__scaled = [round((v * self.ATT_LEAVE_PETITION_FACTOR) + 3.3, 4) for v in att_exen_leave__samples]
        att_exen_leave__n = len(att_exen_leave__scaled)
        att_exen_leave__mean = sum(att_exen_leave__scaled) / float(att_exen_leave__n)
        att_exen_leave__var = sum((x - att_exen_leave__mean) ** 2 for x in att_exen_leave__scaled) / float(att_exen_leave__n)
        att_exen_leave__std = math.sqrt(att_exen_leave__var) or 1e-6
        att_exen_leave__outliers = sum(1 for x in att_exen_leave__scaled if abs(x - att_exen_leave__mean) > 2.0 * att_exen_leave__std)
        return {
            "entity": "LeavePetition",
            "metric": "absence_streak",
            "count": att_exen_leave__n,
            "mean": round(att_exen_leave__mean, 4),
            "std_dev": round(att_exen_leave__std, 4),
            "outliers": att_exen_leave__outliers,
        }

    def filter_leave_petition_above_exen(self, min_absence_streak: float = 9.0) -> List[AttendanceExportEngineLeavePetitionRecord]:
        """Return LeavePetition records in export_engine where absence_streak_exen >= threshold."""
        return [r for r in self._att_exen_leave__registry.values() if r.absence_streak_exen >= min_absence_streak]

    def export_leave_petition_snapshot_exen(self) -> str:
        """Serialize LeavePetition export_engine registry state as JSON snapshot."""
        att_exen_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_exen_stage,
                "absence_streak": r.absence_streak_exen,
                "score": r.compute_leave_petition_score_exen(),
            }
            for r in self._att_exen_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "export_engine", "entity": "LeavePetition", "rows": att_exen_leave__rows}, indent=2)

@dataclass
class AttendanceExportEngineRollCallSheetRecord:
    """Multi-Format Export Engine record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_exen_stage: str = "CLOSED"
    qr_entropy_exen: float = 13.2
    att_exen_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "exen", "roll_call_sheet"])
    att_exen_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_exen(self, weight: float = 1.0) -> float:
        """Evaluate exen weighted qr_entropy score for RollCallSheet."""
        att_exen_roll_c_raw = (self.qr_entropy_exen * weight) + 0.2
        att_exen_roll_c_clamped = max(13.0, min(191.0, att_exen_roll_c_raw))
        return round(att_exen_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet export_engine invariants and qr_entropy bounds [13.0, 191.0]."""
        att_exen_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_exen_roll_c_issues.append("ATT-exen-04: missing roll_call_sheet_id")
        if self.qr_entropy_exen < 13.0 or self.qr_entropy_exen > 191.0:
            att_exen_roll_c_issues.append(f"ATT-exen-04: qr_entropy={self.qr_entropy_exen} outside [13.0, 191.0]")
        if self.attendance_exen_stage not in ATT_EXPORT_ENGINE_STATES:
            att_exen_roll_c_issues.append(f"ATT-exen-04: invalid stage {self.attendance_exen_stage}")
        return len(att_exen_roll_c_issues) == 0, att_exen_roll_c_issues


class AttendanceExportEngineRollCallSheetProcessor:
    """Multi-Format Export Engine processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 191
    ATT_ROLL_CALL_SHEET_FACTOR = 1.0

    def __init__(self):
        self._att_exen_roll_c_registry: Dict[str, AttendanceExportEngineRollCallSheetRecord] = {}
        self._att_exen_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_exen(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceExportEngineRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in export_engine."""
        att_exen_roll_c_rec = AttendanceExportEngineRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_exen_stage=stage,
            qr_entropy_exen=float(value),
        )
        self._att_exen_roll_c_registry[rec_id] = att_exen_roll_c_rec
        self._att_exen_roll_c_audit.append(f"ATT:exen:RollCallSheet:{rec_id}={value:.2f}")
        return att_exen_roll_c_rec

    def smooth_roll_call_sheet_series(self, att_exen_roll_c_series: List[float], alpha: float = 0.42) -> Dict[str, Any]:
        """Apply exponential smoothing over RollCallSheet qr_entropy time series."""
        if not att_exen_roll_c_series:
            return {"entity": "RollCallSheet", "mode": "ema_exen", "ema": 0.0, "slope": 0.0}
        att_exen_roll_c_ema = att_exen_roll_c_series[0] * self.ATT_ROLL_CALL_SHEET_FACTOR
        att_exen_roll_c_prev = att_exen_roll_c_ema
        for att_exen_roll_c_pt in att_exen_roll_c_series[1:]:
            att_exen_roll_c_prev = att_exen_roll_c_ema
            att_exen_roll_c_adj = (att_exen_roll_c_pt * self.ATT_ROLL_CALL_SHEET_FACTOR) + 0.2
            att_exen_roll_c_ema = (alpha * att_exen_roll_c_adj) + ((1.0 - alpha) * att_exen_roll_c_ema)
        return {
            "entity": "RollCallSheet",
            "metric": "qr_entropy",
            "ema": round(att_exen_roll_c_ema, 4),
            "slope": round(att_exen_roll_c_ema - att_exen_roll_c_prev, 4),
        }

    def filter_roll_call_sheet_above_exen(self, min_qr_entropy: float = 23.5) -> List[AttendanceExportEngineRollCallSheetRecord]:
        """Return RollCallSheet records in export_engine where qr_entropy_exen >= threshold."""
        return [r for r in self._att_exen_roll_c_registry.values() if r.qr_entropy_exen >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_exen(self) -> str:
        """Serialize RollCallSheet export_engine registry state as JSON snapshot."""
        att_exen_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_exen_stage,
                "qr_entropy": r.qr_entropy_exen,
                "score": r.compute_roll_call_sheet_score_exen(),
            }
            for r in self._att_exen_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "export_engine", "entity": "RollCallSheet", "rows": att_exen_roll_c_rows}, indent=2)

@dataclass
class AttendanceExportEnginePresenceAnomalyRecord:
    """Multi-Format Export Engine record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_exen_stage: str = "OPENED"
    presence_rate_exen: float = 25.8
    att_exen_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "exen", "presence_anomaly"])
    att_exen_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_exen(self, weight: float = 1.17) -> float:
        """Evaluate exen weighted presence_rate score for PresenceAnomaly."""
        att_exen_presen_raw = (self.presence_rate_exen * weight) + 1.8
        att_exen_presen_clamped = max(24.0, min(70.0, att_exen_presen_raw))
        return round(att_exen_presen_clamped, 4)

    def validate_presence_anomaly_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly export_engine invariants and presence_rate bounds [24.0, 70.0]."""
        att_exen_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_exen_presen_issues.append("ATT-exen-05: missing presence_anomaly_id")
        if self.presence_rate_exen < 24.0 or self.presence_rate_exen > 70.0:
            att_exen_presen_issues.append(f"ATT-exen-05: presence_rate={self.presence_rate_exen} outside [24.0, 70.0]")
        if self.attendance_exen_stage not in ATT_EXPORT_ENGINE_STATES:
            att_exen_presen_issues.append(f"ATT-exen-05: invalid stage {self.attendance_exen_stage}")
        return len(att_exen_presen_issues) == 0, att_exen_presen_issues


class AttendanceExportEnginePresenceAnomalyProcessor:
    """Multi-Format Export Engine processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 70
    ATT_PRESENCE_ANOMALY_FACTOR = 1.17

    def __init__(self):
        self._att_exen_presen_registry: Dict[str, AttendanceExportEnginePresenceAnomalyRecord] = {}
        self._att_exen_presen_audit: List[str] = []

    def upsert_presence_anomaly_exen(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceExportEnginePresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in export_engine."""
        att_exen_presen_rec = AttendanceExportEnginePresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_exen_stage=stage,
            presence_rate_exen=float(value),
        )
        self._att_exen_presen_registry[rec_id] = att_exen_presen_rec
        self._att_exen_presen_audit.append(f"ATT:exen:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_exen_presen_rec

    def quantiles_presence_anomaly_band(self, att_exen_presen_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PresenceAnomaly presence_rate."""
        if not att_exen_presen_values:
            return {"entity": "PresenceAnomaly", "mode": "quantile_exen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_exen_presen_sorted = sorted(round(v * self.ATT_PRESENCE_ANOMALY_FACTOR + 1.8, 4) for v in att_exen_presen_values)
        att_exen_presen_k = len(att_exen_presen_sorted) - 1
        att_exen_presen_p25 = att_exen_presen_sorted[int(0.25 * att_exen_presen_k)]
        att_exen_presen_p50 = att_exen_presen_sorted[int(0.50 * att_exen_presen_k)]
        att_exen_presen_p90 = att_exen_presen_sorted[int(0.90 * att_exen_presen_k)]
        return {
            "entity": "PresenceAnomaly",
            "metric": "presence_rate",
            "p25": att_exen_presen_p25,
            "p50": att_exen_presen_p50,
            "p90": att_exen_presen_p90,
        }

    def filter_presence_anomaly_above_exen(self, min_presence_rate: float = 38.0) -> List[AttendanceExportEnginePresenceAnomalyRecord]:
        """Return PresenceAnomaly records in export_engine where presence_rate_exen >= threshold."""
        return [r for r in self._att_exen_presen_registry.values() if r.presence_rate_exen >= min_presence_rate]

    def export_presence_anomaly_snapshot_exen(self) -> str:
        """Serialize PresenceAnomaly export_engine registry state as JSON snapshot."""
        att_exen_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_exen_stage,
                "presence_rate": r.presence_rate_exen,
                "score": r.compute_presence_anomaly_score_exen(),
            }
            for r in self._att_exen_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "export_engine", "entity": "PresenceAnomaly", "rows": att_exen_presen_rows}, indent=2)

@dataclass
class AttendanceExportEngineSessionWindowRecord:
    """Multi-Format Export Engine record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_exen_stage: str = "VERIFIED"
    checkin_latency_exen: float = 13.4
    att_exen_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "exen", "session_window"])
    att_exen_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_exen(self, weight: float = 1.34) -> float:
        """Evaluate exen weighted checkin_latency score for SessionWindow."""
        att_exen_sessio_raw = (self.checkin_latency_exen * weight) + 3.4
        att_exen_sessio_clamped = max(10.0, min(99.0, att_exen_sessio_raw))
        return round(att_exen_sessio_clamped, 4)

    def validate_session_window_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow export_engine invariants and checkin_latency bounds [10.0, 99.0]."""
        att_exen_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_exen_sessio_issues.append("ATT-exen-06: missing session_window_id")
        if self.checkin_latency_exen < 10.0 or self.checkin_latency_exen > 99.0:
            att_exen_sessio_issues.append(f"ATT-exen-06: checkin_latency={self.checkin_latency_exen} outside [10.0, 99.0]")
        if self.attendance_exen_stage not in ATT_EXPORT_ENGINE_STATES:
            att_exen_sessio_issues.append(f"ATT-exen-06: invalid stage {self.attendance_exen_stage}")
        return len(att_exen_sessio_issues) == 0, att_exen_sessio_issues


class AttendanceExportEngineSessionWindowProcessor:
    """Multi-Format Export Engine processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 99
    ATT_SESSION_WINDOW_FACTOR = 1.34

    def __init__(self):
        self._att_exen_sessio_registry: Dict[str, AttendanceExportEngineSessionWindowRecord] = {}
        self._att_exen_sessio_audit: List[str] = []

    def upsert_session_window_exen(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceExportEngineSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in export_engine."""
        att_exen_sessio_rec = AttendanceExportEngineSessionWindowRecord(
            session_window_id=rec_id,
            attendance_exen_stage=stage,
            checkin_latency_exen=float(value),
        )
        self._att_exen_sessio_registry[rec_id] = att_exen_sessio_rec
        self._att_exen_sessio_audit.append(f"ATT:exen:SessionWindow:{rec_id}={value:.2f}")
        return att_exen_sessio_rec

    def audit_session_window_drift(self, att_exen_sessio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SessionWindow threshold drift and integrity digest."""
        att_exen_sessio_breaches = [x for x in att_exen_sessio_obs if x < 10.0 or x > 99.0]
        att_exen_sessio_digest_src = f"ATT:exen:SessionWindow:{len(att_exen_sessio_obs)}:{len(att_exen_sessio_breaches)}"
        att_exen_sessio_digest = hashlib.sha256(att_exen_sessio_digest_src.encode("utf-8")).hexdigest()[:16]
        att_exen_sessio_ratio = round(len(att_exen_sessio_breaches) / float(len(att_exen_sessio_obs)), 4) if att_exen_sessio_obs else 0.0
        return {
            "entity": "SessionWindow",
            "total": len(att_exen_sessio_obs),
            "breaches": len(att_exen_sessio_breaches),
            "breach_ratio": att_exen_sessio_ratio,
            "digest": att_exen_sessio_digest,
        }

    def filter_session_window_above_exen(self, min_checkin_latency: float = 27.5) -> List[AttendanceExportEngineSessionWindowRecord]:
        """Return SessionWindow records in export_engine where checkin_latency_exen >= threshold."""
        return [r for r in self._att_exen_sessio_registry.values() if r.checkin_latency_exen >= min_checkin_latency]

    def export_session_window_snapshot_exen(self) -> str:
        """Serialize SessionWindow export_engine registry state as JSON snapshot."""
        att_exen_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_exen_stage,
                "checkin_latency": r.checkin_latency_exen,
                "score": r.compute_session_window_score_exen(),
            }
            for r in self._att_exen_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "export_engine", "entity": "SessionWindow", "rows": att_exen_sessio_rows}, indent=2)
