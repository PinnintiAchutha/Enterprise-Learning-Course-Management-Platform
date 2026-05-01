"""Enterprise LMS Attendance: Business Intelligence Data Connector.

Domain Code: ATT | Module: attendance.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_BI_CONNECTOR_VERSION = "2.6.9"
ATT_BI_CONNECTOR_SEED = 239
ATT_BI_CONNECTOR_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_BI_CONNECTOR_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceBiConnectorDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.64
    checkin_latency: float = 2.45
    absence_streak: float = 69.0
    qr_entropy: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_bi_connector_239"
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

class AttendanceBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Attendance (ATT)."""

    def __init__(self, capacity: int = 339):
        self.capacity = capacity
        self._attendance_bi_connector_items: Dict[str, AttendanceBiConnectorDescriptor] = {}
        self._attendance_bi_connector_events: List[str] = []

    def register_checkin_token_att(self, item: AttendanceBiConnectorDescriptor) -> AttendanceBiConnectorDescriptor:
        """Register CheckinToken descriptor inside Attendance bi_connector."""
        uid = item.attendance_uid
        self._attendance_bi_connector_items[uid] = item
        self._attendance_bi_connector_events.append(f"ATT:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_beacon_signal_att(self) -> Dict[str, Any]:
        """Summarize presence_rate and checkin_latency across registered BeaconSignal records."""
        items = list(self._attendance_bi_connector_items.values())
        if not items:
            return {"domain": "attendance", "archetype": "bi_connector", "count": 0, "presence_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "presence_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checkin_latency", 0.0) for it in items) / len(items)
        return {
            "domain": "attendance",
            "archetype": "bi_connector",
            "count": len(items),
            "presence_rate_avg": round(avg_m0, 4),
            "checkin_latency_avg": round(avg_m1, 4),
        }

@dataclass
class AttendanceBiConnectorCheckinTokenRecord:
    """Business Intelligence Data Connector record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_bico_stage: str = "OPENED"
    presence_rate_bico: float = 16.2
    att_bico_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "bico", "checkin_token"])
    att_bico_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_bico(self, weight: float = 1.69) -> float:
        """Evaluate bico weighted presence_rate score for CheckinToken."""
        att_bico_checki_raw = (self.presence_rate_bico * weight) + 1.2
        att_bico_checki_clamped = max(15.0, min(139.0, att_bico_checki_raw))
        return round(att_bico_checki_clamped, 4)

    def validate_checkin_token_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken bi_connector invariants and presence_rate bounds [15.0, 139.0]."""
        att_bico_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_bico_checki_issues.append("ATT-bico-01: missing checkin_token_id")
        if self.presence_rate_bico < 15.0 or self.presence_rate_bico > 139.0:
            att_bico_checki_issues.append(f"ATT-bico-01: presence_rate={self.presence_rate_bico} outside [15.0, 139.0]")
        if self.attendance_bico_stage not in ATT_BI_CONNECTOR_STATES:
            att_bico_checki_issues.append(f"ATT-bico-01: invalid stage {self.attendance_bico_stage}")
        return len(att_bico_checki_issues) == 0, att_bico_checki_issues


class AttendanceBiConnectorCheckinTokenProcessor:
    """Business Intelligence Data Connector processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 139
    ATT_CHECKIN_TOKEN_FACTOR = 1.69

    def __init__(self):
        self._att_bico_checki_registry: Dict[str, AttendanceBiConnectorCheckinTokenRecord] = {}
        self._att_bico_checki_audit: List[str] = []

    def upsert_checkin_token_bico(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceBiConnectorCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in bi_connector."""
        att_bico_checki_rec = AttendanceBiConnectorCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_bico_stage=stage,
            presence_rate_bico=float(value),
        )
        self._att_bico_checki_registry[rec_id] = att_bico_checki_rec
        self._att_bico_checki_audit.append(f"ATT:bico:CheckinToken:{rec_id}={value:.2f}")
        return att_bico_checki_rec

    def audit_checkin_token_drift(self, att_bico_checki_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CheckinToken threshold drift and integrity digest."""
        att_bico_checki_breaches = [x for x in att_bico_checki_obs if x < 15.0 or x > 139.0]
        att_bico_checki_digest_src = f"ATT:bico:CheckinToken:{len(att_bico_checki_obs)}:{len(att_bico_checki_breaches)}"
        att_bico_checki_digest = hashlib.sha256(att_bico_checki_digest_src.encode("utf-8")).hexdigest()[:16]
        att_bico_checki_ratio = round(len(att_bico_checki_breaches) / float(len(att_bico_checki_obs)), 4) if att_bico_checki_obs else 0.0
        return {
            "entity": "CheckinToken",
            "total": len(att_bico_checki_obs),
            "breaches": len(att_bico_checki_breaches),
            "breach_ratio": att_bico_checki_ratio,
            "digest": att_bico_checki_digest,
        }

    def filter_checkin_token_above_bico(self, min_presence_rate: float = 15.0) -> List[AttendanceBiConnectorCheckinTokenRecord]:
        """Return CheckinToken records in bi_connector where presence_rate_bico >= threshold."""
        return [r for r in self._att_bico_checki_registry.values() if r.presence_rate_bico >= min_presence_rate]

    def export_checkin_token_snapshot_bico(self) -> str:
        """Serialize CheckinToken bi_connector registry state as JSON snapshot."""
        att_bico_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_bico_stage,
                "presence_rate": r.presence_rate_bico,
                "score": r.compute_checkin_token_score_bico(),
            }
            for r in self._att_bico_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "bi_connector", "entity": "CheckinToken", "rows": att_bico_checki_rows}, indent=2)

@dataclass
class AttendanceBiConnectorBeaconSignalRecord:
    """Business Intelligence Data Connector record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_bico_stage: str = "VERIFIED"
    checkin_latency_bico: float = 2.6
    att_bico_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "bico", "beacon_signal"])
    att_bico_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_bico(self, weight: float = 1.01) -> float:
        """Evaluate bico weighted checkin_latency score for BeaconSignal."""
        att_bico_beacon_raw = (self.checkin_latency_bico * weight) + 1.6
        att_bico_beacon_clamped = max(1.0, min(168.0, att_bico_beacon_raw))
        return round(att_bico_beacon_clamped, 4)

    def validate_beacon_signal_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal bi_connector invariants and checkin_latency bounds [1.0, 168.0]."""
        att_bico_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_bico_beacon_issues.append("ATT-bico-02: missing beacon_signal_id")
        if self.checkin_latency_bico < 1.0 or self.checkin_latency_bico > 168.0:
            att_bico_beacon_issues.append(f"ATT-bico-02: checkin_latency={self.checkin_latency_bico} outside [1.0, 168.0]")
        if self.attendance_bico_stage not in ATT_BI_CONNECTOR_STATES:
            att_bico_beacon_issues.append(f"ATT-bico-02: invalid stage {self.attendance_bico_stage}")
        return len(att_bico_beacon_issues) == 0, att_bico_beacon_issues


class AttendanceBiConnectorBeaconSignalProcessor:
    """Business Intelligence Data Connector processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 168
    ATT_BEACON_SIGNAL_FACTOR = 1.01

    def __init__(self):
        self._att_bico_beacon_registry: Dict[str, AttendanceBiConnectorBeaconSignalRecord] = {}
        self._att_bico_beacon_audit: List[str] = []

    def upsert_beacon_signal_bico(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceBiConnectorBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in bi_connector."""
        att_bico_beacon_rec = AttendanceBiConnectorBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_bico_stage=stage,
            checkin_latency_bico=float(value),
        )
        self._att_bico_beacon_registry[rec_id] = att_bico_beacon_rec
        self._att_bico_beacon_audit.append(f"ATT:bico:BeaconSignal:{rec_id}={value:.2f}")
        return att_bico_beacon_rec

    def entropy_beacon_signal_buckets(self, att_bico_beacon_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for BeaconSignal."""
        if not att_bico_beacon_points:
            return {"entity": "BeaconSignal", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        att_bico_beacon_lo, att_bico_beacon_hi = min(att_bico_beacon_points), max(att_bico_beacon_points)
        att_bico_beacon_span = (att_bico_beacon_hi - att_bico_beacon_lo) or 1.0
        att_bico_beacon_hist = [0] * bins
        for att_bico_beacon_p in att_bico_beacon_points:
            att_bico_beacon_bi = min(bins - 1, int(((att_bico_beacon_p - att_bico_beacon_lo) / att_bico_beacon_span) * bins))
            att_bico_beacon_hist[att_bico_beacon_bi] += 1
        att_bico_beacon_tot = float(len(att_bico_beacon_points))
        att_bico_beacon_ent = -sum((c / att_bico_beacon_tot) * math.log2(c / att_bico_beacon_tot) for c in att_bico_beacon_hist if c > 0)
        return {
            "entity": "BeaconSignal",
            "bins": att_bico_beacon_hist,
            "entropy": round(att_bico_beacon_ent, 4),
        }

    def filter_beacon_signal_above_bico(self, min_checkin_latency: float = 4.5) -> List[AttendanceBiConnectorBeaconSignalRecord]:
        """Return BeaconSignal records in bi_connector where checkin_latency_bico >= threshold."""
        return [r for r in self._att_bico_beacon_registry.values() if r.checkin_latency_bico >= min_checkin_latency]

    def export_beacon_signal_snapshot_bico(self) -> str:
        """Serialize BeaconSignal bi_connector registry state as JSON snapshot."""
        att_bico_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_bico_stage,
                "checkin_latency": r.checkin_latency_bico,
                "score": r.compute_beacon_signal_score_bico(),
            }
            for r in self._att_bico_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "bi_connector", "entity": "BeaconSignal", "rows": att_bico_beacon_rows}, indent=2)

@dataclass
class AttendanceBiConnectorLeavePetitionRecord:
    """Business Intelligence Data Connector record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_bico_stage: str = "EXCUSED"
    absence_streak_bico: float = 14.0
    att_bico_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "bico", "leave_petition"])
    att_bico_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_bico(self, weight: float = 1.18) -> float:
        """Evaluate bico weighted absence_streak score for LeavePetition."""
        att_bico_leave__raw = (self.absence_streak_bico * weight) + 2.0
        att_bico_leave__clamped = max(12.0, min(197.0, att_bico_leave__raw))
        return round(att_bico_leave__clamped, 4)

    def validate_leave_petition_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition bi_connector invariants and absence_streak bounds [12.0, 197.0]."""
        att_bico_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_bico_leave__issues.append("ATT-bico-03: missing leave_petition_id")
        if self.absence_streak_bico < 12.0 or self.absence_streak_bico > 197.0:
            att_bico_leave__issues.append(f"ATT-bico-03: absence_streak={self.absence_streak_bico} outside [12.0, 197.0]")
        if self.attendance_bico_stage not in ATT_BI_CONNECTOR_STATES:
            att_bico_leave__issues.append(f"ATT-bico-03: invalid stage {self.attendance_bico_stage}")
        return len(att_bico_leave__issues) == 0, att_bico_leave__issues


class AttendanceBiConnectorLeavePetitionProcessor:
    """Business Intelligence Data Connector processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 197
    ATT_LEAVE_PETITION_FACTOR = 1.18

    def __init__(self):
        self._att_bico_leave__registry: Dict[str, AttendanceBiConnectorLeavePetitionRecord] = {}
        self._att_bico_leave__audit: List[str] = []

    def upsert_leave_petition_bico(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceBiConnectorLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in bi_connector."""
        att_bico_leave__rec = AttendanceBiConnectorLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_bico_stage=stage,
            absence_streak_bico=float(value),
        )
        self._att_bico_leave__registry[rec_id] = att_bico_leave__rec
        self._att_bico_leave__audit.append(f"ATT:bico:LeavePetition:{rec_id}={value:.2f}")
        return att_bico_leave__rec

    def evaluate_leave_petition_cohort(self, att_bico_leave__samples: List[float]) -> Dict[str, Any]:
        """Compute LeavePetition cohort dispersion and z-score outlier count."""
        if not att_bico_leave__samples:
            return {"entity": "LeavePetition", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        att_bico_leave__scaled = [round((v * self.ATT_LEAVE_PETITION_FACTOR) + 2.0, 4) for v in att_bico_leave__samples]
        att_bico_leave__n = len(att_bico_leave__scaled)
        att_bico_leave__mean = sum(att_bico_leave__scaled) / float(att_bico_leave__n)
        att_bico_leave__var = sum((x - att_bico_leave__mean) ** 2 for x in att_bico_leave__scaled) / float(att_bico_leave__n)
        att_bico_leave__std = math.sqrt(att_bico_leave__var) or 1e-6
        att_bico_leave__outliers = sum(1 for x in att_bico_leave__scaled if abs(x - att_bico_leave__mean) > 2.0 * att_bico_leave__std)
        return {
            "entity": "LeavePetition",
            "metric": "absence_streak",
            "count": att_bico_leave__n,
            "mean": round(att_bico_leave__mean, 4),
            "std_dev": round(att_bico_leave__std, 4),
            "outliers": att_bico_leave__outliers,
        }

    def filter_leave_petition_above_bico(self, min_absence_streak: float = 19.0) -> List[AttendanceBiConnectorLeavePetitionRecord]:
        """Return LeavePetition records in bi_connector where absence_streak_bico >= threshold."""
        return [r for r in self._att_bico_leave__registry.values() if r.absence_streak_bico >= min_absence_streak]

    def export_leave_petition_snapshot_bico(self) -> str:
        """Serialize LeavePetition bi_connector registry state as JSON snapshot."""
        att_bico_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_bico_stage,
                "absence_streak": r.absence_streak_bico,
                "score": r.compute_leave_petition_score_bico(),
            }
            for r in self._att_bico_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "bi_connector", "entity": "LeavePetition", "rows": att_bico_leave__rows}, indent=2)

@dataclass
class AttendanceBiConnectorRollCallSheetRecord:
    """Business Intelligence Data Connector record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_bico_stage: str = "CLOSED"
    qr_entropy_bico: float = 25.4
    att_bico_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "bico", "roll_call_sheet"])
    att_bico_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_bico(self, weight: float = 1.35) -> float:
        """Evaluate bico weighted qr_entropy score for RollCallSheet."""
        att_bico_roll_c_raw = (self.qr_entropy_bico * weight) + 2.4
        att_bico_roll_c_clamped = max(23.0, min(76.0, att_bico_roll_c_raw))
        return round(att_bico_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet bi_connector invariants and qr_entropy bounds [23.0, 76.0]."""
        att_bico_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_bico_roll_c_issues.append("ATT-bico-04: missing roll_call_sheet_id")
        if self.qr_entropy_bico < 23.0 or self.qr_entropy_bico > 76.0:
            att_bico_roll_c_issues.append(f"ATT-bico-04: qr_entropy={self.qr_entropy_bico} outside [23.0, 76.0]")
        if self.attendance_bico_stage not in ATT_BI_CONNECTOR_STATES:
            att_bico_roll_c_issues.append(f"ATT-bico-04: invalid stage {self.attendance_bico_stage}")
        return len(att_bico_roll_c_issues) == 0, att_bico_roll_c_issues


class AttendanceBiConnectorRollCallSheetProcessor:
    """Business Intelligence Data Connector processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 76
    ATT_ROLL_CALL_SHEET_FACTOR = 1.35

    def __init__(self):
        self._att_bico_roll_c_registry: Dict[str, AttendanceBiConnectorRollCallSheetRecord] = {}
        self._att_bico_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_bico(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceBiConnectorRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in bi_connector."""
        att_bico_roll_c_rec = AttendanceBiConnectorRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_bico_stage=stage,
            qr_entropy_bico=float(value),
        )
        self._att_bico_roll_c_registry[rec_id] = att_bico_roll_c_rec
        self._att_bico_roll_c_audit.append(f"ATT:bico:RollCallSheet:{rec_id}={value:.2f}")
        return att_bico_roll_c_rec

    def smooth_roll_call_sheet_series(self, att_bico_roll_c_series: List[float], alpha: float = 0.17) -> Dict[str, Any]:
        """Apply exponential smoothing over RollCallSheet qr_entropy time series."""
        if not att_bico_roll_c_series:
            return {"entity": "RollCallSheet", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        att_bico_roll_c_ema = att_bico_roll_c_series[0] * self.ATT_ROLL_CALL_SHEET_FACTOR
        att_bico_roll_c_prev = att_bico_roll_c_ema
        for att_bico_roll_c_pt in att_bico_roll_c_series[1:]:
            att_bico_roll_c_prev = att_bico_roll_c_ema
            att_bico_roll_c_adj = (att_bico_roll_c_pt * self.ATT_ROLL_CALL_SHEET_FACTOR) + 2.4
            att_bico_roll_c_ema = (alpha * att_bico_roll_c_adj) + ((1.0 - alpha) * att_bico_roll_c_ema)
        return {
            "entity": "RollCallSheet",
            "metric": "qr_entropy",
            "ema": round(att_bico_roll_c_ema, 4),
            "slope": round(att_bico_roll_c_ema - att_bico_roll_c_prev, 4),
        }

    def filter_roll_call_sheet_above_bico(self, min_qr_entropy: float = 33.5) -> List[AttendanceBiConnectorRollCallSheetRecord]:
        """Return RollCallSheet records in bi_connector where qr_entropy_bico >= threshold."""
        return [r for r in self._att_bico_roll_c_registry.values() if r.qr_entropy_bico >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_bico(self) -> str:
        """Serialize RollCallSheet bi_connector registry state as JSON snapshot."""
        att_bico_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_bico_stage,
                "qr_entropy": r.qr_entropy_bico,
                "score": r.compute_roll_call_sheet_score_bico(),
            }
            for r in self._att_bico_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "bi_connector", "entity": "RollCallSheet", "rows": att_bico_roll_c_rows}, indent=2)

@dataclass
class AttendanceBiConnectorPresenceAnomalyRecord:
    """Business Intelligence Data Connector record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_bico_stage: str = "OPENED"
    presence_rate_bico: float = 11.8
    att_bico_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "bico", "presence_anomaly"])
    att_bico_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_bico(self, weight: float = 1.52) -> float:
        """Evaluate bico weighted presence_rate score for PresenceAnomaly."""
        att_bico_presen_raw = (self.presence_rate_bico * weight) + 2.8
        att_bico_presen_clamped = max(9.0, min(105.0, att_bico_presen_raw))
        return round(att_bico_presen_clamped, 4)

    def validate_presence_anomaly_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly bi_connector invariants and presence_rate bounds [9.0, 105.0]."""
        att_bico_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_bico_presen_issues.append("ATT-bico-05: missing presence_anomaly_id")
        if self.presence_rate_bico < 9.0 or self.presence_rate_bico > 105.0:
            att_bico_presen_issues.append(f"ATT-bico-05: presence_rate={self.presence_rate_bico} outside [9.0, 105.0]")
        if self.attendance_bico_stage not in ATT_BI_CONNECTOR_STATES:
            att_bico_presen_issues.append(f"ATT-bico-05: invalid stage {self.attendance_bico_stage}")
        return len(att_bico_presen_issues) == 0, att_bico_presen_issues


class AttendanceBiConnectorPresenceAnomalyProcessor:
    """Business Intelligence Data Connector processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 105
    ATT_PRESENCE_ANOMALY_FACTOR = 1.52

    def __init__(self):
        self._att_bico_presen_registry: Dict[str, AttendanceBiConnectorPresenceAnomalyRecord] = {}
        self._att_bico_presen_audit: List[str] = []

    def upsert_presence_anomaly_bico(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceBiConnectorPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in bi_connector."""
        att_bico_presen_rec = AttendanceBiConnectorPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_bico_stage=stage,
            presence_rate_bico=float(value),
        )
        self._att_bico_presen_registry[rec_id] = att_bico_presen_rec
        self._att_bico_presen_audit.append(f"ATT:bico:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_bico_presen_rec

    def quantiles_presence_anomaly_band(self, att_bico_presen_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PresenceAnomaly presence_rate."""
        if not att_bico_presen_values:
            return {"entity": "PresenceAnomaly", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_bico_presen_sorted = sorted(round(v * self.ATT_PRESENCE_ANOMALY_FACTOR + 2.8, 4) for v in att_bico_presen_values)
        att_bico_presen_k = len(att_bico_presen_sorted) - 1
        att_bico_presen_p25 = att_bico_presen_sorted[int(0.25 * att_bico_presen_k)]
        att_bico_presen_p50 = att_bico_presen_sorted[int(0.50 * att_bico_presen_k)]
        att_bico_presen_p90 = att_bico_presen_sorted[int(0.90 * att_bico_presen_k)]
        return {
            "entity": "PresenceAnomaly",
            "metric": "presence_rate",
            "p25": att_bico_presen_p25,
            "p50": att_bico_presen_p50,
            "p90": att_bico_presen_p90,
        }

    def filter_presence_anomaly_above_bico(self, min_presence_rate: float = 23.0) -> List[AttendanceBiConnectorPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in bi_connector where presence_rate_bico >= threshold."""
        return [r for r in self._att_bico_presen_registry.values() if r.presence_rate_bico >= min_presence_rate]

    def export_presence_anomaly_snapshot_bico(self) -> str:
        """Serialize PresenceAnomaly bi_connector registry state as JSON snapshot."""
        att_bico_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_bico_stage,
                "presence_rate": r.presence_rate_bico,
                "score": r.compute_presence_anomaly_score_bico(),
            }
            for r in self._att_bico_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "bi_connector", "entity": "PresenceAnomaly", "rows": att_bico_presen_rows}, indent=2)

@dataclass
class AttendanceBiConnectorSessionWindowRecord:
    """Business Intelligence Data Connector record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_bico_stage: str = "VERIFIED"
    checkin_latency_bico: float = 23.2
    att_bico_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "bico", "session_window"])
    att_bico_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_bico(self, weight: float = 1.69) -> float:
        """Evaluate bico weighted checkin_latency score for SessionWindow."""
        att_bico_sessio_raw = (self.checkin_latency_bico * weight) + 3.2
        att_bico_sessio_clamped = max(20.0, min(134.0, att_bico_sessio_raw))
        return round(att_bico_sessio_clamped, 4)

    def validate_session_window_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow bi_connector invariants and checkin_latency bounds [20.0, 134.0]."""
        att_bico_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_bico_sessio_issues.append("ATT-bico-06: missing session_window_id")
        if self.checkin_latency_bico < 20.0 or self.checkin_latency_bico > 134.0:
            att_bico_sessio_issues.append(f"ATT-bico-06: checkin_latency={self.checkin_latency_bico} outside [20.0, 134.0]")
        if self.attendance_bico_stage not in ATT_BI_CONNECTOR_STATES:
            att_bico_sessio_issues.append(f"ATT-bico-06: invalid stage {self.attendance_bico_stage}")
        return len(att_bico_sessio_issues) == 0, att_bico_sessio_issues


class AttendanceBiConnectorSessionWindowProcessor:
    """Business Intelligence Data Connector processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 134
    ATT_SESSION_WINDOW_FACTOR = 1.69

    def __init__(self):
        self._att_bico_sessio_registry: Dict[str, AttendanceBiConnectorSessionWindowRecord] = {}
        self._att_bico_sessio_audit: List[str] = []

    def upsert_session_window_bico(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceBiConnectorSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in bi_connector."""
        att_bico_sessio_rec = AttendanceBiConnectorSessionWindowRecord(
            session_window_id=rec_id,
            attendance_bico_stage=stage,
            checkin_latency_bico=float(value),
        )
        self._att_bico_sessio_registry[rec_id] = att_bico_sessio_rec
        self._att_bico_sessio_audit.append(f"ATT:bico:SessionWindow:{rec_id}={value:.2f}")
        return att_bico_sessio_rec

    def audit_session_window_drift(self, att_bico_sessio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SessionWindow threshold drift and integrity digest."""
        att_bico_sessio_breaches = [x for x in att_bico_sessio_obs if x < 20.0 or x > 134.0]
        att_bico_sessio_digest_src = f"ATT:bico:SessionWindow:{len(att_bico_sessio_obs)}:{len(att_bico_sessio_breaches)}"
        att_bico_sessio_digest = hashlib.sha256(att_bico_sessio_digest_src.encode("utf-8")).hexdigest()[:16]
        att_bico_sessio_ratio = round(len(att_bico_sessio_breaches) / float(len(att_bico_sessio_obs)), 4) if att_bico_sessio_obs else 0.0
        return {
            "entity": "SessionWindow",
            "total": len(att_bico_sessio_obs),
            "breaches": len(att_bico_sessio_breaches),
            "breach_ratio": att_bico_sessio_ratio,
            "digest": att_bico_sessio_digest,
        }

    def filter_session_window_above_bico(self, min_checkin_latency: float = 37.5) -> List[AttendanceBiConnectorSessionWindowRecord]:
        """Return SessionWindow records in bi_connector where checkin_latency_bico >= threshold."""
        return [r for r in self._att_bico_sessio_registry.values() if r.checkin_latency_bico >= min_checkin_latency]

    def export_session_window_snapshot_bico(self) -> str:
        """Serialize SessionWindow bi_connector registry state as JSON snapshot."""
        att_bico_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_bico_stage,
                "checkin_latency": r.checkin_latency_bico,
                "score": r.compute_session_window_score_bico(),
            }
            for r in self._att_bico_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "bi_connector", "entity": "SessionWindow", "rows": att_bico_sessio_rows}, indent=2)
