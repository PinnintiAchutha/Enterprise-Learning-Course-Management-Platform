"""Enterprise LMS Attendance: Transaction & Rollback Manager.

Domain Code: ATT | Module: attendance.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_TRANSACTION_MANAGER_VERSION = "2.6.7"
ATT_TRANSACTION_MANAGER_SEED = 127
ATT_TRANSACTION_MANAGER_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_TRANSACTION_MANAGER_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceTransactionManagerDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.52
    checkin_latency: float = 1.35
    absence_streak: float = 47.0
    qr_entropy: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_transaction_manager_127"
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

class AttendanceTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Attendance (ATT)."""

    def __init__(self):
        self._attendance_locks: Dict[str, str] = {}
        self._attendance_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_checkin_token_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on CheckinToken resource_key for tx_id."""
        holder = self._attendance_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._attendance_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._attendance_journal)
        return True

    def record_beacon_signal_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._attendance_journal.append((tx_id, key, dict(previous_state)))

    def rollback_beacon_signal(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo BeaconSignal mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._attendance_journal) > mark:
            j_tx, j_key, prev = self._attendance_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._attendance_locks.items() if v == tx_id]:
            del self._attendance_locks[rk]
        return reverted

@dataclass
class AttendanceTransactionManagerCheckinTokenRecord:
    """Transaction & Rollback Manager record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_trma_stage: str = "OPENED"
    presence_rate_trma: float = 3.5
    att_trma_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "trma", "checkin_token"])
    att_trma_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_trma(self, weight: float = 1.42) -> float:
        """Evaluate trma weighted presence_rate score for CheckinToken."""
        att_trma_checki_raw = (self.presence_rate_trma * weight) + 0.5
        att_trma_checki_clamped = max(3.0, min(177.0, att_trma_checki_raw))
        return round(att_trma_checki_clamped, 4)

    def validate_checkin_token_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken transaction_manager invariants and presence_rate bounds [3.0, 177.0]."""
        att_trma_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_trma_checki_issues.append("ATT-trma-01: missing checkin_token_id")
        if self.presence_rate_trma < 3.0 or self.presence_rate_trma > 177.0:
            att_trma_checki_issues.append(f"ATT-trma-01: presence_rate={self.presence_rate_trma} outside [3.0, 177.0]")
        if self.attendance_trma_stage not in ATT_TRANSACTION_MANAGER_STATES:
            att_trma_checki_issues.append(f"ATT-trma-01: invalid stage {self.attendance_trma_stage}")
        return len(att_trma_checki_issues) == 0, att_trma_checki_issues


class AttendanceTransactionManagerCheckinTokenProcessor:
    """Transaction & Rollback Manager processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 177
    ATT_CHECKIN_TOKEN_FACTOR = 1.42

    def __init__(self):
        self._att_trma_checki_registry: Dict[str, AttendanceTransactionManagerCheckinTokenRecord] = {}
        self._att_trma_checki_audit: List[str] = []

    def upsert_checkin_token_trma(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceTransactionManagerCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in transaction_manager."""
        att_trma_checki_rec = AttendanceTransactionManagerCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_trma_stage=stage,
            presence_rate_trma=float(value),
        )
        self._att_trma_checki_registry[rec_id] = att_trma_checki_rec
        self._att_trma_checki_audit.append(f"ATT:trma:CheckinToken:{rec_id}={value:.2f}")
        return att_trma_checki_rec

    def quantiles_checkin_token_band(self, att_trma_checki_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CheckinToken presence_rate."""
        if not att_trma_checki_values:
            return {"entity": "CheckinToken", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_trma_checki_sorted = sorted(round(v * self.ATT_CHECKIN_TOKEN_FACTOR + 0.5, 4) for v in att_trma_checki_values)
        att_trma_checki_k = len(att_trma_checki_sorted) - 1
        att_trma_checki_p25 = att_trma_checki_sorted[int(0.25 * att_trma_checki_k)]
        att_trma_checki_p50 = att_trma_checki_sorted[int(0.50 * att_trma_checki_k)]
        att_trma_checki_p90 = att_trma_checki_sorted[int(0.90 * att_trma_checki_k)]
        return {
            "entity": "CheckinToken",
            "metric": "presence_rate",
            "p25": att_trma_checki_p25,
            "p50": att_trma_checki_p50,
            "p90": att_trma_checki_p90,
        }

    def filter_checkin_token_above_trma(self, min_presence_rate: float = 3.0) -> List[AttendanceTransactionManagerCheckinTokenRecord]:
        """Return CheckinToken records in transaction_manager where presence_rate_trma >= threshold."""
        return [r for r in self._att_trma_checki_registry.values() if r.presence_rate_trma >= min_presence_rate]

    def export_checkin_token_snapshot_trma(self) -> str:
        """Serialize CheckinToken transaction_manager registry state as JSON snapshot."""
        att_trma_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_trma_stage,
                "presence_rate": r.presence_rate_trma,
                "score": r.compute_checkin_token_score_trma(),
            }
            for r in self._att_trma_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "transaction_manager", "entity": "CheckinToken", "rows": att_trma_checki_rows}, indent=2)

@dataclass
class AttendanceTransactionManagerBeaconSignalRecord:
    """Transaction & Rollback Manager record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_trma_stage: str = "VERIFIED"
    checkin_latency_trma: float = 17.8
    att_trma_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "trma", "beacon_signal"])
    att_trma_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_trma(self, weight: float = 1.59) -> float:
        """Evaluate trma weighted checkin_latency score for BeaconSignal."""
        att_trma_beacon_raw = (self.checkin_latency_trma * weight) + 3.8
        att_trma_beacon_clamped = max(14.0, min(56.0, att_trma_beacon_raw))
        return round(att_trma_beacon_clamped, 4)

    def validate_beacon_signal_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal transaction_manager invariants and checkin_latency bounds [14.0, 56.0]."""
        att_trma_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_trma_beacon_issues.append("ATT-trma-02: missing beacon_signal_id")
        if self.checkin_latency_trma < 14.0 or self.checkin_latency_trma > 56.0:
            att_trma_beacon_issues.append(f"ATT-trma-02: checkin_latency={self.checkin_latency_trma} outside [14.0, 56.0]")
        if self.attendance_trma_stage not in ATT_TRANSACTION_MANAGER_STATES:
            att_trma_beacon_issues.append(f"ATT-trma-02: invalid stage {self.attendance_trma_stage}")
        return len(att_trma_beacon_issues) == 0, att_trma_beacon_issues


class AttendanceTransactionManagerBeaconSignalProcessor:
    """Transaction & Rollback Manager processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 56
    ATT_BEACON_SIGNAL_FACTOR = 1.59

    def __init__(self):
        self._att_trma_beacon_registry: Dict[str, AttendanceTransactionManagerBeaconSignalRecord] = {}
        self._att_trma_beacon_audit: List[str] = []

    def upsert_beacon_signal_trma(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceTransactionManagerBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in transaction_manager."""
        att_trma_beacon_rec = AttendanceTransactionManagerBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_trma_stage=stage,
            checkin_latency_trma=float(value),
        )
        self._att_trma_beacon_registry[rec_id] = att_trma_beacon_rec
        self._att_trma_beacon_audit.append(f"ATT:trma:BeaconSignal:{rec_id}={value:.2f}")
        return att_trma_beacon_rec

    def audit_beacon_signal_drift(self, att_trma_beacon_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BeaconSignal threshold drift and integrity digest."""
        att_trma_beacon_breaches = [x for x in att_trma_beacon_obs if x < 14.0 or x > 56.0]
        att_trma_beacon_digest_src = f"ATT:trma:BeaconSignal:{len(att_trma_beacon_obs)}:{len(att_trma_beacon_breaches)}"
        att_trma_beacon_digest = hashlib.sha256(att_trma_beacon_digest_src.encode("utf-8")).hexdigest()[:16]
        att_trma_beacon_ratio = round(len(att_trma_beacon_breaches) / float(len(att_trma_beacon_obs)), 4) if att_trma_beacon_obs else 0.0
        return {
            "entity": "BeaconSignal",
            "total": len(att_trma_beacon_obs),
            "breaches": len(att_trma_beacon_breaches),
            "breach_ratio": att_trma_beacon_ratio,
            "digest": att_trma_beacon_digest,
        }

    def filter_beacon_signal_above_trma(self, min_checkin_latency: float = 17.5) -> List[AttendanceTransactionManagerBeaconSignalRecord]:
        """Return BeaconSignal records in transaction_manager where checkin_latency_trma >= threshold."""
        return [r for r in self._att_trma_beacon_registry.values() if r.checkin_latency_trma >= min_checkin_latency]

    def export_beacon_signal_snapshot_trma(self) -> str:
        """Serialize BeaconSignal transaction_manager registry state as JSON snapshot."""
        att_trma_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_trma_stage,
                "checkin_latency": r.checkin_latency_trma,
                "score": r.compute_beacon_signal_score_trma(),
            }
            for r in self._att_trma_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "transaction_manager", "entity": "BeaconSignal", "rows": att_trma_beacon_rows}, indent=2)

@dataclass
class AttendanceTransactionManagerLeavePetitionRecord:
    """Transaction & Rollback Manager record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_trma_stage: str = "EXCUSED"
    absence_streak_trma: float = 27.4
    att_trma_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "trma", "leave_petition"])
    att_trma_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_trma(self, weight: float = 1.76) -> float:
        """Evaluate trma weighted absence_streak score for LeavePetition."""
        att_trma_leave__raw = (self.absence_streak_trma * weight) + 2.4
        att_trma_leave__clamped = max(25.0, min(85.0, att_trma_leave__raw))
        return round(att_trma_leave__clamped, 4)

    def validate_leave_petition_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition transaction_manager invariants and absence_streak bounds [25.0, 85.0]."""
        att_trma_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_trma_leave__issues.append("ATT-trma-03: missing leave_petition_id")
        if self.absence_streak_trma < 25.0 or self.absence_streak_trma > 85.0:
            att_trma_leave__issues.append(f"ATT-trma-03: absence_streak={self.absence_streak_trma} outside [25.0, 85.0]")
        if self.attendance_trma_stage not in ATT_TRANSACTION_MANAGER_STATES:
            att_trma_leave__issues.append(f"ATT-trma-03: invalid stage {self.attendance_trma_stage}")
        return len(att_trma_leave__issues) == 0, att_trma_leave__issues


class AttendanceTransactionManagerLeavePetitionProcessor:
    """Transaction & Rollback Manager processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 85
    ATT_LEAVE_PETITION_FACTOR = 1.76

    def __init__(self):
        self._att_trma_leave__registry: Dict[str, AttendanceTransactionManagerLeavePetitionRecord] = {}
        self._att_trma_leave__audit: List[str] = []

    def upsert_leave_petition_trma(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceTransactionManagerLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in transaction_manager."""
        att_trma_leave__rec = AttendanceTransactionManagerLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_trma_stage=stage,
            absence_streak_trma=float(value),
        )
        self._att_trma_leave__registry[rec_id] = att_trma_leave__rec
        self._att_trma_leave__audit.append(f"ATT:trma:LeavePetition:{rec_id}={value:.2f}")
        return att_trma_leave__rec

    def entropy_leave_petition_buckets(self, att_trma_leave__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for LeavePetition."""
        if not att_trma_leave__points:
            return {"entity": "LeavePetition", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        att_trma_leave__lo, att_trma_leave__hi = min(att_trma_leave__points), max(att_trma_leave__points)
        att_trma_leave__span = (att_trma_leave__hi - att_trma_leave__lo) or 1.0
        att_trma_leave__hist = [0] * bins
        for att_trma_leave__p in att_trma_leave__points:
            att_trma_leave__bi = min(bins - 1, int(((att_trma_leave__p - att_trma_leave__lo) / att_trma_leave__span) * bins))
            att_trma_leave__hist[att_trma_leave__bi] += 1
        att_trma_leave__tot = float(len(att_trma_leave__points))
        att_trma_leave__ent = -sum((c / att_trma_leave__tot) * math.log2(c / att_trma_leave__tot) for c in att_trma_leave__hist if c > 0)
        return {
            "entity": "LeavePetition",
            "bins": att_trma_leave__hist,
            "entropy": round(att_trma_leave__ent, 4),
        }

    def filter_leave_petition_above_trma(self, min_absence_streak: float = 32.0) -> List[AttendanceTransactionManagerLeavePetitionRecord]:
        """Return LeavePetition records in transaction_manager where absence_streak_trma >= threshold."""
        return [r for r in self._att_trma_leave__registry.values() if r.absence_streak_trma >= min_absence_streak]

    def export_leave_petition_snapshot_trma(self) -> str:
        """Serialize LeavePetition transaction_manager registry state as JSON snapshot."""
        att_trma_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_trma_stage,
                "absence_streak": r.absence_streak_trma,
                "score": r.compute_leave_petition_score_trma(),
            }
            for r in self._att_trma_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "transaction_manager", "entity": "LeavePetition", "rows": att_trma_leave__rows}, indent=2)

@dataclass
class AttendanceTransactionManagerRollCallSheetRecord:
    """Transaction & Rollback Manager record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_trma_stage: str = "CLOSED"
    qr_entropy_trma: float = 12.0
    att_trma_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "trma", "roll_call_sheet"])
    att_trma_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_trma(self, weight: float = 1.08) -> float:
        """Evaluate trma weighted qr_entropy score for RollCallSheet."""
        att_trma_roll_c_raw = (self.qr_entropy_trma * weight) + 1.0
        att_trma_roll_c_clamped = max(11.0, min(114.0, att_trma_roll_c_raw))
        return round(att_trma_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet transaction_manager invariants and qr_entropy bounds [11.0, 114.0]."""
        att_trma_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_trma_roll_c_issues.append("ATT-trma-04: missing roll_call_sheet_id")
        if self.qr_entropy_trma < 11.0 or self.qr_entropy_trma > 114.0:
            att_trma_roll_c_issues.append(f"ATT-trma-04: qr_entropy={self.qr_entropy_trma} outside [11.0, 114.0]")
        if self.attendance_trma_stage not in ATT_TRANSACTION_MANAGER_STATES:
            att_trma_roll_c_issues.append(f"ATT-trma-04: invalid stage {self.attendance_trma_stage}")
        return len(att_trma_roll_c_issues) == 0, att_trma_roll_c_issues


class AttendanceTransactionManagerRollCallSheetProcessor:
    """Transaction & Rollback Manager processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 114
    ATT_ROLL_CALL_SHEET_FACTOR = 1.08

    def __init__(self):
        self._att_trma_roll_c_registry: Dict[str, AttendanceTransactionManagerRollCallSheetRecord] = {}
        self._att_trma_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_trma(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceTransactionManagerRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in transaction_manager."""
        att_trma_roll_c_rec = AttendanceTransactionManagerRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_trma_stage=stage,
            qr_entropy_trma=float(value),
        )
        self._att_trma_roll_c_registry[rec_id] = att_trma_roll_c_rec
        self._att_trma_roll_c_audit.append(f"ATT:trma:RollCallSheet:{rec_id}={value:.2f}")
        return att_trma_roll_c_rec

    def evaluate_roll_call_sheet_cohort(self, att_trma_roll_c_samples: List[float]) -> Dict[str, Any]:
        """Compute RollCallSheet cohort dispersion and z-score outlier count."""
        if not att_trma_roll_c_samples:
            return {"entity": "RollCallSheet", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        att_trma_roll_c_scaled = [round((v * self.ATT_ROLL_CALL_SHEET_FACTOR) + 1.0, 4) for v in att_trma_roll_c_samples]
        att_trma_roll_c_n = len(att_trma_roll_c_scaled)
        att_trma_roll_c_mean = sum(att_trma_roll_c_scaled) / float(att_trma_roll_c_n)
        att_trma_roll_c_var = sum((x - att_trma_roll_c_mean) ** 2 for x in att_trma_roll_c_scaled) / float(att_trma_roll_c_n)
        att_trma_roll_c_std = math.sqrt(att_trma_roll_c_var) or 1e-6
        att_trma_roll_c_outliers = sum(1 for x in att_trma_roll_c_scaled if abs(x - att_trma_roll_c_mean) > 2.0 * att_trma_roll_c_std)
        return {
            "entity": "RollCallSheet",
            "metric": "qr_entropy",
            "count": att_trma_roll_c_n,
            "mean": round(att_trma_roll_c_mean, 4),
            "std_dev": round(att_trma_roll_c_std, 4),
            "outliers": att_trma_roll_c_outliers,
        }

    def filter_roll_call_sheet_above_trma(self, min_qr_entropy: float = 21.5) -> List[AttendanceTransactionManagerRollCallSheetRecord]:
        """Return RollCallSheet records in transaction_manager where qr_entropy_trma >= threshold."""
        return [r for r in self._att_trma_roll_c_registry.values() if r.qr_entropy_trma >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_trma(self) -> str:
        """Serialize RollCallSheet transaction_manager registry state as JSON snapshot."""
        att_trma_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_trma_stage,
                "qr_entropy": r.qr_entropy_trma,
                "score": r.compute_roll_call_sheet_score_trma(),
            }
            for r in self._att_trma_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "transaction_manager", "entity": "RollCallSheet", "rows": att_trma_roll_c_rows}, indent=2)

@dataclass
class AttendanceTransactionManagerPresenceAnomalyRecord:
    """Transaction & Rollback Manager record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_trma_stage: str = "OPENED"
    presence_rate_trma: float = 26.3
    att_trma_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "trma", "presence_anomaly"])
    att_trma_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_trma(self, weight: float = 1.25) -> float:
        """Evaluate trma weighted presence_rate score for PresenceAnomaly."""
        att_trma_presen_raw = (self.presence_rate_trma * weight) + 4.3
        att_trma_presen_clamped = max(22.0, min(143.0, att_trma_presen_raw))
        return round(att_trma_presen_clamped, 4)

    def validate_presence_anomaly_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly transaction_manager invariants and presence_rate bounds [22.0, 143.0]."""
        att_trma_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_trma_presen_issues.append("ATT-trma-05: missing presence_anomaly_id")
        if self.presence_rate_trma < 22.0 or self.presence_rate_trma > 143.0:
            att_trma_presen_issues.append(f"ATT-trma-05: presence_rate={self.presence_rate_trma} outside [22.0, 143.0]")
        if self.attendance_trma_stage not in ATT_TRANSACTION_MANAGER_STATES:
            att_trma_presen_issues.append(f"ATT-trma-05: invalid stage {self.attendance_trma_stage}")
        return len(att_trma_presen_issues) == 0, att_trma_presen_issues


class AttendanceTransactionManagerPresenceAnomalyProcessor:
    """Transaction & Rollback Manager processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 143
    ATT_PRESENCE_ANOMALY_FACTOR = 1.25

    def __init__(self):
        self._att_trma_presen_registry: Dict[str, AttendanceTransactionManagerPresenceAnomalyRecord] = {}
        self._att_trma_presen_audit: List[str] = []

    def upsert_presence_anomaly_trma(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceTransactionManagerPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in transaction_manager."""
        att_trma_presen_rec = AttendanceTransactionManagerPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_trma_stage=stage,
            presence_rate_trma=float(value),
        )
        self._att_trma_presen_registry[rec_id] = att_trma_presen_rec
        self._att_trma_presen_audit.append(f"ATT:trma:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_trma_presen_rec

    def smooth_presence_anomaly_series(self, att_trma_presen_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over PresenceAnomaly presence_rate time series."""
        if not att_trma_presen_series:
            return {"entity": "PresenceAnomaly", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        att_trma_presen_ema = att_trma_presen_series[0] * self.ATT_PRESENCE_ANOMALY_FACTOR
        att_trma_presen_prev = att_trma_presen_ema
        for att_trma_presen_pt in att_trma_presen_series[1:]:
            att_trma_presen_prev = att_trma_presen_ema
            att_trma_presen_adj = (att_trma_presen_pt * self.ATT_PRESENCE_ANOMALY_FACTOR) + 4.3
            att_trma_presen_ema = (alpha * att_trma_presen_adj) + ((1.0 - alpha) * att_trma_presen_ema)
        return {
            "entity": "PresenceAnomaly",
            "metric": "presence_rate",
            "ema": round(att_trma_presen_ema, 4),
            "slope": round(att_trma_presen_ema - att_trma_presen_prev, 4),
        }

    def filter_presence_anomaly_above_trma(self, min_presence_rate: float = 36.0) -> List[AttendanceTransactionManagerPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in transaction_manager where presence_rate_trma >= threshold."""
        return [r for r in self._att_trma_presen_registry.values() if r.presence_rate_trma >= min_presence_rate]

    def export_presence_anomaly_snapshot_trma(self) -> str:
        """Serialize PresenceAnomaly transaction_manager registry state as JSON snapshot."""
        att_trma_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_trma_stage,
                "presence_rate": r.presence_rate_trma,
                "score": r.compute_presence_anomaly_score_trma(),
            }
            for r in self._att_trma_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "transaction_manager", "entity": "PresenceAnomaly", "rows": att_trma_presen_rows}, indent=2)

@dataclass
class AttendanceTransactionManagerSessionWindowRecord:
    """Transaction & Rollback Manager record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_trma_stage: str = "VERIFIED"
    checkin_latency_trma: float = 10.9
    att_trma_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "trma", "session_window"])
    att_trma_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_trma(self, weight: float = 1.42) -> float:
        """Evaluate trma weighted checkin_latency score for SessionWindow."""
        att_trma_sessio_raw = (self.checkin_latency_trma * weight) + 2.9
        att_trma_sessio_clamped = max(8.0, min(172.0, att_trma_sessio_raw))
        return round(att_trma_sessio_clamped, 4)

    def validate_session_window_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow transaction_manager invariants and checkin_latency bounds [8.0, 172.0]."""
        att_trma_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_trma_sessio_issues.append("ATT-trma-06: missing session_window_id")
        if self.checkin_latency_trma < 8.0 or self.checkin_latency_trma > 172.0:
            att_trma_sessio_issues.append(f"ATT-trma-06: checkin_latency={self.checkin_latency_trma} outside [8.0, 172.0]")
        if self.attendance_trma_stage not in ATT_TRANSACTION_MANAGER_STATES:
            att_trma_sessio_issues.append(f"ATT-trma-06: invalid stage {self.attendance_trma_stage}")
        return len(att_trma_sessio_issues) == 0, att_trma_sessio_issues


class AttendanceTransactionManagerSessionWindowProcessor:
    """Transaction & Rollback Manager processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 172
    ATT_SESSION_WINDOW_FACTOR = 1.42

    def __init__(self):
        self._att_trma_sessio_registry: Dict[str, AttendanceTransactionManagerSessionWindowRecord] = {}
        self._att_trma_sessio_audit: List[str] = []

    def upsert_session_window_trma(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceTransactionManagerSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in transaction_manager."""
        att_trma_sessio_rec = AttendanceTransactionManagerSessionWindowRecord(
            session_window_id=rec_id,
            attendance_trma_stage=stage,
            checkin_latency_trma=float(value),
        )
        self._att_trma_sessio_registry[rec_id] = att_trma_sessio_rec
        self._att_trma_sessio_audit.append(f"ATT:trma:SessionWindow:{rec_id}={value:.2f}")
        return att_trma_sessio_rec

    def quantiles_session_window_band(self, att_trma_sessio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SessionWindow checkin_latency."""
        if not att_trma_sessio_values:
            return {"entity": "SessionWindow", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_trma_sessio_sorted = sorted(round(v * self.ATT_SESSION_WINDOW_FACTOR + 2.9, 4) for v in att_trma_sessio_values)
        att_trma_sessio_k = len(att_trma_sessio_sorted) - 1
        att_trma_sessio_p25 = att_trma_sessio_sorted[int(0.25 * att_trma_sessio_k)]
        att_trma_sessio_p50 = att_trma_sessio_sorted[int(0.50 * att_trma_sessio_k)]
        att_trma_sessio_p90 = att_trma_sessio_sorted[int(0.90 * att_trma_sessio_k)]
        return {
            "entity": "SessionWindow",
            "metric": "checkin_latency",
            "p25": att_trma_sessio_p25,
            "p50": att_trma_sessio_p50,
            "p90": att_trma_sessio_p90,
        }

    def filter_session_window_above_trma(self, min_checkin_latency: float = 25.5) -> List[AttendanceTransactionManagerSessionWindowRecord]:
        """Return SessionWindow records in transaction_manager where checkin_latency_trma >= threshold."""
        return [r for r in self._att_trma_sessio_registry.values() if r.checkin_latency_trma >= min_checkin_latency]

    def export_session_window_snapshot_trma(self) -> str:
        """Serialize SessionWindow transaction_manager registry state as JSON snapshot."""
        att_trma_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_trma_stage,
                "checkin_latency": r.checkin_latency_trma,
                "score": r.compute_session_window_score_trma(),
            }
            for r in self._att_trma_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "transaction_manager", "entity": "SessionWindow", "rows": att_trma_sessio_rows}, indent=2)
