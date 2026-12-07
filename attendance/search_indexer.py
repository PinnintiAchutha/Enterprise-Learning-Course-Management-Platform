"""Enterprise LMS Attendance: Full-Text Search Indexer.

Domain Code: ATT | Module: attendance.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for CheckinToken, BeaconSignal, and LeavePetition.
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

ATT_SEARCH_INDEXER_VERSION = "2.6.8"
ATT_SEARCH_INDEXER_SEED = 218
ATT_SEARCH_INDEXER_STATES = ('OPENED', 'VERIFIED', 'EXCUSED', 'CLOSED')
ATT_SEARCH_INDEXER_METRICS = ('presence_rate', 'checkin_latency', 'absence_streak', 'qr_entropy')


@dataclass
class AttendanceSearchIndexerDescriptor:
    """Typed descriptor for Attendance CheckinToken (ATT)."""
    attendance_uid: str = field(default_factory=lambda: f"ATT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CheckinToken"
    lifecycle_state: str = "OPENED"
    presence_rate: float = 0.43
    checkin_latency: float = 1.4
    absence_streak: float = 48.0
    qr_entropy: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["attendance", "att", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_att(self) -> str:
        """Generate deterministic SHA-256 signature for CheckinToken."""
        raw_str = f"{self.attendance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.presence_rate:.4f}|att_search_indexer_218"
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

class AttendanceSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Attendance (ATT)."""

    def __init__(self):
        self._attendance_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_att(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_checkin_token(self, doc_id: str, text: str) -> int:
        """Index CheckinToken document text into inverted postings."""
        tokens = self._tokenize_att(text)
        self._attendance_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_beacon_signal(self, query: str, limit: int = 18) -> List[Tuple[str, float]]:
        """Rank matching BeaconSignal documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_att(query)
        n_docs = len(self._attendance_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class AttendanceSearchIndexerCheckinTokenRecord:
    """Full-Text Search Indexer record for CheckinToken in Attendance (ATT)."""
    checkin_token_id: str
    attendance_sein_stage: str = "OPENED"
    presence_rate_sein: float = 23.3
    att_sein_checki_tags: List[str] = field(default_factory=lambda: ["ATT", "sein", "checkin_token"])
    att_sein_checki_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checkin_token_score_sein(self, weight: float = 1.48) -> float:
        """Evaluate sein weighted presence_rate score for CheckinToken."""
        att_sein_checki_raw = (self.presence_rate_sein * weight) + 4.3
        att_sein_checki_clamped = max(19.0, min(118.0, att_sein_checki_raw))
        return round(att_sein_checki_clamped, 4)

    def validate_checkin_token_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CheckinToken search_indexer invariants and presence_rate bounds [19.0, 118.0]."""
        att_sein_checki_issues: List[str] = []
        if not self.checkin_token_id:
            att_sein_checki_issues.append("ATT-sein-01: missing checkin_token_id")
        if self.presence_rate_sein < 19.0 or self.presence_rate_sein > 118.0:
            att_sein_checki_issues.append(f"ATT-sein-01: presence_rate={self.presence_rate_sein} outside [19.0, 118.0]")
        if self.attendance_sein_stage not in ATT_SEARCH_INDEXER_STATES:
            att_sein_checki_issues.append(f"ATT-sein-01: invalid stage {self.attendance_sein_stage}")
        return len(att_sein_checki_issues) == 0, att_sein_checki_issues


class AttendanceSearchIndexerCheckinTokenProcessor:
    """Full-Text Search Indexer processor for CheckinToken within Attendance (ATT)."""

    ATT_CHECKIN_TOKEN_LIMIT = 118
    ATT_CHECKIN_TOKEN_FACTOR = 1.48

    def __init__(self):
        self._att_sein_checki_registry: Dict[str, AttendanceSearchIndexerCheckinTokenRecord] = {}
        self._att_sein_checki_audit: List[str] = []

    def upsert_checkin_token_sein(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceSearchIndexerCheckinTokenRecord:
        """Create or update CheckinToken record with presence_rate in search_indexer."""
        att_sein_checki_rec = AttendanceSearchIndexerCheckinTokenRecord(
            checkin_token_id=rec_id,
            attendance_sein_stage=stage,
            presence_rate_sein=float(value),
        )
        self._att_sein_checki_registry[rec_id] = att_sein_checki_rec
        self._att_sein_checki_audit.append(f"ATT:sein:CheckinToken:{rec_id}={value:.2f}")
        return att_sein_checki_rec

    def evaluate_checkin_token_cohort(self, att_sein_checki_samples: List[float]) -> Dict[str, Any]:
        """Compute CheckinToken cohort dispersion and z-score outlier count."""
        if not att_sein_checki_samples:
            return {"entity": "CheckinToken", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        att_sein_checki_scaled = [round((v * self.ATT_CHECKIN_TOKEN_FACTOR) + 4.3, 4) for v in att_sein_checki_samples]
        att_sein_checki_n = len(att_sein_checki_scaled)
        att_sein_checki_mean = sum(att_sein_checki_scaled) / float(att_sein_checki_n)
        att_sein_checki_var = sum((x - att_sein_checki_mean) ** 2 for x in att_sein_checki_scaled) / float(att_sein_checki_n)
        att_sein_checki_std = math.sqrt(att_sein_checki_var) or 1e-6
        att_sein_checki_outliers = sum(1 for x in att_sein_checki_scaled if abs(x - att_sein_checki_mean) > 2.0 * att_sein_checki_std)
        return {
            "entity": "CheckinToken",
            "metric": "presence_rate",
            "count": att_sein_checki_n,
            "mean": round(att_sein_checki_mean, 4),
            "std_dev": round(att_sein_checki_std, 4),
            "outliers": att_sein_checki_outliers,
        }

    def filter_checkin_token_above_sein(self, min_presence_rate: float = 19.0) -> List[AttendanceSearchIndexerCheckinTokenRecord]:
        """Return CheckinToken records in search_indexer where presence_rate_sein >= threshold."""
        return [r for r in self._att_sein_checki_registry.values() if r.presence_rate_sein >= min_presence_rate]

    def export_checkin_token_snapshot_sein(self) -> str:
        """Serialize CheckinToken search_indexer registry state as JSON snapshot."""
        att_sein_checki_rows = [
            {
                "id": r.checkin_token_id,
                "stage": r.attendance_sein_stage,
                "presence_rate": r.presence_rate_sein,
                "score": r.compute_checkin_token_score_sein(),
            }
            for r in self._att_sein_checki_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "search_indexer", "entity": "CheckinToken", "rows": att_sein_checki_rows}, indent=2)

@dataclass
class AttendanceSearchIndexerBeaconSignalRecord:
    """Full-Text Search Indexer record for BeaconSignal in Attendance (ATT)."""
    beacon_signal_id: str
    attendance_sein_stage: str = "VERIFIED"
    checkin_latency_sein: float = 7.6
    att_sein_beacon_tags: List[str] = field(default_factory=lambda: ["ATT", "sein", "beacon_signal"])
    att_sein_beacon_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_beacon_signal_score_sein(self, weight: float = 1.65) -> float:
        """Evaluate sein weighted checkin_latency score for BeaconSignal."""
        att_sein_beacon_raw = (self.checkin_latency_sein * weight) + 2.6
        att_sein_beacon_clamped = max(5.0, min(147.0, att_sein_beacon_raw))
        return round(att_sein_beacon_clamped, 4)

    def validate_beacon_signal_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BeaconSignal search_indexer invariants and checkin_latency bounds [5.0, 147.0]."""
        att_sein_beacon_issues: List[str] = []
        if not self.beacon_signal_id:
            att_sein_beacon_issues.append("ATT-sein-02: missing beacon_signal_id")
        if self.checkin_latency_sein < 5.0 or self.checkin_latency_sein > 147.0:
            att_sein_beacon_issues.append(f"ATT-sein-02: checkin_latency={self.checkin_latency_sein} outside [5.0, 147.0]")
        if self.attendance_sein_stage not in ATT_SEARCH_INDEXER_STATES:
            att_sein_beacon_issues.append(f"ATT-sein-02: invalid stage {self.attendance_sein_stage}")
        return len(att_sein_beacon_issues) == 0, att_sein_beacon_issues


class AttendanceSearchIndexerBeaconSignalProcessor:
    """Full-Text Search Indexer processor for BeaconSignal within Attendance (ATT)."""

    ATT_BEACON_SIGNAL_LIMIT = 147
    ATT_BEACON_SIGNAL_FACTOR = 1.65

    def __init__(self):
        self._att_sein_beacon_registry: Dict[str, AttendanceSearchIndexerBeaconSignalRecord] = {}
        self._att_sein_beacon_audit: List[str] = []

    def upsert_beacon_signal_sein(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceSearchIndexerBeaconSignalRecord:
        """Create or update BeaconSignal record with checkin_latency in search_indexer."""
        att_sein_beacon_rec = AttendanceSearchIndexerBeaconSignalRecord(
            beacon_signal_id=rec_id,
            attendance_sein_stage=stage,
            checkin_latency_sein=float(value),
        )
        self._att_sein_beacon_registry[rec_id] = att_sein_beacon_rec
        self._att_sein_beacon_audit.append(f"ATT:sein:BeaconSignal:{rec_id}={value:.2f}")
        return att_sein_beacon_rec

    def smooth_beacon_signal_series(self, att_sein_beacon_series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over BeaconSignal checkin_latency time series."""
        if not att_sein_beacon_series:
            return {"entity": "BeaconSignal", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        att_sein_beacon_ema = att_sein_beacon_series[0] * self.ATT_BEACON_SIGNAL_FACTOR
        att_sein_beacon_prev = att_sein_beacon_ema
        for att_sein_beacon_pt in att_sein_beacon_series[1:]:
            att_sein_beacon_prev = att_sein_beacon_ema
            att_sein_beacon_adj = (att_sein_beacon_pt * self.ATT_BEACON_SIGNAL_FACTOR) + 2.6
            att_sein_beacon_ema = (alpha * att_sein_beacon_adj) + ((1.0 - alpha) * att_sein_beacon_ema)
        return {
            "entity": "BeaconSignal",
            "metric": "checkin_latency",
            "ema": round(att_sein_beacon_ema, 4),
            "slope": round(att_sein_beacon_ema - att_sein_beacon_prev, 4),
        }

    def filter_beacon_signal_above_sein(self, min_checkin_latency: float = 8.5) -> List[AttendanceSearchIndexerBeaconSignalRecord]:
        """Return BeaconSignal records in search_indexer where checkin_latency_sein >= threshold."""
        return [r for r in self._att_sein_beacon_registry.values() if r.checkin_latency_sein >= min_checkin_latency]

    def export_beacon_signal_snapshot_sein(self) -> str:
        """Serialize BeaconSignal search_indexer registry state as JSON snapshot."""
        att_sein_beacon_rows = [
            {
                "id": r.beacon_signal_id,
                "stage": r.attendance_sein_stage,
                "checkin_latency": r.checkin_latency_sein,
                "score": r.compute_beacon_signal_score_sein(),
            }
            for r in self._att_sein_beacon_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "search_indexer", "entity": "BeaconSignal", "rows": att_sein_beacon_rows}, indent=2)

@dataclass
class AttendanceSearchIndexerLeavePetitionRecord:
    """Full-Text Search Indexer record for LeavePetition in Attendance (ATT)."""
    leave_petition_id: str
    attendance_sein_stage: str = "EXCUSED"
    absence_streak_sein: float = 16.9
    att_sein_leave__tags: List[str] = field(default_factory=lambda: ["ATT", "sein", "leave_petition"])
    att_sein_leave__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leave_petition_score_sein(self, weight: float = 1.82) -> float:
        """Evaluate sein weighted absence_streak score for LeavePetition."""
        att_sein_leave__raw = (self.absence_streak_sein * weight) + 0.9
        att_sein_leave__clamped = max(16.0, min(176.0, att_sein_leave__raw))
        return round(att_sein_leave__clamped, 4)

    def validate_leave_petition_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LeavePetition search_indexer invariants and absence_streak bounds [16.0, 176.0]."""
        att_sein_leave__issues: List[str] = []
        if not self.leave_petition_id:
            att_sein_leave__issues.append("ATT-sein-03: missing leave_petition_id")
        if self.absence_streak_sein < 16.0 or self.absence_streak_sein > 176.0:
            att_sein_leave__issues.append(f"ATT-sein-03: absence_streak={self.absence_streak_sein} outside [16.0, 176.0]")
        if self.attendance_sein_stage not in ATT_SEARCH_INDEXER_STATES:
            att_sein_leave__issues.append(f"ATT-sein-03: invalid stage {self.attendance_sein_stage}")
        return len(att_sein_leave__issues) == 0, att_sein_leave__issues


class AttendanceSearchIndexerLeavePetitionProcessor:
    """Full-Text Search Indexer processor for LeavePetition within Attendance (ATT)."""

    ATT_LEAVE_PETITION_LIMIT = 176
    ATT_LEAVE_PETITION_FACTOR = 1.82

    def __init__(self):
        self._att_sein_leave__registry: Dict[str, AttendanceSearchIndexerLeavePetitionRecord] = {}
        self._att_sein_leave__audit: List[str] = []

    def upsert_leave_petition_sein(self, rec_id: str, value: float, stage: str = "EXCUSED") -> AttendanceSearchIndexerLeavePetitionRecord:
        """Create or update LeavePetition record with absence_streak in search_indexer."""
        att_sein_leave__rec = AttendanceSearchIndexerLeavePetitionRecord(
            leave_petition_id=rec_id,
            attendance_sein_stage=stage,
            absence_streak_sein=float(value),
        )
        self._att_sein_leave__registry[rec_id] = att_sein_leave__rec
        self._att_sein_leave__audit.append(f"ATT:sein:LeavePetition:{rec_id}={value:.2f}")
        return att_sein_leave__rec

    def quantiles_leave_petition_band(self, att_sein_leave__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LeavePetition absence_streak."""
        if not att_sein_leave__values:
            return {"entity": "LeavePetition", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        att_sein_leave__sorted = sorted(round(v * self.ATT_LEAVE_PETITION_FACTOR + 0.9, 4) for v in att_sein_leave__values)
        att_sein_leave__k = len(att_sein_leave__sorted) - 1
        att_sein_leave__p25 = att_sein_leave__sorted[int(0.25 * att_sein_leave__k)]
        att_sein_leave__p50 = att_sein_leave__sorted[int(0.50 * att_sein_leave__k)]
        att_sein_leave__p90 = att_sein_leave__sorted[int(0.90 * att_sein_leave__k)]
        return {
            "entity": "LeavePetition",
            "metric": "absence_streak",
            "p25": att_sein_leave__p25,
            "p50": att_sein_leave__p50,
            "p90": att_sein_leave__p90,
        }

    def filter_leave_petition_above_sein(self, min_absence_streak: float = 23.0) -> List[AttendanceSearchIndexerLeavePetitionRecord]:
        """Return LeavePetition records in search_indexer where absence_streak_sein >= threshold."""
        return [r for r in self._att_sein_leave__registry.values() if r.absence_streak_sein >= min_absence_streak]

    def export_leave_petition_snapshot_sein(self) -> str:
        """Serialize LeavePetition search_indexer registry state as JSON snapshot."""
        att_sein_leave__rows = [
            {
                "id": r.leave_petition_id,
                "stage": r.attendance_sein_stage,
                "absence_streak": r.absence_streak_sein,
                "score": r.compute_leave_petition_score_sein(),
            }
            for r in self._att_sein_leave__registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "search_indexer", "entity": "LeavePetition", "rows": att_sein_leave__rows}, indent=2)

@dataclass
class AttendanceSearchIndexerRollCallSheetRecord:
    """Full-Text Search Indexer record for RollCallSheet in Attendance (ATT)."""
    roll_call_sheet_id: str
    attendance_sein_stage: str = "CLOSED"
    qr_entropy_sein: float = 5.9
    att_sein_roll_c_tags: List[str] = field(default_factory=lambda: ["ATT", "sein", "roll_call_sheet"])
    att_sein_roll_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_roll_call_sheet_score_sein(self, weight: float = 1.14) -> float:
        """Evaluate sein weighted qr_entropy score for RollCallSheet."""
        att_sein_roll_c_raw = (self.qr_entropy_sein * weight) + 3.9
        att_sein_roll_c_clamped = max(2.0, min(55.0, att_sein_roll_c_raw))
        return round(att_sein_roll_c_clamped, 4)

    def validate_roll_call_sheet_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RollCallSheet search_indexer invariants and qr_entropy bounds [2.0, 55.0]."""
        att_sein_roll_c_issues: List[str] = []
        if not self.roll_call_sheet_id:
            att_sein_roll_c_issues.append("ATT-sein-04: missing roll_call_sheet_id")
        if self.qr_entropy_sein < 2.0 or self.qr_entropy_sein > 55.0:
            att_sein_roll_c_issues.append(f"ATT-sein-04: qr_entropy={self.qr_entropy_sein} outside [2.0, 55.0]")
        if self.attendance_sein_stage not in ATT_SEARCH_INDEXER_STATES:
            att_sein_roll_c_issues.append(f"ATT-sein-04: invalid stage {self.attendance_sein_stage}")
        return len(att_sein_roll_c_issues) == 0, att_sein_roll_c_issues


class AttendanceSearchIndexerRollCallSheetProcessor:
    """Full-Text Search Indexer processor for RollCallSheet within Attendance (ATT)."""

    ATT_ROLL_CALL_SHEET_LIMIT = 55
    ATT_ROLL_CALL_SHEET_FACTOR = 1.14

    def __init__(self):
        self._att_sein_roll_c_registry: Dict[str, AttendanceSearchIndexerRollCallSheetRecord] = {}
        self._att_sein_roll_c_audit: List[str] = []

    def upsert_roll_call_sheet_sein(self, rec_id: str, value: float, stage: str = "CLOSED") -> AttendanceSearchIndexerRollCallSheetRecord:
        """Create or update RollCallSheet record with qr_entropy in search_indexer."""
        att_sein_roll_c_rec = AttendanceSearchIndexerRollCallSheetRecord(
            roll_call_sheet_id=rec_id,
            attendance_sein_stage=stage,
            qr_entropy_sein=float(value),
        )
        self._att_sein_roll_c_registry[rec_id] = att_sein_roll_c_rec
        self._att_sein_roll_c_audit.append(f"ATT:sein:RollCallSheet:{rec_id}={value:.2f}")
        return att_sein_roll_c_rec

    def audit_roll_call_sheet_drift(self, att_sein_roll_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RollCallSheet threshold drift and integrity digest."""
        att_sein_roll_c_breaches = [x for x in att_sein_roll_c_obs if x < 2.0 or x > 55.0]
        att_sein_roll_c_digest_src = f"ATT:sein:RollCallSheet:{len(att_sein_roll_c_obs)}:{len(att_sein_roll_c_breaches)}"
        att_sein_roll_c_digest = hashlib.sha256(att_sein_roll_c_digest_src.encode("utf-8")).hexdigest()[:16]
        att_sein_roll_c_ratio = round(len(att_sein_roll_c_breaches) / float(len(att_sein_roll_c_obs)), 4) if att_sein_roll_c_obs else 0.0
        return {
            "entity": "RollCallSheet",
            "total": len(att_sein_roll_c_obs),
            "breaches": len(att_sein_roll_c_breaches),
            "breach_ratio": att_sein_roll_c_ratio,
            "digest": att_sein_roll_c_digest,
        }

    def filter_roll_call_sheet_above_sein(self, min_qr_entropy: float = 12.5) -> List[AttendanceSearchIndexerRollCallSheetRecord]:
        """Return RollCallSheet records in search_indexer where qr_entropy_sein >= threshold."""
        return [r for r in self._att_sein_roll_c_registry.values() if r.qr_entropy_sein >= min_qr_entropy]

    def export_roll_call_sheet_snapshot_sein(self) -> str:
        """Serialize RollCallSheet search_indexer registry state as JSON snapshot."""
        att_sein_roll_c_rows = [
            {
                "id": r.roll_call_sheet_id,
                "stage": r.attendance_sein_stage,
                "qr_entropy": r.qr_entropy_sein,
                "score": r.compute_roll_call_sheet_score_sein(),
            }
            for r in self._att_sein_roll_c_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "search_indexer", "entity": "RollCallSheet", "rows": att_sein_roll_c_rows}, indent=2)

@dataclass
class AttendanceSearchIndexerPresenceAnomalyRecord:
    """Full-Text Search Indexer record for PresenceAnomaly in Attendance (ATT)."""
    presence_anomaly_id: str
    attendance_sein_stage: str = "OPENED"
    presence_rate_sein: float = 15.2
    att_sein_presen_tags: List[str] = field(default_factory=lambda: ["ATT", "sein", "presence_anomaly"])
    att_sein_presen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_presence_anomaly_score_sein(self, weight: float = 1.31) -> float:
        """Evaluate sein weighted presence_rate score for PresenceAnomaly."""
        att_sein_presen_raw = (self.presence_rate_sein * weight) + 2.2
        att_sein_presen_clamped = max(13.0, min(84.0, att_sein_presen_raw))
        return round(att_sein_presen_clamped, 4)

    def validate_presence_anomaly_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PresenceAnomaly search_indexer invariants and presence_rate bounds [13.0, 84.0]."""
        att_sein_presen_issues: List[str] = []
        if not self.presence_anomaly_id:
            att_sein_presen_issues.append("ATT-sein-05: missing presence_anomaly_id")
        if self.presence_rate_sein < 13.0 or self.presence_rate_sein > 84.0:
            att_sein_presen_issues.append(f"ATT-sein-05: presence_rate={self.presence_rate_sein} outside [13.0, 84.0]")
        if self.attendance_sein_stage not in ATT_SEARCH_INDEXER_STATES:
            att_sein_presen_issues.append(f"ATT-sein-05: invalid stage {self.attendance_sein_stage}")
        return len(att_sein_presen_issues) == 0, att_sein_presen_issues


class AttendanceSearchIndexerPresenceAnomalyProcessor:
    """Full-Text Search Indexer processor for PresenceAnomaly within Attendance (ATT)."""

    ATT_PRESENCE_ANOMALY_LIMIT = 84
    ATT_PRESENCE_ANOMALY_FACTOR = 1.31

    def __init__(self):
        self._att_sein_presen_registry: Dict[str, AttendanceSearchIndexerPresenceAnomalyRecord] = {}
        self._att_sein_presen_audit: List[str] = []

    def upsert_presence_anomaly_sein(self, rec_id: str, value: float, stage: str = "OPENED") -> AttendanceSearchIndexerPresenceAnomalyRecord:
        """Create or update PresenceAnomaly record with presence_rate in search_indexer."""
        att_sein_presen_rec = AttendanceSearchIndexerPresenceAnomalyRecord(
            presence_anomaly_id=rec_id,
            attendance_sein_stage=stage,
            presence_rate_sein=float(value),
        )
        self._att_sein_presen_registry[rec_id] = att_sein_presen_rec
        self._att_sein_presen_audit.append(f"ATT:sein:PresenceAnomaly:{rec_id}={value:.2f}")
        return att_sein_presen_rec

    def entropy_presence_anomaly_buckets(self, att_sein_presen_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for PresenceAnomaly."""
        if not att_sein_presen_points:
            return {"entity": "PresenceAnomaly", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        att_sein_presen_lo, att_sein_presen_hi = min(att_sein_presen_points), max(att_sein_presen_points)
        att_sein_presen_span = (att_sein_presen_hi - att_sein_presen_lo) or 1.0
        att_sein_presen_hist = [0] * bins
        for att_sein_presen_p in att_sein_presen_points:
            att_sein_presen_bi = min(bins - 1, int(((att_sein_presen_p - att_sein_presen_lo) / att_sein_presen_span) * bins))
            att_sein_presen_hist[att_sein_presen_bi] += 1
        att_sein_presen_tot = float(len(att_sein_presen_points))
        att_sein_presen_ent = -sum((c / att_sein_presen_tot) * math.log2(c / att_sein_presen_tot) for c in att_sein_presen_hist if c > 0)
        return {
            "entity": "PresenceAnomaly",
            "bins": att_sein_presen_hist,
            "entropy": round(att_sein_presen_ent, 4),
        }

    def filter_presence_anomaly_above_sein(self, min_presence_rate: float = 27.0) -> List[AttendanceSearchIndexerPresenceAnomalyRecord]:
        """Return PresenceAnomaly records in search_indexer where presence_rate_sein >= threshold."""
        return [r for r in self._att_sein_presen_registry.values() if r.presence_rate_sein >= min_presence_rate]

    def export_presence_anomaly_snapshot_sein(self) -> str:
        """Serialize PresenceAnomaly search_indexer registry state as JSON snapshot."""
        att_sein_presen_rows = [
            {
                "id": r.presence_anomaly_id,
                "stage": r.attendance_sein_stage,
                "presence_rate": r.presence_rate_sein,
                "score": r.compute_presence_anomaly_score_sein(),
            }
            for r in self._att_sein_presen_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "search_indexer", "entity": "PresenceAnomaly", "rows": att_sein_presen_rows}, indent=2)

@dataclass
class AttendanceSearchIndexerSessionWindowRecord:
    """Full-Text Search Indexer record for SessionWindow in Attendance (ATT)."""
    session_window_id: str
    attendance_sein_stage: str = "VERIFIED"
    checkin_latency_sein: float = 24.5
    att_sein_sessio_tags: List[str] = field(default_factory=lambda: ["ATT", "sein", "session_window"])
    att_sein_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_window_score_sein(self, weight: float = 1.48) -> float:
        """Evaluate sein weighted checkin_latency score for SessionWindow."""
        att_sein_sessio_raw = (self.checkin_latency_sein * weight) + 0.5
        att_sein_sessio_clamped = max(24.0, min(113.0, att_sein_sessio_raw))
        return round(att_sein_sessio_clamped, 4)

    def validate_session_window_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SessionWindow search_indexer invariants and checkin_latency bounds [24.0, 113.0]."""
        att_sein_sessio_issues: List[str] = []
        if not self.session_window_id:
            att_sein_sessio_issues.append("ATT-sein-06: missing session_window_id")
        if self.checkin_latency_sein < 24.0 or self.checkin_latency_sein > 113.0:
            att_sein_sessio_issues.append(f"ATT-sein-06: checkin_latency={self.checkin_latency_sein} outside [24.0, 113.0]")
        if self.attendance_sein_stage not in ATT_SEARCH_INDEXER_STATES:
            att_sein_sessio_issues.append(f"ATT-sein-06: invalid stage {self.attendance_sein_stage}")
        return len(att_sein_sessio_issues) == 0, att_sein_sessio_issues


class AttendanceSearchIndexerSessionWindowProcessor:
    """Full-Text Search Indexer processor for SessionWindow within Attendance (ATT)."""

    ATT_SESSION_WINDOW_LIMIT = 113
    ATT_SESSION_WINDOW_FACTOR = 1.48

    def __init__(self):
        self._att_sein_sessio_registry: Dict[str, AttendanceSearchIndexerSessionWindowRecord] = {}
        self._att_sein_sessio_audit: List[str] = []

    def upsert_session_window_sein(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AttendanceSearchIndexerSessionWindowRecord:
        """Create or update SessionWindow record with checkin_latency in search_indexer."""
        att_sein_sessio_rec = AttendanceSearchIndexerSessionWindowRecord(
            session_window_id=rec_id,
            attendance_sein_stage=stage,
            checkin_latency_sein=float(value),
        )
        self._att_sein_sessio_registry[rec_id] = att_sein_sessio_rec
        self._att_sein_sessio_audit.append(f"ATT:sein:SessionWindow:{rec_id}={value:.2f}")
        return att_sein_sessio_rec

    def evaluate_session_window_cohort(self, att_sein_sessio_samples: List[float]) -> Dict[str, Any]:
        """Compute SessionWindow cohort dispersion and z-score outlier count."""
        if not att_sein_sessio_samples:
            return {"entity": "SessionWindow", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        att_sein_sessio_scaled = [round((v * self.ATT_SESSION_WINDOW_FACTOR) + 0.5, 4) for v in att_sein_sessio_samples]
        att_sein_sessio_n = len(att_sein_sessio_scaled)
        att_sein_sessio_mean = sum(att_sein_sessio_scaled) / float(att_sein_sessio_n)
        att_sein_sessio_var = sum((x - att_sein_sessio_mean) ** 2 for x in att_sein_sessio_scaled) / float(att_sein_sessio_n)
        att_sein_sessio_std = math.sqrt(att_sein_sessio_var) or 1e-6
        att_sein_sessio_outliers = sum(1 for x in att_sein_sessio_scaled if abs(x - att_sein_sessio_mean) > 2.0 * att_sein_sessio_std)
        return {
            "entity": "SessionWindow",
            "metric": "checkin_latency",
            "count": att_sein_sessio_n,
            "mean": round(att_sein_sessio_mean, 4),
            "std_dev": round(att_sein_sessio_std, 4),
            "outliers": att_sein_sessio_outliers,
        }

    def filter_session_window_above_sein(self, min_checkin_latency: float = 41.5) -> List[AttendanceSearchIndexerSessionWindowRecord]:
        """Return SessionWindow records in search_indexer where checkin_latency_sein >= threshold."""
        return [r for r in self._att_sein_sessio_registry.values() if r.checkin_latency_sein >= min_checkin_latency]

    def export_session_window_snapshot_sein(self) -> str:
        """Serialize SessionWindow search_indexer registry state as JSON snapshot."""
        att_sein_sessio_rows = [
            {
                "id": r.session_window_id,
                "stage": r.attendance_sein_stage,
                "checkin_latency": r.checkin_latency_sein,
                "score": r.compute_session_window_score_sein(),
            }
            for r in self._att_sein_sessio_registry.values()
        ]
        return json.dumps({"domain": "attendance", "module": "search_indexer", "entity": "SessionWindow", "rows": att_sein_sessio_rows}, indent=2)
