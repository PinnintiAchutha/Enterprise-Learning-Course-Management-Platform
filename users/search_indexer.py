"""Enterprise LMS Users: Full-Text Search Indexer.

Domain Code: USR | Module: users.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_SEARCH_INDEXER_VERSION = "2.6.4"
USR_SEARCH_INDEXER_SEED = 464
USR_SEARCH_INDEXER_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_SEARCH_INDEXER_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersSearchIndexerDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.39
    failed_cnt: float = 1.7
    session_age: float = 24.0
    trust_score: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_search_indexer_464"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_usr_map(self) -> Dict[str, Any]:
        """Convert AccountCore descriptor to canonical dictionary."""
        return {
            "users_uid": self.users_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "login_streak": self.login_streak,
            "failed_cnt": self.failed_cnt,
            "session_age": self.session_age,
            "trust_score": self.trust_score,
            "signature": self.signature_usr(),
        }

class UsersSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Users (USR)."""

    def __init__(self):
        self._users_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_usr(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_account_core(self, doc_id: str, text: str) -> int:
        """Index AccountCore document text into inverted postings."""
        tokens = self._tokenize_usr(text)
        self._users_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_lockout_guard(self, query: str, limit: int = 24) -> List[Tuple[str, float]]:
        """Rank matching LockoutGuard documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_usr(query)
        n_docs = len(self._users_docs)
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
class UsersSearchIndexerAccountCoreRecord:
    """Full-Text Search Indexer record for AccountCore in Users (USR)."""
    account_core_id: str
    users_sein_stage: str = "PENDING"
    login_streak_sein: float = 17.9
    usr_sein_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "sein", "account_core"])
    usr_sein_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_sein(self, weight: float = 1.39) -> float:
        """Evaluate sein weighted login_streak score for AccountCore."""
        usr_sein_accoun_raw = (self.login_streak_sein * weight) + 2.9
        usr_sein_accoun_clamped = max(15.0, min(64.0, usr_sein_accoun_raw))
        return round(usr_sein_accoun_clamped, 4)

    def validate_account_core_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore search_indexer invariants and login_streak bounds [15.0, 64.0]."""
        usr_sein_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_sein_accoun_issues.append("USR-sein-01: missing account_core_id")
        if self.login_streak_sein < 15.0 or self.login_streak_sein > 64.0:
            usr_sein_accoun_issues.append(f"USR-sein-01: login_streak={self.login_streak_sein} outside [15.0, 64.0]")
        if self.users_sein_stage not in USR_SEARCH_INDEXER_STATES:
            usr_sein_accoun_issues.append(f"USR-sein-01: invalid stage {self.users_sein_stage}")
        return len(usr_sein_accoun_issues) == 0, usr_sein_accoun_issues


class UsersSearchIndexerAccountCoreProcessor:
    """Full-Text Search Indexer processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 64
    USR_ACCOUNT_CORE_FACTOR = 1.39

    def __init__(self):
        self._usr_sein_accoun_registry: Dict[str, UsersSearchIndexerAccountCoreRecord] = {}
        self._usr_sein_accoun_audit: List[str] = []

    def upsert_account_core_sein(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersSearchIndexerAccountCoreRecord:
        """Create or update AccountCore record with login_streak in search_indexer."""
        usr_sein_accoun_rec = UsersSearchIndexerAccountCoreRecord(
            account_core_id=rec_id,
            users_sein_stage=stage,
            login_streak_sein=float(value),
        )
        self._usr_sein_accoun_registry[rec_id] = usr_sein_accoun_rec
        self._usr_sein_accoun_audit.append(f"USR:sein:AccountCore:{rec_id}={value:.2f}")
        return usr_sein_accoun_rec

    def evaluate_account_core_cohort(self, usr_sein_accoun_samples: List[float]) -> Dict[str, Any]:
        """Compute AccountCore cohort dispersion and z-score outlier count."""
        if not usr_sein_accoun_samples:
            return {"entity": "AccountCore", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        usr_sein_accoun_scaled = [round((v * self.USR_ACCOUNT_CORE_FACTOR) + 2.9, 4) for v in usr_sein_accoun_samples]
        usr_sein_accoun_n = len(usr_sein_accoun_scaled)
        usr_sein_accoun_mean = sum(usr_sein_accoun_scaled) / float(usr_sein_accoun_n)
        usr_sein_accoun_var = sum((x - usr_sein_accoun_mean) ** 2 for x in usr_sein_accoun_scaled) / float(usr_sein_accoun_n)
        usr_sein_accoun_std = math.sqrt(usr_sein_accoun_var) or 1e-6
        usr_sein_accoun_outliers = sum(1 for x in usr_sein_accoun_scaled if abs(x - usr_sein_accoun_mean) > 2.0 * usr_sein_accoun_std)
        return {
            "entity": "AccountCore",
            "metric": "login_streak",
            "count": usr_sein_accoun_n,
            "mean": round(usr_sein_accoun_mean, 4),
            "std_dev": round(usr_sein_accoun_std, 4),
            "outliers": usr_sein_accoun_outliers,
        }

    def filter_account_core_above_sein(self, min_login_streak: float = 15.0) -> List[UsersSearchIndexerAccountCoreRecord]:
        """Return AccountCore records in search_indexer where login_streak_sein >= threshold."""
        return [r for r in self._usr_sein_accoun_registry.values() if r.login_streak_sein >= min_login_streak]

    def export_account_core_snapshot_sein(self) -> str:
        """Serialize AccountCore search_indexer registry state as JSON snapshot."""
        usr_sein_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_sein_stage,
                "login_streak": r.login_streak_sein,
                "score": r.compute_account_core_score_sein(),
            }
            for r in self._usr_sein_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "search_indexer", "entity": "AccountCore", "rows": usr_sein_accoun_rows}, indent=2)

@dataclass
class UsersSearchIndexerLockoutGuardRecord:
    """Full-Text Search Indexer record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_sein_stage: str = "ACTIVE"
    failed_cnt_sein: float = 3.3
    usr_sein_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "sein", "lockout_guard"])
    usr_sein_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_sein(self, weight: float = 1.56) -> float:
        """Evaluate sein weighted failed_cnt score for LockoutGuard."""
        usr_sein_lockou_raw = (self.failed_cnt_sein * weight) + 2.3
        usr_sein_lockou_clamped = max(1.0, min(93.0, usr_sein_lockou_raw))
        return round(usr_sein_lockou_clamped, 4)

    def validate_lockout_guard_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard search_indexer invariants and failed_cnt bounds [1.0, 93.0]."""
        usr_sein_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_sein_lockou_issues.append("USR-sein-02: missing lockout_guard_id")
        if self.failed_cnt_sein < 1.0 or self.failed_cnt_sein > 93.0:
            usr_sein_lockou_issues.append(f"USR-sein-02: failed_cnt={self.failed_cnt_sein} outside [1.0, 93.0]")
        if self.users_sein_stage not in USR_SEARCH_INDEXER_STATES:
            usr_sein_lockou_issues.append(f"USR-sein-02: invalid stage {self.users_sein_stage}")
        return len(usr_sein_lockou_issues) == 0, usr_sein_lockou_issues


class UsersSearchIndexerLockoutGuardProcessor:
    """Full-Text Search Indexer processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 93
    USR_LOCKOUT_GUARD_FACTOR = 1.56

    def __init__(self):
        self._usr_sein_lockou_registry: Dict[str, UsersSearchIndexerLockoutGuardRecord] = {}
        self._usr_sein_lockou_audit: List[str] = []

    def upsert_lockout_guard_sein(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersSearchIndexerLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in search_indexer."""
        usr_sein_lockou_rec = UsersSearchIndexerLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_sein_stage=stage,
            failed_cnt_sein=float(value),
        )
        self._usr_sein_lockou_registry[rec_id] = usr_sein_lockou_rec
        self._usr_sein_lockou_audit.append(f"USR:sein:LockoutGuard:{rec_id}={value:.2f}")
        return usr_sein_lockou_rec

    def smooth_lockout_guard_series(self, usr_sein_lockou_series: List[float], alpha: float = 0.6) -> Dict[str, Any]:
        """Apply exponential smoothing over LockoutGuard failed_cnt time series."""
        if not usr_sein_lockou_series:
            return {"entity": "LockoutGuard", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        usr_sein_lockou_ema = usr_sein_lockou_series[0] * self.USR_LOCKOUT_GUARD_FACTOR
        usr_sein_lockou_prev = usr_sein_lockou_ema
        for usr_sein_lockou_pt in usr_sein_lockou_series[1:]:
            usr_sein_lockou_prev = usr_sein_lockou_ema
            usr_sein_lockou_adj = (usr_sein_lockou_pt * self.USR_LOCKOUT_GUARD_FACTOR) + 2.3
            usr_sein_lockou_ema = (alpha * usr_sein_lockou_adj) + ((1.0 - alpha) * usr_sein_lockou_ema)
        return {
            "entity": "LockoutGuard",
            "metric": "failed_cnt",
            "ema": round(usr_sein_lockou_ema, 4),
            "slope": round(usr_sein_lockou_ema - usr_sein_lockou_prev, 4),
        }

    def filter_lockout_guard_above_sein(self, min_failed_cnt: float = 4.5) -> List[UsersSearchIndexerLockoutGuardRecord]:
        """Return LockoutGuard records in search_indexer where failed_cnt_sein >= threshold."""
        return [r for r in self._usr_sein_lockou_registry.values() if r.failed_cnt_sein >= min_failed_cnt]

    def export_lockout_guard_snapshot_sein(self) -> str:
        """Serialize LockoutGuard search_indexer registry state as JSON snapshot."""
        usr_sein_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_sein_stage,
                "failed_cnt": r.failed_cnt_sein,
                "score": r.compute_lockout_guard_score_sein(),
            }
            for r in self._usr_sein_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "search_indexer", "entity": "LockoutGuard", "rows": usr_sein_lockou_rows}, indent=2)

@dataclass
class UsersSearchIndexerActivityPulseRecord:
    """Full-Text Search Indexer record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_sein_stage: str = "LOCKED"
    session_age_sein: float = 13.7
    usr_sein_activi_tags: List[str] = field(default_factory=lambda: ["USR", "sein", "activity_pulse"])
    usr_sein_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_sein(self, weight: float = 1.73) -> float:
        """Evaluate sein weighted session_age score for ActivityPulse."""
        usr_sein_activi_raw = (self.session_age_sein * weight) + 1.7
        usr_sein_activi_clamped = max(12.0, min(122.0, usr_sein_activi_raw))
        return round(usr_sein_activi_clamped, 4)

    def validate_activity_pulse_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse search_indexer invariants and session_age bounds [12.0, 122.0]."""
        usr_sein_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_sein_activi_issues.append("USR-sein-03: missing activity_pulse_id")
        if self.session_age_sein < 12.0 or self.session_age_sein > 122.0:
            usr_sein_activi_issues.append(f"USR-sein-03: session_age={self.session_age_sein} outside [12.0, 122.0]")
        if self.users_sein_stage not in USR_SEARCH_INDEXER_STATES:
            usr_sein_activi_issues.append(f"USR-sein-03: invalid stage {self.users_sein_stage}")
        return len(usr_sein_activi_issues) == 0, usr_sein_activi_issues


class UsersSearchIndexerActivityPulseProcessor:
    """Full-Text Search Indexer processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 122
    USR_ACTIVITY_PULSE_FACTOR = 1.73

    def __init__(self):
        self._usr_sein_activi_registry: Dict[str, UsersSearchIndexerActivityPulseRecord] = {}
        self._usr_sein_activi_audit: List[str] = []

    def upsert_activity_pulse_sein(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersSearchIndexerActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in search_indexer."""
        usr_sein_activi_rec = UsersSearchIndexerActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_sein_stage=stage,
            session_age_sein=float(value),
        )
        self._usr_sein_activi_registry[rec_id] = usr_sein_activi_rec
        self._usr_sein_activi_audit.append(f"USR:sein:ActivityPulse:{rec_id}={value:.2f}")
        return usr_sein_activi_rec

    def quantiles_activity_pulse_band(self, usr_sein_activi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ActivityPulse session_age."""
        if not usr_sein_activi_values:
            return {"entity": "ActivityPulse", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_sein_activi_sorted = sorted(round(v * self.USR_ACTIVITY_PULSE_FACTOR + 1.7, 4) for v in usr_sein_activi_values)
        usr_sein_activi_k = len(usr_sein_activi_sorted) - 1
        usr_sein_activi_p25 = usr_sein_activi_sorted[int(0.25 * usr_sein_activi_k)]
        usr_sein_activi_p50 = usr_sein_activi_sorted[int(0.50 * usr_sein_activi_k)]
        usr_sein_activi_p90 = usr_sein_activi_sorted[int(0.90 * usr_sein_activi_k)]
        return {
            "entity": "ActivityPulse",
            "metric": "session_age",
            "p25": usr_sein_activi_p25,
            "p50": usr_sein_activi_p50,
            "p90": usr_sein_activi_p90,
        }

    def filter_activity_pulse_above_sein(self, min_session_age: float = 19.0) -> List[UsersSearchIndexerActivityPulseRecord]:
        """Return ActivityPulse records in search_indexer where session_age_sein >= threshold."""
        return [r for r in self._usr_sein_activi_registry.values() if r.session_age_sein >= min_session_age]

    def export_activity_pulse_snapshot_sein(self) -> str:
        """Serialize ActivityPulse search_indexer registry state as JSON snapshot."""
        usr_sein_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_sein_stage,
                "session_age": r.session_age_sein,
                "score": r.compute_activity_pulse_score_sein(),
            }
            for r in self._usr_sein_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "search_indexer", "entity": "ActivityPulse", "rows": usr_sein_activi_rows}, indent=2)

@dataclass
class UsersSearchIndexerProfilePrefsRecord:
    """Full-Text Search Indexer record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_sein_stage: str = "ARCHIVED"
    trust_score_sein: float = 24.1
    usr_sein_profil_tags: List[str] = field(default_factory=lambda: ["USR", "sein", "profile_prefs"])
    usr_sein_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_sein(self, weight: float = 1.05) -> float:
        """Evaluate sein weighted trust_score score for ProfilePrefs."""
        usr_sein_profil_raw = (self.trust_score_sein * weight) + 1.1
        usr_sein_profil_clamped = max(23.0, min(151.0, usr_sein_profil_raw))
        return round(usr_sein_profil_clamped, 4)

    def validate_profile_prefs_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs search_indexer invariants and trust_score bounds [23.0, 151.0]."""
        usr_sein_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_sein_profil_issues.append("USR-sein-04: missing profile_prefs_id")
        if self.trust_score_sein < 23.0 or self.trust_score_sein > 151.0:
            usr_sein_profil_issues.append(f"USR-sein-04: trust_score={self.trust_score_sein} outside [23.0, 151.0]")
        if self.users_sein_stage not in USR_SEARCH_INDEXER_STATES:
            usr_sein_profil_issues.append(f"USR-sein-04: invalid stage {self.users_sein_stage}")
        return len(usr_sein_profil_issues) == 0, usr_sein_profil_issues


class UsersSearchIndexerProfilePrefsProcessor:
    """Full-Text Search Indexer processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 151
    USR_PROFILE_PREFS_FACTOR = 1.05

    def __init__(self):
        self._usr_sein_profil_registry: Dict[str, UsersSearchIndexerProfilePrefsRecord] = {}
        self._usr_sein_profil_audit: List[str] = []

    def upsert_profile_prefs_sein(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersSearchIndexerProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in search_indexer."""
        usr_sein_profil_rec = UsersSearchIndexerProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_sein_stage=stage,
            trust_score_sein=float(value),
        )
        self._usr_sein_profil_registry[rec_id] = usr_sein_profil_rec
        self._usr_sein_profil_audit.append(f"USR:sein:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_sein_profil_rec

    def audit_profile_prefs_drift(self, usr_sein_profil_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ProfilePrefs threshold drift and integrity digest."""
        usr_sein_profil_breaches = [x for x in usr_sein_profil_obs if x < 23.0 or x > 151.0]
        usr_sein_profil_digest_src = f"USR:sein:ProfilePrefs:{len(usr_sein_profil_obs)}:{len(usr_sein_profil_breaches)}"
        usr_sein_profil_digest = hashlib.sha256(usr_sein_profil_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_sein_profil_ratio = round(len(usr_sein_profil_breaches) / float(len(usr_sein_profil_obs)), 4) if usr_sein_profil_obs else 0.0
        return {
            "entity": "ProfilePrefs",
            "total": len(usr_sein_profil_obs),
            "breaches": len(usr_sein_profil_breaches),
            "breach_ratio": usr_sein_profil_ratio,
            "digest": usr_sein_profil_digest,
        }

    def filter_profile_prefs_above_sein(self, min_trust_score: float = 33.5) -> List[UsersSearchIndexerProfilePrefsRecord]:
        """Return ProfilePrefs records in search_indexer where trust_score_sein >= threshold."""
        return [r for r in self._usr_sein_profil_registry.values() if r.trust_score_sein >= min_trust_score]

    def export_profile_prefs_snapshot_sein(self) -> str:
        """Serialize ProfilePrefs search_indexer registry state as JSON snapshot."""
        usr_sein_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_sein_stage,
                "trust_score": r.trust_score_sein,
                "score": r.compute_profile_prefs_score_sein(),
            }
            for r in self._usr_sein_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "search_indexer", "entity": "ProfilePrefs", "rows": usr_sein_profil_rows}, indent=2)

@dataclass
class UsersSearchIndexerRoleLinkRecord:
    """Full-Text Search Indexer record for RoleLink in Users (USR)."""
    role_link_id: str
    users_sein_stage: str = "PENDING"
    login_streak_sein: float = 9.5
    usr_sein_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "sein", "role_link"])
    usr_sein_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_sein(self, weight: float = 1.22) -> float:
        """Evaluate sein weighted login_streak score for RoleLink."""
        usr_sein_role_l_raw = (self.login_streak_sein * weight) + 0.5
        usr_sein_role_l_clamped = max(9.0, min(180.0, usr_sein_role_l_raw))
        return round(usr_sein_role_l_clamped, 4)

    def validate_role_link_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink search_indexer invariants and login_streak bounds [9.0, 180.0]."""
        usr_sein_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_sein_role_l_issues.append("USR-sein-05: missing role_link_id")
        if self.login_streak_sein < 9.0 or self.login_streak_sein > 180.0:
            usr_sein_role_l_issues.append(f"USR-sein-05: login_streak={self.login_streak_sein} outside [9.0, 180.0]")
        if self.users_sein_stage not in USR_SEARCH_INDEXER_STATES:
            usr_sein_role_l_issues.append(f"USR-sein-05: invalid stage {self.users_sein_stage}")
        return len(usr_sein_role_l_issues) == 0, usr_sein_role_l_issues


class UsersSearchIndexerRoleLinkProcessor:
    """Full-Text Search Indexer processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 180
    USR_ROLE_LINK_FACTOR = 1.22

    def __init__(self):
        self._usr_sein_role_l_registry: Dict[str, UsersSearchIndexerRoleLinkRecord] = {}
        self._usr_sein_role_l_audit: List[str] = []

    def upsert_role_link_sein(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersSearchIndexerRoleLinkRecord:
        """Create or update RoleLink record with login_streak in search_indexer."""
        usr_sein_role_l_rec = UsersSearchIndexerRoleLinkRecord(
            role_link_id=rec_id,
            users_sein_stage=stage,
            login_streak_sein=float(value),
        )
        self._usr_sein_role_l_registry[rec_id] = usr_sein_role_l_rec
        self._usr_sein_role_l_audit.append(f"USR:sein:RoleLink:{rec_id}={value:.2f}")
        return usr_sein_role_l_rec

    def entropy_role_link_buckets(self, usr_sein_role_l_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RoleLink."""
        if not usr_sein_role_l_points:
            return {"entity": "RoleLink", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        usr_sein_role_l_lo, usr_sein_role_l_hi = min(usr_sein_role_l_points), max(usr_sein_role_l_points)
        usr_sein_role_l_span = (usr_sein_role_l_hi - usr_sein_role_l_lo) or 1.0
        usr_sein_role_l_hist = [0] * bins
        for usr_sein_role_l_p in usr_sein_role_l_points:
            usr_sein_role_l_bi = min(bins - 1, int(((usr_sein_role_l_p - usr_sein_role_l_lo) / usr_sein_role_l_span) * bins))
            usr_sein_role_l_hist[usr_sein_role_l_bi] += 1
        usr_sein_role_l_tot = float(len(usr_sein_role_l_points))
        usr_sein_role_l_ent = -sum((c / usr_sein_role_l_tot) * math.log2(c / usr_sein_role_l_tot) for c in usr_sein_role_l_hist if c > 0)
        return {
            "entity": "RoleLink",
            "bins": usr_sein_role_l_hist,
            "entropy": round(usr_sein_role_l_ent, 4),
        }

    def filter_role_link_above_sein(self, min_login_streak: float = 23.0) -> List[UsersSearchIndexerRoleLinkRecord]:
        """Return RoleLink records in search_indexer where login_streak_sein >= threshold."""
        return [r for r in self._usr_sein_role_l_registry.values() if r.login_streak_sein >= min_login_streak]

    def export_role_link_snapshot_sein(self) -> str:
        """Serialize RoleLink search_indexer registry state as JSON snapshot."""
        usr_sein_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_sein_stage,
                "login_streak": r.login_streak_sein,
                "score": r.compute_role_link_score_sein(),
            }
            for r in self._usr_sein_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "search_indexer", "entity": "RoleLink", "rows": usr_sein_role_l_rows}, indent=2)

@dataclass
class UsersSearchIndexerDeactivateLogRecord:
    """Full-Text Search Indexer record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_sein_stage: str = "ACTIVE"
    failed_cnt_sein: float = 24.6
    usr_sein_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "sein", "deactivate_log"])
    usr_sein_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_sein(self, weight: float = 1.39) -> float:
        """Evaluate sein weighted failed_cnt score for DeactivateLog."""
        usr_sein_deacti_raw = (self.failed_cnt_sein * weight) + 4.6
        usr_sein_deacti_clamped = max(20.0, min(59.0, usr_sein_deacti_raw))
        return round(usr_sein_deacti_clamped, 4)

    def validate_deactivate_log_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog search_indexer invariants and failed_cnt bounds [20.0, 59.0]."""
        usr_sein_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_sein_deacti_issues.append("USR-sein-06: missing deactivate_log_id")
        if self.failed_cnt_sein < 20.0 or self.failed_cnt_sein > 59.0:
            usr_sein_deacti_issues.append(f"USR-sein-06: failed_cnt={self.failed_cnt_sein} outside [20.0, 59.0]")
        if self.users_sein_stage not in USR_SEARCH_INDEXER_STATES:
            usr_sein_deacti_issues.append(f"USR-sein-06: invalid stage {self.users_sein_stage}")
        return len(usr_sein_deacti_issues) == 0, usr_sein_deacti_issues


class UsersSearchIndexerDeactivateLogProcessor:
    """Full-Text Search Indexer processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 59
    USR_DEACTIVATE_LOG_FACTOR = 1.39

    def __init__(self):
        self._usr_sein_deacti_registry: Dict[str, UsersSearchIndexerDeactivateLogRecord] = {}
        self._usr_sein_deacti_audit: List[str] = []

    def upsert_deactivate_log_sein(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersSearchIndexerDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in search_indexer."""
        usr_sein_deacti_rec = UsersSearchIndexerDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_sein_stage=stage,
            failed_cnt_sein=float(value),
        )
        self._usr_sein_deacti_registry[rec_id] = usr_sein_deacti_rec
        self._usr_sein_deacti_audit.append(f"USR:sein:DeactivateLog:{rec_id}={value:.2f}")
        return usr_sein_deacti_rec

    def evaluate_deactivate_log_cohort(self, usr_sein_deacti_samples: List[float]) -> Dict[str, Any]:
        """Compute DeactivateLog cohort dispersion and z-score outlier count."""
        if not usr_sein_deacti_samples:
            return {"entity": "DeactivateLog", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        usr_sein_deacti_scaled = [round((v * self.USR_DEACTIVATE_LOG_FACTOR) + 4.6, 4) for v in usr_sein_deacti_samples]
        usr_sein_deacti_n = len(usr_sein_deacti_scaled)
        usr_sein_deacti_mean = sum(usr_sein_deacti_scaled) / float(usr_sein_deacti_n)
        usr_sein_deacti_var = sum((x - usr_sein_deacti_mean) ** 2 for x in usr_sein_deacti_scaled) / float(usr_sein_deacti_n)
        usr_sein_deacti_std = math.sqrt(usr_sein_deacti_var) or 1e-6
        usr_sein_deacti_outliers = sum(1 for x in usr_sein_deacti_scaled if abs(x - usr_sein_deacti_mean) > 2.0 * usr_sein_deacti_std)
        return {
            "entity": "DeactivateLog",
            "metric": "failed_cnt",
            "count": usr_sein_deacti_n,
            "mean": round(usr_sein_deacti_mean, 4),
            "std_dev": round(usr_sein_deacti_std, 4),
            "outliers": usr_sein_deacti_outliers,
        }

    def filter_deactivate_log_above_sein(self, min_failed_cnt: float = 37.5) -> List[UsersSearchIndexerDeactivateLogRecord]:
        """Return DeactivateLog records in search_indexer where failed_cnt_sein >= threshold."""
        return [r for r in self._usr_sein_deacti_registry.values() if r.failed_cnt_sein >= min_failed_cnt]

    def export_deactivate_log_snapshot_sein(self) -> str:
        """Serialize DeactivateLog search_indexer registry state as JSON snapshot."""
        usr_sein_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_sein_stage,
                "failed_cnt": r.failed_cnt_sein,
                "score": r.compute_deactivate_log_score_sein(),
            }
            for r in self._usr_sein_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "search_indexer", "entity": "DeactivateLog", "rows": usr_sein_deacti_rows}, indent=2)
