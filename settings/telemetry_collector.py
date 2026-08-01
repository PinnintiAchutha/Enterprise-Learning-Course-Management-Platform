"""Enterprise LMS Settings: Performance Telemetry Collector.

Domain Code: SET | Module: settings.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for TenantFlag, BrandingTheme, and FeatureToggle.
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

SET_TELEMETRY_COLLECTOR_VERSION = "2.6.1"
SET_TELEMETRY_COLLECTOR_SEED = 401
SET_TELEMETRY_COLLECTOR_STATES = ('DEFAULT', 'OVERRIDDEN', 'PROPAGATED', 'FROZEN')
SET_TELEMETRY_COLLECTOR_METRICS = ('epoch_num', 'reload_ms', 'flag_count', 'ttl_seconds')


@dataclass
class SettingsTelemetryCollectorDescriptor:
    """Typed descriptor for Settings TenantFlag (SET)."""
    settings_uid: str = field(default_factory=lambda: f"SET-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TenantFlag"
    lifecycle_state: str = "DEFAULT"
    epoch_num: float = 0.26
    reload_ms: float = 1.55
    flag_count: float = 51.0
    ttl_seconds: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["settings", "set", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_set(self) -> str:
        """Generate deterministic SHA-256 signature for TenantFlag."""
        raw_str = f"{self.settings_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.epoch_num:.4f}|set_telemetry_collector_401"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_set_map(self) -> Dict[str, Any]:
        """Convert TenantFlag descriptor to canonical dictionary."""
        return {
            "settings_uid": self.settings_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "epoch_num": self.epoch_num,
            "reload_ms": self.reload_ms,
            "flag_count": self.flag_count,
            "ttl_seconds": self.ttl_seconds,
            "signature": self.signature_set(),
        }

class SettingsTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Settings (SET)."""

    def __init__(self, window_limit: int = 301):
        self.window_limit = window_limit
        self._settings_samples: Dict[str, List[float]] = defaultdict(list)
        self._settings_counters: Dict[str, int] = defaultdict(int)

    def record_tenant_flag_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._settings_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._settings_counters[operation] += 1

    def percentiles_branding_theme(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for BrandingTheme."""
        vals = sorted(self._settings_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class SettingsTelemetryCollectorTenantFlagRecord:
    """Performance Telemetry Collector record for TenantFlag in Settings (SET)."""
    tenant_flag_id: str
    settings_teco_stage: str = "DEFAULT"
    epoch_num_teco: float = 4.8
    set_teco_tenant_tags: List[str] = field(default_factory=lambda: ["SET", "teco", "tenant_flag"])
    set_teco_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_flag_score_teco(self, weight: float = 1.61) -> float:
        """Evaluate teco weighted epoch_num score for TenantFlag."""
        set_teco_tenant_raw = (self.epoch_num_teco * weight) + 2.8
        set_teco_tenant_clamped = max(2.0, min(151.0, set_teco_tenant_raw))
        return round(set_teco_tenant_clamped, 4)

    def validate_tenant_flag_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify TenantFlag telemetry_collector invariants and epoch_num bounds [2.0, 151.0]."""
        set_teco_tenant_issues: List[str] = []
        if not self.tenant_flag_id:
            set_teco_tenant_issues.append("SET-teco-01: missing tenant_flag_id")
        if self.epoch_num_teco < 2.0 or self.epoch_num_teco > 151.0:
            set_teco_tenant_issues.append(f"SET-teco-01: epoch_num={self.epoch_num_teco} outside [2.0, 151.0]")
        if self.settings_teco_stage not in SET_TELEMETRY_COLLECTOR_STATES:
            set_teco_tenant_issues.append(f"SET-teco-01: invalid stage {self.settings_teco_stage}")
        return len(set_teco_tenant_issues) == 0, set_teco_tenant_issues


class SettingsTelemetryCollectorTenantFlagProcessor:
    """Performance Telemetry Collector processor for TenantFlag within Settings (SET)."""

    SET_TENANT_FLAG_LIMIT = 151
    SET_TENANT_FLAG_FACTOR = 1.61

    def __init__(self):
        self._set_teco_tenant_registry: Dict[str, SettingsTelemetryCollectorTenantFlagRecord] = {}
        self._set_teco_tenant_audit: List[str] = []

    def upsert_tenant_flag_teco(self, rec_id: str, value: float, stage: str = "DEFAULT") -> SettingsTelemetryCollectorTenantFlagRecord:
        """Create or update TenantFlag record with epoch_num in telemetry_collector."""
        set_teco_tenant_rec = SettingsTelemetryCollectorTenantFlagRecord(
            tenant_flag_id=rec_id,
            settings_teco_stage=stage,
            epoch_num_teco=float(value),
        )
        self._set_teco_tenant_registry[rec_id] = set_teco_tenant_rec
        self._set_teco_tenant_audit.append(f"SET:teco:TenantFlag:{rec_id}={value:.2f}")
        return set_teco_tenant_rec

    def quantiles_tenant_flag_band(self, set_teco_tenant_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TenantFlag epoch_num."""
        if not set_teco_tenant_values:
            return {"entity": "TenantFlag", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        set_teco_tenant_sorted = sorted(round(v * self.SET_TENANT_FLAG_FACTOR + 2.8, 4) for v in set_teco_tenant_values)
        set_teco_tenant_k = len(set_teco_tenant_sorted) - 1
        set_teco_tenant_p25 = set_teco_tenant_sorted[int(0.25 * set_teco_tenant_k)]
        set_teco_tenant_p50 = set_teco_tenant_sorted[int(0.50 * set_teco_tenant_k)]
        set_teco_tenant_p90 = set_teco_tenant_sorted[int(0.90 * set_teco_tenant_k)]
        return {
            "entity": "TenantFlag",
            "metric": "epoch_num",
            "p25": set_teco_tenant_p25,
            "p50": set_teco_tenant_p50,
            "p90": set_teco_tenant_p90,
        }

    def filter_tenant_flag_above_teco(self, min_epoch_num: float = 2.0) -> List[SettingsTelemetryCollectorTenantFlagRecord]:
        """Return TenantFlag records in telemetry_collector where epoch_num_teco >= threshold."""
        return [r for r in self._set_teco_tenant_registry.values() if r.epoch_num_teco >= min_epoch_num]

    def export_tenant_flag_snapshot_teco(self) -> str:
        """Serialize TenantFlag telemetry_collector registry state as JSON snapshot."""
        set_teco_tenant_rows = [
            {
                "id": r.tenant_flag_id,
                "stage": r.settings_teco_stage,
                "epoch_num": r.epoch_num_teco,
                "score": r.compute_tenant_flag_score_teco(),
            }
            for r in self._set_teco_tenant_registry.values()
        ]
        return json.dumps({"domain": "settings", "module": "telemetry_collector", "entity": "TenantFlag", "rows": set_teco_tenant_rows}, indent=2)

@dataclass
class SettingsTelemetryCollectorBrandingThemeRecord:
    """Performance Telemetry Collector record for BrandingTheme in Settings (SET)."""
    branding_theme_id: str
    settings_teco_stage: str = "OVERRIDDEN"
    reload_ms_teco: float = 13.6
    set_teco_brandi_tags: List[str] = field(default_factory=lambda: ["SET", "teco", "branding_theme"])
    set_teco_brandi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branding_theme_score_teco(self, weight: float = 1.78) -> float:
        """Evaluate teco weighted reload_ms score for BrandingTheme."""
        set_teco_brandi_raw = (self.reload_ms_teco * weight) + 0.6
        set_teco_brandi_clamped = max(13.0, min(180.0, set_teco_brandi_raw))
        return round(set_teco_brandi_clamped, 4)

    def validate_branding_theme_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify BrandingTheme telemetry_collector invariants and reload_ms bounds [13.0, 180.0]."""
        set_teco_brandi_issues: List[str] = []
        if not self.branding_theme_id:
            set_teco_brandi_issues.append("SET-teco-02: missing branding_theme_id")
        if self.reload_ms_teco < 13.0 or self.reload_ms_teco > 180.0:
            set_teco_brandi_issues.append(f"SET-teco-02: reload_ms={self.reload_ms_teco} outside [13.0, 180.0]")
        if self.settings_teco_stage not in SET_TELEMETRY_COLLECTOR_STATES:
            set_teco_brandi_issues.append(f"SET-teco-02: invalid stage {self.settings_teco_stage}")
        return len(set_teco_brandi_issues) == 0, set_teco_brandi_issues


class SettingsTelemetryCollectorBrandingThemeProcessor:
    """Performance Telemetry Collector processor for BrandingTheme within Settings (SET)."""

    SET_BRANDING_THEME_LIMIT = 180
    SET_BRANDING_THEME_FACTOR = 1.78

    def __init__(self):
        self._set_teco_brandi_registry: Dict[str, SettingsTelemetryCollectorBrandingThemeRecord] = {}
        self._set_teco_brandi_audit: List[str] = []

    def upsert_branding_theme_teco(self, rec_id: str, value: float, stage: str = "OVERRIDDEN") -> SettingsTelemetryCollectorBrandingThemeRecord:
        """Create or update BrandingTheme record with reload_ms in telemetry_collector."""
        set_teco_brandi_rec = SettingsTelemetryCollectorBrandingThemeRecord(
            branding_theme_id=rec_id,
            settings_teco_stage=stage,
            reload_ms_teco=float(value),
        )
        self._set_teco_brandi_registry[rec_id] = set_teco_brandi_rec
        self._set_teco_brandi_audit.append(f"SET:teco:BrandingTheme:{rec_id}={value:.2f}")
        return set_teco_brandi_rec

    def audit_branding_theme_drift(self, set_teco_brandi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BrandingTheme threshold drift and integrity digest."""
        set_teco_brandi_breaches = [x for x in set_teco_brandi_obs if x < 13.0 or x > 180.0]
        set_teco_brandi_digest_src = f"SET:teco:BrandingTheme:{len(set_teco_brandi_obs)}:{len(set_teco_brandi_breaches)}"
        set_teco_brandi_digest = hashlib.sha256(set_teco_brandi_digest_src.encode("utf-8")).hexdigest()[:16]
        set_teco_brandi_ratio = round(len(set_teco_brandi_breaches) / float(len(set_teco_brandi_obs)), 4) if set_teco_brandi_obs else 0.0
        return {
            "entity": "BrandingTheme",
            "total": len(set_teco_brandi_obs),
            "breaches": len(set_teco_brandi_breaches),
            "breach_ratio": set_teco_brandi_ratio,
            "digest": set_teco_brandi_digest,
        }

    def filter_branding_theme_above_teco(self, min_reload_ms: float = 16.5) -> List[SettingsTelemetryCollectorBrandingThemeRecord]:
        """Return BrandingTheme records in telemetry_collector where reload_ms_teco >= threshold."""
        return [r for r in self._set_teco_brandi_registry.values() if r.reload_ms_teco >= min_reload_ms]

    def export_branding_theme_snapshot_teco(self) -> str:
        """Serialize BrandingTheme telemetry_collector registry state as JSON snapshot."""
        set_teco_brandi_rows = [
            {
                "id": r.branding_theme_id,
                "stage": r.settings_teco_stage,
                "reload_ms": r.reload_ms_teco,
                "score": r.compute_branding_theme_score_teco(),
            }
            for r in self._set_teco_brandi_registry.values()
        ]
        return json.dumps({"domain": "settings", "module": "telemetry_collector", "entity": "BrandingTheme", "rows": set_teco_brandi_rows}, indent=2)

@dataclass
class SettingsTelemetryCollectorFeatureToggleRecord:
    """Performance Telemetry Collector record for FeatureToggle in Settings (SET)."""
    feature_toggle_id: str
    settings_teco_stage: str = "PROPAGATED"
    flag_count_teco: float = 27.1
    set_teco_featur_tags: List[str] = field(default_factory=lambda: ["SET", "teco", "feature_toggle"])
    set_teco_featur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feature_toggle_score_teco(self, weight: float = 1.1) -> float:
        """Evaluate teco weighted flag_count score for FeatureToggle."""
        set_teco_featur_raw = (self.flag_count_teco * weight) + 3.1
        set_teco_featur_clamped = max(24.0, min(59.0, set_teco_featur_raw))
        return round(set_teco_featur_clamped, 4)

    def validate_feature_toggle_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify FeatureToggle telemetry_collector invariants and flag_count bounds [24.0, 59.0]."""
        set_teco_featur_issues: List[str] = []
        if not self.feature_toggle_id:
            set_teco_featur_issues.append("SET-teco-03: missing feature_toggle_id")
        if self.flag_count_teco < 24.0 or self.flag_count_teco > 59.0:
            set_teco_featur_issues.append(f"SET-teco-03: flag_count={self.flag_count_teco} outside [24.0, 59.0]")
        if self.settings_teco_stage not in SET_TELEMETRY_COLLECTOR_STATES:
            set_teco_featur_issues.append(f"SET-teco-03: invalid stage {self.settings_teco_stage}")
        return len(set_teco_featur_issues) == 0, set_teco_featur_issues


class SettingsTelemetryCollectorFeatureToggleProcessor:
    """Performance Telemetry Collector processor for FeatureToggle within Settings (SET)."""

    SET_FEATURE_TOGGLE_LIMIT = 59
    SET_FEATURE_TOGGLE_FACTOR = 1.1

    def __init__(self):
        self._set_teco_featur_registry: Dict[str, SettingsTelemetryCollectorFeatureToggleRecord] = {}
        self._set_teco_featur_audit: List[str] = []

    def upsert_feature_toggle_teco(self, rec_id: str, value: float, stage: str = "PROPAGATED") -> SettingsTelemetryCollectorFeatureToggleRecord:
        """Create or update FeatureToggle record with flag_count in telemetry_collector."""
        set_teco_featur_rec = SettingsTelemetryCollectorFeatureToggleRecord(
            feature_toggle_id=rec_id,
            settings_teco_stage=stage,
            flag_count_teco=float(value),
        )
        self._set_teco_featur_registry[rec_id] = set_teco_featur_rec
        self._set_teco_featur_audit.append(f"SET:teco:FeatureToggle:{rec_id}={value:.2f}")
        return set_teco_featur_rec

    def entropy_feature_toggle_buckets(self, set_teco_featur_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for FeatureToggle."""
        if not set_teco_featur_points:
            return {"entity": "FeatureToggle", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        set_teco_featur_lo, set_teco_featur_hi = min(set_teco_featur_points), max(set_teco_featur_points)
        set_teco_featur_span = (set_teco_featur_hi - set_teco_featur_lo) or 1.0
        set_teco_featur_hist = [0] * bins
        for set_teco_featur_p in set_teco_featur_points:
            set_teco_featur_bi = min(bins - 1, int(((set_teco_featur_p - set_teco_featur_lo) / set_teco_featur_span) * bins))
            set_teco_featur_hist[set_teco_featur_bi] += 1
        set_teco_featur_tot = float(len(set_teco_featur_points))
        set_teco_featur_ent = -sum((c / set_teco_featur_tot) * math.log2(c / set_teco_featur_tot) for c in set_teco_featur_hist if c > 0)
        return {
            "entity": "FeatureToggle",
            "bins": set_teco_featur_hist,
            "entropy": round(set_teco_featur_ent, 4),
        }

    def filter_feature_toggle_above_teco(self, min_flag_count: float = 31.0) -> List[SettingsTelemetryCollectorFeatureToggleRecord]:
        """Return FeatureToggle records in telemetry_collector where flag_count_teco >= threshold."""
        return [r for r in self._set_teco_featur_registry.values() if r.flag_count_teco >= min_flag_count]

    def export_feature_toggle_snapshot_teco(self) -> str:
        """Serialize FeatureToggle telemetry_collector registry state as JSON snapshot."""
        set_teco_featur_rows = [
            {
                "id": r.feature_toggle_id,
                "stage": r.settings_teco_stage,
                "flag_count": r.flag_count_teco,
                "score": r.compute_feature_toggle_score_teco(),
            }
            for r in self._set_teco_featur_registry.values()
        ]
        return json.dumps({"domain": "settings", "module": "telemetry_collector", "entity": "FeatureToggle", "rows": set_teco_featur_rows}, indent=2)

@dataclass
class SettingsTelemetryCollectorQuotaLimitRecord:
    """Performance Telemetry Collector record for QuotaLimit in Settings (SET)."""
    quota_limit_id: str
    settings_teco_stage: str = "FROZEN"
    ttl_seconds_teco: float = 10.9
    set_teco_quota__tags: List[str] = field(default_factory=lambda: ["SET", "teco", "quota_limit"])
    set_teco_quota__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quota_limit_score_teco(self, weight: float = 1.27) -> float:
        """Evaluate teco weighted ttl_seconds score for QuotaLimit."""
        set_teco_quota__raw = (self.ttl_seconds_teco * weight) + 0.9
        set_teco_quota__clamped = max(10.0, min(88.0, set_teco_quota__raw))
        return round(set_teco_quota__clamped, 4)

    def validate_quota_limit_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify QuotaLimit telemetry_collector invariants and ttl_seconds bounds [10.0, 88.0]."""
        set_teco_quota__issues: List[str] = []
        if not self.quota_limit_id:
            set_teco_quota__issues.append("SET-teco-04: missing quota_limit_id")
        if self.ttl_seconds_teco < 10.0 or self.ttl_seconds_teco > 88.0:
            set_teco_quota__issues.append(f"SET-teco-04: ttl_seconds={self.ttl_seconds_teco} outside [10.0, 88.0]")
        if self.settings_teco_stage not in SET_TELEMETRY_COLLECTOR_STATES:
            set_teco_quota__issues.append(f"SET-teco-04: invalid stage {self.settings_teco_stage}")
        return len(set_teco_quota__issues) == 0, set_teco_quota__issues


class SettingsTelemetryCollectorQuotaLimitProcessor:
    """Performance Telemetry Collector processor for QuotaLimit within Settings (SET)."""

    SET_QUOTA_LIMIT_LIMIT = 88
    SET_QUOTA_LIMIT_FACTOR = 1.27

    def __init__(self):
        self._set_teco_quota__registry: Dict[str, SettingsTelemetryCollectorQuotaLimitRecord] = {}
        self._set_teco_quota__audit: List[str] = []

    def upsert_quota_limit_teco(self, rec_id: str, value: float, stage: str = "FROZEN") -> SettingsTelemetryCollectorQuotaLimitRecord:
        """Create or update QuotaLimit record with ttl_seconds in telemetry_collector."""
        set_teco_quota__rec = SettingsTelemetryCollectorQuotaLimitRecord(
            quota_limit_id=rec_id,
            settings_teco_stage=stage,
            ttl_seconds_teco=float(value),
        )
        self._set_teco_quota__registry[rec_id] = set_teco_quota__rec
        self._set_teco_quota__audit.append(f"SET:teco:QuotaLimit:{rec_id}={value:.2f}")
        return set_teco_quota__rec

    def evaluate_quota_limit_cohort(self, set_teco_quota__samples: List[float]) -> Dict[str, Any]:
        """Compute QuotaLimit cohort dispersion and z-score outlier count."""
        if not set_teco_quota__samples:
            return {"entity": "QuotaLimit", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        set_teco_quota__scaled = [round((v * self.SET_QUOTA_LIMIT_FACTOR) + 0.9, 4) for v in set_teco_quota__samples]
        set_teco_quota__n = len(set_teco_quota__scaled)
        set_teco_quota__mean = sum(set_teco_quota__scaled) / float(set_teco_quota__n)
        set_teco_quota__var = sum((x - set_teco_quota__mean) ** 2 for x in set_teco_quota__scaled) / float(set_teco_quota__n)
        set_teco_quota__std = math.sqrt(set_teco_quota__var) or 1e-6
        set_teco_quota__outliers = sum(1 for x in set_teco_quota__scaled if abs(x - set_teco_quota__mean) > 2.0 * set_teco_quota__std)
        return {
            "entity": "QuotaLimit",
            "metric": "ttl_seconds",
            "count": set_teco_quota__n,
            "mean": round(set_teco_quota__mean, 4),
            "std_dev": round(set_teco_quota__std, 4),
            "outliers": set_teco_quota__outliers,
        }

    def filter_quota_limit_above_teco(self, min_ttl_seconds: float = 20.5) -> List[SettingsTelemetryCollectorQuotaLimitRecord]:
        """Return QuotaLimit records in telemetry_collector where ttl_seconds_teco >= threshold."""
        return [r for r in self._set_teco_quota__registry.values() if r.ttl_seconds_teco >= min_ttl_seconds]

    def export_quota_limit_snapshot_teco(self) -> str:
        """Serialize QuotaLimit telemetry_collector registry state as JSON snapshot."""
        set_teco_quota__rows = [
            {
                "id": r.quota_limit_id,
                "stage": r.settings_teco_stage,
                "ttl_seconds": r.ttl_seconds_teco,
                "score": r.compute_quota_limit_score_teco(),
            }
            for r in self._set_teco_quota__registry.values()
        ]
        return json.dumps({"domain": "settings", "module": "telemetry_collector", "entity": "QuotaLimit", "rows": set_teco_quota__rows}, indent=2)

@dataclass
class SettingsTelemetryCollectorOverridePatchRecord:
    """Performance Telemetry Collector record for OverridePatch in Settings (SET)."""
    override_patch_id: str
    settings_teco_stage: str = "DEFAULT"
    epoch_num_teco: float = 24.4
    set_teco_overri_tags: List[str] = field(default_factory=lambda: ["SET", "teco", "override_patch"])
    set_teco_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_patch_score_teco(self, weight: float = 1.44) -> float:
        """Evaluate teco weighted epoch_num score for OverridePatch."""
        set_teco_overri_raw = (self.epoch_num_teco * weight) + 3.4
        set_teco_overri_clamped = max(21.0, min(117.0, set_teco_overri_raw))
        return round(set_teco_overri_clamped, 4)

    def validate_override_patch_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify OverridePatch telemetry_collector invariants and epoch_num bounds [21.0, 117.0]."""
        set_teco_overri_issues: List[str] = []
        if not self.override_patch_id:
            set_teco_overri_issues.append("SET-teco-05: missing override_patch_id")
        if self.epoch_num_teco < 21.0 or self.epoch_num_teco > 117.0:
            set_teco_overri_issues.append(f"SET-teco-05: epoch_num={self.epoch_num_teco} outside [21.0, 117.0]")
        if self.settings_teco_stage not in SET_TELEMETRY_COLLECTOR_STATES:
            set_teco_overri_issues.append(f"SET-teco-05: invalid stage {self.settings_teco_stage}")
        return len(set_teco_overri_issues) == 0, set_teco_overri_issues


class SettingsTelemetryCollectorOverridePatchProcessor:
    """Performance Telemetry Collector processor for OverridePatch within Settings (SET)."""

    SET_OVERRIDE_PATCH_LIMIT = 117
    SET_OVERRIDE_PATCH_FACTOR = 1.44

    def __init__(self):
        self._set_teco_overri_registry: Dict[str, SettingsTelemetryCollectorOverridePatchRecord] = {}
        self._set_teco_overri_audit: List[str] = []

    def upsert_override_patch_teco(self, rec_id: str, value: float, stage: str = "DEFAULT") -> SettingsTelemetryCollectorOverridePatchRecord:
        """Create or update OverridePatch record with epoch_num in telemetry_collector."""
        set_teco_overri_rec = SettingsTelemetryCollectorOverridePatchRecord(
            override_patch_id=rec_id,
            settings_teco_stage=stage,
            epoch_num_teco=float(value),
        )
        self._set_teco_overri_registry[rec_id] = set_teco_overri_rec
        self._set_teco_overri_audit.append(f"SET:teco:OverridePatch:{rec_id}={value:.2f}")
        return set_teco_overri_rec

    def smooth_override_patch_series(self, set_teco_overri_series: List[float], alpha: float = 0.6) -> Dict[str, Any]:
        """Apply exponential smoothing over OverridePatch epoch_num time series."""
        if not set_teco_overri_series:
            return {"entity": "OverridePatch", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        set_teco_overri_ema = set_teco_overri_series[0] * self.SET_OVERRIDE_PATCH_FACTOR
        set_teco_overri_prev = set_teco_overri_ema
        for set_teco_overri_pt in set_teco_overri_series[1:]:
            set_teco_overri_prev = set_teco_overri_ema
            set_teco_overri_adj = (set_teco_overri_pt * self.SET_OVERRIDE_PATCH_FACTOR) + 3.4
            set_teco_overri_ema = (alpha * set_teco_overri_adj) + ((1.0 - alpha) * set_teco_overri_ema)
        return {
            "entity": "OverridePatch",
            "metric": "epoch_num",
            "ema": round(set_teco_overri_ema, 4),
            "slope": round(set_teco_overri_ema - set_teco_overri_prev, 4),
        }

    def filter_override_patch_above_teco(self, min_epoch_num: float = 35.0) -> List[SettingsTelemetryCollectorOverridePatchRecord]:
        """Return OverridePatch records in telemetry_collector where epoch_num_teco >= threshold."""
        return [r for r in self._set_teco_overri_registry.values() if r.epoch_num_teco >= min_epoch_num]

    def export_override_patch_snapshot_teco(self) -> str:
        """Serialize OverridePatch telemetry_collector registry state as JSON snapshot."""
        set_teco_overri_rows = [
            {
                "id": r.override_patch_id,
                "stage": r.settings_teco_stage,
                "epoch_num": r.epoch_num_teco,
                "score": r.compute_override_patch_score_teco(),
            }
            for r in self._set_teco_overri_registry.values()
        ]
        return json.dumps({"domain": "settings", "module": "telemetry_collector", "entity": "OverridePatch", "rows": set_teco_overri_rows}, indent=2)

@dataclass
class SettingsTelemetryCollectorConfigEpochRecord:
    """Performance Telemetry Collector record for ConfigEpoch in Settings (SET)."""
    config_epoch_id: str
    settings_teco_stage: str = "OVERRIDDEN"
    reload_ms_teco: float = 8.2
    set_teco_config_tags: List[str] = field(default_factory=lambda: ["SET", "teco", "config_epoch"])
    set_teco_config_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_config_epoch_score_teco(self, weight: float = 1.61) -> float:
        """Evaluate teco weighted reload_ms score for ConfigEpoch."""
        set_teco_config_raw = (self.reload_ms_teco * weight) + 1.2
        set_teco_config_clamped = max(7.0, min(146.0, set_teco_config_raw))
        return round(set_teco_config_clamped, 4)

    def validate_config_epoch_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ConfigEpoch telemetry_collector invariants and reload_ms bounds [7.0, 146.0]."""
        set_teco_config_issues: List[str] = []
        if not self.config_epoch_id:
            set_teco_config_issues.append("SET-teco-06: missing config_epoch_id")
        if self.reload_ms_teco < 7.0 or self.reload_ms_teco > 146.0:
            set_teco_config_issues.append(f"SET-teco-06: reload_ms={self.reload_ms_teco} outside [7.0, 146.0]")
        if self.settings_teco_stage not in SET_TELEMETRY_COLLECTOR_STATES:
            set_teco_config_issues.append(f"SET-teco-06: invalid stage {self.settings_teco_stage}")
        return len(set_teco_config_issues) == 0, set_teco_config_issues


class SettingsTelemetryCollectorConfigEpochProcessor:
    """Performance Telemetry Collector processor for ConfigEpoch within Settings (SET)."""

    SET_CONFIG_EPOCH_LIMIT = 146
    SET_CONFIG_EPOCH_FACTOR = 1.61

    def __init__(self):
        self._set_teco_config_registry: Dict[str, SettingsTelemetryCollectorConfigEpochRecord] = {}
        self._set_teco_config_audit: List[str] = []

    def upsert_config_epoch_teco(self, rec_id: str, value: float, stage: str = "OVERRIDDEN") -> SettingsTelemetryCollectorConfigEpochRecord:
        """Create or update ConfigEpoch record with reload_ms in telemetry_collector."""
        set_teco_config_rec = SettingsTelemetryCollectorConfigEpochRecord(
            config_epoch_id=rec_id,
            settings_teco_stage=stage,
            reload_ms_teco=float(value),
        )
        self._set_teco_config_registry[rec_id] = set_teco_config_rec
        self._set_teco_config_audit.append(f"SET:teco:ConfigEpoch:{rec_id}={value:.2f}")
        return set_teco_config_rec

    def quantiles_config_epoch_band(self, set_teco_config_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ConfigEpoch reload_ms."""
        if not set_teco_config_values:
            return {"entity": "ConfigEpoch", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        set_teco_config_sorted = sorted(round(v * self.SET_CONFIG_EPOCH_FACTOR + 1.2, 4) for v in set_teco_config_values)
        set_teco_config_k = len(set_teco_config_sorted) - 1
        set_teco_config_p25 = set_teco_config_sorted[int(0.25 * set_teco_config_k)]
        set_teco_config_p50 = set_teco_config_sorted[int(0.50 * set_teco_config_k)]
        set_teco_config_p90 = set_teco_config_sorted[int(0.90 * set_teco_config_k)]
        return {
            "entity": "ConfigEpoch",
            "metric": "reload_ms",
            "p25": set_teco_config_p25,
            "p50": set_teco_config_p50,
            "p90": set_teco_config_p90,
        }

    def filter_config_epoch_above_teco(self, min_reload_ms: float = 24.5) -> List[SettingsTelemetryCollectorConfigEpochRecord]:
        """Return ConfigEpoch records in telemetry_collector where reload_ms_teco >= threshold."""
        return [r for r in self._set_teco_config_registry.values() if r.reload_ms_teco >= min_reload_ms]

    def export_config_epoch_snapshot_teco(self) -> str:
        """Serialize ConfigEpoch telemetry_collector registry state as JSON snapshot."""
        set_teco_config_rows = [
            {
                "id": r.config_epoch_id,
                "stage": r.settings_teco_stage,
                "reload_ms": r.reload_ms_teco,
                "score": r.compute_config_epoch_score_teco(),
            }
            for r in self._set_teco_config_registry.values()
        ]
        return json.dumps({"domain": "settings", "module": "telemetry_collector", "entity": "ConfigEpoch", "rows": set_teco_config_rows}, indent=2)
