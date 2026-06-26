"""Enterprise LMS Modules: Alert & Notification Dispatcher.

Domain Code: MOD | Module: modules.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for UnitHeader, UnlockRule, and MasteryFloor.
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

MOD_NOTIFICATION_DISPATCHER_VERSION = "2.6.8"
MOD_NOTIFICATION_DISPATCHER_SEED = 358
MOD_NOTIFICATION_DISPATCHER_STATES = ('LOCKED', 'UNLOCKED', 'IN_PROGRESS', 'COMPLETED')
MOD_NOTIFICATION_DISPATCHER_METRICS = ('unlock_pct', 'item_count', 'avg_dwell_min', 'mastery_bar')


@dataclass
class ModulesNotificationDispatcherDescriptor:
    """Typed descriptor for Modules UnitHeader (MOD)."""
    modules_uid: str = field(default_factory=lambda: f"MOD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UnitHeader"
    lifecycle_state: str = "LOCKED"
    unlock_pct: float = 0.33
    item_count: float = 2.4
    avg_dwell_min: float = 98.0
    mastery_bar: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["modules", "mod", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mod(self) -> str:
        """Generate deterministic SHA-256 signature for UnitHeader."""
        raw_str = f"{self.modules_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unlock_pct:.4f}|mod_notification_dispatcher_358"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_mod_map(self) -> Dict[str, Any]:
        """Convert UnitHeader descriptor to canonical dictionary."""
        return {
            "modules_uid": self.modules_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "unlock_pct": self.unlock_pct,
            "item_count": self.item_count,
            "avg_dwell_min": self.avg_dwell_min,
            "mastery_bar": self.mastery_bar,
            "signature": self.signature_mod(),
        }

class ModulesNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Modules (MOD)."""

    def __init__(self, capacity: int = 458):
        self.capacity = capacity
        self._modules_notification_dispatcher_items: Dict[str, ModulesNotificationDispatcherDescriptor] = {}
        self._modules_notification_dispatcher_events: List[str] = []

    def register_unit_header_mod(self, item: ModulesNotificationDispatcherDescriptor) -> ModulesNotificationDispatcherDescriptor:
        """Register UnitHeader descriptor inside Modules notification_dispatcher."""
        uid = item.modules_uid
        self._modules_notification_dispatcher_items[uid] = item
        self._modules_notification_dispatcher_events.append(f"MOD:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_unlock_rule_mod(self) -> Dict[str, Any]:
        """Summarize unlock_pct and item_count across registered UnlockRule records."""
        items = list(self._modules_notification_dispatcher_items.values())
        if not items:
            return {"domain": "modules", "archetype": "notification_dispatcher", "count": 0, "unlock_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "unlock_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "item_count", 0.0) for it in items) / len(items)
        return {
            "domain": "modules",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "unlock_pct_avg": round(avg_m0, 4),
            "item_count_avg": round(avg_m1, 4),
        }

@dataclass
class ModulesNotificationDispatcherUnitHeaderRecord:
    """Alert & Notification Dispatcher record for UnitHeader in Modules (MOD)."""
    unit_header_id: str
    modules_nodi_stage: str = "LOCKED"
    unlock_pct_nodi: float = 13.0
    mod_nodi_unit_h_tags: List[str] = field(default_factory=lambda: ["MOD", "nodi", "unit_header"])
    mod_nodi_unit_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_unit_header_score_nodi(self, weight: float = 1.18) -> float:
        """Evaluate nodi weighted unlock_pct score for UnitHeader."""
        mod_nodi_unit_h_raw = (self.unlock_pct_nodi * weight) + 4.0
        mod_nodi_unit_h_clamped = max(9.0, min(108.0, mod_nodi_unit_h_raw))
        return round(mod_nodi_unit_h_clamped, 4)

    def validate_unit_header_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify UnitHeader notification_dispatcher invariants and unlock_pct bounds [9.0, 108.0]."""
        mod_nodi_unit_h_issues: List[str] = []
        if not self.unit_header_id:
            mod_nodi_unit_h_issues.append("MOD-nodi-01: missing unit_header_id")
        if self.unlock_pct_nodi < 9.0 or self.unlock_pct_nodi > 108.0:
            mod_nodi_unit_h_issues.append(f"MOD-nodi-01: unlock_pct={self.unlock_pct_nodi} outside [9.0, 108.0]")
        if self.modules_nodi_stage not in MOD_NOTIFICATION_DISPATCHER_STATES:
            mod_nodi_unit_h_issues.append(f"MOD-nodi-01: invalid stage {self.modules_nodi_stage}")
        return len(mod_nodi_unit_h_issues) == 0, mod_nodi_unit_h_issues


class ModulesNotificationDispatcherUnitHeaderProcessor:
    """Alert & Notification Dispatcher processor for UnitHeader within Modules (MOD)."""

    MOD_UNIT_HEADER_LIMIT = 108
    MOD_UNIT_HEADER_FACTOR = 1.18

    def __init__(self):
        self._mod_nodi_unit_h_registry: Dict[str, ModulesNotificationDispatcherUnitHeaderRecord] = {}
        self._mod_nodi_unit_h_audit: List[str] = []

    def upsert_unit_header_nodi(self, rec_id: str, value: float, stage: str = "LOCKED") -> ModulesNotificationDispatcherUnitHeaderRecord:
        """Create or update UnitHeader record with unlock_pct in notification_dispatcher."""
        mod_nodi_unit_h_rec = ModulesNotificationDispatcherUnitHeaderRecord(
            unit_header_id=rec_id,
            modules_nodi_stage=stage,
            unlock_pct_nodi=float(value),
        )
        self._mod_nodi_unit_h_registry[rec_id] = mod_nodi_unit_h_rec
        self._mod_nodi_unit_h_audit.append(f"MOD:nodi:UnitHeader:{rec_id}={value:.2f}")
        return mod_nodi_unit_h_rec

    def quantiles_unit_header_band(self, mod_nodi_unit_h_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for UnitHeader unlock_pct."""
        if not mod_nodi_unit_h_values:
            return {"entity": "UnitHeader", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mod_nodi_unit_h_sorted = sorted(round(v * self.MOD_UNIT_HEADER_FACTOR + 4.0, 4) for v in mod_nodi_unit_h_values)
        mod_nodi_unit_h_k = len(mod_nodi_unit_h_sorted) - 1
        mod_nodi_unit_h_p25 = mod_nodi_unit_h_sorted[int(0.25 * mod_nodi_unit_h_k)]
        mod_nodi_unit_h_p50 = mod_nodi_unit_h_sorted[int(0.50 * mod_nodi_unit_h_k)]
        mod_nodi_unit_h_p90 = mod_nodi_unit_h_sorted[int(0.90 * mod_nodi_unit_h_k)]
        return {
            "entity": "UnitHeader",
            "metric": "unlock_pct",
            "p25": mod_nodi_unit_h_p25,
            "p50": mod_nodi_unit_h_p50,
            "p90": mod_nodi_unit_h_p90,
        }

    def filter_unit_header_above_nodi(self, min_unlock_pct: float = 9.0) -> List[ModulesNotificationDispatcherUnitHeaderRecord]:
        """Return UnitHeader records in notification_dispatcher where unlock_pct_nodi >= threshold."""
        return [r for r in self._mod_nodi_unit_h_registry.values() if r.unlock_pct_nodi >= min_unlock_pct]

    def export_unit_header_snapshot_nodi(self) -> str:
        """Serialize UnitHeader notification_dispatcher registry state as JSON snapshot."""
        mod_nodi_unit_h_rows = [
            {
                "id": r.unit_header_id,
                "stage": r.modules_nodi_stage,
                "unlock_pct": r.unlock_pct_nodi,
                "score": r.compute_unit_header_score_nodi(),
            }
            for r in self._mod_nodi_unit_h_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "notification_dispatcher", "entity": "UnitHeader", "rows": mod_nodi_unit_h_rows}, indent=2)

@dataclass
class ModulesNotificationDispatcherUnlockRuleRecord:
    """Alert & Notification Dispatcher record for UnlockRule in Modules (MOD)."""
    unlock_rule_id: str
    modules_nodi_stage: str = "UNLOCKED"
    item_count_nodi: float = 22.2
    mod_nodi_unlock_tags: List[str] = field(default_factory=lambda: ["MOD", "nodi", "unlock_rule"])
    mod_nodi_unlock_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_unlock_rule_score_nodi(self, weight: float = 1.35) -> float:
        """Evaluate nodi weighted item_count score for UnlockRule."""
        mod_nodi_unlock_raw = (self.item_count_nodi * weight) + 2.2
        mod_nodi_unlock_clamped = max(20.0, min(137.0, mod_nodi_unlock_raw))
        return round(mod_nodi_unlock_clamped, 4)

    def validate_unlock_rule_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify UnlockRule notification_dispatcher invariants and item_count bounds [20.0, 137.0]."""
        mod_nodi_unlock_issues: List[str] = []
        if not self.unlock_rule_id:
            mod_nodi_unlock_issues.append("MOD-nodi-02: missing unlock_rule_id")
        if self.item_count_nodi < 20.0 or self.item_count_nodi > 137.0:
            mod_nodi_unlock_issues.append(f"MOD-nodi-02: item_count={self.item_count_nodi} outside [20.0, 137.0]")
        if self.modules_nodi_stage not in MOD_NOTIFICATION_DISPATCHER_STATES:
            mod_nodi_unlock_issues.append(f"MOD-nodi-02: invalid stage {self.modules_nodi_stage}")
        return len(mod_nodi_unlock_issues) == 0, mod_nodi_unlock_issues


class ModulesNotificationDispatcherUnlockRuleProcessor:
    """Alert & Notification Dispatcher processor for UnlockRule within Modules (MOD)."""

    MOD_UNLOCK_RULE_LIMIT = 137
    MOD_UNLOCK_RULE_FACTOR = 1.35

    def __init__(self):
        self._mod_nodi_unlock_registry: Dict[str, ModulesNotificationDispatcherUnlockRuleRecord] = {}
        self._mod_nodi_unlock_audit: List[str] = []

    def upsert_unlock_rule_nodi(self, rec_id: str, value: float, stage: str = "UNLOCKED") -> ModulesNotificationDispatcherUnlockRuleRecord:
        """Create or update UnlockRule record with item_count in notification_dispatcher."""
        mod_nodi_unlock_rec = ModulesNotificationDispatcherUnlockRuleRecord(
            unlock_rule_id=rec_id,
            modules_nodi_stage=stage,
            item_count_nodi=float(value),
        )
        self._mod_nodi_unlock_registry[rec_id] = mod_nodi_unlock_rec
        self._mod_nodi_unlock_audit.append(f"MOD:nodi:UnlockRule:{rec_id}={value:.2f}")
        return mod_nodi_unlock_rec

    def audit_unlock_rule_drift(self, mod_nodi_unlock_obs: List[float]) -> Dict[str, Any]:
        """Evaluate UnlockRule threshold drift and integrity digest."""
        mod_nodi_unlock_breaches = [x for x in mod_nodi_unlock_obs if x < 20.0 or x > 137.0]
        mod_nodi_unlock_digest_src = f"MOD:nodi:UnlockRule:{len(mod_nodi_unlock_obs)}:{len(mod_nodi_unlock_breaches)}"
        mod_nodi_unlock_digest = hashlib.sha256(mod_nodi_unlock_digest_src.encode("utf-8")).hexdigest()[:16]
        mod_nodi_unlock_ratio = round(len(mod_nodi_unlock_breaches) / float(len(mod_nodi_unlock_obs)), 4) if mod_nodi_unlock_obs else 0.0
        return {
            "entity": "UnlockRule",
            "total": len(mod_nodi_unlock_obs),
            "breaches": len(mod_nodi_unlock_breaches),
            "breach_ratio": mod_nodi_unlock_ratio,
            "digest": mod_nodi_unlock_digest,
        }

    def filter_unlock_rule_above_nodi(self, min_item_count: float = 23.5) -> List[ModulesNotificationDispatcherUnlockRuleRecord]:
        """Return UnlockRule records in notification_dispatcher where item_count_nodi >= threshold."""
        return [r for r in self._mod_nodi_unlock_registry.values() if r.item_count_nodi >= min_item_count]

    def export_unlock_rule_snapshot_nodi(self) -> str:
        """Serialize UnlockRule notification_dispatcher registry state as JSON snapshot."""
        mod_nodi_unlock_rows = [
            {
                "id": r.unlock_rule_id,
                "stage": r.modules_nodi_stage,
                "item_count": r.item_count_nodi,
                "score": r.compute_unlock_rule_score_nodi(),
            }
            for r in self._mod_nodi_unlock_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "notification_dispatcher", "entity": "UnlockRule", "rows": mod_nodi_unlock_rows}, indent=2)

@dataclass
class ModulesNotificationDispatcherMasteryFloorRecord:
    """Alert & Notification Dispatcher record for MasteryFloor in Modules (MOD)."""
    mastery_floor_id: str
    modules_nodi_stage: str = "IN_PROGRESS"
    avg_dwell_min_nodi: float = 6.4
    mod_nodi_master_tags: List[str] = field(default_factory=lambda: ["MOD", "nodi", "mastery_floor"])
    mod_nodi_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_floor_score_nodi(self, weight: float = 1.52) -> float:
        """Evaluate nodi weighted avg_dwell_min score for MasteryFloor."""
        mod_nodi_master_raw = (self.avg_dwell_min_nodi * weight) + 0.4
        mod_nodi_master_clamped = max(6.0, min(166.0, mod_nodi_master_raw))
        return round(mod_nodi_master_clamped, 4)

    def validate_mastery_floor_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify MasteryFloor notification_dispatcher invariants and avg_dwell_min bounds [6.0, 166.0]."""
        mod_nodi_master_issues: List[str] = []
        if not self.mastery_floor_id:
            mod_nodi_master_issues.append("MOD-nodi-03: missing mastery_floor_id")
        if self.avg_dwell_min_nodi < 6.0 or self.avg_dwell_min_nodi > 166.0:
            mod_nodi_master_issues.append(f"MOD-nodi-03: avg_dwell_min={self.avg_dwell_min_nodi} outside [6.0, 166.0]")
        if self.modules_nodi_stage not in MOD_NOTIFICATION_DISPATCHER_STATES:
            mod_nodi_master_issues.append(f"MOD-nodi-03: invalid stage {self.modules_nodi_stage}")
        return len(mod_nodi_master_issues) == 0, mod_nodi_master_issues


class ModulesNotificationDispatcherMasteryFloorProcessor:
    """Alert & Notification Dispatcher processor for MasteryFloor within Modules (MOD)."""

    MOD_MASTERY_FLOOR_LIMIT = 166
    MOD_MASTERY_FLOOR_FACTOR = 1.52

    def __init__(self):
        self._mod_nodi_master_registry: Dict[str, ModulesNotificationDispatcherMasteryFloorRecord] = {}
        self._mod_nodi_master_audit: List[str] = []

    def upsert_mastery_floor_nodi(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ModulesNotificationDispatcherMasteryFloorRecord:
        """Create or update MasteryFloor record with avg_dwell_min in notification_dispatcher."""
        mod_nodi_master_rec = ModulesNotificationDispatcherMasteryFloorRecord(
            mastery_floor_id=rec_id,
            modules_nodi_stage=stage,
            avg_dwell_min_nodi=float(value),
        )
        self._mod_nodi_master_registry[rec_id] = mod_nodi_master_rec
        self._mod_nodi_master_audit.append(f"MOD:nodi:MasteryFloor:{rec_id}={value:.2f}")
        return mod_nodi_master_rec

    def entropy_mastery_floor_buckets(self, mod_nodi_master_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for MasteryFloor."""
        if not mod_nodi_master_points:
            return {"entity": "MasteryFloor", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        mod_nodi_master_lo, mod_nodi_master_hi = min(mod_nodi_master_points), max(mod_nodi_master_points)
        mod_nodi_master_span = (mod_nodi_master_hi - mod_nodi_master_lo) or 1.0
        mod_nodi_master_hist = [0] * bins
        for mod_nodi_master_p in mod_nodi_master_points:
            mod_nodi_master_bi = min(bins - 1, int(((mod_nodi_master_p - mod_nodi_master_lo) / mod_nodi_master_span) * bins))
            mod_nodi_master_hist[mod_nodi_master_bi] += 1
        mod_nodi_master_tot = float(len(mod_nodi_master_points))
        mod_nodi_master_ent = -sum((c / mod_nodi_master_tot) * math.log2(c / mod_nodi_master_tot) for c in mod_nodi_master_hist if c > 0)
        return {
            "entity": "MasteryFloor",
            "bins": mod_nodi_master_hist,
            "entropy": round(mod_nodi_master_ent, 4),
        }

    def filter_mastery_floor_above_nodi(self, min_avg_dwell_min: float = 13.0) -> List[ModulesNotificationDispatcherMasteryFloorRecord]:
        """Return MasteryFloor records in notification_dispatcher where avg_dwell_min_nodi >= threshold."""
        return [r for r in self._mod_nodi_master_registry.values() if r.avg_dwell_min_nodi >= min_avg_dwell_min]

    def export_mastery_floor_snapshot_nodi(self) -> str:
        """Serialize MasteryFloor notification_dispatcher registry state as JSON snapshot."""
        mod_nodi_master_rows = [
            {
                "id": r.mastery_floor_id,
                "stage": r.modules_nodi_stage,
                "avg_dwell_min": r.avg_dwell_min_nodi,
                "score": r.compute_mastery_floor_score_nodi(),
            }
            for r in self._mod_nodi_master_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "notification_dispatcher", "entity": "MasteryFloor", "rows": mod_nodi_master_rows}, indent=2)

@dataclass
class ModulesNotificationDispatcherSequenceOrderRecord:
    """Alert & Notification Dispatcher record for SequenceOrder in Modules (MOD)."""
    sequence_order_id: str
    modules_nodi_stage: str = "COMPLETED"
    mastery_bar_nodi: float = 20.3
    mod_nodi_sequen_tags: List[str] = field(default_factory=lambda: ["MOD", "nodi", "sequence_order"])
    mod_nodi_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequence_order_score_nodi(self, weight: float = 1.69) -> float:
        """Evaluate nodi weighted mastery_bar score for SequenceOrder."""
        mod_nodi_sequen_raw = (self.mastery_bar_nodi * weight) + 3.3
        mod_nodi_sequen_clamped = max(17.0, min(195.0, mod_nodi_sequen_raw))
        return round(mod_nodi_sequen_clamped, 4)

    def validate_sequence_order_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SequenceOrder notification_dispatcher invariants and mastery_bar bounds [17.0, 195.0]."""
        mod_nodi_sequen_issues: List[str] = []
        if not self.sequence_order_id:
            mod_nodi_sequen_issues.append("MOD-nodi-04: missing sequence_order_id")
        if self.mastery_bar_nodi < 17.0 or self.mastery_bar_nodi > 195.0:
            mod_nodi_sequen_issues.append(f"MOD-nodi-04: mastery_bar={self.mastery_bar_nodi} outside [17.0, 195.0]")
        if self.modules_nodi_stage not in MOD_NOTIFICATION_DISPATCHER_STATES:
            mod_nodi_sequen_issues.append(f"MOD-nodi-04: invalid stage {self.modules_nodi_stage}")
        return len(mod_nodi_sequen_issues) == 0, mod_nodi_sequen_issues


class ModulesNotificationDispatcherSequenceOrderProcessor:
    """Alert & Notification Dispatcher processor for SequenceOrder within Modules (MOD)."""

    MOD_SEQUENCE_ORDER_LIMIT = 195
    MOD_SEQUENCE_ORDER_FACTOR = 1.69

    def __init__(self):
        self._mod_nodi_sequen_registry: Dict[str, ModulesNotificationDispatcherSequenceOrderRecord] = {}
        self._mod_nodi_sequen_audit: List[str] = []

    def upsert_sequence_order_nodi(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ModulesNotificationDispatcherSequenceOrderRecord:
        """Create or update SequenceOrder record with mastery_bar in notification_dispatcher."""
        mod_nodi_sequen_rec = ModulesNotificationDispatcherSequenceOrderRecord(
            sequence_order_id=rec_id,
            modules_nodi_stage=stage,
            mastery_bar_nodi=float(value),
        )
        self._mod_nodi_sequen_registry[rec_id] = mod_nodi_sequen_rec
        self._mod_nodi_sequen_audit.append(f"MOD:nodi:SequenceOrder:{rec_id}={value:.2f}")
        return mod_nodi_sequen_rec

    def evaluate_sequence_order_cohort(self, mod_nodi_sequen_samples: List[float]) -> Dict[str, Any]:
        """Compute SequenceOrder cohort dispersion and z-score outlier count."""
        if not mod_nodi_sequen_samples:
            return {"entity": "SequenceOrder", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        mod_nodi_sequen_scaled = [round((v * self.MOD_SEQUENCE_ORDER_FACTOR) + 3.3, 4) for v in mod_nodi_sequen_samples]
        mod_nodi_sequen_n = len(mod_nodi_sequen_scaled)
        mod_nodi_sequen_mean = sum(mod_nodi_sequen_scaled) / float(mod_nodi_sequen_n)
        mod_nodi_sequen_var = sum((x - mod_nodi_sequen_mean) ** 2 for x in mod_nodi_sequen_scaled) / float(mod_nodi_sequen_n)
        mod_nodi_sequen_std = math.sqrt(mod_nodi_sequen_var) or 1e-6
        mod_nodi_sequen_outliers = sum(1 for x in mod_nodi_sequen_scaled if abs(x - mod_nodi_sequen_mean) > 2.0 * mod_nodi_sequen_std)
        return {
            "entity": "SequenceOrder",
            "metric": "mastery_bar",
            "count": mod_nodi_sequen_n,
            "mean": round(mod_nodi_sequen_mean, 4),
            "std_dev": round(mod_nodi_sequen_std, 4),
            "outliers": mod_nodi_sequen_outliers,
        }

    def filter_sequence_order_above_nodi(self, min_mastery_bar: float = 27.5) -> List[ModulesNotificationDispatcherSequenceOrderRecord]:
        """Return SequenceOrder records in notification_dispatcher where mastery_bar_nodi >= threshold."""
        return [r for r in self._mod_nodi_sequen_registry.values() if r.mastery_bar_nodi >= min_mastery_bar]

    def export_sequence_order_snapshot_nodi(self) -> str:
        """Serialize SequenceOrder notification_dispatcher registry state as JSON snapshot."""
        mod_nodi_sequen_rows = [
            {
                "id": r.sequence_order_id,
                "stage": r.modules_nodi_stage,
                "mastery_bar": r.mastery_bar_nodi,
                "score": r.compute_sequence_order_score_nodi(),
            }
            for r in self._mod_nodi_sequen_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "notification_dispatcher", "entity": "SequenceOrder", "rows": mod_nodi_sequen_rows}, indent=2)

@dataclass
class ModulesNotificationDispatcherContentGroupRecord:
    """Alert & Notification Dispatcher record for ContentGroup in Modules (MOD)."""
    content_group_id: str
    modules_nodi_stage: str = "LOCKED"
    unlock_pct_nodi: float = 4.5
    mod_nodi_conten_tags: List[str] = field(default_factory=lambda: ["MOD", "nodi", "content_group"])
    mod_nodi_conten_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_content_group_score_nodi(self, weight: float = 1.01) -> float:
        """Evaluate nodi weighted unlock_pct score for ContentGroup."""
        mod_nodi_conten_raw = (self.unlock_pct_nodi * weight) + 1.5
        mod_nodi_conten_clamped = max(3.0, min(74.0, mod_nodi_conten_raw))
        return round(mod_nodi_conten_clamped, 4)

    def validate_content_group_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ContentGroup notification_dispatcher invariants and unlock_pct bounds [3.0, 74.0]."""
        mod_nodi_conten_issues: List[str] = []
        if not self.content_group_id:
            mod_nodi_conten_issues.append("MOD-nodi-05: missing content_group_id")
        if self.unlock_pct_nodi < 3.0 or self.unlock_pct_nodi > 74.0:
            mod_nodi_conten_issues.append(f"MOD-nodi-05: unlock_pct={self.unlock_pct_nodi} outside [3.0, 74.0]")
        if self.modules_nodi_stage not in MOD_NOTIFICATION_DISPATCHER_STATES:
            mod_nodi_conten_issues.append(f"MOD-nodi-05: invalid stage {self.modules_nodi_stage}")
        return len(mod_nodi_conten_issues) == 0, mod_nodi_conten_issues


class ModulesNotificationDispatcherContentGroupProcessor:
    """Alert & Notification Dispatcher processor for ContentGroup within Modules (MOD)."""

    MOD_CONTENT_GROUP_LIMIT = 74
    MOD_CONTENT_GROUP_FACTOR = 1.01

    def __init__(self):
        self._mod_nodi_conten_registry: Dict[str, ModulesNotificationDispatcherContentGroupRecord] = {}
        self._mod_nodi_conten_audit: List[str] = []

    def upsert_content_group_nodi(self, rec_id: str, value: float, stage: str = "LOCKED") -> ModulesNotificationDispatcherContentGroupRecord:
        """Create or update ContentGroup record with unlock_pct in notification_dispatcher."""
        mod_nodi_conten_rec = ModulesNotificationDispatcherContentGroupRecord(
            content_group_id=rec_id,
            modules_nodi_stage=stage,
            unlock_pct_nodi=float(value),
        )
        self._mod_nodi_conten_registry[rec_id] = mod_nodi_conten_rec
        self._mod_nodi_conten_audit.append(f"MOD:nodi:ContentGroup:{rec_id}={value:.2f}")
        return mod_nodi_conten_rec

    def smooth_content_group_series(self, mod_nodi_conten_series: List[float], alpha: float = 0.17) -> Dict[str, Any]:
        """Apply exponential smoothing over ContentGroup unlock_pct time series."""
        if not mod_nodi_conten_series:
            return {"entity": "ContentGroup", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        mod_nodi_conten_ema = mod_nodi_conten_series[0] * self.MOD_CONTENT_GROUP_FACTOR
        mod_nodi_conten_prev = mod_nodi_conten_ema
        for mod_nodi_conten_pt in mod_nodi_conten_series[1:]:
            mod_nodi_conten_prev = mod_nodi_conten_ema
            mod_nodi_conten_adj = (mod_nodi_conten_pt * self.MOD_CONTENT_GROUP_FACTOR) + 1.5
            mod_nodi_conten_ema = (alpha * mod_nodi_conten_adj) + ((1.0 - alpha) * mod_nodi_conten_ema)
        return {
            "entity": "ContentGroup",
            "metric": "unlock_pct",
            "ema": round(mod_nodi_conten_ema, 4),
            "slope": round(mod_nodi_conten_ema - mod_nodi_conten_prev, 4),
        }

    def filter_content_group_above_nodi(self, min_unlock_pct: float = 17.0) -> List[ModulesNotificationDispatcherContentGroupRecord]:
        """Return ContentGroup records in notification_dispatcher where unlock_pct_nodi >= threshold."""
        return [r for r in self._mod_nodi_conten_registry.values() if r.unlock_pct_nodi >= min_unlock_pct]

    def export_content_group_snapshot_nodi(self) -> str:
        """Serialize ContentGroup notification_dispatcher registry state as JSON snapshot."""
        mod_nodi_conten_rows = [
            {
                "id": r.content_group_id,
                "stage": r.modules_nodi_stage,
                "unlock_pct": r.unlock_pct_nodi,
                "score": r.compute_content_group_score_nodi(),
            }
            for r in self._mod_nodi_conten_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "notification_dispatcher", "entity": "ContentGroup", "rows": mod_nodi_conten_rows}, indent=2)

@dataclass
class ModulesNotificationDispatcherRollupMetricRecord:
    """Alert & Notification Dispatcher record for RollupMetric in Modules (MOD)."""
    rollup_metric_id: str
    modules_nodi_stage: str = "UNLOCKED"
    item_count_nodi: float = 18.4
    mod_nodi_rollup_tags: List[str] = field(default_factory=lambda: ["MOD", "nodi", "rollup_metric"])
    mod_nodi_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_metric_score_nodi(self, weight: float = 1.18) -> float:
        """Evaluate nodi weighted item_count score for RollupMetric."""
        mod_nodi_rollup_raw = (self.item_count_nodi * weight) + 4.4
        mod_nodi_rollup_clamped = max(14.0, min(103.0, mod_nodi_rollup_raw))
        return round(mod_nodi_rollup_clamped, 4)

    def validate_rollup_metric_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RollupMetric notification_dispatcher invariants and item_count bounds [14.0, 103.0]."""
        mod_nodi_rollup_issues: List[str] = []
        if not self.rollup_metric_id:
            mod_nodi_rollup_issues.append("MOD-nodi-06: missing rollup_metric_id")
        if self.item_count_nodi < 14.0 or self.item_count_nodi > 103.0:
            mod_nodi_rollup_issues.append(f"MOD-nodi-06: item_count={self.item_count_nodi} outside [14.0, 103.0]")
        if self.modules_nodi_stage not in MOD_NOTIFICATION_DISPATCHER_STATES:
            mod_nodi_rollup_issues.append(f"MOD-nodi-06: invalid stage {self.modules_nodi_stage}")
        return len(mod_nodi_rollup_issues) == 0, mod_nodi_rollup_issues


class ModulesNotificationDispatcherRollupMetricProcessor:
    """Alert & Notification Dispatcher processor for RollupMetric within Modules (MOD)."""

    MOD_ROLLUP_METRIC_LIMIT = 103
    MOD_ROLLUP_METRIC_FACTOR = 1.18

    def __init__(self):
        self._mod_nodi_rollup_registry: Dict[str, ModulesNotificationDispatcherRollupMetricRecord] = {}
        self._mod_nodi_rollup_audit: List[str] = []

    def upsert_rollup_metric_nodi(self, rec_id: str, value: float, stage: str = "UNLOCKED") -> ModulesNotificationDispatcherRollupMetricRecord:
        """Create or update RollupMetric record with item_count in notification_dispatcher."""
        mod_nodi_rollup_rec = ModulesNotificationDispatcherRollupMetricRecord(
            rollup_metric_id=rec_id,
            modules_nodi_stage=stage,
            item_count_nodi=float(value),
        )
        self._mod_nodi_rollup_registry[rec_id] = mod_nodi_rollup_rec
        self._mod_nodi_rollup_audit.append(f"MOD:nodi:RollupMetric:{rec_id}={value:.2f}")
        return mod_nodi_rollup_rec

    def quantiles_rollup_metric_band(self, mod_nodi_rollup_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RollupMetric item_count."""
        if not mod_nodi_rollup_values:
            return {"entity": "RollupMetric", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mod_nodi_rollup_sorted = sorted(round(v * self.MOD_ROLLUP_METRIC_FACTOR + 4.4, 4) for v in mod_nodi_rollup_values)
        mod_nodi_rollup_k = len(mod_nodi_rollup_sorted) - 1
        mod_nodi_rollup_p25 = mod_nodi_rollup_sorted[int(0.25 * mod_nodi_rollup_k)]
        mod_nodi_rollup_p50 = mod_nodi_rollup_sorted[int(0.50 * mod_nodi_rollup_k)]
        mod_nodi_rollup_p90 = mod_nodi_rollup_sorted[int(0.90 * mod_nodi_rollup_k)]
        return {
            "entity": "RollupMetric",
            "metric": "item_count",
            "p25": mod_nodi_rollup_p25,
            "p50": mod_nodi_rollup_p50,
            "p90": mod_nodi_rollup_p90,
        }

    def filter_rollup_metric_above_nodi(self, min_item_count: float = 31.5) -> List[ModulesNotificationDispatcherRollupMetricRecord]:
        """Return RollupMetric records in notification_dispatcher where item_count_nodi >= threshold."""
        return [r for r in self._mod_nodi_rollup_registry.values() if r.item_count_nodi >= min_item_count]

    def export_rollup_metric_snapshot_nodi(self) -> str:
        """Serialize RollupMetric notification_dispatcher registry state as JSON snapshot."""
        mod_nodi_rollup_rows = [
            {
                "id": r.rollup_metric_id,
                "stage": r.modules_nodi_stage,
                "item_count": r.item_count_nodi,
                "score": r.compute_rollup_metric_score_nodi(),
            }
            for r in self._mod_nodi_rollup_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "notification_dispatcher", "entity": "RollupMetric", "rows": mod_nodi_rollup_rows}, indent=2)
