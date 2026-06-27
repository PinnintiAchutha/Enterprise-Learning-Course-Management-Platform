"""Enterprise LMS Modules: Domain Event Bus Subscriber.

Domain Code: MOD | Module: modules.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for UnitHeader, UnlockRule, and MasteryFloor.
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

MOD_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.0"
MOD_EVENT_BUS_SUBSCRIBER_SEED = 260
MOD_EVENT_BUS_SUBSCRIBER_STATES = ('LOCKED', 'UNLOCKED', 'IN_PROGRESS', 'COMPLETED')
MOD_EVENT_BUS_SUBSCRIBER_METRICS = ('unlock_pct', 'item_count', 'avg_dwell_min', 'mastery_bar')


@dataclass
class ModulesEventBusSubscriberDescriptor:
    """Typed descriptor for Modules UnitHeader (MOD)."""
    modules_uid: str = field(default_factory=lambda: f"MOD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UnitHeader"
    lifecycle_state: str = "LOCKED"
    unlock_pct: float = 0.35
    item_count: float = 2.0
    avg_dwell_min: float = 90.0
    mastery_bar: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["modules", "mod", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mod(self) -> str:
        """Generate deterministic SHA-256 signature for UnitHeader."""
        raw_str = f"{self.modules_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unlock_pct:.4f}|mod_event_bus_subscriber_260"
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

class ModulesEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Modules (MOD)."""

    def __init__(self, capacity: int = 360):
        self.capacity = capacity
        self._modules_event_bus_subscriber_items: Dict[str, ModulesEventBusSubscriberDescriptor] = {}
        self._modules_event_bus_subscriber_events: List[str] = []

    def register_unit_header_mod(self, item: ModulesEventBusSubscriberDescriptor) -> ModulesEventBusSubscriberDescriptor:
        """Register UnitHeader descriptor inside Modules event_bus_subscriber."""
        uid = item.modules_uid
        self._modules_event_bus_subscriber_items[uid] = item
        self._modules_event_bus_subscriber_events.append(f"MOD:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_unlock_rule_mod(self) -> Dict[str, Any]:
        """Summarize unlock_pct and item_count across registered UnlockRule records."""
        items = list(self._modules_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "modules", "archetype": "event_bus_subscriber", "count": 0, "unlock_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "unlock_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "item_count", 0.0) for it in items) / len(items)
        return {
            "domain": "modules",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "unlock_pct_avg": round(avg_m0, 4),
            "item_count_avg": round(avg_m1, 4),
        }

@dataclass
class ModulesEventBusSubscriberUnitHeaderRecord:
    """Domain Event Bus Subscriber record for UnitHeader in Modules (MOD)."""
    unit_header_id: str
    modules_evbusu_stage: str = "LOCKED"
    unlock_pct_evbusu: float = 13.8
    mod_evbusu_unit_h_tags: List[str] = field(default_factory=lambda: ["MOD", "evbusu", "unit_header"])
    mod_evbusu_unit_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_unit_header_score_evbusu(self, weight: float = 1.05) -> float:
        """Evaluate evbusu weighted unlock_pct score for UnitHeader."""
        mod_evbusu_unit_h_raw = (self.unlock_pct_evbusu * weight) + 2.8
        mod_evbusu_unit_h_clamped = max(11.0, min(160.0, mod_evbusu_unit_h_raw))
        return round(mod_evbusu_unit_h_clamped, 4)

    def validate_unit_header_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify UnitHeader event_bus_subscriber invariants and unlock_pct bounds [11.0, 160.0]."""
        mod_evbusu_unit_h_issues: List[str] = []
        if not self.unit_header_id:
            mod_evbusu_unit_h_issues.append("MOD-evbusu-01: missing unit_header_id")
        if self.unlock_pct_evbusu < 11.0 or self.unlock_pct_evbusu > 160.0:
            mod_evbusu_unit_h_issues.append(f"MOD-evbusu-01: unlock_pct={self.unlock_pct_evbusu} outside [11.0, 160.0]")
        if self.modules_evbusu_stage not in MOD_EVENT_BUS_SUBSCRIBER_STATES:
            mod_evbusu_unit_h_issues.append(f"MOD-evbusu-01: invalid stage {self.modules_evbusu_stage}")
        return len(mod_evbusu_unit_h_issues) == 0, mod_evbusu_unit_h_issues


class ModulesEventBusSubscriberUnitHeaderProcessor:
    """Domain Event Bus Subscriber processor for UnitHeader within Modules (MOD)."""

    MOD_UNIT_HEADER_LIMIT = 160
    MOD_UNIT_HEADER_FACTOR = 1.05

    def __init__(self):
        self._mod_evbusu_unit_h_registry: Dict[str, ModulesEventBusSubscriberUnitHeaderRecord] = {}
        self._mod_evbusu_unit_h_audit: List[str] = []

    def upsert_unit_header_evbusu(self, rec_id: str, value: float, stage: str = "LOCKED") -> ModulesEventBusSubscriberUnitHeaderRecord:
        """Create or update UnitHeader record with unlock_pct in event_bus_subscriber."""
        mod_evbusu_unit_h_rec = ModulesEventBusSubscriberUnitHeaderRecord(
            unit_header_id=rec_id,
            modules_evbusu_stage=stage,
            unlock_pct_evbusu=float(value),
        )
        self._mod_evbusu_unit_h_registry[rec_id] = mod_evbusu_unit_h_rec
        self._mod_evbusu_unit_h_audit.append(f"MOD:evbusu:UnitHeader:{rec_id}={value:.2f}")
        return mod_evbusu_unit_h_rec

    def audit_unit_header_drift(self, mod_evbusu_unit_h_obs: List[float]) -> Dict[str, Any]:
        """Evaluate UnitHeader threshold drift and integrity digest."""
        mod_evbusu_unit_h_breaches = [x for x in mod_evbusu_unit_h_obs if x < 11.0 or x > 160.0]
        mod_evbusu_unit_h_digest_src = f"MOD:evbusu:UnitHeader:{len(mod_evbusu_unit_h_obs)}:{len(mod_evbusu_unit_h_breaches)}"
        mod_evbusu_unit_h_digest = hashlib.sha256(mod_evbusu_unit_h_digest_src.encode("utf-8")).hexdigest()[:16]
        mod_evbusu_unit_h_ratio = round(len(mod_evbusu_unit_h_breaches) / float(len(mod_evbusu_unit_h_obs)), 4) if mod_evbusu_unit_h_obs else 0.0
        return {
            "entity": "UnitHeader",
            "total": len(mod_evbusu_unit_h_obs),
            "breaches": len(mod_evbusu_unit_h_breaches),
            "breach_ratio": mod_evbusu_unit_h_ratio,
            "digest": mod_evbusu_unit_h_digest,
        }

    def filter_unit_header_above_evbusu(self, min_unlock_pct: float = 11.0) -> List[ModulesEventBusSubscriberUnitHeaderRecord]:
        """Return UnitHeader records in event_bus_subscriber where unlock_pct_evbusu >= threshold."""
        return [r for r in self._mod_evbusu_unit_h_registry.values() if r.unlock_pct_evbusu >= min_unlock_pct]

    def export_unit_header_snapshot_evbusu(self) -> str:
        """Serialize UnitHeader event_bus_subscriber registry state as JSON snapshot."""
        mod_evbusu_unit_h_rows = [
            {
                "id": r.unit_header_id,
                "stage": r.modules_evbusu_stage,
                "unlock_pct": r.unlock_pct_evbusu,
                "score": r.compute_unit_header_score_evbusu(),
            }
            for r in self._mod_evbusu_unit_h_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "event_bus_subscriber", "entity": "UnitHeader", "rows": mod_evbusu_unit_h_rows}, indent=2)

@dataclass
class ModulesEventBusSubscriberUnlockRuleRecord:
    """Domain Event Bus Subscriber record for UnlockRule in Modules (MOD)."""
    unlock_rule_id: str
    modules_evbusu_stage: str = "UNLOCKED"
    item_count_evbusu: float = 22.6
    mod_evbusu_unlock_tags: List[str] = field(default_factory=lambda: ["MOD", "evbusu", "unlock_rule"])
    mod_evbusu_unlock_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_unlock_rule_score_evbusu(self, weight: float = 1.22) -> float:
        """Evaluate evbusu weighted item_count score for UnlockRule."""
        mod_evbusu_unlock_raw = (self.item_count_evbusu * weight) + 0.6
        mod_evbusu_unlock_clamped = max(22.0, min(189.0, mod_evbusu_unlock_raw))
        return round(mod_evbusu_unlock_clamped, 4)

    def validate_unlock_rule_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify UnlockRule event_bus_subscriber invariants and item_count bounds [22.0, 189.0]."""
        mod_evbusu_unlock_issues: List[str] = []
        if not self.unlock_rule_id:
            mod_evbusu_unlock_issues.append("MOD-evbusu-02: missing unlock_rule_id")
        if self.item_count_evbusu < 22.0 or self.item_count_evbusu > 189.0:
            mod_evbusu_unlock_issues.append(f"MOD-evbusu-02: item_count={self.item_count_evbusu} outside [22.0, 189.0]")
        if self.modules_evbusu_stage not in MOD_EVENT_BUS_SUBSCRIBER_STATES:
            mod_evbusu_unlock_issues.append(f"MOD-evbusu-02: invalid stage {self.modules_evbusu_stage}")
        return len(mod_evbusu_unlock_issues) == 0, mod_evbusu_unlock_issues


class ModulesEventBusSubscriberUnlockRuleProcessor:
    """Domain Event Bus Subscriber processor for UnlockRule within Modules (MOD)."""

    MOD_UNLOCK_RULE_LIMIT = 189
    MOD_UNLOCK_RULE_FACTOR = 1.22

    def __init__(self):
        self._mod_evbusu_unlock_registry: Dict[str, ModulesEventBusSubscriberUnlockRuleRecord] = {}
        self._mod_evbusu_unlock_audit: List[str] = []

    def upsert_unlock_rule_evbusu(self, rec_id: str, value: float, stage: str = "UNLOCKED") -> ModulesEventBusSubscriberUnlockRuleRecord:
        """Create or update UnlockRule record with item_count in event_bus_subscriber."""
        mod_evbusu_unlock_rec = ModulesEventBusSubscriberUnlockRuleRecord(
            unlock_rule_id=rec_id,
            modules_evbusu_stage=stage,
            item_count_evbusu=float(value),
        )
        self._mod_evbusu_unlock_registry[rec_id] = mod_evbusu_unlock_rec
        self._mod_evbusu_unlock_audit.append(f"MOD:evbusu:UnlockRule:{rec_id}={value:.2f}")
        return mod_evbusu_unlock_rec

    def entropy_unlock_rule_buckets(self, mod_evbusu_unlock_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for UnlockRule."""
        if not mod_evbusu_unlock_points:
            return {"entity": "UnlockRule", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        mod_evbusu_unlock_lo, mod_evbusu_unlock_hi = min(mod_evbusu_unlock_points), max(mod_evbusu_unlock_points)
        mod_evbusu_unlock_span = (mod_evbusu_unlock_hi - mod_evbusu_unlock_lo) or 1.0
        mod_evbusu_unlock_hist = [0] * bins
        for mod_evbusu_unlock_p in mod_evbusu_unlock_points:
            mod_evbusu_unlock_bi = min(bins - 1, int(((mod_evbusu_unlock_p - mod_evbusu_unlock_lo) / mod_evbusu_unlock_span) * bins))
            mod_evbusu_unlock_hist[mod_evbusu_unlock_bi] += 1
        mod_evbusu_unlock_tot = float(len(mod_evbusu_unlock_points))
        mod_evbusu_unlock_ent = -sum((c / mod_evbusu_unlock_tot) * math.log2(c / mod_evbusu_unlock_tot) for c in mod_evbusu_unlock_hist if c > 0)
        return {
            "entity": "UnlockRule",
            "bins": mod_evbusu_unlock_hist,
            "entropy": round(mod_evbusu_unlock_ent, 4),
        }

    def filter_unlock_rule_above_evbusu(self, min_item_count: float = 25.5) -> List[ModulesEventBusSubscriberUnlockRuleRecord]:
        """Return UnlockRule records in event_bus_subscriber where item_count_evbusu >= threshold."""
        return [r for r in self._mod_evbusu_unlock_registry.values() if r.item_count_evbusu >= min_item_count]

    def export_unlock_rule_snapshot_evbusu(self) -> str:
        """Serialize UnlockRule event_bus_subscriber registry state as JSON snapshot."""
        mod_evbusu_unlock_rows = [
            {
                "id": r.unlock_rule_id,
                "stage": r.modules_evbusu_stage,
                "item_count": r.item_count_evbusu,
                "score": r.compute_unlock_rule_score_evbusu(),
            }
            for r in self._mod_evbusu_unlock_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "event_bus_subscriber", "entity": "UnlockRule", "rows": mod_evbusu_unlock_rows}, indent=2)

@dataclass
class ModulesEventBusSubscriberMasteryFloorRecord:
    """Domain Event Bus Subscriber record for MasteryFloor in Modules (MOD)."""
    mastery_floor_id: str
    modules_evbusu_stage: str = "IN_PROGRESS"
    avg_dwell_min_evbusu: float = 11.1
    mod_evbusu_master_tags: List[str] = field(default_factory=lambda: ["MOD", "evbusu", "mastery_floor"])
    mod_evbusu_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_floor_score_evbusu(self, weight: float = 1.39) -> float:
        """Evaluate evbusu weighted avg_dwell_min score for MasteryFloor."""
        mod_evbusu_master_raw = (self.avg_dwell_min_evbusu * weight) + 3.1
        mod_evbusu_master_clamped = max(8.0, min(68.0, mod_evbusu_master_raw))
        return round(mod_evbusu_master_clamped, 4)

    def validate_mastery_floor_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify MasteryFloor event_bus_subscriber invariants and avg_dwell_min bounds [8.0, 68.0]."""
        mod_evbusu_master_issues: List[str] = []
        if not self.mastery_floor_id:
            mod_evbusu_master_issues.append("MOD-evbusu-03: missing mastery_floor_id")
        if self.avg_dwell_min_evbusu < 8.0 or self.avg_dwell_min_evbusu > 68.0:
            mod_evbusu_master_issues.append(f"MOD-evbusu-03: avg_dwell_min={self.avg_dwell_min_evbusu} outside [8.0, 68.0]")
        if self.modules_evbusu_stage not in MOD_EVENT_BUS_SUBSCRIBER_STATES:
            mod_evbusu_master_issues.append(f"MOD-evbusu-03: invalid stage {self.modules_evbusu_stage}")
        return len(mod_evbusu_master_issues) == 0, mod_evbusu_master_issues


class ModulesEventBusSubscriberMasteryFloorProcessor:
    """Domain Event Bus Subscriber processor for MasteryFloor within Modules (MOD)."""

    MOD_MASTERY_FLOOR_LIMIT = 68
    MOD_MASTERY_FLOOR_FACTOR = 1.39

    def __init__(self):
        self._mod_evbusu_master_registry: Dict[str, ModulesEventBusSubscriberMasteryFloorRecord] = {}
        self._mod_evbusu_master_audit: List[str] = []

    def upsert_mastery_floor_evbusu(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ModulesEventBusSubscriberMasteryFloorRecord:
        """Create or update MasteryFloor record with avg_dwell_min in event_bus_subscriber."""
        mod_evbusu_master_rec = ModulesEventBusSubscriberMasteryFloorRecord(
            mastery_floor_id=rec_id,
            modules_evbusu_stage=stage,
            avg_dwell_min_evbusu=float(value),
        )
        self._mod_evbusu_master_registry[rec_id] = mod_evbusu_master_rec
        self._mod_evbusu_master_audit.append(f"MOD:evbusu:MasteryFloor:{rec_id}={value:.2f}")
        return mod_evbusu_master_rec

    def evaluate_mastery_floor_cohort(self, mod_evbusu_master_samples: List[float]) -> Dict[str, Any]:
        """Compute MasteryFloor cohort dispersion and z-score outlier count."""
        if not mod_evbusu_master_samples:
            return {"entity": "MasteryFloor", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        mod_evbusu_master_scaled = [round((v * self.MOD_MASTERY_FLOOR_FACTOR) + 3.1, 4) for v in mod_evbusu_master_samples]
        mod_evbusu_master_n = len(mod_evbusu_master_scaled)
        mod_evbusu_master_mean = sum(mod_evbusu_master_scaled) / float(mod_evbusu_master_n)
        mod_evbusu_master_var = sum((x - mod_evbusu_master_mean) ** 2 for x in mod_evbusu_master_scaled) / float(mod_evbusu_master_n)
        mod_evbusu_master_std = math.sqrt(mod_evbusu_master_var) or 1e-6
        mod_evbusu_master_outliers = sum(1 for x in mod_evbusu_master_scaled if abs(x - mod_evbusu_master_mean) > 2.0 * mod_evbusu_master_std)
        return {
            "entity": "MasteryFloor",
            "metric": "avg_dwell_min",
            "count": mod_evbusu_master_n,
            "mean": round(mod_evbusu_master_mean, 4),
            "std_dev": round(mod_evbusu_master_std, 4),
            "outliers": mod_evbusu_master_outliers,
        }

    def filter_mastery_floor_above_evbusu(self, min_avg_dwell_min: float = 15.0) -> List[ModulesEventBusSubscriberMasteryFloorRecord]:
        """Return MasteryFloor records in event_bus_subscriber where avg_dwell_min_evbusu >= threshold."""
        return [r for r in self._mod_evbusu_master_registry.values() if r.avg_dwell_min_evbusu >= min_avg_dwell_min]

    def export_mastery_floor_snapshot_evbusu(self) -> str:
        """Serialize MasteryFloor event_bus_subscriber registry state as JSON snapshot."""
        mod_evbusu_master_rows = [
            {
                "id": r.mastery_floor_id,
                "stage": r.modules_evbusu_stage,
                "avg_dwell_min": r.avg_dwell_min_evbusu,
                "score": r.compute_mastery_floor_score_evbusu(),
            }
            for r in self._mod_evbusu_master_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "event_bus_subscriber", "entity": "MasteryFloor", "rows": mod_evbusu_master_rows}, indent=2)

@dataclass
class ModulesEventBusSubscriberSequenceOrderRecord:
    """Domain Event Bus Subscriber record for SequenceOrder in Modules (MOD)."""
    sequence_order_id: str
    modules_evbusu_stage: str = "COMPLETED"
    mastery_bar_evbusu: float = 19.9
    mod_evbusu_sequen_tags: List[str] = field(default_factory=lambda: ["MOD", "evbusu", "sequence_order"])
    mod_evbusu_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequence_order_score_evbusu(self, weight: float = 1.56) -> float:
        """Evaluate evbusu weighted mastery_bar score for SequenceOrder."""
        mod_evbusu_sequen_raw = (self.mastery_bar_evbusu * weight) + 0.9
        mod_evbusu_sequen_clamped = max(19.0, min(97.0, mod_evbusu_sequen_raw))
        return round(mod_evbusu_sequen_clamped, 4)

    def validate_sequence_order_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SequenceOrder event_bus_subscriber invariants and mastery_bar bounds [19.0, 97.0]."""
        mod_evbusu_sequen_issues: List[str] = []
        if not self.sequence_order_id:
            mod_evbusu_sequen_issues.append("MOD-evbusu-04: missing sequence_order_id")
        if self.mastery_bar_evbusu < 19.0 or self.mastery_bar_evbusu > 97.0:
            mod_evbusu_sequen_issues.append(f"MOD-evbusu-04: mastery_bar={self.mastery_bar_evbusu} outside [19.0, 97.0]")
        if self.modules_evbusu_stage not in MOD_EVENT_BUS_SUBSCRIBER_STATES:
            mod_evbusu_sequen_issues.append(f"MOD-evbusu-04: invalid stage {self.modules_evbusu_stage}")
        return len(mod_evbusu_sequen_issues) == 0, mod_evbusu_sequen_issues


class ModulesEventBusSubscriberSequenceOrderProcessor:
    """Domain Event Bus Subscriber processor for SequenceOrder within Modules (MOD)."""

    MOD_SEQUENCE_ORDER_LIMIT = 97
    MOD_SEQUENCE_ORDER_FACTOR = 1.56

    def __init__(self):
        self._mod_evbusu_sequen_registry: Dict[str, ModulesEventBusSubscriberSequenceOrderRecord] = {}
        self._mod_evbusu_sequen_audit: List[str] = []

    def upsert_sequence_order_evbusu(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ModulesEventBusSubscriberSequenceOrderRecord:
        """Create or update SequenceOrder record with mastery_bar in event_bus_subscriber."""
        mod_evbusu_sequen_rec = ModulesEventBusSubscriberSequenceOrderRecord(
            sequence_order_id=rec_id,
            modules_evbusu_stage=stage,
            mastery_bar_evbusu=float(value),
        )
        self._mod_evbusu_sequen_registry[rec_id] = mod_evbusu_sequen_rec
        self._mod_evbusu_sequen_audit.append(f"MOD:evbusu:SequenceOrder:{rec_id}={value:.2f}")
        return mod_evbusu_sequen_rec

    def smooth_sequence_order_series(self, mod_evbusu_sequen_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over SequenceOrder mastery_bar time series."""
        if not mod_evbusu_sequen_series:
            return {"entity": "SequenceOrder", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        mod_evbusu_sequen_ema = mod_evbusu_sequen_series[0] * self.MOD_SEQUENCE_ORDER_FACTOR
        mod_evbusu_sequen_prev = mod_evbusu_sequen_ema
        for mod_evbusu_sequen_pt in mod_evbusu_sequen_series[1:]:
            mod_evbusu_sequen_prev = mod_evbusu_sequen_ema
            mod_evbusu_sequen_adj = (mod_evbusu_sequen_pt * self.MOD_SEQUENCE_ORDER_FACTOR) + 0.9
            mod_evbusu_sequen_ema = (alpha * mod_evbusu_sequen_adj) + ((1.0 - alpha) * mod_evbusu_sequen_ema)
        return {
            "entity": "SequenceOrder",
            "metric": "mastery_bar",
            "ema": round(mod_evbusu_sequen_ema, 4),
            "slope": round(mod_evbusu_sequen_ema - mod_evbusu_sequen_prev, 4),
        }

    def filter_sequence_order_above_evbusu(self, min_mastery_bar: float = 29.5) -> List[ModulesEventBusSubscriberSequenceOrderRecord]:
        """Return SequenceOrder records in event_bus_subscriber where mastery_bar_evbusu >= threshold."""
        return [r for r in self._mod_evbusu_sequen_registry.values() if r.mastery_bar_evbusu >= min_mastery_bar]

    def export_sequence_order_snapshot_evbusu(self) -> str:
        """Serialize SequenceOrder event_bus_subscriber registry state as JSON snapshot."""
        mod_evbusu_sequen_rows = [
            {
                "id": r.sequence_order_id,
                "stage": r.modules_evbusu_stage,
                "mastery_bar": r.mastery_bar_evbusu,
                "score": r.compute_sequence_order_score_evbusu(),
            }
            for r in self._mod_evbusu_sequen_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "event_bus_subscriber", "entity": "SequenceOrder", "rows": mod_evbusu_sequen_rows}, indent=2)

@dataclass
class ModulesEventBusSubscriberContentGroupRecord:
    """Domain Event Bus Subscriber record for ContentGroup in Modules (MOD)."""
    content_group_id: str
    modules_evbusu_stage: str = "LOCKED"
    unlock_pct_evbusu: float = 8.4
    mod_evbusu_conten_tags: List[str] = field(default_factory=lambda: ["MOD", "evbusu", "content_group"])
    mod_evbusu_conten_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_content_group_score_evbusu(self, weight: float = 1.73) -> float:
        """Evaluate evbusu weighted unlock_pct score for ContentGroup."""
        mod_evbusu_conten_raw = (self.unlock_pct_evbusu * weight) + 3.4
        mod_evbusu_conten_clamped = max(5.0, min(126.0, mod_evbusu_conten_raw))
        return round(mod_evbusu_conten_clamped, 4)

    def validate_content_group_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ContentGroup event_bus_subscriber invariants and unlock_pct bounds [5.0, 126.0]."""
        mod_evbusu_conten_issues: List[str] = []
        if not self.content_group_id:
            mod_evbusu_conten_issues.append("MOD-evbusu-05: missing content_group_id")
        if self.unlock_pct_evbusu < 5.0 or self.unlock_pct_evbusu > 126.0:
            mod_evbusu_conten_issues.append(f"MOD-evbusu-05: unlock_pct={self.unlock_pct_evbusu} outside [5.0, 126.0]")
        if self.modules_evbusu_stage not in MOD_EVENT_BUS_SUBSCRIBER_STATES:
            mod_evbusu_conten_issues.append(f"MOD-evbusu-05: invalid stage {self.modules_evbusu_stage}")
        return len(mod_evbusu_conten_issues) == 0, mod_evbusu_conten_issues


class ModulesEventBusSubscriberContentGroupProcessor:
    """Domain Event Bus Subscriber processor for ContentGroup within Modules (MOD)."""

    MOD_CONTENT_GROUP_LIMIT = 126
    MOD_CONTENT_GROUP_FACTOR = 1.73

    def __init__(self):
        self._mod_evbusu_conten_registry: Dict[str, ModulesEventBusSubscriberContentGroupRecord] = {}
        self._mod_evbusu_conten_audit: List[str] = []

    def upsert_content_group_evbusu(self, rec_id: str, value: float, stage: str = "LOCKED") -> ModulesEventBusSubscriberContentGroupRecord:
        """Create or update ContentGroup record with unlock_pct in event_bus_subscriber."""
        mod_evbusu_conten_rec = ModulesEventBusSubscriberContentGroupRecord(
            content_group_id=rec_id,
            modules_evbusu_stage=stage,
            unlock_pct_evbusu=float(value),
        )
        self._mod_evbusu_conten_registry[rec_id] = mod_evbusu_conten_rec
        self._mod_evbusu_conten_audit.append(f"MOD:evbusu:ContentGroup:{rec_id}={value:.2f}")
        return mod_evbusu_conten_rec

    def quantiles_content_group_band(self, mod_evbusu_conten_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ContentGroup unlock_pct."""
        if not mod_evbusu_conten_values:
            return {"entity": "ContentGroup", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mod_evbusu_conten_sorted = sorted(round(v * self.MOD_CONTENT_GROUP_FACTOR + 3.4, 4) for v in mod_evbusu_conten_values)
        mod_evbusu_conten_k = len(mod_evbusu_conten_sorted) - 1
        mod_evbusu_conten_p25 = mod_evbusu_conten_sorted[int(0.25 * mod_evbusu_conten_k)]
        mod_evbusu_conten_p50 = mod_evbusu_conten_sorted[int(0.50 * mod_evbusu_conten_k)]
        mod_evbusu_conten_p90 = mod_evbusu_conten_sorted[int(0.90 * mod_evbusu_conten_k)]
        return {
            "entity": "ContentGroup",
            "metric": "unlock_pct",
            "p25": mod_evbusu_conten_p25,
            "p50": mod_evbusu_conten_p50,
            "p90": mod_evbusu_conten_p90,
        }

    def filter_content_group_above_evbusu(self, min_unlock_pct: float = 19.0) -> List[ModulesEventBusSubscriberContentGroupRecord]:
        """Return ContentGroup records in event_bus_subscriber where unlock_pct_evbusu >= threshold."""
        return [r for r in self._mod_evbusu_conten_registry.values() if r.unlock_pct_evbusu >= min_unlock_pct]

    def export_content_group_snapshot_evbusu(self) -> str:
        """Serialize ContentGroup event_bus_subscriber registry state as JSON snapshot."""
        mod_evbusu_conten_rows = [
            {
                "id": r.content_group_id,
                "stage": r.modules_evbusu_stage,
                "unlock_pct": r.unlock_pct_evbusu,
                "score": r.compute_content_group_score_evbusu(),
            }
            for r in self._mod_evbusu_conten_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "event_bus_subscriber", "entity": "ContentGroup", "rows": mod_evbusu_conten_rows}, indent=2)

@dataclass
class ModulesEventBusSubscriberRollupMetricRecord:
    """Domain Event Bus Subscriber record for RollupMetric in Modules (MOD)."""
    rollup_metric_id: str
    modules_evbusu_stage: str = "UNLOCKED"
    item_count_evbusu: float = 17.2
    mod_evbusu_rollup_tags: List[str] = field(default_factory=lambda: ["MOD", "evbusu", "rollup_metric"])
    mod_evbusu_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_metric_score_evbusu(self, weight: float = 1.05) -> float:
        """Evaluate evbusu weighted item_count score for RollupMetric."""
        mod_evbusu_rollup_raw = (self.item_count_evbusu * weight) + 1.2
        mod_evbusu_rollup_clamped = max(16.0, min(155.0, mod_evbusu_rollup_raw))
        return round(mod_evbusu_rollup_clamped, 4)

    def validate_rollup_metric_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RollupMetric event_bus_subscriber invariants and item_count bounds [16.0, 155.0]."""
        mod_evbusu_rollup_issues: List[str] = []
        if not self.rollup_metric_id:
            mod_evbusu_rollup_issues.append("MOD-evbusu-06: missing rollup_metric_id")
        if self.item_count_evbusu < 16.0 or self.item_count_evbusu > 155.0:
            mod_evbusu_rollup_issues.append(f"MOD-evbusu-06: item_count={self.item_count_evbusu} outside [16.0, 155.0]")
        if self.modules_evbusu_stage not in MOD_EVENT_BUS_SUBSCRIBER_STATES:
            mod_evbusu_rollup_issues.append(f"MOD-evbusu-06: invalid stage {self.modules_evbusu_stage}")
        return len(mod_evbusu_rollup_issues) == 0, mod_evbusu_rollup_issues


class ModulesEventBusSubscriberRollupMetricProcessor:
    """Domain Event Bus Subscriber processor for RollupMetric within Modules (MOD)."""

    MOD_ROLLUP_METRIC_LIMIT = 155
    MOD_ROLLUP_METRIC_FACTOR = 1.05

    def __init__(self):
        self._mod_evbusu_rollup_registry: Dict[str, ModulesEventBusSubscriberRollupMetricRecord] = {}
        self._mod_evbusu_rollup_audit: List[str] = []

    def upsert_rollup_metric_evbusu(self, rec_id: str, value: float, stage: str = "UNLOCKED") -> ModulesEventBusSubscriberRollupMetricRecord:
        """Create or update RollupMetric record with item_count in event_bus_subscriber."""
        mod_evbusu_rollup_rec = ModulesEventBusSubscriberRollupMetricRecord(
            rollup_metric_id=rec_id,
            modules_evbusu_stage=stage,
            item_count_evbusu=float(value),
        )
        self._mod_evbusu_rollup_registry[rec_id] = mod_evbusu_rollup_rec
        self._mod_evbusu_rollup_audit.append(f"MOD:evbusu:RollupMetric:{rec_id}={value:.2f}")
        return mod_evbusu_rollup_rec

    def audit_rollup_metric_drift(self, mod_evbusu_rollup_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RollupMetric threshold drift and integrity digest."""
        mod_evbusu_rollup_breaches = [x for x in mod_evbusu_rollup_obs if x < 16.0 or x > 155.0]
        mod_evbusu_rollup_digest_src = f"MOD:evbusu:RollupMetric:{len(mod_evbusu_rollup_obs)}:{len(mod_evbusu_rollup_breaches)}"
        mod_evbusu_rollup_digest = hashlib.sha256(mod_evbusu_rollup_digest_src.encode("utf-8")).hexdigest()[:16]
        mod_evbusu_rollup_ratio = round(len(mod_evbusu_rollup_breaches) / float(len(mod_evbusu_rollup_obs)), 4) if mod_evbusu_rollup_obs else 0.0
        return {
            "entity": "RollupMetric",
            "total": len(mod_evbusu_rollup_obs),
            "breaches": len(mod_evbusu_rollup_breaches),
            "breach_ratio": mod_evbusu_rollup_ratio,
            "digest": mod_evbusu_rollup_digest,
        }

    def filter_rollup_metric_above_evbusu(self, min_item_count: float = 33.5) -> List[ModulesEventBusSubscriberRollupMetricRecord]:
        """Return RollupMetric records in event_bus_subscriber where item_count_evbusu >= threshold."""
        return [r for r in self._mod_evbusu_rollup_registry.values() if r.item_count_evbusu >= min_item_count]

    def export_rollup_metric_snapshot_evbusu(self) -> str:
        """Serialize RollupMetric event_bus_subscriber registry state as JSON snapshot."""
        mod_evbusu_rollup_rows = [
            {
                "id": r.rollup_metric_id,
                "stage": r.modules_evbusu_stage,
                "item_count": r.item_count_evbusu,
                "score": r.compute_rollup_metric_score_evbusu(),
            }
            for r in self._mod_evbusu_rollup_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "event_bus_subscriber", "entity": "RollupMetric", "rows": mod_evbusu_rollup_rows}, indent=2)
