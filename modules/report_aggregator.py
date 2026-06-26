"""Enterprise LMS Modules: Analytical Report Aggregator.

Domain Code: MOD | Module: modules.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for UnitHeader, UnlockRule, and MasteryFloor.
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

MOD_REPORT_AGGREGATOR_VERSION = "2.6.1"
MOD_REPORT_AGGREGATOR_SEED = 281
MOD_REPORT_AGGREGATOR_STATES = ('LOCKED', 'UNLOCKED', 'IN_PROGRESS', 'COMPLETED')
MOD_REPORT_AGGREGATOR_METRICS = ('unlock_pct', 'item_count', 'avg_dwell_min', 'mastery_bar')


@dataclass
class ModulesReportAggregatorDescriptor:
    """Typed descriptor for Modules UnitHeader (MOD)."""
    modules_uid: str = field(default_factory=lambda: f"MOD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UnitHeader"
    lifecycle_state: str = "LOCKED"
    unlock_pct: float = 0.56
    item_count: float = 1.55
    avg_dwell_min: float = 21.0
    mastery_bar: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["modules", "mod", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mod(self) -> str:
        """Generate deterministic SHA-256 signature for UnitHeader."""
        raw_str = f"{self.modules_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unlock_pct:.4f}|mod_report_aggregator_281"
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

class ModulesReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Modules (MOD)."""

    def __init__(self, capacity: int = 381):
        self.capacity = capacity
        self._modules_report_aggregator_items: Dict[str, ModulesReportAggregatorDescriptor] = {}
        self._modules_report_aggregator_events: List[str] = []

    def register_unit_header_mod(self, item: ModulesReportAggregatorDescriptor) -> ModulesReportAggregatorDescriptor:
        """Register UnitHeader descriptor inside Modules report_aggregator."""
        uid = item.modules_uid
        self._modules_report_aggregator_items[uid] = item
        self._modules_report_aggregator_events.append(f"MOD:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_unlock_rule_mod(self) -> Dict[str, Any]:
        """Summarize unlock_pct and item_count across registered UnlockRule records."""
        items = list(self._modules_report_aggregator_items.values())
        if not items:
            return {"domain": "modules", "archetype": "report_aggregator", "count": 0, "unlock_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "unlock_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "item_count", 0.0) for it in items) / len(items)
        return {
            "domain": "modules",
            "archetype": "report_aggregator",
            "count": len(items),
            "unlock_pct_avg": round(avg_m0, 4),
            "item_count_avg": round(avg_m1, 4),
        }

@dataclass
class ModulesReportAggregatorUnitHeaderRecord:
    """Analytical Report Aggregator record for UnitHeader in Modules (MOD)."""
    unit_header_id: str
    modules_reag_stage: str = "LOCKED"
    unlock_pct_reag: float = 11.4
    mod_reag_unit_h_tags: List[str] = field(default_factory=lambda: ["MOD", "reag", "unit_header"])
    mod_reag_unit_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_unit_header_score_reag(self, weight: float = 1.26) -> float:
        """Evaluate reag weighted unlock_pct score for UnitHeader."""
        mod_reag_unit_h_raw = (self.unlock_pct_reag * weight) + 4.4
        mod_reag_unit_h_clamped = max(7.0, min(181.0, mod_reag_unit_h_raw))
        return round(mod_reag_unit_h_clamped, 4)

    def validate_unit_header_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify UnitHeader report_aggregator invariants and unlock_pct bounds [7.0, 181.0]."""
        mod_reag_unit_h_issues: List[str] = []
        if not self.unit_header_id:
            mod_reag_unit_h_issues.append("MOD-reag-01: missing unit_header_id")
        if self.unlock_pct_reag < 7.0 or self.unlock_pct_reag > 181.0:
            mod_reag_unit_h_issues.append(f"MOD-reag-01: unlock_pct={self.unlock_pct_reag} outside [7.0, 181.0]")
        if self.modules_reag_stage not in MOD_REPORT_AGGREGATOR_STATES:
            mod_reag_unit_h_issues.append(f"MOD-reag-01: invalid stage {self.modules_reag_stage}")
        return len(mod_reag_unit_h_issues) == 0, mod_reag_unit_h_issues


class ModulesReportAggregatorUnitHeaderProcessor:
    """Analytical Report Aggregator processor for UnitHeader within Modules (MOD)."""

    MOD_UNIT_HEADER_LIMIT = 181
    MOD_UNIT_HEADER_FACTOR = 1.26

    def __init__(self):
        self._mod_reag_unit_h_registry: Dict[str, ModulesReportAggregatorUnitHeaderRecord] = {}
        self._mod_reag_unit_h_audit: List[str] = []

    def upsert_unit_header_reag(self, rec_id: str, value: float, stage: str = "LOCKED") -> ModulesReportAggregatorUnitHeaderRecord:
        """Create or update UnitHeader record with unlock_pct in report_aggregator."""
        mod_reag_unit_h_rec = ModulesReportAggregatorUnitHeaderRecord(
            unit_header_id=rec_id,
            modules_reag_stage=stage,
            unlock_pct_reag=float(value),
        )
        self._mod_reag_unit_h_registry[rec_id] = mod_reag_unit_h_rec
        self._mod_reag_unit_h_audit.append(f"MOD:reag:UnitHeader:{rec_id}={value:.2f}")
        return mod_reag_unit_h_rec

    def smooth_unit_header_series(self, mod_reag_unit_h_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over UnitHeader unlock_pct time series."""
        if not mod_reag_unit_h_series:
            return {"entity": "UnitHeader", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        mod_reag_unit_h_ema = mod_reag_unit_h_series[0] * self.MOD_UNIT_HEADER_FACTOR
        mod_reag_unit_h_prev = mod_reag_unit_h_ema
        for mod_reag_unit_h_pt in mod_reag_unit_h_series[1:]:
            mod_reag_unit_h_prev = mod_reag_unit_h_ema
            mod_reag_unit_h_adj = (mod_reag_unit_h_pt * self.MOD_UNIT_HEADER_FACTOR) + 4.4
            mod_reag_unit_h_ema = (alpha * mod_reag_unit_h_adj) + ((1.0 - alpha) * mod_reag_unit_h_ema)
        return {
            "entity": "UnitHeader",
            "metric": "unlock_pct",
            "ema": round(mod_reag_unit_h_ema, 4),
            "slope": round(mod_reag_unit_h_ema - mod_reag_unit_h_prev, 4),
        }

    def filter_unit_header_above_reag(self, min_unlock_pct: float = 7.0) -> List[ModulesReportAggregatorUnitHeaderRecord]:
        """Return UnitHeader records in report_aggregator where unlock_pct_reag >= threshold."""
        return [r for r in self._mod_reag_unit_h_registry.values() if r.unlock_pct_reag >= min_unlock_pct]

    def export_unit_header_snapshot_reag(self) -> str:
        """Serialize UnitHeader report_aggregator registry state as JSON snapshot."""
        mod_reag_unit_h_rows = [
            {
                "id": r.unit_header_id,
                "stage": r.modules_reag_stage,
                "unlock_pct": r.unlock_pct_reag,
                "score": r.compute_unit_header_score_reag(),
            }
            for r in self._mod_reag_unit_h_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "report_aggregator", "entity": "UnitHeader", "rows": mod_reag_unit_h_rows}, indent=2)

@dataclass
class ModulesReportAggregatorUnlockRuleRecord:
    """Analytical Report Aggregator record for UnlockRule in Modules (MOD)."""
    unlock_rule_id: str
    modules_reag_stage: str = "UNLOCKED"
    item_count_reag: float = 22.3
    mod_reag_unlock_tags: List[str] = field(default_factory=lambda: ["MOD", "reag", "unlock_rule"])
    mod_reag_unlock_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_unlock_rule_score_reag(self, weight: float = 1.43) -> float:
        """Evaluate reag weighted item_count score for UnlockRule."""
        mod_reag_unlock_raw = (self.item_count_reag * weight) + 4.3
        mod_reag_unlock_clamped = max(18.0, min(60.0, mod_reag_unlock_raw))
        return round(mod_reag_unlock_clamped, 4)

    def validate_unlock_rule_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify UnlockRule report_aggregator invariants and item_count bounds [18.0, 60.0]."""
        mod_reag_unlock_issues: List[str] = []
        if not self.unlock_rule_id:
            mod_reag_unlock_issues.append("MOD-reag-02: missing unlock_rule_id")
        if self.item_count_reag < 18.0 or self.item_count_reag > 60.0:
            mod_reag_unlock_issues.append(f"MOD-reag-02: item_count={self.item_count_reag} outside [18.0, 60.0]")
        if self.modules_reag_stage not in MOD_REPORT_AGGREGATOR_STATES:
            mod_reag_unlock_issues.append(f"MOD-reag-02: invalid stage {self.modules_reag_stage}")
        return len(mod_reag_unlock_issues) == 0, mod_reag_unlock_issues


class ModulesReportAggregatorUnlockRuleProcessor:
    """Analytical Report Aggregator processor for UnlockRule within Modules (MOD)."""

    MOD_UNLOCK_RULE_LIMIT = 60
    MOD_UNLOCK_RULE_FACTOR = 1.43

    def __init__(self):
        self._mod_reag_unlock_registry: Dict[str, ModulesReportAggregatorUnlockRuleRecord] = {}
        self._mod_reag_unlock_audit: List[str] = []

    def upsert_unlock_rule_reag(self, rec_id: str, value: float, stage: str = "UNLOCKED") -> ModulesReportAggregatorUnlockRuleRecord:
        """Create or update UnlockRule record with item_count in report_aggregator."""
        mod_reag_unlock_rec = ModulesReportAggregatorUnlockRuleRecord(
            unlock_rule_id=rec_id,
            modules_reag_stage=stage,
            item_count_reag=float(value),
        )
        self._mod_reag_unlock_registry[rec_id] = mod_reag_unlock_rec
        self._mod_reag_unlock_audit.append(f"MOD:reag:UnlockRule:{rec_id}={value:.2f}")
        return mod_reag_unlock_rec

    def quantiles_unlock_rule_band(self, mod_reag_unlock_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for UnlockRule item_count."""
        if not mod_reag_unlock_values:
            return {"entity": "UnlockRule", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mod_reag_unlock_sorted = sorted(round(v * self.MOD_UNLOCK_RULE_FACTOR + 4.3, 4) for v in mod_reag_unlock_values)
        mod_reag_unlock_k = len(mod_reag_unlock_sorted) - 1
        mod_reag_unlock_p25 = mod_reag_unlock_sorted[int(0.25 * mod_reag_unlock_k)]
        mod_reag_unlock_p50 = mod_reag_unlock_sorted[int(0.50 * mod_reag_unlock_k)]
        mod_reag_unlock_p90 = mod_reag_unlock_sorted[int(0.90 * mod_reag_unlock_k)]
        return {
            "entity": "UnlockRule",
            "metric": "item_count",
            "p25": mod_reag_unlock_p25,
            "p50": mod_reag_unlock_p50,
            "p90": mod_reag_unlock_p90,
        }

    def filter_unlock_rule_above_reag(self, min_item_count: float = 21.5) -> List[ModulesReportAggregatorUnlockRuleRecord]:
        """Return UnlockRule records in report_aggregator where item_count_reag >= threshold."""
        return [r for r in self._mod_reag_unlock_registry.values() if r.item_count_reag >= min_item_count]

    def export_unlock_rule_snapshot_reag(self) -> str:
        """Serialize UnlockRule report_aggregator registry state as JSON snapshot."""
        mod_reag_unlock_rows = [
            {
                "id": r.unlock_rule_id,
                "stage": r.modules_reag_stage,
                "item_count": r.item_count_reag,
                "score": r.compute_unlock_rule_score_reag(),
            }
            for r in self._mod_reag_unlock_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "report_aggregator", "entity": "UnlockRule", "rows": mod_reag_unlock_rows}, indent=2)

@dataclass
class ModulesReportAggregatorMasteryFloorRecord:
    """Analytical Report Aggregator record for MasteryFloor in Modules (MOD)."""
    mastery_floor_id: str
    modules_reag_stage: str = "IN_PROGRESS"
    avg_dwell_min_reag: float = 8.2
    mod_reag_master_tags: List[str] = field(default_factory=lambda: ["MOD", "reag", "mastery_floor"])
    mod_reag_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_floor_score_reag(self, weight: float = 1.6) -> float:
        """Evaluate reag weighted avg_dwell_min score for MasteryFloor."""
        mod_reag_master_raw = (self.avg_dwell_min_reag * weight) + 4.2
        mod_reag_master_clamped = max(4.0, min(89.0, mod_reag_master_raw))
        return round(mod_reag_master_clamped, 4)

    def validate_mastery_floor_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify MasteryFloor report_aggregator invariants and avg_dwell_min bounds [4.0, 89.0]."""
        mod_reag_master_issues: List[str] = []
        if not self.mastery_floor_id:
            mod_reag_master_issues.append("MOD-reag-03: missing mastery_floor_id")
        if self.avg_dwell_min_reag < 4.0 or self.avg_dwell_min_reag > 89.0:
            mod_reag_master_issues.append(f"MOD-reag-03: avg_dwell_min={self.avg_dwell_min_reag} outside [4.0, 89.0]")
        if self.modules_reag_stage not in MOD_REPORT_AGGREGATOR_STATES:
            mod_reag_master_issues.append(f"MOD-reag-03: invalid stage {self.modules_reag_stage}")
        return len(mod_reag_master_issues) == 0, mod_reag_master_issues


class ModulesReportAggregatorMasteryFloorProcessor:
    """Analytical Report Aggregator processor for MasteryFloor within Modules (MOD)."""

    MOD_MASTERY_FLOOR_LIMIT = 89
    MOD_MASTERY_FLOOR_FACTOR = 1.6

    def __init__(self):
        self._mod_reag_master_registry: Dict[str, ModulesReportAggregatorMasteryFloorRecord] = {}
        self._mod_reag_master_audit: List[str] = []

    def upsert_mastery_floor_reag(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ModulesReportAggregatorMasteryFloorRecord:
        """Create or update MasteryFloor record with avg_dwell_min in report_aggregator."""
        mod_reag_master_rec = ModulesReportAggregatorMasteryFloorRecord(
            mastery_floor_id=rec_id,
            modules_reag_stage=stage,
            avg_dwell_min_reag=float(value),
        )
        self._mod_reag_master_registry[rec_id] = mod_reag_master_rec
        self._mod_reag_master_audit.append(f"MOD:reag:MasteryFloor:{rec_id}={value:.2f}")
        return mod_reag_master_rec

    def audit_mastery_floor_drift(self, mod_reag_master_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MasteryFloor threshold drift and integrity digest."""
        mod_reag_master_breaches = [x for x in mod_reag_master_obs if x < 4.0 or x > 89.0]
        mod_reag_master_digest_src = f"MOD:reag:MasteryFloor:{len(mod_reag_master_obs)}:{len(mod_reag_master_breaches)}"
        mod_reag_master_digest = hashlib.sha256(mod_reag_master_digest_src.encode("utf-8")).hexdigest()[:16]
        mod_reag_master_ratio = round(len(mod_reag_master_breaches) / float(len(mod_reag_master_obs)), 4) if mod_reag_master_obs else 0.0
        return {
            "entity": "MasteryFloor",
            "total": len(mod_reag_master_obs),
            "breaches": len(mod_reag_master_breaches),
            "breach_ratio": mod_reag_master_ratio,
            "digest": mod_reag_master_digest,
        }

    def filter_mastery_floor_above_reag(self, min_avg_dwell_min: float = 11.0) -> List[ModulesReportAggregatorMasteryFloorRecord]:
        """Return MasteryFloor records in report_aggregator where avg_dwell_min_reag >= threshold."""
        return [r for r in self._mod_reag_master_registry.values() if r.avg_dwell_min_reag >= min_avg_dwell_min]

    def export_mastery_floor_snapshot_reag(self) -> str:
        """Serialize MasteryFloor report_aggregator registry state as JSON snapshot."""
        mod_reag_master_rows = [
            {
                "id": r.mastery_floor_id,
                "stage": r.modules_reag_stage,
                "avg_dwell_min": r.avg_dwell_min_reag,
                "score": r.compute_mastery_floor_score_reag(),
            }
            for r in self._mod_reag_master_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "report_aggregator", "entity": "MasteryFloor", "rows": mod_reag_master_rows}, indent=2)

@dataclass
class ModulesReportAggregatorSequenceOrderRecord:
    """Analytical Report Aggregator record for SequenceOrder in Modules (MOD)."""
    sequence_order_id: str
    modules_reag_stage: str = "COMPLETED"
    mastery_bar_reag: float = 19.1
    mod_reag_sequen_tags: List[str] = field(default_factory=lambda: ["MOD", "reag", "sequence_order"])
    mod_reag_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequence_order_score_reag(self, weight: float = 1.77) -> float:
        """Evaluate reag weighted mastery_bar score for SequenceOrder."""
        mod_reag_sequen_raw = (self.mastery_bar_reag * weight) + 4.1
        mod_reag_sequen_clamped = max(15.0, min(118.0, mod_reag_sequen_raw))
        return round(mod_reag_sequen_clamped, 4)

    def validate_sequence_order_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SequenceOrder report_aggregator invariants and mastery_bar bounds [15.0, 118.0]."""
        mod_reag_sequen_issues: List[str] = []
        if not self.sequence_order_id:
            mod_reag_sequen_issues.append("MOD-reag-04: missing sequence_order_id")
        if self.mastery_bar_reag < 15.0 or self.mastery_bar_reag > 118.0:
            mod_reag_sequen_issues.append(f"MOD-reag-04: mastery_bar={self.mastery_bar_reag} outside [15.0, 118.0]")
        if self.modules_reag_stage not in MOD_REPORT_AGGREGATOR_STATES:
            mod_reag_sequen_issues.append(f"MOD-reag-04: invalid stage {self.modules_reag_stage}")
        return len(mod_reag_sequen_issues) == 0, mod_reag_sequen_issues


class ModulesReportAggregatorSequenceOrderProcessor:
    """Analytical Report Aggregator processor for SequenceOrder within Modules (MOD)."""

    MOD_SEQUENCE_ORDER_LIMIT = 118
    MOD_SEQUENCE_ORDER_FACTOR = 1.77

    def __init__(self):
        self._mod_reag_sequen_registry: Dict[str, ModulesReportAggregatorSequenceOrderRecord] = {}
        self._mod_reag_sequen_audit: List[str] = []

    def upsert_sequence_order_reag(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ModulesReportAggregatorSequenceOrderRecord:
        """Create or update SequenceOrder record with mastery_bar in report_aggregator."""
        mod_reag_sequen_rec = ModulesReportAggregatorSequenceOrderRecord(
            sequence_order_id=rec_id,
            modules_reag_stage=stage,
            mastery_bar_reag=float(value),
        )
        self._mod_reag_sequen_registry[rec_id] = mod_reag_sequen_rec
        self._mod_reag_sequen_audit.append(f"MOD:reag:SequenceOrder:{rec_id}={value:.2f}")
        return mod_reag_sequen_rec

    def entropy_sequence_order_buckets(self, mod_reag_sequen_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SequenceOrder."""
        if not mod_reag_sequen_points:
            return {"entity": "SequenceOrder", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        mod_reag_sequen_lo, mod_reag_sequen_hi = min(mod_reag_sequen_points), max(mod_reag_sequen_points)
        mod_reag_sequen_span = (mod_reag_sequen_hi - mod_reag_sequen_lo) or 1.0
        mod_reag_sequen_hist = [0] * bins
        for mod_reag_sequen_p in mod_reag_sequen_points:
            mod_reag_sequen_bi = min(bins - 1, int(((mod_reag_sequen_p - mod_reag_sequen_lo) / mod_reag_sequen_span) * bins))
            mod_reag_sequen_hist[mod_reag_sequen_bi] += 1
        mod_reag_sequen_tot = float(len(mod_reag_sequen_points))
        mod_reag_sequen_ent = -sum((c / mod_reag_sequen_tot) * math.log2(c / mod_reag_sequen_tot) for c in mod_reag_sequen_hist if c > 0)
        return {
            "entity": "SequenceOrder",
            "bins": mod_reag_sequen_hist,
            "entropy": round(mod_reag_sequen_ent, 4),
        }

    def filter_sequence_order_above_reag(self, min_mastery_bar: float = 25.5) -> List[ModulesReportAggregatorSequenceOrderRecord]:
        """Return SequenceOrder records in report_aggregator where mastery_bar_reag >= threshold."""
        return [r for r in self._mod_reag_sequen_registry.values() if r.mastery_bar_reag >= min_mastery_bar]

    def export_sequence_order_snapshot_reag(self) -> str:
        """Serialize SequenceOrder report_aggregator registry state as JSON snapshot."""
        mod_reag_sequen_rows = [
            {
                "id": r.sequence_order_id,
                "stage": r.modules_reag_stage,
                "mastery_bar": r.mastery_bar_reag,
                "score": r.compute_sequence_order_score_reag(),
            }
            for r in self._mod_reag_sequen_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "report_aggregator", "entity": "SequenceOrder", "rows": mod_reag_sequen_rows}, indent=2)

@dataclass
class ModulesReportAggregatorContentGroupRecord:
    """Analytical Report Aggregator record for ContentGroup in Modules (MOD)."""
    content_group_id: str
    modules_reag_stage: str = "LOCKED"
    unlock_pct_reag: float = 5.0
    mod_reag_conten_tags: List[str] = field(default_factory=lambda: ["MOD", "reag", "content_group"])
    mod_reag_conten_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_content_group_score_reag(self, weight: float = 1.09) -> float:
        """Evaluate reag weighted unlock_pct score for ContentGroup."""
        mod_reag_conten_raw = (self.unlock_pct_reag * weight) + 4.0
        mod_reag_conten_clamped = max(1.0, min(147.0, mod_reag_conten_raw))
        return round(mod_reag_conten_clamped, 4)

    def validate_content_group_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ContentGroup report_aggregator invariants and unlock_pct bounds [1.0, 147.0]."""
        mod_reag_conten_issues: List[str] = []
        if not self.content_group_id:
            mod_reag_conten_issues.append("MOD-reag-05: missing content_group_id")
        if self.unlock_pct_reag < 1.0 or self.unlock_pct_reag > 147.0:
            mod_reag_conten_issues.append(f"MOD-reag-05: unlock_pct={self.unlock_pct_reag} outside [1.0, 147.0]")
        if self.modules_reag_stage not in MOD_REPORT_AGGREGATOR_STATES:
            mod_reag_conten_issues.append(f"MOD-reag-05: invalid stage {self.modules_reag_stage}")
        return len(mod_reag_conten_issues) == 0, mod_reag_conten_issues


class ModulesReportAggregatorContentGroupProcessor:
    """Analytical Report Aggregator processor for ContentGroup within Modules (MOD)."""

    MOD_CONTENT_GROUP_LIMIT = 147
    MOD_CONTENT_GROUP_FACTOR = 1.09

    def __init__(self):
        self._mod_reag_conten_registry: Dict[str, ModulesReportAggregatorContentGroupRecord] = {}
        self._mod_reag_conten_audit: List[str] = []

    def upsert_content_group_reag(self, rec_id: str, value: float, stage: str = "LOCKED") -> ModulesReportAggregatorContentGroupRecord:
        """Create or update ContentGroup record with unlock_pct in report_aggregator."""
        mod_reag_conten_rec = ModulesReportAggregatorContentGroupRecord(
            content_group_id=rec_id,
            modules_reag_stage=stage,
            unlock_pct_reag=float(value),
        )
        self._mod_reag_conten_registry[rec_id] = mod_reag_conten_rec
        self._mod_reag_conten_audit.append(f"MOD:reag:ContentGroup:{rec_id}={value:.2f}")
        return mod_reag_conten_rec

    def evaluate_content_group_cohort(self, mod_reag_conten_samples: List[float]) -> Dict[str, Any]:
        """Compute ContentGroup cohort dispersion and z-score outlier count."""
        if not mod_reag_conten_samples:
            return {"entity": "ContentGroup", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        mod_reag_conten_scaled = [round((v * self.MOD_CONTENT_GROUP_FACTOR) + 4.0, 4) for v in mod_reag_conten_samples]
        mod_reag_conten_n = len(mod_reag_conten_scaled)
        mod_reag_conten_mean = sum(mod_reag_conten_scaled) / float(mod_reag_conten_n)
        mod_reag_conten_var = sum((x - mod_reag_conten_mean) ** 2 for x in mod_reag_conten_scaled) / float(mod_reag_conten_n)
        mod_reag_conten_std = math.sqrt(mod_reag_conten_var) or 1e-6
        mod_reag_conten_outliers = sum(1 for x in mod_reag_conten_scaled if abs(x - mod_reag_conten_mean) > 2.0 * mod_reag_conten_std)
        return {
            "entity": "ContentGroup",
            "metric": "unlock_pct",
            "count": mod_reag_conten_n,
            "mean": round(mod_reag_conten_mean, 4),
            "std_dev": round(mod_reag_conten_std, 4),
            "outliers": mod_reag_conten_outliers,
        }

    def filter_content_group_above_reag(self, min_unlock_pct: float = 15.0) -> List[ModulesReportAggregatorContentGroupRecord]:
        """Return ContentGroup records in report_aggregator where unlock_pct_reag >= threshold."""
        return [r for r in self._mod_reag_conten_registry.values() if r.unlock_pct_reag >= min_unlock_pct]

    def export_content_group_snapshot_reag(self) -> str:
        """Serialize ContentGroup report_aggregator registry state as JSON snapshot."""
        mod_reag_conten_rows = [
            {
                "id": r.content_group_id,
                "stage": r.modules_reag_stage,
                "unlock_pct": r.unlock_pct_reag,
                "score": r.compute_content_group_score_reag(),
            }
            for r in self._mod_reag_conten_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "report_aggregator", "entity": "ContentGroup", "rows": mod_reag_conten_rows}, indent=2)

@dataclass
class ModulesReportAggregatorRollupMetricRecord:
    """Analytical Report Aggregator record for RollupMetric in Modules (MOD)."""
    rollup_metric_id: str
    modules_reag_stage: str = "UNLOCKED"
    item_count_reag: float = 15.9
    mod_reag_rollup_tags: List[str] = field(default_factory=lambda: ["MOD", "reag", "rollup_metric"])
    mod_reag_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_metric_score_reag(self, weight: float = 1.26) -> float:
        """Evaluate reag weighted item_count score for RollupMetric."""
        mod_reag_rollup_raw = (self.item_count_reag * weight) + 3.9
        mod_reag_rollup_clamped = max(12.0, min(176.0, mod_reag_rollup_raw))
        return round(mod_reag_rollup_clamped, 4)

    def validate_rollup_metric_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RollupMetric report_aggregator invariants and item_count bounds [12.0, 176.0]."""
        mod_reag_rollup_issues: List[str] = []
        if not self.rollup_metric_id:
            mod_reag_rollup_issues.append("MOD-reag-06: missing rollup_metric_id")
        if self.item_count_reag < 12.0 or self.item_count_reag > 176.0:
            mod_reag_rollup_issues.append(f"MOD-reag-06: item_count={self.item_count_reag} outside [12.0, 176.0]")
        if self.modules_reag_stage not in MOD_REPORT_AGGREGATOR_STATES:
            mod_reag_rollup_issues.append(f"MOD-reag-06: invalid stage {self.modules_reag_stage}")
        return len(mod_reag_rollup_issues) == 0, mod_reag_rollup_issues


class ModulesReportAggregatorRollupMetricProcessor:
    """Analytical Report Aggregator processor for RollupMetric within Modules (MOD)."""

    MOD_ROLLUP_METRIC_LIMIT = 176
    MOD_ROLLUP_METRIC_FACTOR = 1.26

    def __init__(self):
        self._mod_reag_rollup_registry: Dict[str, ModulesReportAggregatorRollupMetricRecord] = {}
        self._mod_reag_rollup_audit: List[str] = []

    def upsert_rollup_metric_reag(self, rec_id: str, value: float, stage: str = "UNLOCKED") -> ModulesReportAggregatorRollupMetricRecord:
        """Create or update RollupMetric record with item_count in report_aggregator."""
        mod_reag_rollup_rec = ModulesReportAggregatorRollupMetricRecord(
            rollup_metric_id=rec_id,
            modules_reag_stage=stage,
            item_count_reag=float(value),
        )
        self._mod_reag_rollup_registry[rec_id] = mod_reag_rollup_rec
        self._mod_reag_rollup_audit.append(f"MOD:reag:RollupMetric:{rec_id}={value:.2f}")
        return mod_reag_rollup_rec

    def smooth_rollup_metric_series(self, mod_reag_rollup_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over RollupMetric item_count time series."""
        if not mod_reag_rollup_series:
            return {"entity": "RollupMetric", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        mod_reag_rollup_ema = mod_reag_rollup_series[0] * self.MOD_ROLLUP_METRIC_FACTOR
        mod_reag_rollup_prev = mod_reag_rollup_ema
        for mod_reag_rollup_pt in mod_reag_rollup_series[1:]:
            mod_reag_rollup_prev = mod_reag_rollup_ema
            mod_reag_rollup_adj = (mod_reag_rollup_pt * self.MOD_ROLLUP_METRIC_FACTOR) + 3.9
            mod_reag_rollup_ema = (alpha * mod_reag_rollup_adj) + ((1.0 - alpha) * mod_reag_rollup_ema)
        return {
            "entity": "RollupMetric",
            "metric": "item_count",
            "ema": round(mod_reag_rollup_ema, 4),
            "slope": round(mod_reag_rollup_ema - mod_reag_rollup_prev, 4),
        }

    def filter_rollup_metric_above_reag(self, min_item_count: float = 29.5) -> List[ModulesReportAggregatorRollupMetricRecord]:
        """Return RollupMetric records in report_aggregator where item_count_reag >= threshold."""
        return [r for r in self._mod_reag_rollup_registry.values() if r.item_count_reag >= min_item_count]

    def export_rollup_metric_snapshot_reag(self) -> str:
        """Serialize RollupMetric report_aggregator registry state as JSON snapshot."""
        mod_reag_rollup_rows = [
            {
                "id": r.rollup_metric_id,
                "stage": r.modules_reag_stage,
                "item_count": r.item_count_reag,
                "score": r.compute_rollup_metric_score_reag(),
            }
            for r in self._mod_reag_rollup_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "report_aggregator", "entity": "RollupMetric", "rows": mod_reag_rollup_rows}, indent=2)
