"""Enterprise LMS Modules: Business Intelligence Data Connector.

Domain Code: MOD | Module: modules.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for UnitHeader, UnlockRule, and MasteryFloor.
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

MOD_BI_CONNECTOR_VERSION = "2.6.5"
MOD_BI_CONNECTOR_SEED = 365
MOD_BI_CONNECTOR_STATES = ('LOCKED', 'UNLOCKED', 'IN_PROGRESS', 'COMPLETED')
MOD_BI_CONNECTOR_METRICS = ('unlock_pct', 'item_count', 'avg_dwell_min', 'mastery_bar')


@dataclass
class ModulesBiConnectorDescriptor:
    """Typed descriptor for Modules UnitHeader (MOD)."""
    modules_uid: str = field(default_factory=lambda: f"MOD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UnitHeader"
    lifecycle_state: str = "LOCKED"
    unlock_pct: float = 0.4
    item_count: float = 1.25
    avg_dwell_min: float = 15.0
    mastery_bar: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["modules", "mod", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mod(self) -> str:
        """Generate deterministic SHA-256 signature for UnitHeader."""
        raw_str = f"{self.modules_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unlock_pct:.4f}|mod_bi_connector_365"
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

class ModulesBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Modules (MOD)."""

    def __init__(self, capacity: int = 465):
        self.capacity = capacity
        self._modules_bi_connector_items: Dict[str, ModulesBiConnectorDescriptor] = {}
        self._modules_bi_connector_events: List[str] = []

    def register_unit_header_mod(self, item: ModulesBiConnectorDescriptor) -> ModulesBiConnectorDescriptor:
        """Register UnitHeader descriptor inside Modules bi_connector."""
        uid = item.modules_uid
        self._modules_bi_connector_items[uid] = item
        self._modules_bi_connector_events.append(f"MOD:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_unlock_rule_mod(self) -> Dict[str, Any]:
        """Summarize unlock_pct and item_count across registered UnlockRule records."""
        items = list(self._modules_bi_connector_items.values())
        if not items:
            return {"domain": "modules", "archetype": "bi_connector", "count": 0, "unlock_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "unlock_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "item_count", 0.0) for it in items) / len(items)
        return {
            "domain": "modules",
            "archetype": "bi_connector",
            "count": len(items),
            "unlock_pct_avg": round(avg_m0, 4),
            "item_count_avg": round(avg_m1, 4),
        }

@dataclass
class ModulesBiConnectorUnitHeaderRecord:
    """Business Intelligence Data Connector record for UnitHeader in Modules (MOD)."""
    unit_header_id: str
    modules_bico_stage: str = "LOCKED"
    unlock_pct_bico: float = 17.4
    mod_bico_unit_h_tags: List[str] = field(default_factory=lambda: ["MOD", "bico", "unit_header"])
    mod_bico_unit_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_unit_header_score_bico(self, weight: float = 1.25) -> float:
        """Evaluate bico weighted unlock_pct score for UnitHeader."""
        mod_bico_unit_h_raw = (self.unlock_pct_bico * weight) + 1.4
        mod_bico_unit_h_clamped = max(16.0, min(115.0, mod_bico_unit_h_raw))
        return round(mod_bico_unit_h_clamped, 4)

    def validate_unit_header_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify UnitHeader bi_connector invariants and unlock_pct bounds [16.0, 115.0]."""
        mod_bico_unit_h_issues: List[str] = []
        if not self.unit_header_id:
            mod_bico_unit_h_issues.append("MOD-bico-01: missing unit_header_id")
        if self.unlock_pct_bico < 16.0 or self.unlock_pct_bico > 115.0:
            mod_bico_unit_h_issues.append(f"MOD-bico-01: unlock_pct={self.unlock_pct_bico} outside [16.0, 115.0]")
        if self.modules_bico_stage not in MOD_BI_CONNECTOR_STATES:
            mod_bico_unit_h_issues.append(f"MOD-bico-01: invalid stage {self.modules_bico_stage}")
        return len(mod_bico_unit_h_issues) == 0, mod_bico_unit_h_issues


class ModulesBiConnectorUnitHeaderProcessor:
    """Business Intelligence Data Connector processor for UnitHeader within Modules (MOD)."""

    MOD_UNIT_HEADER_LIMIT = 115
    MOD_UNIT_HEADER_FACTOR = 1.25

    def __init__(self):
        self._mod_bico_unit_h_registry: Dict[str, ModulesBiConnectorUnitHeaderRecord] = {}
        self._mod_bico_unit_h_audit: List[str] = []

    def upsert_unit_header_bico(self, rec_id: str, value: float, stage: str = "LOCKED") -> ModulesBiConnectorUnitHeaderRecord:
        """Create or update UnitHeader record with unlock_pct in bi_connector."""
        mod_bico_unit_h_rec = ModulesBiConnectorUnitHeaderRecord(
            unit_header_id=rec_id,
            modules_bico_stage=stage,
            unlock_pct_bico=float(value),
        )
        self._mod_bico_unit_h_registry[rec_id] = mod_bico_unit_h_rec
        self._mod_bico_unit_h_audit.append(f"MOD:bico:UnitHeader:{rec_id}={value:.2f}")
        return mod_bico_unit_h_rec

    def audit_unit_header_drift(self, mod_bico_unit_h_obs: List[float]) -> Dict[str, Any]:
        """Evaluate UnitHeader threshold drift and integrity digest."""
        mod_bico_unit_h_breaches = [x for x in mod_bico_unit_h_obs if x < 16.0 or x > 115.0]
        mod_bico_unit_h_digest_src = f"MOD:bico:UnitHeader:{len(mod_bico_unit_h_obs)}:{len(mod_bico_unit_h_breaches)}"
        mod_bico_unit_h_digest = hashlib.sha256(mod_bico_unit_h_digest_src.encode("utf-8")).hexdigest()[:16]
        mod_bico_unit_h_ratio = round(len(mod_bico_unit_h_breaches) / float(len(mod_bico_unit_h_obs)), 4) if mod_bico_unit_h_obs else 0.0
        return {
            "entity": "UnitHeader",
            "total": len(mod_bico_unit_h_obs),
            "breaches": len(mod_bico_unit_h_breaches),
            "breach_ratio": mod_bico_unit_h_ratio,
            "digest": mod_bico_unit_h_digest,
        }

    def filter_unit_header_above_bico(self, min_unlock_pct: float = 16.0) -> List[ModulesBiConnectorUnitHeaderRecord]:
        """Return UnitHeader records in bi_connector where unlock_pct_bico >= threshold."""
        return [r for r in self._mod_bico_unit_h_registry.values() if r.unlock_pct_bico >= min_unlock_pct]

    def export_unit_header_snapshot_bico(self) -> str:
        """Serialize UnitHeader bi_connector registry state as JSON snapshot."""
        mod_bico_unit_h_rows = [
            {
                "id": r.unit_header_id,
                "stage": r.modules_bico_stage,
                "unlock_pct": r.unlock_pct_bico,
                "score": r.compute_unit_header_score_bico(),
            }
            for r in self._mod_bico_unit_h_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "bi_connector", "entity": "UnitHeader", "rows": mod_bico_unit_h_rows}, indent=2)

@dataclass
class ModulesBiConnectorUnlockRuleRecord:
    """Business Intelligence Data Connector record for UnlockRule in Modules (MOD)."""
    unlock_rule_id: str
    modules_bico_stage: str = "UNLOCKED"
    item_count_bico: float = 2.3
    mod_bico_unlock_tags: List[str] = field(default_factory=lambda: ["MOD", "bico", "unlock_rule"])
    mod_bico_unlock_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_unlock_rule_score_bico(self, weight: float = 1.42) -> float:
        """Evaluate bico weighted item_count score for UnlockRule."""
        mod_bico_unlock_raw = (self.item_count_bico * weight) + 0.3
        mod_bico_unlock_clamped = max(2.0, min(144.0, mod_bico_unlock_raw))
        return round(mod_bico_unlock_clamped, 4)

    def validate_unlock_rule_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify UnlockRule bi_connector invariants and item_count bounds [2.0, 144.0]."""
        mod_bico_unlock_issues: List[str] = []
        if not self.unlock_rule_id:
            mod_bico_unlock_issues.append("MOD-bico-02: missing unlock_rule_id")
        if self.item_count_bico < 2.0 or self.item_count_bico > 144.0:
            mod_bico_unlock_issues.append(f"MOD-bico-02: item_count={self.item_count_bico} outside [2.0, 144.0]")
        if self.modules_bico_stage not in MOD_BI_CONNECTOR_STATES:
            mod_bico_unlock_issues.append(f"MOD-bico-02: invalid stage {self.modules_bico_stage}")
        return len(mod_bico_unlock_issues) == 0, mod_bico_unlock_issues


class ModulesBiConnectorUnlockRuleProcessor:
    """Business Intelligence Data Connector processor for UnlockRule within Modules (MOD)."""

    MOD_UNLOCK_RULE_LIMIT = 144
    MOD_UNLOCK_RULE_FACTOR = 1.42

    def __init__(self):
        self._mod_bico_unlock_registry: Dict[str, ModulesBiConnectorUnlockRuleRecord] = {}
        self._mod_bico_unlock_audit: List[str] = []

    def upsert_unlock_rule_bico(self, rec_id: str, value: float, stage: str = "UNLOCKED") -> ModulesBiConnectorUnlockRuleRecord:
        """Create or update UnlockRule record with item_count in bi_connector."""
        mod_bico_unlock_rec = ModulesBiConnectorUnlockRuleRecord(
            unlock_rule_id=rec_id,
            modules_bico_stage=stage,
            item_count_bico=float(value),
        )
        self._mod_bico_unlock_registry[rec_id] = mod_bico_unlock_rec
        self._mod_bico_unlock_audit.append(f"MOD:bico:UnlockRule:{rec_id}={value:.2f}")
        return mod_bico_unlock_rec

    def entropy_unlock_rule_buckets(self, mod_bico_unlock_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for UnlockRule."""
        if not mod_bico_unlock_points:
            return {"entity": "UnlockRule", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        mod_bico_unlock_lo, mod_bico_unlock_hi = min(mod_bico_unlock_points), max(mod_bico_unlock_points)
        mod_bico_unlock_span = (mod_bico_unlock_hi - mod_bico_unlock_lo) or 1.0
        mod_bico_unlock_hist = [0] * bins
        for mod_bico_unlock_p in mod_bico_unlock_points:
            mod_bico_unlock_bi = min(bins - 1, int(((mod_bico_unlock_p - mod_bico_unlock_lo) / mod_bico_unlock_span) * bins))
            mod_bico_unlock_hist[mod_bico_unlock_bi] += 1
        mod_bico_unlock_tot = float(len(mod_bico_unlock_points))
        mod_bico_unlock_ent = -sum((c / mod_bico_unlock_tot) * math.log2(c / mod_bico_unlock_tot) for c in mod_bico_unlock_hist if c > 0)
        return {
            "entity": "UnlockRule",
            "bins": mod_bico_unlock_hist,
            "entropy": round(mod_bico_unlock_ent, 4),
        }

    def filter_unlock_rule_above_bico(self, min_item_count: float = 5.5) -> List[ModulesBiConnectorUnlockRuleRecord]:
        """Return UnlockRule records in bi_connector where item_count_bico >= threshold."""
        return [r for r in self._mod_bico_unlock_registry.values() if r.item_count_bico >= min_item_count]

    def export_unlock_rule_snapshot_bico(self) -> str:
        """Serialize UnlockRule bi_connector registry state as JSON snapshot."""
        mod_bico_unlock_rows = [
            {
                "id": r.unlock_rule_id,
                "stage": r.modules_bico_stage,
                "item_count": r.item_count_bico,
                "score": r.compute_unlock_rule_score_bico(),
            }
            for r in self._mod_bico_unlock_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "bi_connector", "entity": "UnlockRule", "rows": mod_bico_unlock_rows}, indent=2)

@dataclass
class ModulesBiConnectorMasteryFloorRecord:
    """Business Intelligence Data Connector record for MasteryFloor in Modules (MOD)."""
    mastery_floor_id: str
    modules_bico_stage: str = "IN_PROGRESS"
    avg_dwell_min_bico: float = 16.9
    mod_bico_master_tags: List[str] = field(default_factory=lambda: ["MOD", "bico", "mastery_floor"])
    mod_bico_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_floor_score_bico(self, weight: float = 1.59) -> float:
        """Evaluate bico weighted avg_dwell_min score for MasteryFloor."""
        mod_bico_master_raw = (self.avg_dwell_min_bico * weight) + 3.9
        mod_bico_master_clamped = max(13.0, min(173.0, mod_bico_master_raw))
        return round(mod_bico_master_clamped, 4)

    def validate_mastery_floor_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify MasteryFloor bi_connector invariants and avg_dwell_min bounds [13.0, 173.0]."""
        mod_bico_master_issues: List[str] = []
        if not self.mastery_floor_id:
            mod_bico_master_issues.append("MOD-bico-03: missing mastery_floor_id")
        if self.avg_dwell_min_bico < 13.0 or self.avg_dwell_min_bico > 173.0:
            mod_bico_master_issues.append(f"MOD-bico-03: avg_dwell_min={self.avg_dwell_min_bico} outside [13.0, 173.0]")
        if self.modules_bico_stage not in MOD_BI_CONNECTOR_STATES:
            mod_bico_master_issues.append(f"MOD-bico-03: invalid stage {self.modules_bico_stage}")
        return len(mod_bico_master_issues) == 0, mod_bico_master_issues


class ModulesBiConnectorMasteryFloorProcessor:
    """Business Intelligence Data Connector processor for MasteryFloor within Modules (MOD)."""

    MOD_MASTERY_FLOOR_LIMIT = 173
    MOD_MASTERY_FLOOR_FACTOR = 1.59

    def __init__(self):
        self._mod_bico_master_registry: Dict[str, ModulesBiConnectorMasteryFloorRecord] = {}
        self._mod_bico_master_audit: List[str] = []

    def upsert_mastery_floor_bico(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ModulesBiConnectorMasteryFloorRecord:
        """Create or update MasteryFloor record with avg_dwell_min in bi_connector."""
        mod_bico_master_rec = ModulesBiConnectorMasteryFloorRecord(
            mastery_floor_id=rec_id,
            modules_bico_stage=stage,
            avg_dwell_min_bico=float(value),
        )
        self._mod_bico_master_registry[rec_id] = mod_bico_master_rec
        self._mod_bico_master_audit.append(f"MOD:bico:MasteryFloor:{rec_id}={value:.2f}")
        return mod_bico_master_rec

    def evaluate_mastery_floor_cohort(self, mod_bico_master_samples: List[float]) -> Dict[str, Any]:
        """Compute MasteryFloor cohort dispersion and z-score outlier count."""
        if not mod_bico_master_samples:
            return {"entity": "MasteryFloor", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        mod_bico_master_scaled = [round((v * self.MOD_MASTERY_FLOOR_FACTOR) + 3.9, 4) for v in mod_bico_master_samples]
        mod_bico_master_n = len(mod_bico_master_scaled)
        mod_bico_master_mean = sum(mod_bico_master_scaled) / float(mod_bico_master_n)
        mod_bico_master_var = sum((x - mod_bico_master_mean) ** 2 for x in mod_bico_master_scaled) / float(mod_bico_master_n)
        mod_bico_master_std = math.sqrt(mod_bico_master_var) or 1e-6
        mod_bico_master_outliers = sum(1 for x in mod_bico_master_scaled if abs(x - mod_bico_master_mean) > 2.0 * mod_bico_master_std)
        return {
            "entity": "MasteryFloor",
            "metric": "avg_dwell_min",
            "count": mod_bico_master_n,
            "mean": round(mod_bico_master_mean, 4),
            "std_dev": round(mod_bico_master_std, 4),
            "outliers": mod_bico_master_outliers,
        }

    def filter_mastery_floor_above_bico(self, min_avg_dwell_min: float = 20.0) -> List[ModulesBiConnectorMasteryFloorRecord]:
        """Return MasteryFloor records in bi_connector where avg_dwell_min_bico >= threshold."""
        return [r for r in self._mod_bico_master_registry.values() if r.avg_dwell_min_bico >= min_avg_dwell_min]

    def export_mastery_floor_snapshot_bico(self) -> str:
        """Serialize MasteryFloor bi_connector registry state as JSON snapshot."""
        mod_bico_master_rows = [
            {
                "id": r.mastery_floor_id,
                "stage": r.modules_bico_stage,
                "avg_dwell_min": r.avg_dwell_min_bico,
                "score": r.compute_mastery_floor_score_bico(),
            }
            for r in self._mod_bico_master_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "bi_connector", "entity": "MasteryFloor", "rows": mod_bico_master_rows}, indent=2)

@dataclass
class ModulesBiConnectorSequenceOrderRecord:
    """Business Intelligence Data Connector record for SequenceOrder in Modules (MOD)."""
    sequence_order_id: str
    modules_bico_stage: str = "COMPLETED"
    mastery_bar_bico: float = 26.8
    mod_bico_sequen_tags: List[str] = field(default_factory=lambda: ["MOD", "bico", "sequence_order"])
    mod_bico_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequence_order_score_bico(self, weight: float = 1.76) -> float:
        """Evaluate bico weighted mastery_bar score for SequenceOrder."""
        mod_bico_sequen_raw = (self.mastery_bar_bico * weight) + 2.8
        mod_bico_sequen_clamped = max(24.0, min(52.0, mod_bico_sequen_raw))
        return round(mod_bico_sequen_clamped, 4)

    def validate_sequence_order_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SequenceOrder bi_connector invariants and mastery_bar bounds [24.0, 52.0]."""
        mod_bico_sequen_issues: List[str] = []
        if not self.sequence_order_id:
            mod_bico_sequen_issues.append("MOD-bico-04: missing sequence_order_id")
        if self.mastery_bar_bico < 24.0 or self.mastery_bar_bico > 52.0:
            mod_bico_sequen_issues.append(f"MOD-bico-04: mastery_bar={self.mastery_bar_bico} outside [24.0, 52.0]")
        if self.modules_bico_stage not in MOD_BI_CONNECTOR_STATES:
            mod_bico_sequen_issues.append(f"MOD-bico-04: invalid stage {self.modules_bico_stage}")
        return len(mod_bico_sequen_issues) == 0, mod_bico_sequen_issues


class ModulesBiConnectorSequenceOrderProcessor:
    """Business Intelligence Data Connector processor for SequenceOrder within Modules (MOD)."""

    MOD_SEQUENCE_ORDER_LIMIT = 52
    MOD_SEQUENCE_ORDER_FACTOR = 1.76

    def __init__(self):
        self._mod_bico_sequen_registry: Dict[str, ModulesBiConnectorSequenceOrderRecord] = {}
        self._mod_bico_sequen_audit: List[str] = []

    def upsert_sequence_order_bico(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ModulesBiConnectorSequenceOrderRecord:
        """Create or update SequenceOrder record with mastery_bar in bi_connector."""
        mod_bico_sequen_rec = ModulesBiConnectorSequenceOrderRecord(
            sequence_order_id=rec_id,
            modules_bico_stage=stage,
            mastery_bar_bico=float(value),
        )
        self._mod_bico_sequen_registry[rec_id] = mod_bico_sequen_rec
        self._mod_bico_sequen_audit.append(f"MOD:bico:SequenceOrder:{rec_id}={value:.2f}")
        return mod_bico_sequen_rec

    def smooth_sequence_order_series(self, mod_bico_sequen_series: List[float], alpha: float = 0.23) -> Dict[str, Any]:
        """Apply exponential smoothing over SequenceOrder mastery_bar time series."""
        if not mod_bico_sequen_series:
            return {"entity": "SequenceOrder", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        mod_bico_sequen_ema = mod_bico_sequen_series[0] * self.MOD_SEQUENCE_ORDER_FACTOR
        mod_bico_sequen_prev = mod_bico_sequen_ema
        for mod_bico_sequen_pt in mod_bico_sequen_series[1:]:
            mod_bico_sequen_prev = mod_bico_sequen_ema
            mod_bico_sequen_adj = (mod_bico_sequen_pt * self.MOD_SEQUENCE_ORDER_FACTOR) + 2.8
            mod_bico_sequen_ema = (alpha * mod_bico_sequen_adj) + ((1.0 - alpha) * mod_bico_sequen_ema)
        return {
            "entity": "SequenceOrder",
            "metric": "mastery_bar",
            "ema": round(mod_bico_sequen_ema, 4),
            "slope": round(mod_bico_sequen_ema - mod_bico_sequen_prev, 4),
        }

    def filter_sequence_order_above_bico(self, min_mastery_bar: float = 34.5) -> List[ModulesBiConnectorSequenceOrderRecord]:
        """Return SequenceOrder records in bi_connector where mastery_bar_bico >= threshold."""
        return [r for r in self._mod_bico_sequen_registry.values() if r.mastery_bar_bico >= min_mastery_bar]

    def export_sequence_order_snapshot_bico(self) -> str:
        """Serialize SequenceOrder bi_connector registry state as JSON snapshot."""
        mod_bico_sequen_rows = [
            {
                "id": r.sequence_order_id,
                "stage": r.modules_bico_stage,
                "mastery_bar": r.mastery_bar_bico,
                "score": r.compute_sequence_order_score_bico(),
            }
            for r in self._mod_bico_sequen_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "bi_connector", "entity": "SequenceOrder", "rows": mod_bico_sequen_rows}, indent=2)

@dataclass
class ModulesBiConnectorContentGroupRecord:
    """Business Intelligence Data Connector record for ContentGroup in Modules (MOD)."""
    content_group_id: str
    modules_bico_stage: str = "LOCKED"
    unlock_pct_bico: float = 11.7
    mod_bico_conten_tags: List[str] = field(default_factory=lambda: ["MOD", "bico", "content_group"])
    mod_bico_conten_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_content_group_score_bico(self, weight: float = 1.08) -> float:
        """Evaluate bico weighted unlock_pct score for ContentGroup."""
        mod_bico_conten_raw = (self.unlock_pct_bico * weight) + 1.7
        mod_bico_conten_clamped = max(10.0, min(81.0, mod_bico_conten_raw))
        return round(mod_bico_conten_clamped, 4)

    def validate_content_group_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ContentGroup bi_connector invariants and unlock_pct bounds [10.0, 81.0]."""
        mod_bico_conten_issues: List[str] = []
        if not self.content_group_id:
            mod_bico_conten_issues.append("MOD-bico-05: missing content_group_id")
        if self.unlock_pct_bico < 10.0 or self.unlock_pct_bico > 81.0:
            mod_bico_conten_issues.append(f"MOD-bico-05: unlock_pct={self.unlock_pct_bico} outside [10.0, 81.0]")
        if self.modules_bico_stage not in MOD_BI_CONNECTOR_STATES:
            mod_bico_conten_issues.append(f"MOD-bico-05: invalid stage {self.modules_bico_stage}")
        return len(mod_bico_conten_issues) == 0, mod_bico_conten_issues


class ModulesBiConnectorContentGroupProcessor:
    """Business Intelligence Data Connector processor for ContentGroup within Modules (MOD)."""

    MOD_CONTENT_GROUP_LIMIT = 81
    MOD_CONTENT_GROUP_FACTOR = 1.08

    def __init__(self):
        self._mod_bico_conten_registry: Dict[str, ModulesBiConnectorContentGroupRecord] = {}
        self._mod_bico_conten_audit: List[str] = []

    def upsert_content_group_bico(self, rec_id: str, value: float, stage: str = "LOCKED") -> ModulesBiConnectorContentGroupRecord:
        """Create or update ContentGroup record with unlock_pct in bi_connector."""
        mod_bico_conten_rec = ModulesBiConnectorContentGroupRecord(
            content_group_id=rec_id,
            modules_bico_stage=stage,
            unlock_pct_bico=float(value),
        )
        self._mod_bico_conten_registry[rec_id] = mod_bico_conten_rec
        self._mod_bico_conten_audit.append(f"MOD:bico:ContentGroup:{rec_id}={value:.2f}")
        return mod_bico_conten_rec

    def quantiles_content_group_band(self, mod_bico_conten_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ContentGroup unlock_pct."""
        if not mod_bico_conten_values:
            return {"entity": "ContentGroup", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mod_bico_conten_sorted = sorted(round(v * self.MOD_CONTENT_GROUP_FACTOR + 1.7, 4) for v in mod_bico_conten_values)
        mod_bico_conten_k = len(mod_bico_conten_sorted) - 1
        mod_bico_conten_p25 = mod_bico_conten_sorted[int(0.25 * mod_bico_conten_k)]
        mod_bico_conten_p50 = mod_bico_conten_sorted[int(0.50 * mod_bico_conten_k)]
        mod_bico_conten_p90 = mod_bico_conten_sorted[int(0.90 * mod_bico_conten_k)]
        return {
            "entity": "ContentGroup",
            "metric": "unlock_pct",
            "p25": mod_bico_conten_p25,
            "p50": mod_bico_conten_p50,
            "p90": mod_bico_conten_p90,
        }

    def filter_content_group_above_bico(self, min_unlock_pct: float = 24.0) -> List[ModulesBiConnectorContentGroupRecord]:
        """Return ContentGroup records in bi_connector where unlock_pct_bico >= threshold."""
        return [r for r in self._mod_bico_conten_registry.values() if r.unlock_pct_bico >= min_unlock_pct]

    def export_content_group_snapshot_bico(self) -> str:
        """Serialize ContentGroup bi_connector registry state as JSON snapshot."""
        mod_bico_conten_rows = [
            {
                "id": r.content_group_id,
                "stage": r.modules_bico_stage,
                "unlock_pct": r.unlock_pct_bico,
                "score": r.compute_content_group_score_bico(),
            }
            for r in self._mod_bico_conten_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "bi_connector", "entity": "ContentGroup", "rows": mod_bico_conten_rows}, indent=2)

@dataclass
class ModulesBiConnectorRollupMetricRecord:
    """Business Intelligence Data Connector record for RollupMetric in Modules (MOD)."""
    rollup_metric_id: str
    modules_bico_stage: str = "UNLOCKED"
    item_count_bico: float = 21.6
    mod_bico_rollup_tags: List[str] = field(default_factory=lambda: ["MOD", "bico", "rollup_metric"])
    mod_bico_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_metric_score_bico(self, weight: float = 1.25) -> float:
        """Evaluate bico weighted item_count score for RollupMetric."""
        mod_bico_rollup_raw = (self.item_count_bico * weight) + 0.6
        mod_bico_rollup_clamped = max(21.0, min(110.0, mod_bico_rollup_raw))
        return round(mod_bico_rollup_clamped, 4)

    def validate_rollup_metric_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RollupMetric bi_connector invariants and item_count bounds [21.0, 110.0]."""
        mod_bico_rollup_issues: List[str] = []
        if not self.rollup_metric_id:
            mod_bico_rollup_issues.append("MOD-bico-06: missing rollup_metric_id")
        if self.item_count_bico < 21.0 or self.item_count_bico > 110.0:
            mod_bico_rollup_issues.append(f"MOD-bico-06: item_count={self.item_count_bico} outside [21.0, 110.0]")
        if self.modules_bico_stage not in MOD_BI_CONNECTOR_STATES:
            mod_bico_rollup_issues.append(f"MOD-bico-06: invalid stage {self.modules_bico_stage}")
        return len(mod_bico_rollup_issues) == 0, mod_bico_rollup_issues


class ModulesBiConnectorRollupMetricProcessor:
    """Business Intelligence Data Connector processor for RollupMetric within Modules (MOD)."""

    MOD_ROLLUP_METRIC_LIMIT = 110
    MOD_ROLLUP_METRIC_FACTOR = 1.25

    def __init__(self):
        self._mod_bico_rollup_registry: Dict[str, ModulesBiConnectorRollupMetricRecord] = {}
        self._mod_bico_rollup_audit: List[str] = []

    def upsert_rollup_metric_bico(self, rec_id: str, value: float, stage: str = "UNLOCKED") -> ModulesBiConnectorRollupMetricRecord:
        """Create or update RollupMetric record with item_count in bi_connector."""
        mod_bico_rollup_rec = ModulesBiConnectorRollupMetricRecord(
            rollup_metric_id=rec_id,
            modules_bico_stage=stage,
            item_count_bico=float(value),
        )
        self._mod_bico_rollup_registry[rec_id] = mod_bico_rollup_rec
        self._mod_bico_rollup_audit.append(f"MOD:bico:RollupMetric:{rec_id}={value:.2f}")
        return mod_bico_rollup_rec

    def audit_rollup_metric_drift(self, mod_bico_rollup_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RollupMetric threshold drift and integrity digest."""
        mod_bico_rollup_breaches = [x for x in mod_bico_rollup_obs if x < 21.0 or x > 110.0]
        mod_bico_rollup_digest_src = f"MOD:bico:RollupMetric:{len(mod_bico_rollup_obs)}:{len(mod_bico_rollup_breaches)}"
        mod_bico_rollup_digest = hashlib.sha256(mod_bico_rollup_digest_src.encode("utf-8")).hexdigest()[:16]
        mod_bico_rollup_ratio = round(len(mod_bico_rollup_breaches) / float(len(mod_bico_rollup_obs)), 4) if mod_bico_rollup_obs else 0.0
        return {
            "entity": "RollupMetric",
            "total": len(mod_bico_rollup_obs),
            "breaches": len(mod_bico_rollup_breaches),
            "breach_ratio": mod_bico_rollup_ratio,
            "digest": mod_bico_rollup_digest,
        }

    def filter_rollup_metric_above_bico(self, min_item_count: float = 38.5) -> List[ModulesBiConnectorRollupMetricRecord]:
        """Return RollupMetric records in bi_connector where item_count_bico >= threshold."""
        return [r for r in self._mod_bico_rollup_registry.values() if r.item_count_bico >= min_item_count]

    def export_rollup_metric_snapshot_bico(self) -> str:
        """Serialize RollupMetric bi_connector registry state as JSON snapshot."""
        mod_bico_rollup_rows = [
            {
                "id": r.rollup_metric_id,
                "stage": r.modules_bico_stage,
                "item_count": r.item_count_bico,
                "score": r.compute_rollup_metric_score_bico(),
            }
            for r in self._mod_bico_rollup_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "bi_connector", "entity": "RollupMetric", "rows": mod_bico_rollup_rows}, indent=2)
