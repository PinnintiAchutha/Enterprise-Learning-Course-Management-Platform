"""Enterprise LMS Enterprise Services: Analytical Report Aggregator.

Domain Code: ENT | Module: enterprise_services.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for ServiceMesh, TenantRouter, and ContractGate.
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

ENT_REPORT_AGGREGATOR_VERSION = "2.6.1"
ENT_REPORT_AGGREGATOR_SEED = 421
ENT_REPORT_AGGREGATOR_STATES = ('REGISTERED', 'ORCHESTRATED', 'COMPENSATED', 'SETTLED')
ENT_REPORT_AGGREGATOR_METRICS = ('throughput', 'saga_depth', 'retry_ratio', 'sla_margin')


@dataclass
class EnterpriseServicesReportAggregatorDescriptor:
    """Typed descriptor for Enterprise Services ServiceMesh (ENT)."""
    enterprise_services_uid: str = field(default_factory=lambda: f"ENT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ServiceMesh"
    lifecycle_state: str = "REGISTERED"
    throughput: float = 0.46
    saga_depth: float = 1.05
    retry_ratio: float = 71.0
    sla_margin: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["enterprise_services", "ent", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ent(self) -> str:
        """Generate deterministic SHA-256 signature for ServiceMesh."""
        raw_str = f"{self.enterprise_services_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.throughput:.4f}|ent_report_aggregator_421"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_ent_map(self) -> Dict[str, Any]:
        """Convert ServiceMesh descriptor to canonical dictionary."""
        return {
            "enterprise_services_uid": self.enterprise_services_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "throughput": self.throughput,
            "saga_depth": self.saga_depth,
            "retry_ratio": self.retry_ratio,
            "sla_margin": self.sla_margin,
            "signature": self.signature_ent(),
        }

class EnterpriseServicesReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Enterprise Services (ENT)."""

    def __init__(self, capacity: int = 121):
        self.capacity = capacity
        self._enterprise_services_report_aggregator_items: Dict[str, EnterpriseServicesReportAggregatorDescriptor] = {}
        self._enterprise_services_report_aggregator_events: List[str] = []

    def register_service_mesh_ent(self, item: EnterpriseServicesReportAggregatorDescriptor) -> EnterpriseServicesReportAggregatorDescriptor:
        """Register ServiceMesh descriptor inside Enterprise Services report_aggregator."""
        uid = item.enterprise_services_uid
        self._enterprise_services_report_aggregator_items[uid] = item
        self._enterprise_services_report_aggregator_events.append(f"ENT:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_tenant_router_ent(self) -> Dict[str, Any]:
        """Summarize throughput and saga_depth across registered TenantRouter records."""
        items = list(self._enterprise_services_report_aggregator_items.values())
        if not items:
            return {"domain": "enterprise_services", "archetype": "report_aggregator", "count": 0, "throughput_avg": 0.0}
        avg_m0 = sum(getattr(it, "throughput", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "saga_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "enterprise_services",
            "archetype": "report_aggregator",
            "count": len(items),
            "throughput_avg": round(avg_m0, 4),
            "saga_depth_avg": round(avg_m1, 4),
        }

@dataclass
class EnterpriseServicesReportAggregatorServiceMeshRecord:
    """Analytical Report Aggregator record for ServiceMesh in Enterprise Services (ENT)."""
    service_mesh_id: str
    enterprise_services_reag_stage: str = "REGISTERED"
    throughput_reag: float = 26.1
    ent_reag_servic_tags: List[str] = field(default_factory=lambda: ["ENT", "reag", "service_mesh"])
    ent_reag_servic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_service_mesh_score_reag(self, weight: float = 1.81) -> float:
        """Evaluate reag weighted throughput score for ServiceMesh."""
        ent_reag_servic_raw = (self.throughput_reag * weight) + 4.1
        ent_reag_servic_clamped = max(22.0, min(171.0, ent_reag_servic_raw))
        return round(ent_reag_servic_clamped, 4)

    def validate_service_mesh_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ServiceMesh report_aggregator invariants and throughput bounds [22.0, 171.0]."""
        ent_reag_servic_issues: List[str] = []
        if not self.service_mesh_id:
            ent_reag_servic_issues.append("ENT-reag-01: missing service_mesh_id")
        if self.throughput_reag < 22.0 or self.throughput_reag > 171.0:
            ent_reag_servic_issues.append(f"ENT-reag-01: throughput={self.throughput_reag} outside [22.0, 171.0]")
        if self.enterprise_services_reag_stage not in ENT_REPORT_AGGREGATOR_STATES:
            ent_reag_servic_issues.append(f"ENT-reag-01: invalid stage {self.enterprise_services_reag_stage}")
        return len(ent_reag_servic_issues) == 0, ent_reag_servic_issues


class EnterpriseServicesReportAggregatorServiceMeshProcessor:
    """Analytical Report Aggregator processor for ServiceMesh within Enterprise Services (ENT)."""

    ENT_SERVICE_MESH_LIMIT = 171
    ENT_SERVICE_MESH_FACTOR = 1.81

    def __init__(self):
        self._ent_reag_servic_registry: Dict[str, EnterpriseServicesReportAggregatorServiceMeshRecord] = {}
        self._ent_reag_servic_audit: List[str] = []

    def upsert_service_mesh_reag(self, rec_id: str, value: float, stage: str = "REGISTERED") -> EnterpriseServicesReportAggregatorServiceMeshRecord:
        """Create or update ServiceMesh record with throughput in report_aggregator."""
        ent_reag_servic_rec = EnterpriseServicesReportAggregatorServiceMeshRecord(
            service_mesh_id=rec_id,
            enterprise_services_reag_stage=stage,
            throughput_reag=float(value),
        )
        self._ent_reag_servic_registry[rec_id] = ent_reag_servic_rec
        self._ent_reag_servic_audit.append(f"ENT:reag:ServiceMesh:{rec_id}={value:.2f}")
        return ent_reag_servic_rec

    def smooth_service_mesh_series(self, ent_reag_servic_series: List[float], alpha: float = 0.16) -> Dict[str, Any]:
        """Apply exponential smoothing over ServiceMesh throughput time series."""
        if not ent_reag_servic_series:
            return {"entity": "ServiceMesh", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        ent_reag_servic_ema = ent_reag_servic_series[0] * self.ENT_SERVICE_MESH_FACTOR
        ent_reag_servic_prev = ent_reag_servic_ema
        for ent_reag_servic_pt in ent_reag_servic_series[1:]:
            ent_reag_servic_prev = ent_reag_servic_ema
            ent_reag_servic_adj = (ent_reag_servic_pt * self.ENT_SERVICE_MESH_FACTOR) + 4.1
            ent_reag_servic_ema = (alpha * ent_reag_servic_adj) + ((1.0 - alpha) * ent_reag_servic_ema)
        return {
            "entity": "ServiceMesh",
            "metric": "throughput",
            "ema": round(ent_reag_servic_ema, 4),
            "slope": round(ent_reag_servic_ema - ent_reag_servic_prev, 4),
        }

    def filter_service_mesh_above_reag(self, min_throughput: float = 22.0) -> List[EnterpriseServicesReportAggregatorServiceMeshRecord]:
        """Return ServiceMesh records in report_aggregator where throughput_reag >= threshold."""
        return [r for r in self._ent_reag_servic_registry.values() if r.throughput_reag >= min_throughput]

    def export_service_mesh_snapshot_reag(self) -> str:
        """Serialize ServiceMesh report_aggregator registry state as JSON snapshot."""
        ent_reag_servic_rows = [
            {
                "id": r.service_mesh_id,
                "stage": r.enterprise_services_reag_stage,
                "throughput": r.throughput_reag,
                "score": r.compute_service_mesh_score_reag(),
            }
            for r in self._ent_reag_servic_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "report_aggregator", "entity": "ServiceMesh", "rows": ent_reag_servic_rows}, indent=2)

@dataclass
class EnterpriseServicesReportAggregatorTenantRouterRecord:
    """Analytical Report Aggregator record for TenantRouter in Enterprise Services (ENT)."""
    tenant_router_id: str
    enterprise_services_reag_stage: str = "ORCHESTRATED"
    saga_depth_reag: float = 11.9
    ent_reag_tenant_tags: List[str] = field(default_factory=lambda: ["ENT", "reag", "tenant_router"])
    ent_reag_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_router_score_reag(self, weight: float = 1.13) -> float:
        """Evaluate reag weighted saga_depth score for TenantRouter."""
        ent_reag_tenant_raw = (self.saga_depth_reag * weight) + 3.9
        ent_reag_tenant_clamped = max(8.0, min(50.0, ent_reag_tenant_raw))
        return round(ent_reag_tenant_clamped, 4)

    def validate_tenant_router_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TenantRouter report_aggregator invariants and saga_depth bounds [8.0, 50.0]."""
        ent_reag_tenant_issues: List[str] = []
        if not self.tenant_router_id:
            ent_reag_tenant_issues.append("ENT-reag-02: missing tenant_router_id")
        if self.saga_depth_reag < 8.0 or self.saga_depth_reag > 50.0:
            ent_reag_tenant_issues.append(f"ENT-reag-02: saga_depth={self.saga_depth_reag} outside [8.0, 50.0]")
        if self.enterprise_services_reag_stage not in ENT_REPORT_AGGREGATOR_STATES:
            ent_reag_tenant_issues.append(f"ENT-reag-02: invalid stage {self.enterprise_services_reag_stage}")
        return len(ent_reag_tenant_issues) == 0, ent_reag_tenant_issues


class EnterpriseServicesReportAggregatorTenantRouterProcessor:
    """Analytical Report Aggregator processor for TenantRouter within Enterprise Services (ENT)."""

    ENT_TENANT_ROUTER_LIMIT = 50
    ENT_TENANT_ROUTER_FACTOR = 1.13

    def __init__(self):
        self._ent_reag_tenant_registry: Dict[str, EnterpriseServicesReportAggregatorTenantRouterRecord] = {}
        self._ent_reag_tenant_audit: List[str] = []

    def upsert_tenant_router_reag(self, rec_id: str, value: float, stage: str = "ORCHESTRATED") -> EnterpriseServicesReportAggregatorTenantRouterRecord:
        """Create or update TenantRouter record with saga_depth in report_aggregator."""
        ent_reag_tenant_rec = EnterpriseServicesReportAggregatorTenantRouterRecord(
            tenant_router_id=rec_id,
            enterprise_services_reag_stage=stage,
            saga_depth_reag=float(value),
        )
        self._ent_reag_tenant_registry[rec_id] = ent_reag_tenant_rec
        self._ent_reag_tenant_audit.append(f"ENT:reag:TenantRouter:{rec_id}={value:.2f}")
        return ent_reag_tenant_rec

    def quantiles_tenant_router_band(self, ent_reag_tenant_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TenantRouter saga_depth."""
        if not ent_reag_tenant_values:
            return {"entity": "TenantRouter", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ent_reag_tenant_sorted = sorted(round(v * self.ENT_TENANT_ROUTER_FACTOR + 3.9, 4) for v in ent_reag_tenant_values)
        ent_reag_tenant_k = len(ent_reag_tenant_sorted) - 1
        ent_reag_tenant_p25 = ent_reag_tenant_sorted[int(0.25 * ent_reag_tenant_k)]
        ent_reag_tenant_p50 = ent_reag_tenant_sorted[int(0.50 * ent_reag_tenant_k)]
        ent_reag_tenant_p90 = ent_reag_tenant_sorted[int(0.90 * ent_reag_tenant_k)]
        return {
            "entity": "TenantRouter",
            "metric": "saga_depth",
            "p25": ent_reag_tenant_p25,
            "p50": ent_reag_tenant_p50,
            "p90": ent_reag_tenant_p90,
        }

    def filter_tenant_router_above_reag(self, min_saga_depth: float = 11.5) -> List[EnterpriseServicesReportAggregatorTenantRouterRecord]:
        """Return TenantRouter records in report_aggregator where saga_depth_reag >= threshold."""
        return [r for r in self._ent_reag_tenant_registry.values() if r.saga_depth_reag >= min_saga_depth]

    def export_tenant_router_snapshot_reag(self) -> str:
        """Serialize TenantRouter report_aggregator registry state as JSON snapshot."""
        ent_reag_tenant_rows = [
            {
                "id": r.tenant_router_id,
                "stage": r.enterprise_services_reag_stage,
                "saga_depth": r.saga_depth_reag,
                "score": r.compute_tenant_router_score_reag(),
            }
            for r in self._ent_reag_tenant_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "report_aggregator", "entity": "TenantRouter", "rows": ent_reag_tenant_rows}, indent=2)

@dataclass
class EnterpriseServicesReportAggregatorContractGateRecord:
    """Analytical Report Aggregator record for ContractGate in Enterprise Services (ENT)."""
    contract_gate_id: str
    enterprise_services_reag_stage: str = "COMPENSATED"
    retry_ratio_reag: float = 22.7
    ent_reag_contra_tags: List[str] = field(default_factory=lambda: ["ENT", "reag", "contract_gate"])
    ent_reag_contra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_contract_gate_score_reag(self, weight: float = 1.3) -> float:
        """Evaluate reag weighted retry_ratio score for ContractGate."""
        ent_reag_contra_raw = (self.retry_ratio_reag * weight) + 3.7
        ent_reag_contra_clamped = max(19.0, min(79.0, ent_reag_contra_raw))
        return round(ent_reag_contra_clamped, 4)

    def validate_contract_gate_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ContractGate report_aggregator invariants and retry_ratio bounds [19.0, 79.0]."""
        ent_reag_contra_issues: List[str] = []
        if not self.contract_gate_id:
            ent_reag_contra_issues.append("ENT-reag-03: missing contract_gate_id")
        if self.retry_ratio_reag < 19.0 or self.retry_ratio_reag > 79.0:
            ent_reag_contra_issues.append(f"ENT-reag-03: retry_ratio={self.retry_ratio_reag} outside [19.0, 79.0]")
        if self.enterprise_services_reag_stage not in ENT_REPORT_AGGREGATOR_STATES:
            ent_reag_contra_issues.append(f"ENT-reag-03: invalid stage {self.enterprise_services_reag_stage}")
        return len(ent_reag_contra_issues) == 0, ent_reag_contra_issues


class EnterpriseServicesReportAggregatorContractGateProcessor:
    """Analytical Report Aggregator processor for ContractGate within Enterprise Services (ENT)."""

    ENT_CONTRACT_GATE_LIMIT = 79
    ENT_CONTRACT_GATE_FACTOR = 1.3

    def __init__(self):
        self._ent_reag_contra_registry: Dict[str, EnterpriseServicesReportAggregatorContractGateRecord] = {}
        self._ent_reag_contra_audit: List[str] = []

    def upsert_contract_gate_reag(self, rec_id: str, value: float, stage: str = "COMPENSATED") -> EnterpriseServicesReportAggregatorContractGateRecord:
        """Create or update ContractGate record with retry_ratio in report_aggregator."""
        ent_reag_contra_rec = EnterpriseServicesReportAggregatorContractGateRecord(
            contract_gate_id=rec_id,
            enterprise_services_reag_stage=stage,
            retry_ratio_reag=float(value),
        )
        self._ent_reag_contra_registry[rec_id] = ent_reag_contra_rec
        self._ent_reag_contra_audit.append(f"ENT:reag:ContractGate:{rec_id}={value:.2f}")
        return ent_reag_contra_rec

    def audit_contract_gate_drift(self, ent_reag_contra_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ContractGate threshold drift and integrity digest."""
        ent_reag_contra_breaches = [x for x in ent_reag_contra_obs if x < 19.0 or x > 79.0]
        ent_reag_contra_digest_src = f"ENT:reag:ContractGate:{len(ent_reag_contra_obs)}:{len(ent_reag_contra_breaches)}"
        ent_reag_contra_digest = hashlib.sha256(ent_reag_contra_digest_src.encode("utf-8")).hexdigest()[:16]
        ent_reag_contra_ratio = round(len(ent_reag_contra_breaches) / float(len(ent_reag_contra_obs)), 4) if ent_reag_contra_obs else 0.0
        return {
            "entity": "ContractGate",
            "total": len(ent_reag_contra_obs),
            "breaches": len(ent_reag_contra_breaches),
            "breach_ratio": ent_reag_contra_ratio,
            "digest": ent_reag_contra_digest,
        }

    def filter_contract_gate_above_reag(self, min_retry_ratio: float = 26.0) -> List[EnterpriseServicesReportAggregatorContractGateRecord]:
        """Return ContractGate records in report_aggregator where retry_ratio_reag >= threshold."""
        return [r for r in self._ent_reag_contra_registry.values() if r.retry_ratio_reag >= min_retry_ratio]

    def export_contract_gate_snapshot_reag(self) -> str:
        """Serialize ContractGate report_aggregator registry state as JSON snapshot."""
        ent_reag_contra_rows = [
            {
                "id": r.contract_gate_id,
                "stage": r.enterprise_services_reag_stage,
                "retry_ratio": r.retry_ratio_reag,
                "score": r.compute_contract_gate_score_reag(),
            }
            for r in self._ent_reag_contra_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "report_aggregator", "entity": "ContractGate", "rows": ent_reag_contra_rows}, indent=2)

@dataclass
class EnterpriseServicesReportAggregatorSagaStepRecord:
    """Analytical Report Aggregator record for SagaStep in Enterprise Services (ENT)."""
    saga_step_id: str
    enterprise_services_reag_stage: str = "SETTLED"
    sla_margin_reag: float = 8.5
    ent_reag_saga_s_tags: List[str] = field(default_factory=lambda: ["ENT", "reag", "saga_step"])
    ent_reag_saga_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_saga_step_score_reag(self, weight: float = 1.47) -> float:
        """Evaluate reag weighted sla_margin score for SagaStep."""
        ent_reag_saga_s_raw = (self.sla_margin_reag * weight) + 3.5
        ent_reag_saga_s_clamped = max(5.0, min(108.0, ent_reag_saga_s_raw))
        return round(ent_reag_saga_s_clamped, 4)

    def validate_saga_step_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SagaStep report_aggregator invariants and sla_margin bounds [5.0, 108.0]."""
        ent_reag_saga_s_issues: List[str] = []
        if not self.saga_step_id:
            ent_reag_saga_s_issues.append("ENT-reag-04: missing saga_step_id")
        if self.sla_margin_reag < 5.0 or self.sla_margin_reag > 108.0:
            ent_reag_saga_s_issues.append(f"ENT-reag-04: sla_margin={self.sla_margin_reag} outside [5.0, 108.0]")
        if self.enterprise_services_reag_stage not in ENT_REPORT_AGGREGATOR_STATES:
            ent_reag_saga_s_issues.append(f"ENT-reag-04: invalid stage {self.enterprise_services_reag_stage}")
        return len(ent_reag_saga_s_issues) == 0, ent_reag_saga_s_issues


class EnterpriseServicesReportAggregatorSagaStepProcessor:
    """Analytical Report Aggregator processor for SagaStep within Enterprise Services (ENT)."""

    ENT_SAGA_STEP_LIMIT = 108
    ENT_SAGA_STEP_FACTOR = 1.47

    def __init__(self):
        self._ent_reag_saga_s_registry: Dict[str, EnterpriseServicesReportAggregatorSagaStepRecord] = {}
        self._ent_reag_saga_s_audit: List[str] = []

    def upsert_saga_step_reag(self, rec_id: str, value: float, stage: str = "SETTLED") -> EnterpriseServicesReportAggregatorSagaStepRecord:
        """Create or update SagaStep record with sla_margin in report_aggregator."""
        ent_reag_saga_s_rec = EnterpriseServicesReportAggregatorSagaStepRecord(
            saga_step_id=rec_id,
            enterprise_services_reag_stage=stage,
            sla_margin_reag=float(value),
        )
        self._ent_reag_saga_s_registry[rec_id] = ent_reag_saga_s_rec
        self._ent_reag_saga_s_audit.append(f"ENT:reag:SagaStep:{rec_id}={value:.2f}")
        return ent_reag_saga_s_rec

    def entropy_saga_step_buckets(self, ent_reag_saga_s_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SagaStep."""
        if not ent_reag_saga_s_points:
            return {"entity": "SagaStep", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        ent_reag_saga_s_lo, ent_reag_saga_s_hi = min(ent_reag_saga_s_points), max(ent_reag_saga_s_points)
        ent_reag_saga_s_span = (ent_reag_saga_s_hi - ent_reag_saga_s_lo) or 1.0
        ent_reag_saga_s_hist = [0] * bins
        for ent_reag_saga_s_p in ent_reag_saga_s_points:
            ent_reag_saga_s_bi = min(bins - 1, int(((ent_reag_saga_s_p - ent_reag_saga_s_lo) / ent_reag_saga_s_span) * bins))
            ent_reag_saga_s_hist[ent_reag_saga_s_bi] += 1
        ent_reag_saga_s_tot = float(len(ent_reag_saga_s_points))
        ent_reag_saga_s_ent = -sum((c / ent_reag_saga_s_tot) * math.log2(c / ent_reag_saga_s_tot) for c in ent_reag_saga_s_hist if c > 0)
        return {
            "entity": "SagaStep",
            "bins": ent_reag_saga_s_hist,
            "entropy": round(ent_reag_saga_s_ent, 4),
        }

    def filter_saga_step_above_reag(self, min_sla_margin: float = 15.5) -> List[EnterpriseServicesReportAggregatorSagaStepRecord]:
        """Return SagaStep records in report_aggregator where sla_margin_reag >= threshold."""
        return [r for r in self._ent_reag_saga_s_registry.values() if r.sla_margin_reag >= min_sla_margin]

    def export_saga_step_snapshot_reag(self) -> str:
        """Serialize SagaStep report_aggregator registry state as JSON snapshot."""
        ent_reag_saga_s_rows = [
            {
                "id": r.saga_step_id,
                "stage": r.enterprise_services_reag_stage,
                "sla_margin": r.sla_margin_reag,
                "score": r.compute_saga_step_score_reag(),
            }
            for r in self._ent_reag_saga_s_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "report_aggregator", "entity": "SagaStep", "rows": ent_reag_saga_s_rows}, indent=2)

@dataclass
class EnterpriseServicesReportAggregatorDeadLetterRecord:
    """Analytical Report Aggregator record for DeadLetter in Enterprise Services (ENT)."""
    dead_letter_id: str
    enterprise_services_reag_stage: str = "REGISTERED"
    throughput_reag: float = 19.3
    ent_reag_dead_l_tags: List[str] = field(default_factory=lambda: ["ENT", "reag", "dead_letter"])
    ent_reag_dead_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dead_letter_score_reag(self, weight: float = 1.64) -> float:
        """Evaluate reag weighted throughput score for DeadLetter."""
        ent_reag_dead_l_raw = (self.throughput_reag * weight) + 3.3
        ent_reag_dead_l_clamped = max(16.0, min(137.0, ent_reag_dead_l_raw))
        return round(ent_reag_dead_l_clamped, 4)

    def validate_dead_letter_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DeadLetter report_aggregator invariants and throughput bounds [16.0, 137.0]."""
        ent_reag_dead_l_issues: List[str] = []
        if not self.dead_letter_id:
            ent_reag_dead_l_issues.append("ENT-reag-05: missing dead_letter_id")
        if self.throughput_reag < 16.0 or self.throughput_reag > 137.0:
            ent_reag_dead_l_issues.append(f"ENT-reag-05: throughput={self.throughput_reag} outside [16.0, 137.0]")
        if self.enterprise_services_reag_stage not in ENT_REPORT_AGGREGATOR_STATES:
            ent_reag_dead_l_issues.append(f"ENT-reag-05: invalid stage {self.enterprise_services_reag_stage}")
        return len(ent_reag_dead_l_issues) == 0, ent_reag_dead_l_issues


class EnterpriseServicesReportAggregatorDeadLetterProcessor:
    """Analytical Report Aggregator processor for DeadLetter within Enterprise Services (ENT)."""

    ENT_DEAD_LETTER_LIMIT = 137
    ENT_DEAD_LETTER_FACTOR = 1.64

    def __init__(self):
        self._ent_reag_dead_l_registry: Dict[str, EnterpriseServicesReportAggregatorDeadLetterRecord] = {}
        self._ent_reag_dead_l_audit: List[str] = []

    def upsert_dead_letter_reag(self, rec_id: str, value: float, stage: str = "REGISTERED") -> EnterpriseServicesReportAggregatorDeadLetterRecord:
        """Create or update DeadLetter record with throughput in report_aggregator."""
        ent_reag_dead_l_rec = EnterpriseServicesReportAggregatorDeadLetterRecord(
            dead_letter_id=rec_id,
            enterprise_services_reag_stage=stage,
            throughput_reag=float(value),
        )
        self._ent_reag_dead_l_registry[rec_id] = ent_reag_dead_l_rec
        self._ent_reag_dead_l_audit.append(f"ENT:reag:DeadLetter:{rec_id}={value:.2f}")
        return ent_reag_dead_l_rec

    def evaluate_dead_letter_cohort(self, ent_reag_dead_l_samples: List[float]) -> Dict[str, Any]:
        """Compute DeadLetter cohort dispersion and z-score outlier count."""
        if not ent_reag_dead_l_samples:
            return {"entity": "DeadLetter", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        ent_reag_dead_l_scaled = [round((v * self.ENT_DEAD_LETTER_FACTOR) + 3.3, 4) for v in ent_reag_dead_l_samples]
        ent_reag_dead_l_n = len(ent_reag_dead_l_scaled)
        ent_reag_dead_l_mean = sum(ent_reag_dead_l_scaled) / float(ent_reag_dead_l_n)
        ent_reag_dead_l_var = sum((x - ent_reag_dead_l_mean) ** 2 for x in ent_reag_dead_l_scaled) / float(ent_reag_dead_l_n)
        ent_reag_dead_l_std = math.sqrt(ent_reag_dead_l_var) or 1e-6
        ent_reag_dead_l_outliers = sum(1 for x in ent_reag_dead_l_scaled if abs(x - ent_reag_dead_l_mean) > 2.0 * ent_reag_dead_l_std)
        return {
            "entity": "DeadLetter",
            "metric": "throughput",
            "count": ent_reag_dead_l_n,
            "mean": round(ent_reag_dead_l_mean, 4),
            "std_dev": round(ent_reag_dead_l_std, 4),
            "outliers": ent_reag_dead_l_outliers,
        }

    def filter_dead_letter_above_reag(self, min_throughput: float = 30.0) -> List[EnterpriseServicesReportAggregatorDeadLetterRecord]:
        """Return DeadLetter records in report_aggregator where throughput_reag >= threshold."""
        return [r for r in self._ent_reag_dead_l_registry.values() if r.throughput_reag >= min_throughput]

    def export_dead_letter_snapshot_reag(self) -> str:
        """Serialize DeadLetter report_aggregator registry state as JSON snapshot."""
        ent_reag_dead_l_rows = [
            {
                "id": r.dead_letter_id,
                "stage": r.enterprise_services_reag_stage,
                "throughput": r.throughput_reag,
                "score": r.compute_dead_letter_score_reag(),
            }
            for r in self._ent_reag_dead_l_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "report_aggregator", "entity": "DeadLetter", "rows": ent_reag_dead_l_rows}, indent=2)

@dataclass
class EnterpriseServicesReportAggregatorQuotaShieldRecord:
    """Analytical Report Aggregator record for QuotaShield in Enterprise Services (ENT)."""
    quota_shield_id: str
    enterprise_services_reag_stage: str = "ORCHESTRATED"
    saga_depth_reag: float = 5.1
    ent_reag_quota__tags: List[str] = field(default_factory=lambda: ["ENT", "reag", "quota_shield"])
    ent_reag_quota__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quota_shield_score_reag(self, weight: float = 1.81) -> float:
        """Evaluate reag weighted saga_depth score for QuotaShield."""
        ent_reag_quota__raw = (self.saga_depth_reag * weight) + 3.1
        ent_reag_quota__clamped = max(2.0, min(166.0, ent_reag_quota__raw))
        return round(ent_reag_quota__clamped, 4)

    def validate_quota_shield_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify QuotaShield report_aggregator invariants and saga_depth bounds [2.0, 166.0]."""
        ent_reag_quota__issues: List[str] = []
        if not self.quota_shield_id:
            ent_reag_quota__issues.append("ENT-reag-06: missing quota_shield_id")
        if self.saga_depth_reag < 2.0 or self.saga_depth_reag > 166.0:
            ent_reag_quota__issues.append(f"ENT-reag-06: saga_depth={self.saga_depth_reag} outside [2.0, 166.0]")
        if self.enterprise_services_reag_stage not in ENT_REPORT_AGGREGATOR_STATES:
            ent_reag_quota__issues.append(f"ENT-reag-06: invalid stage {self.enterprise_services_reag_stage}")
        return len(ent_reag_quota__issues) == 0, ent_reag_quota__issues


class EnterpriseServicesReportAggregatorQuotaShieldProcessor:
    """Analytical Report Aggregator processor for QuotaShield within Enterprise Services (ENT)."""

    ENT_QUOTA_SHIELD_LIMIT = 166
    ENT_QUOTA_SHIELD_FACTOR = 1.81

    def __init__(self):
        self._ent_reag_quota__registry: Dict[str, EnterpriseServicesReportAggregatorQuotaShieldRecord] = {}
        self._ent_reag_quota__audit: List[str] = []

    def upsert_quota_shield_reag(self, rec_id: str, value: float, stage: str = "ORCHESTRATED") -> EnterpriseServicesReportAggregatorQuotaShieldRecord:
        """Create or update QuotaShield record with saga_depth in report_aggregator."""
        ent_reag_quota__rec = EnterpriseServicesReportAggregatorQuotaShieldRecord(
            quota_shield_id=rec_id,
            enterprise_services_reag_stage=stage,
            saga_depth_reag=float(value),
        )
        self._ent_reag_quota__registry[rec_id] = ent_reag_quota__rec
        self._ent_reag_quota__audit.append(f"ENT:reag:QuotaShield:{rec_id}={value:.2f}")
        return ent_reag_quota__rec

    def smooth_quota_shield_series(self, ent_reag_quota__series: List[float], alpha: float = 0.21) -> Dict[str, Any]:
        """Apply exponential smoothing over QuotaShield saga_depth time series."""
        if not ent_reag_quota__series:
            return {"entity": "QuotaShield", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        ent_reag_quota__ema = ent_reag_quota__series[0] * self.ENT_QUOTA_SHIELD_FACTOR
        ent_reag_quota__prev = ent_reag_quota__ema
        for ent_reag_quota__pt in ent_reag_quota__series[1:]:
            ent_reag_quota__prev = ent_reag_quota__ema
            ent_reag_quota__adj = (ent_reag_quota__pt * self.ENT_QUOTA_SHIELD_FACTOR) + 3.1
            ent_reag_quota__ema = (alpha * ent_reag_quota__adj) + ((1.0 - alpha) * ent_reag_quota__ema)
        return {
            "entity": "QuotaShield",
            "metric": "saga_depth",
            "ema": round(ent_reag_quota__ema, 4),
            "slope": round(ent_reag_quota__ema - ent_reag_quota__prev, 4),
        }

    def filter_quota_shield_above_reag(self, min_saga_depth: float = 19.5) -> List[EnterpriseServicesReportAggregatorQuotaShieldRecord]:
        """Return QuotaShield records in report_aggregator where saga_depth_reag >= threshold."""
        return [r for r in self._ent_reag_quota__registry.values() if r.saga_depth_reag >= min_saga_depth]

    def export_quota_shield_snapshot_reag(self) -> str:
        """Serialize QuotaShield report_aggregator registry state as JSON snapshot."""
        ent_reag_quota__rows = [
            {
                "id": r.quota_shield_id,
                "stage": r.enterprise_services_reag_stage,
                "saga_depth": r.saga_depth_reag,
                "score": r.compute_quota_shield_score_reag(),
            }
            for r in self._ent_reag_quota__registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "report_aggregator", "entity": "QuotaShield", "rows": ent_reag_quota__rows}, indent=2)
