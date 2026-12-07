"""Enterprise LMS Enterprise Services: Domain Event Bus Subscriber.

Domain Code: ENT | Module: enterprise_services.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for ServiceMesh, TenantRouter, and ContractGate.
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

ENT_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.0"
ENT_EVENT_BUS_SUBSCRIBER_SEED = 400
ENT_EVENT_BUS_SUBSCRIBER_STATES = ('REGISTERED', 'ORCHESTRATED', 'COMPENSATED', 'SETTLED')
ENT_EVENT_BUS_SUBSCRIBER_METRICS = ('throughput', 'saga_depth', 'retry_ratio', 'sla_margin')


@dataclass
class EnterpriseServicesEventBusSubscriberDescriptor:
    """Typed descriptor for Enterprise Services ServiceMesh (ENT)."""
    enterprise_services_uid: str = field(default_factory=lambda: f"ENT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ServiceMesh"
    lifecycle_state: str = "REGISTERED"
    throughput: float = 0.25
    saga_depth: float = 1.5
    retry_ratio: float = 50.0
    sla_margin: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["enterprise_services", "ent", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ent(self) -> str:
        """Generate deterministic SHA-256 signature for ServiceMesh."""
        raw_str = f"{self.enterprise_services_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.throughput:.4f}|ent_event_bus_subscriber_400"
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

class EnterpriseServicesEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Enterprise Services (ENT)."""

    def __init__(self, capacity: int = 100):
        self.capacity = capacity
        self._enterprise_services_event_bus_subscriber_items: Dict[str, EnterpriseServicesEventBusSubscriberDescriptor] = {}
        self._enterprise_services_event_bus_subscriber_events: List[str] = []

    def register_service_mesh_ent(self, item: EnterpriseServicesEventBusSubscriberDescriptor) -> EnterpriseServicesEventBusSubscriberDescriptor:
        """Register ServiceMesh descriptor inside Enterprise Services event_bus_subscriber."""
        uid = item.enterprise_services_uid
        self._enterprise_services_event_bus_subscriber_items[uid] = item
        self._enterprise_services_event_bus_subscriber_events.append(f"ENT:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_tenant_router_ent(self) -> Dict[str, Any]:
        """Summarize throughput and saga_depth across registered TenantRouter records."""
        items = list(self._enterprise_services_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "enterprise_services", "archetype": "event_bus_subscriber", "count": 0, "throughput_avg": 0.0}
        avg_m0 = sum(getattr(it, "throughput", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "saga_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "enterprise_services",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "throughput_avg": round(avg_m0, 4),
            "saga_depth_avg": round(avg_m1, 4),
        }

@dataclass
class EnterpriseServicesEventBusSubscriberServiceMeshRecord:
    """Domain Event Bus Subscriber record for ServiceMesh in Enterprise Services (ENT)."""
    service_mesh_id: str
    enterprise_services_evbusu_stage: str = "REGISTERED"
    throughput_evbusu: float = 3.5
    ent_evbusu_servic_tags: List[str] = field(default_factory=lambda: ["ENT", "evbusu", "service_mesh"])
    ent_evbusu_servic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_service_mesh_score_evbusu(self, weight: float = 1.6) -> float:
        """Evaluate evbusu weighted throughput score for ServiceMesh."""
        ent_evbusu_servic_raw = (self.throughput_evbusu * weight) + 2.5
        ent_evbusu_servic_clamped = max(1.0, min(150.0, ent_evbusu_servic_raw))
        return round(ent_evbusu_servic_clamped, 4)

    def validate_service_mesh_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ServiceMesh event_bus_subscriber invariants and throughput bounds [1.0, 150.0]."""
        ent_evbusu_servic_issues: List[str] = []
        if not self.service_mesh_id:
            ent_evbusu_servic_issues.append("ENT-evbusu-01: missing service_mesh_id")
        if self.throughput_evbusu < 1.0 or self.throughput_evbusu > 150.0:
            ent_evbusu_servic_issues.append(f"ENT-evbusu-01: throughput={self.throughput_evbusu} outside [1.0, 150.0]")
        if self.enterprise_services_evbusu_stage not in ENT_EVENT_BUS_SUBSCRIBER_STATES:
            ent_evbusu_servic_issues.append(f"ENT-evbusu-01: invalid stage {self.enterprise_services_evbusu_stage}")
        return len(ent_evbusu_servic_issues) == 0, ent_evbusu_servic_issues


class EnterpriseServicesEventBusSubscriberServiceMeshProcessor:
    """Domain Event Bus Subscriber processor for ServiceMesh within Enterprise Services (ENT)."""

    ENT_SERVICE_MESH_LIMIT = 150
    ENT_SERVICE_MESH_FACTOR = 1.6

    def __init__(self):
        self._ent_evbusu_servic_registry: Dict[str, EnterpriseServicesEventBusSubscriberServiceMeshRecord] = {}
        self._ent_evbusu_servic_audit: List[str] = []

    def upsert_service_mesh_evbusu(self, rec_id: str, value: float, stage: str = "REGISTERED") -> EnterpriseServicesEventBusSubscriberServiceMeshRecord:
        """Create or update ServiceMesh record with throughput in event_bus_subscriber."""
        ent_evbusu_servic_rec = EnterpriseServicesEventBusSubscriberServiceMeshRecord(
            service_mesh_id=rec_id,
            enterprise_services_evbusu_stage=stage,
            throughput_evbusu=float(value),
        )
        self._ent_evbusu_servic_registry[rec_id] = ent_evbusu_servic_rec
        self._ent_evbusu_servic_audit.append(f"ENT:evbusu:ServiceMesh:{rec_id}={value:.2f}")
        return ent_evbusu_servic_rec

    def audit_service_mesh_drift(self, ent_evbusu_servic_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ServiceMesh threshold drift and integrity digest."""
        ent_evbusu_servic_breaches = [x for x in ent_evbusu_servic_obs if x < 1.0 or x > 150.0]
        ent_evbusu_servic_digest_src = f"ENT:evbusu:ServiceMesh:{len(ent_evbusu_servic_obs)}:{len(ent_evbusu_servic_breaches)}"
        ent_evbusu_servic_digest = hashlib.sha256(ent_evbusu_servic_digest_src.encode("utf-8")).hexdigest()[:16]
        ent_evbusu_servic_ratio = round(len(ent_evbusu_servic_breaches) / float(len(ent_evbusu_servic_obs)), 4) if ent_evbusu_servic_obs else 0.0
        return {
            "entity": "ServiceMesh",
            "total": len(ent_evbusu_servic_obs),
            "breaches": len(ent_evbusu_servic_breaches),
            "breach_ratio": ent_evbusu_servic_ratio,
            "digest": ent_evbusu_servic_digest,
        }

    def filter_service_mesh_above_evbusu(self, min_throughput: float = 1.0) -> List[EnterpriseServicesEventBusSubscriberServiceMeshRecord]:
        """Return ServiceMesh records in event_bus_subscriber where throughput_evbusu >= threshold."""
        return [r for r in self._ent_evbusu_servic_registry.values() if r.throughput_evbusu >= min_throughput]

    def export_service_mesh_snapshot_evbusu(self) -> str:
        """Serialize ServiceMesh event_bus_subscriber registry state as JSON snapshot."""
        ent_evbusu_servic_rows = [
            {
                "id": r.service_mesh_id,
                "stage": r.enterprise_services_evbusu_stage,
                "throughput": r.throughput_evbusu,
                "score": r.compute_service_mesh_score_evbusu(),
            }
            for r in self._ent_evbusu_servic_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "event_bus_subscriber", "entity": "ServiceMesh", "rows": ent_evbusu_servic_rows}, indent=2)

@dataclass
class EnterpriseServicesEventBusSubscriberTenantRouterRecord:
    """Domain Event Bus Subscriber record for TenantRouter in Enterprise Services (ENT)."""
    tenant_router_id: str
    enterprise_services_evbusu_stage: str = "ORCHESTRATED"
    saga_depth_evbusu: float = 12.2
    ent_evbusu_tenant_tags: List[str] = field(default_factory=lambda: ["ENT", "evbusu", "tenant_router"])
    ent_evbusu_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_router_score_evbusu(self, weight: float = 1.77) -> float:
        """Evaluate evbusu weighted saga_depth score for TenantRouter."""
        ent_evbusu_tenant_raw = (self.saga_depth_evbusu * weight) + 0.2
        ent_evbusu_tenant_clamped = max(12.0, min(179.0, ent_evbusu_tenant_raw))
        return round(ent_evbusu_tenant_clamped, 4)

    def validate_tenant_router_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TenantRouter event_bus_subscriber invariants and saga_depth bounds [12.0, 179.0]."""
        ent_evbusu_tenant_issues: List[str] = []
        if not self.tenant_router_id:
            ent_evbusu_tenant_issues.append("ENT-evbusu-02: missing tenant_router_id")
        if self.saga_depth_evbusu < 12.0 or self.saga_depth_evbusu > 179.0:
            ent_evbusu_tenant_issues.append(f"ENT-evbusu-02: saga_depth={self.saga_depth_evbusu} outside [12.0, 179.0]")
        if self.enterprise_services_evbusu_stage not in ENT_EVENT_BUS_SUBSCRIBER_STATES:
            ent_evbusu_tenant_issues.append(f"ENT-evbusu-02: invalid stage {self.enterprise_services_evbusu_stage}")
        return len(ent_evbusu_tenant_issues) == 0, ent_evbusu_tenant_issues


class EnterpriseServicesEventBusSubscriberTenantRouterProcessor:
    """Domain Event Bus Subscriber processor for TenantRouter within Enterprise Services (ENT)."""

    ENT_TENANT_ROUTER_LIMIT = 179
    ENT_TENANT_ROUTER_FACTOR = 1.77

    def __init__(self):
        self._ent_evbusu_tenant_registry: Dict[str, EnterpriseServicesEventBusSubscriberTenantRouterRecord] = {}
        self._ent_evbusu_tenant_audit: List[str] = []

    def upsert_tenant_router_evbusu(self, rec_id: str, value: float, stage: str = "ORCHESTRATED") -> EnterpriseServicesEventBusSubscriberTenantRouterRecord:
        """Create or update TenantRouter record with saga_depth in event_bus_subscriber."""
        ent_evbusu_tenant_rec = EnterpriseServicesEventBusSubscriberTenantRouterRecord(
            tenant_router_id=rec_id,
            enterprise_services_evbusu_stage=stage,
            saga_depth_evbusu=float(value),
        )
        self._ent_evbusu_tenant_registry[rec_id] = ent_evbusu_tenant_rec
        self._ent_evbusu_tenant_audit.append(f"ENT:evbusu:TenantRouter:{rec_id}={value:.2f}")
        return ent_evbusu_tenant_rec

    def entropy_tenant_router_buckets(self, ent_evbusu_tenant_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for TenantRouter."""
        if not ent_evbusu_tenant_points:
            return {"entity": "TenantRouter", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        ent_evbusu_tenant_lo, ent_evbusu_tenant_hi = min(ent_evbusu_tenant_points), max(ent_evbusu_tenant_points)
        ent_evbusu_tenant_span = (ent_evbusu_tenant_hi - ent_evbusu_tenant_lo) or 1.0
        ent_evbusu_tenant_hist = [0] * bins
        for ent_evbusu_tenant_p in ent_evbusu_tenant_points:
            ent_evbusu_tenant_bi = min(bins - 1, int(((ent_evbusu_tenant_p - ent_evbusu_tenant_lo) / ent_evbusu_tenant_span) * bins))
            ent_evbusu_tenant_hist[ent_evbusu_tenant_bi] += 1
        ent_evbusu_tenant_tot = float(len(ent_evbusu_tenant_points))
        ent_evbusu_tenant_ent = -sum((c / ent_evbusu_tenant_tot) * math.log2(c / ent_evbusu_tenant_tot) for c in ent_evbusu_tenant_hist if c > 0)
        return {
            "entity": "TenantRouter",
            "bins": ent_evbusu_tenant_hist,
            "entropy": round(ent_evbusu_tenant_ent, 4),
        }

    def filter_tenant_router_above_evbusu(self, min_saga_depth: float = 15.5) -> List[EnterpriseServicesEventBusSubscriberTenantRouterRecord]:
        """Return TenantRouter records in event_bus_subscriber where saga_depth_evbusu >= threshold."""
        return [r for r in self._ent_evbusu_tenant_registry.values() if r.saga_depth_evbusu >= min_saga_depth]

    def export_tenant_router_snapshot_evbusu(self) -> str:
        """Serialize TenantRouter event_bus_subscriber registry state as JSON snapshot."""
        ent_evbusu_tenant_rows = [
            {
                "id": r.tenant_router_id,
                "stage": r.enterprise_services_evbusu_stage,
                "saga_depth": r.saga_depth_evbusu,
                "score": r.compute_tenant_router_score_evbusu(),
            }
            for r in self._ent_evbusu_tenant_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "event_bus_subscriber", "entity": "TenantRouter", "rows": ent_evbusu_tenant_rows}, indent=2)

@dataclass
class EnterpriseServicesEventBusSubscriberContractGateRecord:
    """Domain Event Bus Subscriber record for ContractGate in Enterprise Services (ENT)."""
    contract_gate_id: str
    enterprise_services_evbusu_stage: str = "COMPENSATED"
    retry_ratio_evbusu: float = 25.6
    ent_evbusu_contra_tags: List[str] = field(default_factory=lambda: ["ENT", "evbusu", "contract_gate"])
    ent_evbusu_contra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_contract_gate_score_evbusu(self, weight: float = 1.09) -> float:
        """Evaluate evbusu weighted retry_ratio score for ContractGate."""
        ent_evbusu_contra_raw = (self.retry_ratio_evbusu * weight) + 2.6
        ent_evbusu_contra_clamped = max(23.0, min(58.0, ent_evbusu_contra_raw))
        return round(ent_evbusu_contra_clamped, 4)

    def validate_contract_gate_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ContractGate event_bus_subscriber invariants and retry_ratio bounds [23.0, 58.0]."""
        ent_evbusu_contra_issues: List[str] = []
        if not self.contract_gate_id:
            ent_evbusu_contra_issues.append("ENT-evbusu-03: missing contract_gate_id")
        if self.retry_ratio_evbusu < 23.0 or self.retry_ratio_evbusu > 58.0:
            ent_evbusu_contra_issues.append(f"ENT-evbusu-03: retry_ratio={self.retry_ratio_evbusu} outside [23.0, 58.0]")
        if self.enterprise_services_evbusu_stage not in ENT_EVENT_BUS_SUBSCRIBER_STATES:
            ent_evbusu_contra_issues.append(f"ENT-evbusu-03: invalid stage {self.enterprise_services_evbusu_stage}")
        return len(ent_evbusu_contra_issues) == 0, ent_evbusu_contra_issues


class EnterpriseServicesEventBusSubscriberContractGateProcessor:
    """Domain Event Bus Subscriber processor for ContractGate within Enterprise Services (ENT)."""

    ENT_CONTRACT_GATE_LIMIT = 58
    ENT_CONTRACT_GATE_FACTOR = 1.09

    def __init__(self):
        self._ent_evbusu_contra_registry: Dict[str, EnterpriseServicesEventBusSubscriberContractGateRecord] = {}
        self._ent_evbusu_contra_audit: List[str] = []

    def upsert_contract_gate_evbusu(self, rec_id: str, value: float, stage: str = "COMPENSATED") -> EnterpriseServicesEventBusSubscriberContractGateRecord:
        """Create or update ContractGate record with retry_ratio in event_bus_subscriber."""
        ent_evbusu_contra_rec = EnterpriseServicesEventBusSubscriberContractGateRecord(
            contract_gate_id=rec_id,
            enterprise_services_evbusu_stage=stage,
            retry_ratio_evbusu=float(value),
        )
        self._ent_evbusu_contra_registry[rec_id] = ent_evbusu_contra_rec
        self._ent_evbusu_contra_audit.append(f"ENT:evbusu:ContractGate:{rec_id}={value:.2f}")
        return ent_evbusu_contra_rec

    def evaluate_contract_gate_cohort(self, ent_evbusu_contra_samples: List[float]) -> Dict[str, Any]:
        """Compute ContractGate cohort dispersion and z-score outlier count."""
        if not ent_evbusu_contra_samples:
            return {"entity": "ContractGate", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        ent_evbusu_contra_scaled = [round((v * self.ENT_CONTRACT_GATE_FACTOR) + 2.6, 4) for v in ent_evbusu_contra_samples]
        ent_evbusu_contra_n = len(ent_evbusu_contra_scaled)
        ent_evbusu_contra_mean = sum(ent_evbusu_contra_scaled) / float(ent_evbusu_contra_n)
        ent_evbusu_contra_var = sum((x - ent_evbusu_contra_mean) ** 2 for x in ent_evbusu_contra_scaled) / float(ent_evbusu_contra_n)
        ent_evbusu_contra_std = math.sqrt(ent_evbusu_contra_var) or 1e-6
        ent_evbusu_contra_outliers = sum(1 for x in ent_evbusu_contra_scaled if abs(x - ent_evbusu_contra_mean) > 2.0 * ent_evbusu_contra_std)
        return {
            "entity": "ContractGate",
            "metric": "retry_ratio",
            "count": ent_evbusu_contra_n,
            "mean": round(ent_evbusu_contra_mean, 4),
            "std_dev": round(ent_evbusu_contra_std, 4),
            "outliers": ent_evbusu_contra_outliers,
        }

    def filter_contract_gate_above_evbusu(self, min_retry_ratio: float = 30.0) -> List[EnterpriseServicesEventBusSubscriberContractGateRecord]:
        """Return ContractGate records in event_bus_subscriber where retry_ratio_evbusu >= threshold."""
        return [r for r in self._ent_evbusu_contra_registry.values() if r.retry_ratio_evbusu >= min_retry_ratio]

    def export_contract_gate_snapshot_evbusu(self) -> str:
        """Serialize ContractGate event_bus_subscriber registry state as JSON snapshot."""
        ent_evbusu_contra_rows = [
            {
                "id": r.contract_gate_id,
                "stage": r.enterprise_services_evbusu_stage,
                "retry_ratio": r.retry_ratio_evbusu,
                "score": r.compute_contract_gate_score_evbusu(),
            }
            for r in self._ent_evbusu_contra_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "event_bus_subscriber", "entity": "ContractGate", "rows": ent_evbusu_contra_rows}, indent=2)

@dataclass
class EnterpriseServicesEventBusSubscriberSagaStepRecord:
    """Domain Event Bus Subscriber record for SagaStep in Enterprise Services (ENT)."""
    saga_step_id: str
    enterprise_services_evbusu_stage: str = "SETTLED"
    sla_margin_evbusu: float = 9.3
    ent_evbusu_saga_s_tags: List[str] = field(default_factory=lambda: ["ENT", "evbusu", "saga_step"])
    ent_evbusu_saga_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_saga_step_score_evbusu(self, weight: float = 1.26) -> float:
        """Evaluate evbusu weighted sla_margin score for SagaStep."""
        ent_evbusu_saga_s_raw = (self.sla_margin_evbusu * weight) + 0.3
        ent_evbusu_saga_s_clamped = max(9.0, min(87.0, ent_evbusu_saga_s_raw))
        return round(ent_evbusu_saga_s_clamped, 4)

    def validate_saga_step_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SagaStep event_bus_subscriber invariants and sla_margin bounds [9.0, 87.0]."""
        ent_evbusu_saga_s_issues: List[str] = []
        if not self.saga_step_id:
            ent_evbusu_saga_s_issues.append("ENT-evbusu-04: missing saga_step_id")
        if self.sla_margin_evbusu < 9.0 or self.sla_margin_evbusu > 87.0:
            ent_evbusu_saga_s_issues.append(f"ENT-evbusu-04: sla_margin={self.sla_margin_evbusu} outside [9.0, 87.0]")
        if self.enterprise_services_evbusu_stage not in ENT_EVENT_BUS_SUBSCRIBER_STATES:
            ent_evbusu_saga_s_issues.append(f"ENT-evbusu-04: invalid stage {self.enterprise_services_evbusu_stage}")
        return len(ent_evbusu_saga_s_issues) == 0, ent_evbusu_saga_s_issues


class EnterpriseServicesEventBusSubscriberSagaStepProcessor:
    """Domain Event Bus Subscriber processor for SagaStep within Enterprise Services (ENT)."""

    ENT_SAGA_STEP_LIMIT = 87
    ENT_SAGA_STEP_FACTOR = 1.26

    def __init__(self):
        self._ent_evbusu_saga_s_registry: Dict[str, EnterpriseServicesEventBusSubscriberSagaStepRecord] = {}
        self._ent_evbusu_saga_s_audit: List[str] = []

    def upsert_saga_step_evbusu(self, rec_id: str, value: float, stage: str = "SETTLED") -> EnterpriseServicesEventBusSubscriberSagaStepRecord:
        """Create or update SagaStep record with sla_margin in event_bus_subscriber."""
        ent_evbusu_saga_s_rec = EnterpriseServicesEventBusSubscriberSagaStepRecord(
            saga_step_id=rec_id,
            enterprise_services_evbusu_stage=stage,
            sla_margin_evbusu=float(value),
        )
        self._ent_evbusu_saga_s_registry[rec_id] = ent_evbusu_saga_s_rec
        self._ent_evbusu_saga_s_audit.append(f"ENT:evbusu:SagaStep:{rec_id}={value:.2f}")
        return ent_evbusu_saga_s_rec

    def smooth_saga_step_series(self, ent_evbusu_saga_s_series: List[float], alpha: float = 0.58) -> Dict[str, Any]:
        """Apply exponential smoothing over SagaStep sla_margin time series."""
        if not ent_evbusu_saga_s_series:
            return {"entity": "SagaStep", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        ent_evbusu_saga_s_ema = ent_evbusu_saga_s_series[0] * self.ENT_SAGA_STEP_FACTOR
        ent_evbusu_saga_s_prev = ent_evbusu_saga_s_ema
        for ent_evbusu_saga_s_pt in ent_evbusu_saga_s_series[1:]:
            ent_evbusu_saga_s_prev = ent_evbusu_saga_s_ema
            ent_evbusu_saga_s_adj = (ent_evbusu_saga_s_pt * self.ENT_SAGA_STEP_FACTOR) + 0.3
            ent_evbusu_saga_s_ema = (alpha * ent_evbusu_saga_s_adj) + ((1.0 - alpha) * ent_evbusu_saga_s_ema)
        return {
            "entity": "SagaStep",
            "metric": "sla_margin",
            "ema": round(ent_evbusu_saga_s_ema, 4),
            "slope": round(ent_evbusu_saga_s_ema - ent_evbusu_saga_s_prev, 4),
        }

    def filter_saga_step_above_evbusu(self, min_sla_margin: float = 19.5) -> List[EnterpriseServicesEventBusSubscriberSagaStepRecord]:
        """Return SagaStep records in event_bus_subscriber where sla_margin_evbusu >= threshold."""
        return [r for r in self._ent_evbusu_saga_s_registry.values() if r.sla_margin_evbusu >= min_sla_margin]

    def export_saga_step_snapshot_evbusu(self) -> str:
        """Serialize SagaStep event_bus_subscriber registry state as JSON snapshot."""
        ent_evbusu_saga_s_rows = [
            {
                "id": r.saga_step_id,
                "stage": r.enterprise_services_evbusu_stage,
                "sla_margin": r.sla_margin_evbusu,
                "score": r.compute_saga_step_score_evbusu(),
            }
            for r in self._ent_evbusu_saga_s_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "event_bus_subscriber", "entity": "SagaStep", "rows": ent_evbusu_saga_s_rows}, indent=2)

@dataclass
class EnterpriseServicesEventBusSubscriberDeadLetterRecord:
    """Domain Event Bus Subscriber record for DeadLetter in Enterprise Services (ENT)."""
    dead_letter_id: str
    enterprise_services_evbusu_stage: str = "REGISTERED"
    throughput_evbusu: float = 22.7
    ent_evbusu_dead_l_tags: List[str] = field(default_factory=lambda: ["ENT", "evbusu", "dead_letter"])
    ent_evbusu_dead_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dead_letter_score_evbusu(self, weight: float = 1.43) -> float:
        """Evaluate evbusu weighted throughput score for DeadLetter."""
        ent_evbusu_dead_l_raw = (self.throughput_evbusu * weight) + 2.7
        ent_evbusu_dead_l_clamped = max(20.0, min(116.0, ent_evbusu_dead_l_raw))
        return round(ent_evbusu_dead_l_clamped, 4)

    def validate_dead_letter_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify DeadLetter event_bus_subscriber invariants and throughput bounds [20.0, 116.0]."""
        ent_evbusu_dead_l_issues: List[str] = []
        if not self.dead_letter_id:
            ent_evbusu_dead_l_issues.append("ENT-evbusu-05: missing dead_letter_id")
        if self.throughput_evbusu < 20.0 or self.throughput_evbusu > 116.0:
            ent_evbusu_dead_l_issues.append(f"ENT-evbusu-05: throughput={self.throughput_evbusu} outside [20.0, 116.0]")
        if self.enterprise_services_evbusu_stage not in ENT_EVENT_BUS_SUBSCRIBER_STATES:
            ent_evbusu_dead_l_issues.append(f"ENT-evbusu-05: invalid stage {self.enterprise_services_evbusu_stage}")
        return len(ent_evbusu_dead_l_issues) == 0, ent_evbusu_dead_l_issues


class EnterpriseServicesEventBusSubscriberDeadLetterProcessor:
    """Domain Event Bus Subscriber processor for DeadLetter within Enterprise Services (ENT)."""

    ENT_DEAD_LETTER_LIMIT = 116
    ENT_DEAD_LETTER_FACTOR = 1.43

    def __init__(self):
        self._ent_evbusu_dead_l_registry: Dict[str, EnterpriseServicesEventBusSubscriberDeadLetterRecord] = {}
        self._ent_evbusu_dead_l_audit: List[str] = []

    def upsert_dead_letter_evbusu(self, rec_id: str, value: float, stage: str = "REGISTERED") -> EnterpriseServicesEventBusSubscriberDeadLetterRecord:
        """Create or update DeadLetter record with throughput in event_bus_subscriber."""
        ent_evbusu_dead_l_rec = EnterpriseServicesEventBusSubscriberDeadLetterRecord(
            dead_letter_id=rec_id,
            enterprise_services_evbusu_stage=stage,
            throughput_evbusu=float(value),
        )
        self._ent_evbusu_dead_l_registry[rec_id] = ent_evbusu_dead_l_rec
        self._ent_evbusu_dead_l_audit.append(f"ENT:evbusu:DeadLetter:{rec_id}={value:.2f}")
        return ent_evbusu_dead_l_rec

    def quantiles_dead_letter_band(self, ent_evbusu_dead_l_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DeadLetter throughput."""
        if not ent_evbusu_dead_l_values:
            return {"entity": "DeadLetter", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ent_evbusu_dead_l_sorted = sorted(round(v * self.ENT_DEAD_LETTER_FACTOR + 2.7, 4) for v in ent_evbusu_dead_l_values)
        ent_evbusu_dead_l_k = len(ent_evbusu_dead_l_sorted) - 1
        ent_evbusu_dead_l_p25 = ent_evbusu_dead_l_sorted[int(0.25 * ent_evbusu_dead_l_k)]
        ent_evbusu_dead_l_p50 = ent_evbusu_dead_l_sorted[int(0.50 * ent_evbusu_dead_l_k)]
        ent_evbusu_dead_l_p90 = ent_evbusu_dead_l_sorted[int(0.90 * ent_evbusu_dead_l_k)]
        return {
            "entity": "DeadLetter",
            "metric": "throughput",
            "p25": ent_evbusu_dead_l_p25,
            "p50": ent_evbusu_dead_l_p50,
            "p90": ent_evbusu_dead_l_p90,
        }

    def filter_dead_letter_above_evbusu(self, min_throughput: float = 34.0) -> List[EnterpriseServicesEventBusSubscriberDeadLetterRecord]:
        """Return DeadLetter records in event_bus_subscriber where throughput_evbusu >= threshold."""
        return [r for r in self._ent_evbusu_dead_l_registry.values() if r.throughput_evbusu >= min_throughput]

    def export_dead_letter_snapshot_evbusu(self) -> str:
        """Serialize DeadLetter event_bus_subscriber registry state as JSON snapshot."""
        ent_evbusu_dead_l_rows = [
            {
                "id": r.dead_letter_id,
                "stage": r.enterprise_services_evbusu_stage,
                "throughput": r.throughput_evbusu,
                "score": r.compute_dead_letter_score_evbusu(),
            }
            for r in self._ent_evbusu_dead_l_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "event_bus_subscriber", "entity": "DeadLetter", "rows": ent_evbusu_dead_l_rows}, indent=2)

@dataclass
class EnterpriseServicesEventBusSubscriberQuotaShieldRecord:
    """Domain Event Bus Subscriber record for QuotaShield in Enterprise Services (ENT)."""
    quota_shield_id: str
    enterprise_services_evbusu_stage: str = "ORCHESTRATED"
    saga_depth_evbusu: float = 6.4
    ent_evbusu_quota__tags: List[str] = field(default_factory=lambda: ["ENT", "evbusu", "quota_shield"])
    ent_evbusu_quota__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quota_shield_score_evbusu(self, weight: float = 1.6) -> float:
        """Evaluate evbusu weighted saga_depth score for QuotaShield."""
        ent_evbusu_quota__raw = (self.saga_depth_evbusu * weight) + 0.4
        ent_evbusu_quota__clamped = max(6.0, min(145.0, ent_evbusu_quota__raw))
        return round(ent_evbusu_quota__clamped, 4)

    def validate_quota_shield_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify QuotaShield event_bus_subscriber invariants and saga_depth bounds [6.0, 145.0]."""
        ent_evbusu_quota__issues: List[str] = []
        if not self.quota_shield_id:
            ent_evbusu_quota__issues.append("ENT-evbusu-06: missing quota_shield_id")
        if self.saga_depth_evbusu < 6.0 or self.saga_depth_evbusu > 145.0:
            ent_evbusu_quota__issues.append(f"ENT-evbusu-06: saga_depth={self.saga_depth_evbusu} outside [6.0, 145.0]")
        if self.enterprise_services_evbusu_stage not in ENT_EVENT_BUS_SUBSCRIBER_STATES:
            ent_evbusu_quota__issues.append(f"ENT-evbusu-06: invalid stage {self.enterprise_services_evbusu_stage}")
        return len(ent_evbusu_quota__issues) == 0, ent_evbusu_quota__issues


class EnterpriseServicesEventBusSubscriberQuotaShieldProcessor:
    """Domain Event Bus Subscriber processor for QuotaShield within Enterprise Services (ENT)."""

    ENT_QUOTA_SHIELD_LIMIT = 145
    ENT_QUOTA_SHIELD_FACTOR = 1.6

    def __init__(self):
        self._ent_evbusu_quota__registry: Dict[str, EnterpriseServicesEventBusSubscriberQuotaShieldRecord] = {}
        self._ent_evbusu_quota__audit: List[str] = []

    def upsert_quota_shield_evbusu(self, rec_id: str, value: float, stage: str = "ORCHESTRATED") -> EnterpriseServicesEventBusSubscriberQuotaShieldRecord:
        """Create or update QuotaShield record with saga_depth in event_bus_subscriber."""
        ent_evbusu_quota__rec = EnterpriseServicesEventBusSubscriberQuotaShieldRecord(
            quota_shield_id=rec_id,
            enterprise_services_evbusu_stage=stage,
            saga_depth_evbusu=float(value),
        )
        self._ent_evbusu_quota__registry[rec_id] = ent_evbusu_quota__rec
        self._ent_evbusu_quota__audit.append(f"ENT:evbusu:QuotaShield:{rec_id}={value:.2f}")
        return ent_evbusu_quota__rec

    def audit_quota_shield_drift(self, ent_evbusu_quota__obs: List[float]) -> Dict[str, Any]:
        """Evaluate QuotaShield threshold drift and integrity digest."""
        ent_evbusu_quota__breaches = [x for x in ent_evbusu_quota__obs if x < 6.0 or x > 145.0]
        ent_evbusu_quota__digest_src = f"ENT:evbusu:QuotaShield:{len(ent_evbusu_quota__obs)}:{len(ent_evbusu_quota__breaches)}"
        ent_evbusu_quota__digest = hashlib.sha256(ent_evbusu_quota__digest_src.encode("utf-8")).hexdigest()[:16]
        ent_evbusu_quota__ratio = round(len(ent_evbusu_quota__breaches) / float(len(ent_evbusu_quota__obs)), 4) if ent_evbusu_quota__obs else 0.0
        return {
            "entity": "QuotaShield",
            "total": len(ent_evbusu_quota__obs),
            "breaches": len(ent_evbusu_quota__breaches),
            "breach_ratio": ent_evbusu_quota__ratio,
            "digest": ent_evbusu_quota__digest,
        }

    def filter_quota_shield_above_evbusu(self, min_saga_depth: float = 23.5) -> List[EnterpriseServicesEventBusSubscriberQuotaShieldRecord]:
        """Return QuotaShield records in event_bus_subscriber where saga_depth_evbusu >= threshold."""
        return [r for r in self._ent_evbusu_quota__registry.values() if r.saga_depth_evbusu >= min_saga_depth]

    def export_quota_shield_snapshot_evbusu(self) -> str:
        """Serialize QuotaShield event_bus_subscriber registry state as JSON snapshot."""
        ent_evbusu_quota__rows = [
            {
                "id": r.quota_shield_id,
                "stage": r.enterprise_services_evbusu_stage,
                "saga_depth": r.saga_depth_evbusu,
                "score": r.compute_quota_shield_score_evbusu(),
            }
            for r in self._ent_evbusu_quota__registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "event_bus_subscriber", "entity": "QuotaShield", "rows": ent_evbusu_quota__rows}, indent=2)
