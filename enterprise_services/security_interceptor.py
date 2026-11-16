"""Enterprise LMS Enterprise Services: Security Boundary Interceptor.

Domain Code: ENT | Module: enterprise_services.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for ServiceMesh, TenantRouter, and ContractGate.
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

ENT_SECURITY_INTERCEPTOR_VERSION = "2.6.7"
ENT_SECURITY_INTERCEPTOR_SEED = 477
ENT_SECURITY_INTERCEPTOR_STATES = ('REGISTERED', 'ORCHESTRATED', 'COMPENSATED', 'SETTLED')
ENT_SECURITY_INTERCEPTOR_METRICS = ('throughput', 'saga_depth', 'retry_ratio', 'sla_margin')


@dataclass
class EnterpriseServicesSecurityInterceptorDescriptor:
    """Typed descriptor for Enterprise Services ServiceMesh (ENT)."""
    enterprise_services_uid: str = field(default_factory=lambda: f"ENT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ServiceMesh"
    lifecycle_state: str = "REGISTERED"
    throughput: float = 0.52
    saga_depth: float = 2.35
    retry_ratio: float = 37.0
    sla_margin: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["enterprise_services", "ent", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ent(self) -> str:
        """Generate deterministic SHA-256 signature for ServiceMesh."""
        raw_str = f"{self.enterprise_services_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.throughput:.4f}|ent_security_interceptor_477"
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

class EnterpriseServicesSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Enterprise Services (ENT)."""

    def __init__(self, capacity: float = 57.0, refill_per_sec: float = 4.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._enterprise_services_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_service_mesh_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for ServiceMesh actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._enterprise_services_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._enterprise_services_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._enterprise_services_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_tenant_router_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from TenantRouter input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class EnterpriseServicesSecurityInterceptorServiceMeshRecord:
    """Security Boundary Interceptor record for ServiceMesh in Enterprise Services (ENT)."""
    service_mesh_id: str
    enterprise_services_sein_stage: str = "REGISTERED"
    throughput_sein: float = 5.1
    ent_sein_servic_tags: List[str] = field(default_factory=lambda: ["ENT", "sein", "service_mesh"])
    ent_sein_servic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_service_mesh_score_sein(self, weight: float = 1.52) -> float:
        """Evaluate sein weighted throughput score for ServiceMesh."""
        ent_sein_servic_raw = (self.throughput_sein * weight) + 2.1
        ent_sein_servic_clamped = max(3.0, min(77.0, ent_sein_servic_raw))
        return round(ent_sein_servic_clamped, 4)

    def validate_service_mesh_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ServiceMesh security_interceptor invariants and throughput bounds [3.0, 77.0]."""
        ent_sein_servic_issues: List[str] = []
        if not self.service_mesh_id:
            ent_sein_servic_issues.append("ENT-sein-01: missing service_mesh_id")
        if self.throughput_sein < 3.0 or self.throughput_sein > 77.0:
            ent_sein_servic_issues.append(f"ENT-sein-01: throughput={self.throughput_sein} outside [3.0, 77.0]")
        if self.enterprise_services_sein_stage not in ENT_SECURITY_INTERCEPTOR_STATES:
            ent_sein_servic_issues.append(f"ENT-sein-01: invalid stage {self.enterprise_services_sein_stage}")
        return len(ent_sein_servic_issues) == 0, ent_sein_servic_issues


class EnterpriseServicesSecurityInterceptorServiceMeshProcessor:
    """Security Boundary Interceptor processor for ServiceMesh within Enterprise Services (ENT)."""

    ENT_SERVICE_MESH_LIMIT = 77
    ENT_SERVICE_MESH_FACTOR = 1.52

    def __init__(self):
        self._ent_sein_servic_registry: Dict[str, EnterpriseServicesSecurityInterceptorServiceMeshRecord] = {}
        self._ent_sein_servic_audit: List[str] = []

    def upsert_service_mesh_sein(self, rec_id: str, value: float, stage: str = "REGISTERED") -> EnterpriseServicesSecurityInterceptorServiceMeshRecord:
        """Create or update ServiceMesh record with throughput in security_interceptor."""
        ent_sein_servic_rec = EnterpriseServicesSecurityInterceptorServiceMeshRecord(
            service_mesh_id=rec_id,
            enterprise_services_sein_stage=stage,
            throughput_sein=float(value),
        )
        self._ent_sein_servic_registry[rec_id] = ent_sein_servic_rec
        self._ent_sein_servic_audit.append(f"ENT:sein:ServiceMesh:{rec_id}={value:.2f}")
        return ent_sein_servic_rec

    def entropy_service_mesh_buckets(self, ent_sein_servic_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ServiceMesh."""
        if not ent_sein_servic_points:
            return {"entity": "ServiceMesh", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        ent_sein_servic_lo, ent_sein_servic_hi = min(ent_sein_servic_points), max(ent_sein_servic_points)
        ent_sein_servic_span = (ent_sein_servic_hi - ent_sein_servic_lo) or 1.0
        ent_sein_servic_hist = [0] * bins
        for ent_sein_servic_p in ent_sein_servic_points:
            ent_sein_servic_bi = min(bins - 1, int(((ent_sein_servic_p - ent_sein_servic_lo) / ent_sein_servic_span) * bins))
            ent_sein_servic_hist[ent_sein_servic_bi] += 1
        ent_sein_servic_tot = float(len(ent_sein_servic_points))
        ent_sein_servic_ent = -sum((c / ent_sein_servic_tot) * math.log2(c / ent_sein_servic_tot) for c in ent_sein_servic_hist if c > 0)
        return {
            "entity": "ServiceMesh",
            "bins": ent_sein_servic_hist,
            "entropy": round(ent_sein_servic_ent, 4),
        }

    def filter_service_mesh_above_sein(self, min_throughput: float = 3.0) -> List[EnterpriseServicesSecurityInterceptorServiceMeshRecord]:
        """Return ServiceMesh records in security_interceptor where throughput_sein >= threshold."""
        return [r for r in self._ent_sein_servic_registry.values() if r.throughput_sein >= min_throughput]

    def export_service_mesh_snapshot_sein(self) -> str:
        """Serialize ServiceMesh security_interceptor registry state as JSON snapshot."""
        ent_sein_servic_rows = [
            {
                "id": r.service_mesh_id,
                "stage": r.enterprise_services_sein_stage,
                "throughput": r.throughput_sein,
                "score": r.compute_service_mesh_score_sein(),
            }
            for r in self._ent_sein_servic_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "security_interceptor", "entity": "ServiceMesh", "rows": ent_sein_servic_rows}, indent=2)

@dataclass
class EnterpriseServicesSecurityInterceptorTenantRouterRecord:
    """Security Boundary Interceptor record for TenantRouter in Enterprise Services (ENT)."""
    tenant_router_id: str
    enterprise_services_sein_stage: str = "ORCHESTRATED"
    saga_depth_sein: float = 16.8
    ent_sein_tenant_tags: List[str] = field(default_factory=lambda: ["ENT", "sein", "tenant_router"])
    ent_sein_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_router_score_sein(self, weight: float = 1.69) -> float:
        """Evaluate sein weighted saga_depth score for TenantRouter."""
        ent_sein_tenant_raw = (self.saga_depth_sein * weight) + 2.8
        ent_sein_tenant_clamped = max(14.0, min(106.0, ent_sein_tenant_raw))
        return round(ent_sein_tenant_clamped, 4)

    def validate_tenant_router_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TenantRouter security_interceptor invariants and saga_depth bounds [14.0, 106.0]."""
        ent_sein_tenant_issues: List[str] = []
        if not self.tenant_router_id:
            ent_sein_tenant_issues.append("ENT-sein-02: missing tenant_router_id")
        if self.saga_depth_sein < 14.0 or self.saga_depth_sein > 106.0:
            ent_sein_tenant_issues.append(f"ENT-sein-02: saga_depth={self.saga_depth_sein} outside [14.0, 106.0]")
        if self.enterprise_services_sein_stage not in ENT_SECURITY_INTERCEPTOR_STATES:
            ent_sein_tenant_issues.append(f"ENT-sein-02: invalid stage {self.enterprise_services_sein_stage}")
        return len(ent_sein_tenant_issues) == 0, ent_sein_tenant_issues


class EnterpriseServicesSecurityInterceptorTenantRouterProcessor:
    """Security Boundary Interceptor processor for TenantRouter within Enterprise Services (ENT)."""

    ENT_TENANT_ROUTER_LIMIT = 106
    ENT_TENANT_ROUTER_FACTOR = 1.69

    def __init__(self):
        self._ent_sein_tenant_registry: Dict[str, EnterpriseServicesSecurityInterceptorTenantRouterRecord] = {}
        self._ent_sein_tenant_audit: List[str] = []

    def upsert_tenant_router_sein(self, rec_id: str, value: float, stage: str = "ORCHESTRATED") -> EnterpriseServicesSecurityInterceptorTenantRouterRecord:
        """Create or update TenantRouter record with saga_depth in security_interceptor."""
        ent_sein_tenant_rec = EnterpriseServicesSecurityInterceptorTenantRouterRecord(
            tenant_router_id=rec_id,
            enterprise_services_sein_stage=stage,
            saga_depth_sein=float(value),
        )
        self._ent_sein_tenant_registry[rec_id] = ent_sein_tenant_rec
        self._ent_sein_tenant_audit.append(f"ENT:sein:TenantRouter:{rec_id}={value:.2f}")
        return ent_sein_tenant_rec

    def evaluate_tenant_router_cohort(self, ent_sein_tenant_samples: List[float]) -> Dict[str, Any]:
        """Compute TenantRouter cohort dispersion and z-score outlier count."""
        if not ent_sein_tenant_samples:
            return {"entity": "TenantRouter", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        ent_sein_tenant_scaled = [round((v * self.ENT_TENANT_ROUTER_FACTOR) + 2.8, 4) for v in ent_sein_tenant_samples]
        ent_sein_tenant_n = len(ent_sein_tenant_scaled)
        ent_sein_tenant_mean = sum(ent_sein_tenant_scaled) / float(ent_sein_tenant_n)
        ent_sein_tenant_var = sum((x - ent_sein_tenant_mean) ** 2 for x in ent_sein_tenant_scaled) / float(ent_sein_tenant_n)
        ent_sein_tenant_std = math.sqrt(ent_sein_tenant_var) or 1e-6
        ent_sein_tenant_outliers = sum(1 for x in ent_sein_tenant_scaled if abs(x - ent_sein_tenant_mean) > 2.0 * ent_sein_tenant_std)
        return {
            "entity": "TenantRouter",
            "metric": "saga_depth",
            "count": ent_sein_tenant_n,
            "mean": round(ent_sein_tenant_mean, 4),
            "std_dev": round(ent_sein_tenant_std, 4),
            "outliers": ent_sein_tenant_outliers,
        }

    def filter_tenant_router_above_sein(self, min_saga_depth: float = 17.5) -> List[EnterpriseServicesSecurityInterceptorTenantRouterRecord]:
        """Return TenantRouter records in security_interceptor where saga_depth_sein >= threshold."""
        return [r for r in self._ent_sein_tenant_registry.values() if r.saga_depth_sein >= min_saga_depth]

    def export_tenant_router_snapshot_sein(self) -> str:
        """Serialize TenantRouter security_interceptor registry state as JSON snapshot."""
        ent_sein_tenant_rows = [
            {
                "id": r.tenant_router_id,
                "stage": r.enterprise_services_sein_stage,
                "saga_depth": r.saga_depth_sein,
                "score": r.compute_tenant_router_score_sein(),
            }
            for r in self._ent_sein_tenant_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "security_interceptor", "entity": "TenantRouter", "rows": ent_sein_tenant_rows}, indent=2)

@dataclass
class EnterpriseServicesSecurityInterceptorContractGateRecord:
    """Security Boundary Interceptor record for ContractGate in Enterprise Services (ENT)."""
    contract_gate_id: str
    enterprise_services_sein_stage: str = "COMPENSATED"
    retry_ratio_sein: float = 28.5
    ent_sein_contra_tags: List[str] = field(default_factory=lambda: ["ENT", "sein", "contract_gate"])
    ent_sein_contra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_contract_gate_score_sein(self, weight: float = 1.01) -> float:
        """Evaluate sein weighted retry_ratio score for ContractGate."""
        ent_sein_contra_raw = (self.retry_ratio_sein * weight) + 3.5
        ent_sein_contra_clamped = max(25.0, min(135.0, ent_sein_contra_raw))
        return round(ent_sein_contra_clamped, 4)

    def validate_contract_gate_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ContractGate security_interceptor invariants and retry_ratio bounds [25.0, 135.0]."""
        ent_sein_contra_issues: List[str] = []
        if not self.contract_gate_id:
            ent_sein_contra_issues.append("ENT-sein-03: missing contract_gate_id")
        if self.retry_ratio_sein < 25.0 or self.retry_ratio_sein > 135.0:
            ent_sein_contra_issues.append(f"ENT-sein-03: retry_ratio={self.retry_ratio_sein} outside [25.0, 135.0]")
        if self.enterprise_services_sein_stage not in ENT_SECURITY_INTERCEPTOR_STATES:
            ent_sein_contra_issues.append(f"ENT-sein-03: invalid stage {self.enterprise_services_sein_stage}")
        return len(ent_sein_contra_issues) == 0, ent_sein_contra_issues


class EnterpriseServicesSecurityInterceptorContractGateProcessor:
    """Security Boundary Interceptor processor for ContractGate within Enterprise Services (ENT)."""

    ENT_CONTRACT_GATE_LIMIT = 135
    ENT_CONTRACT_GATE_FACTOR = 1.01

    def __init__(self):
        self._ent_sein_contra_registry: Dict[str, EnterpriseServicesSecurityInterceptorContractGateRecord] = {}
        self._ent_sein_contra_audit: List[str] = []

    def upsert_contract_gate_sein(self, rec_id: str, value: float, stage: str = "COMPENSATED") -> EnterpriseServicesSecurityInterceptorContractGateRecord:
        """Create or update ContractGate record with retry_ratio in security_interceptor."""
        ent_sein_contra_rec = EnterpriseServicesSecurityInterceptorContractGateRecord(
            contract_gate_id=rec_id,
            enterprise_services_sein_stage=stage,
            retry_ratio_sein=float(value),
        )
        self._ent_sein_contra_registry[rec_id] = ent_sein_contra_rec
        self._ent_sein_contra_audit.append(f"ENT:sein:ContractGate:{rec_id}={value:.2f}")
        return ent_sein_contra_rec

    def smooth_contract_gate_series(self, ent_sein_contra_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over ContractGate retry_ratio time series."""
        if not ent_sein_contra_series:
            return {"entity": "ContractGate", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        ent_sein_contra_ema = ent_sein_contra_series[0] * self.ENT_CONTRACT_GATE_FACTOR
        ent_sein_contra_prev = ent_sein_contra_ema
        for ent_sein_contra_pt in ent_sein_contra_series[1:]:
            ent_sein_contra_prev = ent_sein_contra_ema
            ent_sein_contra_adj = (ent_sein_contra_pt * self.ENT_CONTRACT_GATE_FACTOR) + 3.5
            ent_sein_contra_ema = (alpha * ent_sein_contra_adj) + ((1.0 - alpha) * ent_sein_contra_ema)
        return {
            "entity": "ContractGate",
            "metric": "retry_ratio",
            "ema": round(ent_sein_contra_ema, 4),
            "slope": round(ent_sein_contra_ema - ent_sein_contra_prev, 4),
        }

    def filter_contract_gate_above_sein(self, min_retry_ratio: float = 32.0) -> List[EnterpriseServicesSecurityInterceptorContractGateRecord]:
        """Return ContractGate records in security_interceptor where retry_ratio_sein >= threshold."""
        return [r for r in self._ent_sein_contra_registry.values() if r.retry_ratio_sein >= min_retry_ratio]

    def export_contract_gate_snapshot_sein(self) -> str:
        """Serialize ContractGate security_interceptor registry state as JSON snapshot."""
        ent_sein_contra_rows = [
            {
                "id": r.contract_gate_id,
                "stage": r.enterprise_services_sein_stage,
                "retry_ratio": r.retry_ratio_sein,
                "score": r.compute_contract_gate_score_sein(),
            }
            for r in self._ent_sein_contra_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "security_interceptor", "entity": "ContractGate", "rows": ent_sein_contra_rows}, indent=2)

@dataclass
class EnterpriseServicesSecurityInterceptorSagaStepRecord:
    """Security Boundary Interceptor record for SagaStep in Enterprise Services (ENT)."""
    saga_step_id: str
    enterprise_services_sein_stage: str = "SETTLED"
    sla_margin_sein: float = 15.2
    ent_sein_saga_s_tags: List[str] = field(default_factory=lambda: ["ENT", "sein", "saga_step"])
    ent_sein_saga_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_saga_step_score_sein(self, weight: float = 1.18) -> float:
        """Evaluate sein weighted sla_margin score for SagaStep."""
        ent_sein_saga_s_raw = (self.sla_margin_sein * weight) + 4.2
        ent_sein_saga_s_clamped = max(11.0, min(164.0, ent_sein_saga_s_raw))
        return round(ent_sein_saga_s_clamped, 4)

    def validate_saga_step_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SagaStep security_interceptor invariants and sla_margin bounds [11.0, 164.0]."""
        ent_sein_saga_s_issues: List[str] = []
        if not self.saga_step_id:
            ent_sein_saga_s_issues.append("ENT-sein-04: missing saga_step_id")
        if self.sla_margin_sein < 11.0 or self.sla_margin_sein > 164.0:
            ent_sein_saga_s_issues.append(f"ENT-sein-04: sla_margin={self.sla_margin_sein} outside [11.0, 164.0]")
        if self.enterprise_services_sein_stage not in ENT_SECURITY_INTERCEPTOR_STATES:
            ent_sein_saga_s_issues.append(f"ENT-sein-04: invalid stage {self.enterprise_services_sein_stage}")
        return len(ent_sein_saga_s_issues) == 0, ent_sein_saga_s_issues


class EnterpriseServicesSecurityInterceptorSagaStepProcessor:
    """Security Boundary Interceptor processor for SagaStep within Enterprise Services (ENT)."""

    ENT_SAGA_STEP_LIMIT = 164
    ENT_SAGA_STEP_FACTOR = 1.18

    def __init__(self):
        self._ent_sein_saga_s_registry: Dict[str, EnterpriseServicesSecurityInterceptorSagaStepRecord] = {}
        self._ent_sein_saga_s_audit: List[str] = []

    def upsert_saga_step_sein(self, rec_id: str, value: float, stage: str = "SETTLED") -> EnterpriseServicesSecurityInterceptorSagaStepRecord:
        """Create or update SagaStep record with sla_margin in security_interceptor."""
        ent_sein_saga_s_rec = EnterpriseServicesSecurityInterceptorSagaStepRecord(
            saga_step_id=rec_id,
            enterprise_services_sein_stage=stage,
            sla_margin_sein=float(value),
        )
        self._ent_sein_saga_s_registry[rec_id] = ent_sein_saga_s_rec
        self._ent_sein_saga_s_audit.append(f"ENT:sein:SagaStep:{rec_id}={value:.2f}")
        return ent_sein_saga_s_rec

    def quantiles_saga_step_band(self, ent_sein_saga_s_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SagaStep sla_margin."""
        if not ent_sein_saga_s_values:
            return {"entity": "SagaStep", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ent_sein_saga_s_sorted = sorted(round(v * self.ENT_SAGA_STEP_FACTOR + 4.2, 4) for v in ent_sein_saga_s_values)
        ent_sein_saga_s_k = len(ent_sein_saga_s_sorted) - 1
        ent_sein_saga_s_p25 = ent_sein_saga_s_sorted[int(0.25 * ent_sein_saga_s_k)]
        ent_sein_saga_s_p50 = ent_sein_saga_s_sorted[int(0.50 * ent_sein_saga_s_k)]
        ent_sein_saga_s_p90 = ent_sein_saga_s_sorted[int(0.90 * ent_sein_saga_s_k)]
        return {
            "entity": "SagaStep",
            "metric": "sla_margin",
            "p25": ent_sein_saga_s_p25,
            "p50": ent_sein_saga_s_p50,
            "p90": ent_sein_saga_s_p90,
        }

    def filter_saga_step_above_sein(self, min_sla_margin: float = 21.5) -> List[EnterpriseServicesSecurityInterceptorSagaStepRecord]:
        """Return SagaStep records in security_interceptor where sla_margin_sein >= threshold."""
        return [r for r in self._ent_sein_saga_s_registry.values() if r.sla_margin_sein >= min_sla_margin]

    def export_saga_step_snapshot_sein(self) -> str:
        """Serialize SagaStep security_interceptor registry state as JSON snapshot."""
        ent_sein_saga_s_rows = [
            {
                "id": r.saga_step_id,
                "stage": r.enterprise_services_sein_stage,
                "sla_margin": r.sla_margin_sein,
                "score": r.compute_saga_step_score_sein(),
            }
            for r in self._ent_sein_saga_s_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "security_interceptor", "entity": "SagaStep", "rows": ent_sein_saga_s_rows}, indent=2)

@dataclass
class EnterpriseServicesSecurityInterceptorDeadLetterRecord:
    """Security Boundary Interceptor record for DeadLetter in Enterprise Services (ENT)."""
    dead_letter_id: str
    enterprise_services_sein_stage: str = "REGISTERED"
    throughput_sein: float = 22.2
    ent_sein_dead_l_tags: List[str] = field(default_factory=lambda: ["ENT", "sein", "dead_letter"])
    ent_sein_dead_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dead_letter_score_sein(self, weight: float = 1.35) -> float:
        """Evaluate sein weighted throughput score for DeadLetter."""
        ent_sein_dead_l_raw = (self.throughput_sein * weight) + 0.2
        ent_sein_dead_l_clamped = max(22.0, min(193.0, ent_sein_dead_l_raw))
        return round(ent_sein_dead_l_clamped, 4)

    def validate_dead_letter_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DeadLetter security_interceptor invariants and throughput bounds [22.0, 193.0]."""
        ent_sein_dead_l_issues: List[str] = []
        if not self.dead_letter_id:
            ent_sein_dead_l_issues.append("ENT-sein-05: missing dead_letter_id")
        if self.throughput_sein < 22.0 or self.throughput_sein > 193.0:
            ent_sein_dead_l_issues.append(f"ENT-sein-05: throughput={self.throughput_sein} outside [22.0, 193.0]")
        if self.enterprise_services_sein_stage not in ENT_SECURITY_INTERCEPTOR_STATES:
            ent_sein_dead_l_issues.append(f"ENT-sein-05: invalid stage {self.enterprise_services_sein_stage}")
        return len(ent_sein_dead_l_issues) == 0, ent_sein_dead_l_issues


class EnterpriseServicesSecurityInterceptorDeadLetterProcessor:
    """Security Boundary Interceptor processor for DeadLetter within Enterprise Services (ENT)."""

    ENT_DEAD_LETTER_LIMIT = 193
    ENT_DEAD_LETTER_FACTOR = 1.35

    def __init__(self):
        self._ent_sein_dead_l_registry: Dict[str, EnterpriseServicesSecurityInterceptorDeadLetterRecord] = {}
        self._ent_sein_dead_l_audit: List[str] = []

    def upsert_dead_letter_sein(self, rec_id: str, value: float, stage: str = "REGISTERED") -> EnterpriseServicesSecurityInterceptorDeadLetterRecord:
        """Create or update DeadLetter record with throughput in security_interceptor."""
        ent_sein_dead_l_rec = EnterpriseServicesSecurityInterceptorDeadLetterRecord(
            dead_letter_id=rec_id,
            enterprise_services_sein_stage=stage,
            throughput_sein=float(value),
        )
        self._ent_sein_dead_l_registry[rec_id] = ent_sein_dead_l_rec
        self._ent_sein_dead_l_audit.append(f"ENT:sein:DeadLetter:{rec_id}={value:.2f}")
        return ent_sein_dead_l_rec

    def audit_dead_letter_drift(self, ent_sein_dead_l_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DeadLetter threshold drift and integrity digest."""
        ent_sein_dead_l_breaches = [x for x in ent_sein_dead_l_obs if x < 22.0 or x > 193.0]
        ent_sein_dead_l_digest_src = f"ENT:sein:DeadLetter:{len(ent_sein_dead_l_obs)}:{len(ent_sein_dead_l_breaches)}"
        ent_sein_dead_l_digest = hashlib.sha256(ent_sein_dead_l_digest_src.encode("utf-8")).hexdigest()[:16]
        ent_sein_dead_l_ratio = round(len(ent_sein_dead_l_breaches) / float(len(ent_sein_dead_l_obs)), 4) if ent_sein_dead_l_obs else 0.0
        return {
            "entity": "DeadLetter",
            "total": len(ent_sein_dead_l_obs),
            "breaches": len(ent_sein_dead_l_breaches),
            "breach_ratio": ent_sein_dead_l_ratio,
            "digest": ent_sein_dead_l_digest,
        }

    def filter_dead_letter_above_sein(self, min_throughput: float = 36.0) -> List[EnterpriseServicesSecurityInterceptorDeadLetterRecord]:
        """Return DeadLetter records in security_interceptor where throughput_sein >= threshold."""
        return [r for r in self._ent_sein_dead_l_registry.values() if r.throughput_sein >= min_throughput]

    def export_dead_letter_snapshot_sein(self) -> str:
        """Serialize DeadLetter security_interceptor registry state as JSON snapshot."""
        ent_sein_dead_l_rows = [
            {
                "id": r.dead_letter_id,
                "stage": r.enterprise_services_sein_stage,
                "throughput": r.throughput_sein,
                "score": r.compute_dead_letter_score_sein(),
            }
            for r in self._ent_sein_dead_l_registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "security_interceptor", "entity": "DeadLetter", "rows": ent_sein_dead_l_rows}, indent=2)

@dataclass
class EnterpriseServicesSecurityInterceptorQuotaShieldRecord:
    """Security Boundary Interceptor record for QuotaShield in Enterprise Services (ENT)."""
    quota_shield_id: str
    enterprise_services_sein_stage: str = "ORCHESTRATED"
    saga_depth_sein: float = 8.9
    ent_sein_quota__tags: List[str] = field(default_factory=lambda: ["ENT", "sein", "quota_shield"])
    ent_sein_quota__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quota_shield_score_sein(self, weight: float = 1.52) -> float:
        """Evaluate sein weighted saga_depth score for QuotaShield."""
        ent_sein_quota__raw = (self.saga_depth_sein * weight) + 0.9
        ent_sein_quota__clamped = max(8.0, min(72.0, ent_sein_quota__raw))
        return round(ent_sein_quota__clamped, 4)

    def validate_quota_shield_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify QuotaShield security_interceptor invariants and saga_depth bounds [8.0, 72.0]."""
        ent_sein_quota__issues: List[str] = []
        if not self.quota_shield_id:
            ent_sein_quota__issues.append("ENT-sein-06: missing quota_shield_id")
        if self.saga_depth_sein < 8.0 or self.saga_depth_sein > 72.0:
            ent_sein_quota__issues.append(f"ENT-sein-06: saga_depth={self.saga_depth_sein} outside [8.0, 72.0]")
        if self.enterprise_services_sein_stage not in ENT_SECURITY_INTERCEPTOR_STATES:
            ent_sein_quota__issues.append(f"ENT-sein-06: invalid stage {self.enterprise_services_sein_stage}")
        return len(ent_sein_quota__issues) == 0, ent_sein_quota__issues


class EnterpriseServicesSecurityInterceptorQuotaShieldProcessor:
    """Security Boundary Interceptor processor for QuotaShield within Enterprise Services (ENT)."""

    ENT_QUOTA_SHIELD_LIMIT = 72
    ENT_QUOTA_SHIELD_FACTOR = 1.52

    def __init__(self):
        self._ent_sein_quota__registry: Dict[str, EnterpriseServicesSecurityInterceptorQuotaShieldRecord] = {}
        self._ent_sein_quota__audit: List[str] = []

    def upsert_quota_shield_sein(self, rec_id: str, value: float, stage: str = "ORCHESTRATED") -> EnterpriseServicesSecurityInterceptorQuotaShieldRecord:
        """Create or update QuotaShield record with saga_depth in security_interceptor."""
        ent_sein_quota__rec = EnterpriseServicesSecurityInterceptorQuotaShieldRecord(
            quota_shield_id=rec_id,
            enterprise_services_sein_stage=stage,
            saga_depth_sein=float(value),
        )
        self._ent_sein_quota__registry[rec_id] = ent_sein_quota__rec
        self._ent_sein_quota__audit.append(f"ENT:sein:QuotaShield:{rec_id}={value:.2f}")
        return ent_sein_quota__rec

    def entropy_quota_shield_buckets(self, ent_sein_quota__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for QuotaShield."""
        if not ent_sein_quota__points:
            return {"entity": "QuotaShield", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        ent_sein_quota__lo, ent_sein_quota__hi = min(ent_sein_quota__points), max(ent_sein_quota__points)
        ent_sein_quota__span = (ent_sein_quota__hi - ent_sein_quota__lo) or 1.0
        ent_sein_quota__hist = [0] * bins
        for ent_sein_quota__p in ent_sein_quota__points:
            ent_sein_quota__bi = min(bins - 1, int(((ent_sein_quota__p - ent_sein_quota__lo) / ent_sein_quota__span) * bins))
            ent_sein_quota__hist[ent_sein_quota__bi] += 1
        ent_sein_quota__tot = float(len(ent_sein_quota__points))
        ent_sein_quota__ent = -sum((c / ent_sein_quota__tot) * math.log2(c / ent_sein_quota__tot) for c in ent_sein_quota__hist if c > 0)
        return {
            "entity": "QuotaShield",
            "bins": ent_sein_quota__hist,
            "entropy": round(ent_sein_quota__ent, 4),
        }

    def filter_quota_shield_above_sein(self, min_saga_depth: float = 25.5) -> List[EnterpriseServicesSecurityInterceptorQuotaShieldRecord]:
        """Return QuotaShield records in security_interceptor where saga_depth_sein >= threshold."""
        return [r for r in self._ent_sein_quota__registry.values() if r.saga_depth_sein >= min_saga_depth]

    def export_quota_shield_snapshot_sein(self) -> str:
        """Serialize QuotaShield security_interceptor registry state as JSON snapshot."""
        ent_sein_quota__rows = [
            {
                "id": r.quota_shield_id,
                "stage": r.enterprise_services_sein_stage,
                "saga_depth": r.saga_depth_sein,
                "score": r.compute_quota_shield_score_sein(),
            }
            for r in self._ent_sein_quota__registry.values()
        ]
        return json.dumps({"domain": "enterprise_services", "module": "security_interceptor", "entity": "QuotaShield", "rows": ent_sein_quota__rows}, indent=2)
