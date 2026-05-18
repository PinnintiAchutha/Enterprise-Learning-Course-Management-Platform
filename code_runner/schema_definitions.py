"""Enterprise LMS Code Runner: Entity Schema & Type Annotations.

Domain Code: CDR | Module: code_runner.schema_definitions
Implements dataclass schemas, field constraints, and typed JSON serialization for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_SCHEMA_DEFINITIONS_VERSION = "2.6.1"
CDR_SCHEMA_DEFINITIONS_SEED = 151
CDR_SCHEMA_DEFINITIONS_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_SCHEMA_DEFINITIONS_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerSchemaDefinitionsDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.26
    peak_kb: float = 1.05
    pass_ratio: float = 71.0
    ast_nodes: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "schema_definitions"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_schema_definitions_151"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_cdr_map(self) -> Dict[str, Any]:
        """Convert AstSandbox descriptor to canonical dictionary."""
        return {
            "code_runner_uid": self.code_runner_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "cpu_millis": self.cpu_millis,
            "peak_kb": self.peak_kb,
            "pass_ratio": self.pass_ratio,
            "ast_nodes": self.ast_nodes,
            "signature": self.signature_cdr(),
        }

class CodeRunnerSchemaDefinitionsService:
    """Specialized Entity Schema & Type Annotations controller for Code Runner (CDR)."""

    def __init__(self, capacity: int = 251):
        self.capacity = capacity
        self._code_runner_schema_definitions_items: Dict[str, CodeRunnerSchemaDefinitionsDescriptor] = {}
        self._code_runner_schema_definitions_events: List[str] = []

    def register_ast_sandbox_cdr(self, item: CodeRunnerSchemaDefinitionsDescriptor) -> CodeRunnerSchemaDefinitionsDescriptor:
        """Register AstSandbox descriptor inside Code Runner schema_definitions."""
        uid = item.code_runner_uid
        self._code_runner_schema_definitions_items[uid] = item
        self._code_runner_schema_definitions_events.append(f"CDR:SCHEMA_DEFINITIONS:REG:{uid}")
        return item

    def summarize_memory_limit_cdr(self) -> Dict[str, Any]:
        """Summarize cpu_millis and peak_kb across registered MemoryLimit records."""
        items = list(self._code_runner_schema_definitions_items.values())
        if not items:
            return {"domain": "code_runner", "archetype": "schema_definitions", "count": 0, "cpu_millis_avg": 0.0}
        avg_m0 = sum(getattr(it, "cpu_millis", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peak_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "code_runner",
            "archetype": "schema_definitions",
            "count": len(items),
            "cpu_millis_avg": round(avg_m0, 4),
            "peak_kb_avg": round(avg_m1, 4),
        }

@dataclass
class CodeRunnerSchemaDefinitionsAstSandboxRecord:
    """Entity Schema & Type Annotations record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_scde_stage: str = "PARSED"
    cpu_millis_scde: float = 5.0
    cdr_scde_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "scde", "ast_sandbox"])
    cdr_scde_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_scde(self, weight: float = 1.66) -> float:
        """Evaluate scde weighted cpu_millis score for AstSandbox."""
        cdr_scde_ast_sa_raw = (self.cpu_millis_scde * weight) + 3.0
        cdr_scde_ast_sa_clamped = max(2.0, min(51.0, cdr_scde_ast_sa_raw))
        return round(cdr_scde_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox schema_definitions invariants and cpu_millis bounds [2.0, 51.0]."""
        cdr_scde_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_scde_ast_sa_issues.append("CDR-scde-01: missing ast_sandbox_id")
        if self.cpu_millis_scde < 2.0 or self.cpu_millis_scde > 51.0:
            cdr_scde_ast_sa_issues.append(f"CDR-scde-01: cpu_millis={self.cpu_millis_scde} outside [2.0, 51.0]")
        if self.code_runner_scde_stage not in CDR_SCHEMA_DEFINITIONS_STATES:
            cdr_scde_ast_sa_issues.append(f"CDR-scde-01: invalid stage {self.code_runner_scde_stage}")
        return len(cdr_scde_ast_sa_issues) == 0, cdr_scde_ast_sa_issues


class CodeRunnerSchemaDefinitionsAstSandboxProcessor:
    """Entity Schema & Type Annotations processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 51
    CDR_AST_SANDBOX_FACTOR = 1.66

    def __init__(self):
        self._cdr_scde_ast_sa_registry: Dict[str, CodeRunnerSchemaDefinitionsAstSandboxRecord] = {}
        self._cdr_scde_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_scde(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerSchemaDefinitionsAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in schema_definitions."""
        cdr_scde_ast_sa_rec = CodeRunnerSchemaDefinitionsAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_scde_stage=stage,
            cpu_millis_scde=float(value),
        )
        self._cdr_scde_ast_sa_registry[rec_id] = cdr_scde_ast_sa_rec
        self._cdr_scde_ast_sa_audit.append(f"CDR:scde:AstSandbox:{rec_id}={value:.2f}")
        return cdr_scde_ast_sa_rec

    def evaluate_ast_sandbox_cohort(self, cdr_scde_ast_sa_samples: List[float]) -> Dict[str, Any]:
        """Compute AstSandbox cohort dispersion and z-score outlier count."""
        if not cdr_scde_ast_sa_samples:
            return {"entity": "AstSandbox", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_scde_ast_sa_scaled = [round((v * self.CDR_AST_SANDBOX_FACTOR) + 3.0, 4) for v in cdr_scde_ast_sa_samples]
        cdr_scde_ast_sa_n = len(cdr_scde_ast_sa_scaled)
        cdr_scde_ast_sa_mean = sum(cdr_scde_ast_sa_scaled) / float(cdr_scde_ast_sa_n)
        cdr_scde_ast_sa_var = sum((x - cdr_scde_ast_sa_mean) ** 2 for x in cdr_scde_ast_sa_scaled) / float(cdr_scde_ast_sa_n)
        cdr_scde_ast_sa_std = math.sqrt(cdr_scde_ast_sa_var) or 1e-6
        cdr_scde_ast_sa_outliers = sum(1 for x in cdr_scde_ast_sa_scaled if abs(x - cdr_scde_ast_sa_mean) > 2.0 * cdr_scde_ast_sa_std)
        return {
            "entity": "AstSandbox",
            "metric": "cpu_millis",
            "count": cdr_scde_ast_sa_n,
            "mean": round(cdr_scde_ast_sa_mean, 4),
            "std_dev": round(cdr_scde_ast_sa_std, 4),
            "outliers": cdr_scde_ast_sa_outliers,
        }

    def filter_ast_sandbox_above_scde(self, min_cpu_millis: float = 2.0) -> List[CodeRunnerSchemaDefinitionsAstSandboxRecord]:
        """Return AstSandbox records in schema_definitions where cpu_millis_scde >= threshold."""
        return [r for r in self._cdr_scde_ast_sa_registry.values() if r.cpu_millis_scde >= min_cpu_millis]

    def export_ast_sandbox_snapshot_scde(self) -> str:
        """Serialize AstSandbox schema_definitions registry state as JSON snapshot."""
        cdr_scde_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_scde_stage,
                "cpu_millis": r.cpu_millis_scde,
                "score": r.compute_ast_sandbox_score_scde(),
            }
            for r in self._cdr_scde_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "schema_definitions", "entity": "AstSandbox", "rows": cdr_scde_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerSchemaDefinitionsMemoryLimitRecord:
    """Entity Schema & Type Annotations record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_scde_stage: str = "SANDBOXED"
    peak_kb_scde: float = 17.0
    cdr_scde_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "scde", "memory_limit"])
    cdr_scde_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_scde(self, weight: float = 1.83) -> float:
        """Evaluate scde weighted peak_kb score for MemoryLimit."""
        cdr_scde_memory_raw = (self.peak_kb_scde * weight) + 4.0
        cdr_scde_memory_clamped = max(13.0, min(80.0, cdr_scde_memory_raw))
        return round(cdr_scde_memory_clamped, 4)

    def validate_memory_limit_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit schema_definitions invariants and peak_kb bounds [13.0, 80.0]."""
        cdr_scde_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_scde_memory_issues.append("CDR-scde-02: missing memory_limit_id")
        if self.peak_kb_scde < 13.0 or self.peak_kb_scde > 80.0:
            cdr_scde_memory_issues.append(f"CDR-scde-02: peak_kb={self.peak_kb_scde} outside [13.0, 80.0]")
        if self.code_runner_scde_stage not in CDR_SCHEMA_DEFINITIONS_STATES:
            cdr_scde_memory_issues.append(f"CDR-scde-02: invalid stage {self.code_runner_scde_stage}")
        return len(cdr_scde_memory_issues) == 0, cdr_scde_memory_issues


class CodeRunnerSchemaDefinitionsMemoryLimitProcessor:
    """Entity Schema & Type Annotations processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 80
    CDR_MEMORY_LIMIT_FACTOR = 1.83

    def __init__(self):
        self._cdr_scde_memory_registry: Dict[str, CodeRunnerSchemaDefinitionsMemoryLimitRecord] = {}
        self._cdr_scde_memory_audit: List[str] = []

    def upsert_memory_limit_scde(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerSchemaDefinitionsMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in schema_definitions."""
        cdr_scde_memory_rec = CodeRunnerSchemaDefinitionsMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_scde_stage=stage,
            peak_kb_scde=float(value),
        )
        self._cdr_scde_memory_registry[rec_id] = cdr_scde_memory_rec
        self._cdr_scde_memory_audit.append(f"CDR:scde:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_scde_memory_rec

    def smooth_memory_limit_series(self, cdr_scde_memory_series: List[float], alpha: float = 0.47) -> Dict[str, Any]:
        """Apply exponential smoothing over MemoryLimit peak_kb time series."""
        if not cdr_scde_memory_series:
            return {"entity": "MemoryLimit", "mode": "ema_scde", "ema": 0.0, "slope": 0.0}
        cdr_scde_memory_ema = cdr_scde_memory_series[0] * self.CDR_MEMORY_LIMIT_FACTOR
        cdr_scde_memory_prev = cdr_scde_memory_ema
        for cdr_scde_memory_pt in cdr_scde_memory_series[1:]:
            cdr_scde_memory_prev = cdr_scde_memory_ema
            cdr_scde_memory_adj = (cdr_scde_memory_pt * self.CDR_MEMORY_LIMIT_FACTOR) + 4.0
            cdr_scde_memory_ema = (alpha * cdr_scde_memory_adj) + ((1.0 - alpha) * cdr_scde_memory_ema)
        return {
            "entity": "MemoryLimit",
            "metric": "peak_kb",
            "ema": round(cdr_scde_memory_ema, 4),
            "slope": round(cdr_scde_memory_ema - cdr_scde_memory_prev, 4),
        }

    def filter_memory_limit_above_scde(self, min_peak_kb: float = 16.5) -> List[CodeRunnerSchemaDefinitionsMemoryLimitRecord]:
        """Return MemoryLimit records in schema_definitions where peak_kb_scde >= threshold."""
        return [r for r in self._cdr_scde_memory_registry.values() if r.peak_kb_scde >= min_peak_kb]

    def export_memory_limit_snapshot_scde(self) -> str:
        """Serialize MemoryLimit schema_definitions registry state as JSON snapshot."""
        cdr_scde_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_scde_stage,
                "peak_kb": r.peak_kb_scde,
                "score": r.compute_memory_limit_score_scde(),
            }
            for r in self._cdr_scde_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "schema_definitions", "entity": "MemoryLimit", "rows": cdr_scde_memory_rows}, indent=2)

@dataclass
class CodeRunnerSchemaDefinitionsTestHarnessRecord:
    """Entity Schema & Type Annotations record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_scde_stage: str = "EXECUTED"
    pass_ratio_scde: float = 24.3
    cdr_scde_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "scde", "test_harness"])
    cdr_scde_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_scde(self, weight: float = 1.15) -> float:
        """Evaluate scde weighted pass_ratio score for TestHarness."""
        cdr_scde_test_h_raw = (self.pass_ratio_scde * weight) + 0.3
        cdr_scde_test_h_clamped = max(24.0, min(109.0, cdr_scde_test_h_raw))
        return round(cdr_scde_test_h_clamped, 4)

    def validate_test_harness_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness schema_definitions invariants and pass_ratio bounds [24.0, 109.0]."""
        cdr_scde_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_scde_test_h_issues.append("CDR-scde-03: missing test_harness_id")
        if self.pass_ratio_scde < 24.0 or self.pass_ratio_scde > 109.0:
            cdr_scde_test_h_issues.append(f"CDR-scde-03: pass_ratio={self.pass_ratio_scde} outside [24.0, 109.0]")
        if self.code_runner_scde_stage not in CDR_SCHEMA_DEFINITIONS_STATES:
            cdr_scde_test_h_issues.append(f"CDR-scde-03: invalid stage {self.code_runner_scde_stage}")
        return len(cdr_scde_test_h_issues) == 0, cdr_scde_test_h_issues


class CodeRunnerSchemaDefinitionsTestHarnessProcessor:
    """Entity Schema & Type Annotations processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 109
    CDR_TEST_HARNESS_FACTOR = 1.15

    def __init__(self):
        self._cdr_scde_test_h_registry: Dict[str, CodeRunnerSchemaDefinitionsTestHarnessRecord] = {}
        self._cdr_scde_test_h_audit: List[str] = []

    def upsert_test_harness_scde(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerSchemaDefinitionsTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in schema_definitions."""
        cdr_scde_test_h_rec = CodeRunnerSchemaDefinitionsTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_scde_stage=stage,
            pass_ratio_scde=float(value),
        )
        self._cdr_scde_test_h_registry[rec_id] = cdr_scde_test_h_rec
        self._cdr_scde_test_h_audit.append(f"CDR:scde:TestHarness:{rec_id}={value:.2f}")
        return cdr_scde_test_h_rec

    def quantiles_test_harness_band(self, cdr_scde_test_h_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TestHarness pass_ratio."""
        if not cdr_scde_test_h_values:
            return {"entity": "TestHarness", "mode": "quantile_scde", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_scde_test_h_sorted = sorted(round(v * self.CDR_TEST_HARNESS_FACTOR + 0.3, 4) for v in cdr_scde_test_h_values)
        cdr_scde_test_h_k = len(cdr_scde_test_h_sorted) - 1
        cdr_scde_test_h_p25 = cdr_scde_test_h_sorted[int(0.25 * cdr_scde_test_h_k)]
        cdr_scde_test_h_p50 = cdr_scde_test_h_sorted[int(0.50 * cdr_scde_test_h_k)]
        cdr_scde_test_h_p90 = cdr_scde_test_h_sorted[int(0.90 * cdr_scde_test_h_k)]
        return {
            "entity": "TestHarness",
            "metric": "pass_ratio",
            "p25": cdr_scde_test_h_p25,
            "p50": cdr_scde_test_h_p50,
            "p90": cdr_scde_test_h_p90,
        }

    def filter_test_harness_above_scde(self, min_pass_ratio: float = 31.0) -> List[CodeRunnerSchemaDefinitionsTestHarnessRecord]:
        """Return TestHarness records in schema_definitions where pass_ratio_scde >= threshold."""
        return [r for r in self._cdr_scde_test_h_registry.values() if r.pass_ratio_scde >= min_pass_ratio]

    def export_test_harness_snapshot_scde(self) -> str:
        """Serialize TestHarness schema_definitions registry state as JSON snapshot."""
        cdr_scde_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_scde_stage,
                "pass_ratio": r.pass_ratio_scde,
                "score": r.compute_test_harness_score_scde(),
            }
            for r in self._cdr_scde_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "schema_definitions", "entity": "TestHarness", "rows": cdr_scde_test_h_rows}, indent=2)

@dataclass
class CodeRunnerSchemaDefinitionsStdoutCaptureRecord:
    """Entity Schema & Type Annotations record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_scde_stage: str = "GRADED"
    ast_nodes_scde: float = 11.3
    cdr_scde_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "scde", "stdout_capture"])
    cdr_scde_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_scde(self, weight: float = 1.32) -> float:
        """Evaluate scde weighted ast_nodes score for StdoutCapture."""
        cdr_scde_stdout_raw = (self.ast_nodes_scde * weight) + 1.3
        cdr_scde_stdout_clamped = max(10.0, min(138.0, cdr_scde_stdout_raw))
        return round(cdr_scde_stdout_clamped, 4)

    def validate_stdout_capture_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture schema_definitions invariants and ast_nodes bounds [10.0, 138.0]."""
        cdr_scde_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_scde_stdout_issues.append("CDR-scde-04: missing stdout_capture_id")
        if self.ast_nodes_scde < 10.0 or self.ast_nodes_scde > 138.0:
            cdr_scde_stdout_issues.append(f"CDR-scde-04: ast_nodes={self.ast_nodes_scde} outside [10.0, 138.0]")
        if self.code_runner_scde_stage not in CDR_SCHEMA_DEFINITIONS_STATES:
            cdr_scde_stdout_issues.append(f"CDR-scde-04: invalid stage {self.code_runner_scde_stage}")
        return len(cdr_scde_stdout_issues) == 0, cdr_scde_stdout_issues


class CodeRunnerSchemaDefinitionsStdoutCaptureProcessor:
    """Entity Schema & Type Annotations processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 138
    CDR_STDOUT_CAPTURE_FACTOR = 1.32

    def __init__(self):
        self._cdr_scde_stdout_registry: Dict[str, CodeRunnerSchemaDefinitionsStdoutCaptureRecord] = {}
        self._cdr_scde_stdout_audit: List[str] = []

    def upsert_stdout_capture_scde(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerSchemaDefinitionsStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in schema_definitions."""
        cdr_scde_stdout_rec = CodeRunnerSchemaDefinitionsStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_scde_stage=stage,
            ast_nodes_scde=float(value),
        )
        self._cdr_scde_stdout_registry[rec_id] = cdr_scde_stdout_rec
        self._cdr_scde_stdout_audit.append(f"CDR:scde:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_scde_stdout_rec

    def audit_stdout_capture_drift(self, cdr_scde_stdout_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StdoutCapture threshold drift and integrity digest."""
        cdr_scde_stdout_breaches = [x for x in cdr_scde_stdout_obs if x < 10.0 or x > 138.0]
        cdr_scde_stdout_digest_src = f"CDR:scde:StdoutCapture:{len(cdr_scde_stdout_obs)}:{len(cdr_scde_stdout_breaches)}"
        cdr_scde_stdout_digest = hashlib.sha256(cdr_scde_stdout_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_scde_stdout_ratio = round(len(cdr_scde_stdout_breaches) / float(len(cdr_scde_stdout_obs)), 4) if cdr_scde_stdout_obs else 0.0
        return {
            "entity": "StdoutCapture",
            "total": len(cdr_scde_stdout_obs),
            "breaches": len(cdr_scde_stdout_breaches),
            "breach_ratio": cdr_scde_stdout_ratio,
            "digest": cdr_scde_stdout_digest,
        }

    def filter_stdout_capture_above_scde(self, min_ast_nodes: float = 20.5) -> List[CodeRunnerSchemaDefinitionsStdoutCaptureRecord]:
        """Return StdoutCapture records in schema_definitions where ast_nodes_scde >= threshold."""
        return [r for r in self._cdr_scde_stdout_registry.values() if r.ast_nodes_scde >= min_ast_nodes]

    def export_stdout_capture_snapshot_scde(self) -> str:
        """Serialize StdoutCapture schema_definitions registry state as JSON snapshot."""
        cdr_scde_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_scde_stage,
                "ast_nodes": r.ast_nodes_scde,
                "score": r.compute_stdout_capture_score_scde(),
            }
            for r in self._cdr_scde_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "schema_definitions", "entity": "StdoutCapture", "rows": cdr_scde_stdout_rows}, indent=2)

@dataclass
class CodeRunnerSchemaDefinitionsRuntimeQuotaRecord:
    """Entity Schema & Type Annotations record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_scde_stage: str = "PARSED"
    cpu_millis_scde: float = 23.3
    cdr_scde_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "scde", "runtime_quota"])
    cdr_scde_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_scde(self, weight: float = 1.49) -> float:
        """Evaluate scde weighted cpu_millis score for RuntimeQuota."""
        cdr_scde_runtim_raw = (self.cpu_millis_scde * weight) + 2.3
        cdr_scde_runtim_clamped = max(21.0, min(167.0, cdr_scde_runtim_raw))
        return round(cdr_scde_runtim_clamped, 4)

    def validate_runtime_quota_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota schema_definitions invariants and cpu_millis bounds [21.0, 167.0]."""
        cdr_scde_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_scde_runtim_issues.append("CDR-scde-05: missing runtime_quota_id")
        if self.cpu_millis_scde < 21.0 or self.cpu_millis_scde > 167.0:
            cdr_scde_runtim_issues.append(f"CDR-scde-05: cpu_millis={self.cpu_millis_scde} outside [21.0, 167.0]")
        if self.code_runner_scde_stage not in CDR_SCHEMA_DEFINITIONS_STATES:
            cdr_scde_runtim_issues.append(f"CDR-scde-05: invalid stage {self.code_runner_scde_stage}")
        return len(cdr_scde_runtim_issues) == 0, cdr_scde_runtim_issues


class CodeRunnerSchemaDefinitionsRuntimeQuotaProcessor:
    """Entity Schema & Type Annotations processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 167
    CDR_RUNTIME_QUOTA_FACTOR = 1.49

    def __init__(self):
        self._cdr_scde_runtim_registry: Dict[str, CodeRunnerSchemaDefinitionsRuntimeQuotaRecord] = {}
        self._cdr_scde_runtim_audit: List[str] = []

    def upsert_runtime_quota_scde(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerSchemaDefinitionsRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in schema_definitions."""
        cdr_scde_runtim_rec = CodeRunnerSchemaDefinitionsRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_scde_stage=stage,
            cpu_millis_scde=float(value),
        )
        self._cdr_scde_runtim_registry[rec_id] = cdr_scde_runtim_rec
        self._cdr_scde_runtim_audit.append(f"CDR:scde:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_scde_runtim_rec

    def entropy_runtime_quota_buckets(self, cdr_scde_runtim_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RuntimeQuota."""
        if not cdr_scde_runtim_points:
            return {"entity": "RuntimeQuota", "mode": "entropy_scde", "entropy": 0.0, "bins": bins}
        cdr_scde_runtim_lo, cdr_scde_runtim_hi = min(cdr_scde_runtim_points), max(cdr_scde_runtim_points)
        cdr_scde_runtim_span = (cdr_scde_runtim_hi - cdr_scde_runtim_lo) or 1.0
        cdr_scde_runtim_hist = [0] * bins
        for cdr_scde_runtim_p in cdr_scde_runtim_points:
            cdr_scde_runtim_bi = min(bins - 1, int(((cdr_scde_runtim_p - cdr_scde_runtim_lo) / cdr_scde_runtim_span) * bins))
            cdr_scde_runtim_hist[cdr_scde_runtim_bi] += 1
        cdr_scde_runtim_tot = float(len(cdr_scde_runtim_points))
        cdr_scde_runtim_ent = -sum((c / cdr_scde_runtim_tot) * math.log2(c / cdr_scde_runtim_tot) for c in cdr_scde_runtim_hist if c > 0)
        return {
            "entity": "RuntimeQuota",
            "bins": cdr_scde_runtim_hist,
            "entropy": round(cdr_scde_runtim_ent, 4),
        }

    def filter_runtime_quota_above_scde(self, min_cpu_millis: float = 35.0) -> List[CodeRunnerSchemaDefinitionsRuntimeQuotaRecord]:
        """Return RuntimeQuota records in schema_definitions where cpu_millis_scde >= threshold."""
        return [r for r in self._cdr_scde_runtim_registry.values() if r.cpu_millis_scde >= min_cpu_millis]

    def export_runtime_quota_snapshot_scde(self) -> str:
        """Serialize RuntimeQuota schema_definitions registry state as JSON snapshot."""
        cdr_scde_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_scde_stage,
                "cpu_millis": r.cpu_millis_scde,
                "score": r.compute_runtime_quota_score_scde(),
            }
            for r in self._cdr_scde_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "schema_definitions", "entity": "RuntimeQuota", "rows": cdr_scde_runtim_rows}, indent=2)

@dataclass
class CodeRunnerSchemaDefinitionsExitTraceRecord:
    """Entity Schema & Type Annotations record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_scde_stage: str = "SANDBOXED"
    peak_kb_scde: float = 10.3
    cdr_scde_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "scde", "exit_trace"])
    cdr_scde_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_scde(self, weight: float = 1.66) -> float:
        """Evaluate scde weighted peak_kb score for ExitTrace."""
        cdr_scde_exit_t_raw = (self.peak_kb_scde * weight) + 3.3
        cdr_scde_exit_t_clamped = max(7.0, min(196.0, cdr_scde_exit_t_raw))
        return round(cdr_scde_exit_t_clamped, 4)

    def validate_exit_trace_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace schema_definitions invariants and peak_kb bounds [7.0, 196.0]."""
        cdr_scde_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_scde_exit_t_issues.append("CDR-scde-06: missing exit_trace_id")
        if self.peak_kb_scde < 7.0 or self.peak_kb_scde > 196.0:
            cdr_scde_exit_t_issues.append(f"CDR-scde-06: peak_kb={self.peak_kb_scde} outside [7.0, 196.0]")
        if self.code_runner_scde_stage not in CDR_SCHEMA_DEFINITIONS_STATES:
            cdr_scde_exit_t_issues.append(f"CDR-scde-06: invalid stage {self.code_runner_scde_stage}")
        return len(cdr_scde_exit_t_issues) == 0, cdr_scde_exit_t_issues


class CodeRunnerSchemaDefinitionsExitTraceProcessor:
    """Entity Schema & Type Annotations processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 196
    CDR_EXIT_TRACE_FACTOR = 1.66

    def __init__(self):
        self._cdr_scde_exit_t_registry: Dict[str, CodeRunnerSchemaDefinitionsExitTraceRecord] = {}
        self._cdr_scde_exit_t_audit: List[str] = []

    def upsert_exit_trace_scde(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerSchemaDefinitionsExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in schema_definitions."""
        cdr_scde_exit_t_rec = CodeRunnerSchemaDefinitionsExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_scde_stage=stage,
            peak_kb_scde=float(value),
        )
        self._cdr_scde_exit_t_registry[rec_id] = cdr_scde_exit_t_rec
        self._cdr_scde_exit_t_audit.append(f"CDR:scde:ExitTrace:{rec_id}={value:.2f}")
        return cdr_scde_exit_t_rec

    def evaluate_exit_trace_cohort(self, cdr_scde_exit_t_samples: List[float]) -> Dict[str, Any]:
        """Compute ExitTrace cohort dispersion and z-score outlier count."""
        if not cdr_scde_exit_t_samples:
            return {"entity": "ExitTrace", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_scde_exit_t_scaled = [round((v * self.CDR_EXIT_TRACE_FACTOR) + 3.3, 4) for v in cdr_scde_exit_t_samples]
        cdr_scde_exit_t_n = len(cdr_scde_exit_t_scaled)
        cdr_scde_exit_t_mean = sum(cdr_scde_exit_t_scaled) / float(cdr_scde_exit_t_n)
        cdr_scde_exit_t_var = sum((x - cdr_scde_exit_t_mean) ** 2 for x in cdr_scde_exit_t_scaled) / float(cdr_scde_exit_t_n)
        cdr_scde_exit_t_std = math.sqrt(cdr_scde_exit_t_var) or 1e-6
        cdr_scde_exit_t_outliers = sum(1 for x in cdr_scde_exit_t_scaled if abs(x - cdr_scde_exit_t_mean) > 2.0 * cdr_scde_exit_t_std)
        return {
            "entity": "ExitTrace",
            "metric": "peak_kb",
            "count": cdr_scde_exit_t_n,
            "mean": round(cdr_scde_exit_t_mean, 4),
            "std_dev": round(cdr_scde_exit_t_std, 4),
            "outliers": cdr_scde_exit_t_outliers,
        }

    def filter_exit_trace_above_scde(self, min_peak_kb: float = 24.5) -> List[CodeRunnerSchemaDefinitionsExitTraceRecord]:
        """Return ExitTrace records in schema_definitions where peak_kb_scde >= threshold."""
        return [r for r in self._cdr_scde_exit_t_registry.values() if r.peak_kb_scde >= min_peak_kb]

    def export_exit_trace_snapshot_scde(self) -> str:
        """Serialize ExitTrace schema_definitions registry state as JSON snapshot."""
        cdr_scde_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_scde_stage,
                "peak_kb": r.peak_kb_scde,
                "score": r.compute_exit_trace_score_scde(),
            }
            for r in self._cdr_scde_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "schema_definitions", "entity": "ExitTrace", "rows": cdr_scde_exit_t_rows}, indent=2)
