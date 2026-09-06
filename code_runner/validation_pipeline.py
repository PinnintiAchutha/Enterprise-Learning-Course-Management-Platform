"""Enterprise LMS Code Runner: Business Invariant Validator.

Domain Code: CDR | Module: code_runner.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_VALIDATION_PIPELINE_VERSION = "2.6.9"
CDR_VALIDATION_PIPELINE_SEED = 179
CDR_VALIDATION_PIPELINE_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_VALIDATION_PIPELINE_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerValidationPipelineDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.54
    peak_kb: float = 2.45
    pass_ratio: float = 99.0
    ast_nodes: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_validation_pipeline_179"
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

class CodeRunnerValidationPipelineService:
    """Specialized Business Invariant Validator controller for Code Runner (CDR)."""

    def __init__(self, capacity: int = 279):
        self.capacity = capacity
        self._code_runner_validation_pipeline_items: Dict[str, CodeRunnerValidationPipelineDescriptor] = {}
        self._code_runner_validation_pipeline_events: List[str] = []

    def register_ast_sandbox_cdr(self, item: CodeRunnerValidationPipelineDescriptor) -> CodeRunnerValidationPipelineDescriptor:
        """Register AstSandbox descriptor inside Code Runner validation_pipeline."""
        uid = item.code_runner_uid
        self._code_runner_validation_pipeline_items[uid] = item
        self._code_runner_validation_pipeline_events.append(f"CDR:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_memory_limit_cdr(self) -> Dict[str, Any]:
        """Summarize cpu_millis and peak_kb across registered MemoryLimit records."""
        items = list(self._code_runner_validation_pipeline_items.values())
        if not items:
            return {"domain": "code_runner", "archetype": "validation_pipeline", "count": 0, "cpu_millis_avg": 0.0}
        avg_m0 = sum(getattr(it, "cpu_millis", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peak_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "code_runner",
            "archetype": "validation_pipeline",
            "count": len(items),
            "cpu_millis_avg": round(avg_m0, 4),
            "peak_kb_avg": round(avg_m1, 4),
        }

@dataclass
class CodeRunnerValidationPipelineAstSandboxRecord:
    """Business Invariant Validator record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_vapi_stage: str = "PARSED"
    cpu_millis_vapi: float = 7.0
    cdr_vapi_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "vapi", "ast_sandbox"])
    cdr_vapi_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_vapi(self, weight: float = 1.09) -> float:
        """Evaluate vapi weighted cpu_millis score for AstSandbox."""
        cdr_vapi_ast_sa_raw = (self.cpu_millis_vapi * weight) + 2.0
        cdr_vapi_ast_sa_clamped = max(5.0, min(79.0, cdr_vapi_ast_sa_raw))
        return round(cdr_vapi_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox validation_pipeline invariants and cpu_millis bounds [5.0, 79.0]."""
        cdr_vapi_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_vapi_ast_sa_issues.append("CDR-vapi-01: missing ast_sandbox_id")
        if self.cpu_millis_vapi < 5.0 or self.cpu_millis_vapi > 79.0:
            cdr_vapi_ast_sa_issues.append(f"CDR-vapi-01: cpu_millis={self.cpu_millis_vapi} outside [5.0, 79.0]")
        if self.code_runner_vapi_stage not in CDR_VALIDATION_PIPELINE_STATES:
            cdr_vapi_ast_sa_issues.append(f"CDR-vapi-01: invalid stage {self.code_runner_vapi_stage}")
        return len(cdr_vapi_ast_sa_issues) == 0, cdr_vapi_ast_sa_issues


class CodeRunnerValidationPipelineAstSandboxProcessor:
    """Business Invariant Validator processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 79
    CDR_AST_SANDBOX_FACTOR = 1.09

    def __init__(self):
        self._cdr_vapi_ast_sa_registry: Dict[str, CodeRunnerValidationPipelineAstSandboxRecord] = {}
        self._cdr_vapi_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_vapi(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerValidationPipelineAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in validation_pipeline."""
        cdr_vapi_ast_sa_rec = CodeRunnerValidationPipelineAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_vapi_stage=stage,
            cpu_millis_vapi=float(value),
        )
        self._cdr_vapi_ast_sa_registry[rec_id] = cdr_vapi_ast_sa_rec
        self._cdr_vapi_ast_sa_audit.append(f"CDR:vapi:AstSandbox:{rec_id}={value:.2f}")
        return cdr_vapi_ast_sa_rec

    def entropy_ast_sandbox_buckets(self, cdr_vapi_ast_sa_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AstSandbox."""
        if not cdr_vapi_ast_sa_points:
            return {"entity": "AstSandbox", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        cdr_vapi_ast_sa_lo, cdr_vapi_ast_sa_hi = min(cdr_vapi_ast_sa_points), max(cdr_vapi_ast_sa_points)
        cdr_vapi_ast_sa_span = (cdr_vapi_ast_sa_hi - cdr_vapi_ast_sa_lo) or 1.0
        cdr_vapi_ast_sa_hist = [0] * bins
        for cdr_vapi_ast_sa_p in cdr_vapi_ast_sa_points:
            cdr_vapi_ast_sa_bi = min(bins - 1, int(((cdr_vapi_ast_sa_p - cdr_vapi_ast_sa_lo) / cdr_vapi_ast_sa_span) * bins))
            cdr_vapi_ast_sa_hist[cdr_vapi_ast_sa_bi] += 1
        cdr_vapi_ast_sa_tot = float(len(cdr_vapi_ast_sa_points))
        cdr_vapi_ast_sa_ent = -sum((c / cdr_vapi_ast_sa_tot) * math.log2(c / cdr_vapi_ast_sa_tot) for c in cdr_vapi_ast_sa_hist if c > 0)
        return {
            "entity": "AstSandbox",
            "bins": cdr_vapi_ast_sa_hist,
            "entropy": round(cdr_vapi_ast_sa_ent, 4),
        }

    def filter_ast_sandbox_above_vapi(self, min_cpu_millis: float = 5.0) -> List[CodeRunnerValidationPipelineAstSandboxRecord]:
        """Return AstSandbox records in validation_pipeline where cpu_millis_vapi >= threshold."""
        return [r for r in self._cdr_vapi_ast_sa_registry.values() if r.cpu_millis_vapi >= min_cpu_millis]

    def export_ast_sandbox_snapshot_vapi(self) -> str:
        """Serialize AstSandbox validation_pipeline registry state as JSON snapshot."""
        cdr_vapi_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_vapi_stage,
                "cpu_millis": r.cpu_millis_vapi,
                "score": r.compute_ast_sandbox_score_vapi(),
            }
            for r in self._cdr_vapi_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "validation_pipeline", "entity": "AstSandbox", "rows": cdr_vapi_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerValidationPipelineMemoryLimitRecord:
    """Business Invariant Validator record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_vapi_stage: str = "SANDBOXED"
    peak_kb_vapi: float = 17.1
    cdr_vapi_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "vapi", "memory_limit"])
    cdr_vapi_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_vapi(self, weight: float = 1.26) -> float:
        """Evaluate vapi weighted peak_kb score for MemoryLimit."""
        cdr_vapi_memory_raw = (self.peak_kb_vapi * weight) + 1.1
        cdr_vapi_memory_clamped = max(16.0, min(108.0, cdr_vapi_memory_raw))
        return round(cdr_vapi_memory_clamped, 4)

    def validate_memory_limit_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit validation_pipeline invariants and peak_kb bounds [16.0, 108.0]."""
        cdr_vapi_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_vapi_memory_issues.append("CDR-vapi-02: missing memory_limit_id")
        if self.peak_kb_vapi < 16.0 or self.peak_kb_vapi > 108.0:
            cdr_vapi_memory_issues.append(f"CDR-vapi-02: peak_kb={self.peak_kb_vapi} outside [16.0, 108.0]")
        if self.code_runner_vapi_stage not in CDR_VALIDATION_PIPELINE_STATES:
            cdr_vapi_memory_issues.append(f"CDR-vapi-02: invalid stage {self.code_runner_vapi_stage}")
        return len(cdr_vapi_memory_issues) == 0, cdr_vapi_memory_issues


class CodeRunnerValidationPipelineMemoryLimitProcessor:
    """Business Invariant Validator processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 108
    CDR_MEMORY_LIMIT_FACTOR = 1.26

    def __init__(self):
        self._cdr_vapi_memory_registry: Dict[str, CodeRunnerValidationPipelineMemoryLimitRecord] = {}
        self._cdr_vapi_memory_audit: List[str] = []

    def upsert_memory_limit_vapi(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerValidationPipelineMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in validation_pipeline."""
        cdr_vapi_memory_rec = CodeRunnerValidationPipelineMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_vapi_stage=stage,
            peak_kb_vapi=float(value),
        )
        self._cdr_vapi_memory_registry[rec_id] = cdr_vapi_memory_rec
        self._cdr_vapi_memory_audit.append(f"CDR:vapi:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_vapi_memory_rec

    def evaluate_memory_limit_cohort(self, cdr_vapi_memory_samples: List[float]) -> Dict[str, Any]:
        """Compute MemoryLimit cohort dispersion and z-score outlier count."""
        if not cdr_vapi_memory_samples:
            return {"entity": "MemoryLimit", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_vapi_memory_scaled = [round((v * self.CDR_MEMORY_LIMIT_FACTOR) + 1.1, 4) for v in cdr_vapi_memory_samples]
        cdr_vapi_memory_n = len(cdr_vapi_memory_scaled)
        cdr_vapi_memory_mean = sum(cdr_vapi_memory_scaled) / float(cdr_vapi_memory_n)
        cdr_vapi_memory_var = sum((x - cdr_vapi_memory_mean) ** 2 for x in cdr_vapi_memory_scaled) / float(cdr_vapi_memory_n)
        cdr_vapi_memory_std = math.sqrt(cdr_vapi_memory_var) or 1e-6
        cdr_vapi_memory_outliers = sum(1 for x in cdr_vapi_memory_scaled if abs(x - cdr_vapi_memory_mean) > 2.0 * cdr_vapi_memory_std)
        return {
            "entity": "MemoryLimit",
            "metric": "peak_kb",
            "count": cdr_vapi_memory_n,
            "mean": round(cdr_vapi_memory_mean, 4),
            "std_dev": round(cdr_vapi_memory_std, 4),
            "outliers": cdr_vapi_memory_outliers,
        }

    def filter_memory_limit_above_vapi(self, min_peak_kb: float = 19.5) -> List[CodeRunnerValidationPipelineMemoryLimitRecord]:
        """Return MemoryLimit records in validation_pipeline where peak_kb_vapi >= threshold."""
        return [r for r in self._cdr_vapi_memory_registry.values() if r.peak_kb_vapi >= min_peak_kb]

    def export_memory_limit_snapshot_vapi(self) -> str:
        """Serialize MemoryLimit validation_pipeline registry state as JSON snapshot."""
        cdr_vapi_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_vapi_stage,
                "peak_kb": r.peak_kb_vapi,
                "score": r.compute_memory_limit_score_vapi(),
            }
            for r in self._cdr_vapi_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "validation_pipeline", "entity": "MemoryLimit", "rows": cdr_vapi_memory_rows}, indent=2)

@dataclass
class CodeRunnerValidationPipelineTestHarnessRecord:
    """Business Invariant Validator record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_vapi_stage: str = "EXECUTED"
    pass_ratio_vapi: float = 2.2
    cdr_vapi_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "vapi", "test_harness"])
    cdr_vapi_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_vapi(self, weight: float = 1.43) -> float:
        """Evaluate vapi weighted pass_ratio score for TestHarness."""
        cdr_vapi_test_h_raw = (self.pass_ratio_vapi * weight) + 0.2
        cdr_vapi_test_h_clamped = max(2.0, min(137.0, cdr_vapi_test_h_raw))
        return round(cdr_vapi_test_h_clamped, 4)

    def validate_test_harness_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness validation_pipeline invariants and pass_ratio bounds [2.0, 137.0]."""
        cdr_vapi_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_vapi_test_h_issues.append("CDR-vapi-03: missing test_harness_id")
        if self.pass_ratio_vapi < 2.0 or self.pass_ratio_vapi > 137.0:
            cdr_vapi_test_h_issues.append(f"CDR-vapi-03: pass_ratio={self.pass_ratio_vapi} outside [2.0, 137.0]")
        if self.code_runner_vapi_stage not in CDR_VALIDATION_PIPELINE_STATES:
            cdr_vapi_test_h_issues.append(f"CDR-vapi-03: invalid stage {self.code_runner_vapi_stage}")
        return len(cdr_vapi_test_h_issues) == 0, cdr_vapi_test_h_issues


class CodeRunnerValidationPipelineTestHarnessProcessor:
    """Business Invariant Validator processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 137
    CDR_TEST_HARNESS_FACTOR = 1.43

    def __init__(self):
        self._cdr_vapi_test_h_registry: Dict[str, CodeRunnerValidationPipelineTestHarnessRecord] = {}
        self._cdr_vapi_test_h_audit: List[str] = []

    def upsert_test_harness_vapi(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerValidationPipelineTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in validation_pipeline."""
        cdr_vapi_test_h_rec = CodeRunnerValidationPipelineTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_vapi_stage=stage,
            pass_ratio_vapi=float(value),
        )
        self._cdr_vapi_test_h_registry[rec_id] = cdr_vapi_test_h_rec
        self._cdr_vapi_test_h_audit.append(f"CDR:vapi:TestHarness:{rec_id}={value:.2f}")
        return cdr_vapi_test_h_rec

    def smooth_test_harness_series(self, cdr_vapi_test_h_series: List[float], alpha: float = 0.16) -> Dict[str, Any]:
        """Apply exponential smoothing over TestHarness pass_ratio time series."""
        if not cdr_vapi_test_h_series:
            return {"entity": "TestHarness", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        cdr_vapi_test_h_ema = cdr_vapi_test_h_series[0] * self.CDR_TEST_HARNESS_FACTOR
        cdr_vapi_test_h_prev = cdr_vapi_test_h_ema
        for cdr_vapi_test_h_pt in cdr_vapi_test_h_series[1:]:
            cdr_vapi_test_h_prev = cdr_vapi_test_h_ema
            cdr_vapi_test_h_adj = (cdr_vapi_test_h_pt * self.CDR_TEST_HARNESS_FACTOR) + 0.2
            cdr_vapi_test_h_ema = (alpha * cdr_vapi_test_h_adj) + ((1.0 - alpha) * cdr_vapi_test_h_ema)
        return {
            "entity": "TestHarness",
            "metric": "pass_ratio",
            "ema": round(cdr_vapi_test_h_ema, 4),
            "slope": round(cdr_vapi_test_h_ema - cdr_vapi_test_h_prev, 4),
        }

    def filter_test_harness_above_vapi(self, min_pass_ratio: float = 9.0) -> List[CodeRunnerValidationPipelineTestHarnessRecord]:
        """Return TestHarness records in validation_pipeline where pass_ratio_vapi >= threshold."""
        return [r for r in self._cdr_vapi_test_h_registry.values() if r.pass_ratio_vapi >= min_pass_ratio]

    def export_test_harness_snapshot_vapi(self) -> str:
        """Serialize TestHarness validation_pipeline registry state as JSON snapshot."""
        cdr_vapi_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_vapi_stage,
                "pass_ratio": r.pass_ratio_vapi,
                "score": r.compute_test_harness_score_vapi(),
            }
            for r in self._cdr_vapi_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "validation_pipeline", "entity": "TestHarness", "rows": cdr_vapi_test_h_rows}, indent=2)

@dataclass
class CodeRunnerValidationPipelineStdoutCaptureRecord:
    """Business Invariant Validator record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_vapi_stage: str = "GRADED"
    ast_nodes_vapi: float = 17.0
    cdr_vapi_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "vapi", "stdout_capture"])
    cdr_vapi_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_vapi(self, weight: float = 1.6) -> float:
        """Evaluate vapi weighted ast_nodes score for StdoutCapture."""
        cdr_vapi_stdout_raw = (self.ast_nodes_vapi * weight) + 4.0
        cdr_vapi_stdout_clamped = max(13.0, min(166.0, cdr_vapi_stdout_raw))
        return round(cdr_vapi_stdout_clamped, 4)

    def validate_stdout_capture_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture validation_pipeline invariants and ast_nodes bounds [13.0, 166.0]."""
        cdr_vapi_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_vapi_stdout_issues.append("CDR-vapi-04: missing stdout_capture_id")
        if self.ast_nodes_vapi < 13.0 or self.ast_nodes_vapi > 166.0:
            cdr_vapi_stdout_issues.append(f"CDR-vapi-04: ast_nodes={self.ast_nodes_vapi} outside [13.0, 166.0]")
        if self.code_runner_vapi_stage not in CDR_VALIDATION_PIPELINE_STATES:
            cdr_vapi_stdout_issues.append(f"CDR-vapi-04: invalid stage {self.code_runner_vapi_stage}")
        return len(cdr_vapi_stdout_issues) == 0, cdr_vapi_stdout_issues


class CodeRunnerValidationPipelineStdoutCaptureProcessor:
    """Business Invariant Validator processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 166
    CDR_STDOUT_CAPTURE_FACTOR = 1.6

    def __init__(self):
        self._cdr_vapi_stdout_registry: Dict[str, CodeRunnerValidationPipelineStdoutCaptureRecord] = {}
        self._cdr_vapi_stdout_audit: List[str] = []

    def upsert_stdout_capture_vapi(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerValidationPipelineStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in validation_pipeline."""
        cdr_vapi_stdout_rec = CodeRunnerValidationPipelineStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_vapi_stage=stage,
            ast_nodes_vapi=float(value),
        )
        self._cdr_vapi_stdout_registry[rec_id] = cdr_vapi_stdout_rec
        self._cdr_vapi_stdout_audit.append(f"CDR:vapi:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_vapi_stdout_rec

    def quantiles_stdout_capture_band(self, cdr_vapi_stdout_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StdoutCapture ast_nodes."""
        if not cdr_vapi_stdout_values:
            return {"entity": "StdoutCapture", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_vapi_stdout_sorted = sorted(round(v * self.CDR_STDOUT_CAPTURE_FACTOR + 4.0, 4) for v in cdr_vapi_stdout_values)
        cdr_vapi_stdout_k = len(cdr_vapi_stdout_sorted) - 1
        cdr_vapi_stdout_p25 = cdr_vapi_stdout_sorted[int(0.25 * cdr_vapi_stdout_k)]
        cdr_vapi_stdout_p50 = cdr_vapi_stdout_sorted[int(0.50 * cdr_vapi_stdout_k)]
        cdr_vapi_stdout_p90 = cdr_vapi_stdout_sorted[int(0.90 * cdr_vapi_stdout_k)]
        return {
            "entity": "StdoutCapture",
            "metric": "ast_nodes",
            "p25": cdr_vapi_stdout_p25,
            "p50": cdr_vapi_stdout_p50,
            "p90": cdr_vapi_stdout_p90,
        }

    def filter_stdout_capture_above_vapi(self, min_ast_nodes: float = 23.5) -> List[CodeRunnerValidationPipelineStdoutCaptureRecord]:
        """Return StdoutCapture records in validation_pipeline where ast_nodes_vapi >= threshold."""
        return [r for r in self._cdr_vapi_stdout_registry.values() if r.ast_nodes_vapi >= min_ast_nodes]

    def export_stdout_capture_snapshot_vapi(self) -> str:
        """Serialize StdoutCapture validation_pipeline registry state as JSON snapshot."""
        cdr_vapi_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_vapi_stage,
                "ast_nodes": r.ast_nodes_vapi,
                "score": r.compute_stdout_capture_score_vapi(),
            }
            for r in self._cdr_vapi_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "validation_pipeline", "entity": "StdoutCapture", "rows": cdr_vapi_stdout_rows}, indent=2)

@dataclass
class CodeRunnerValidationPipelineRuntimeQuotaRecord:
    """Business Invariant Validator record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_vapi_stage: str = "PARSED"
    cpu_millis_vapi: float = 27.1
    cdr_vapi_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "vapi", "runtime_quota"])
    cdr_vapi_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_vapi(self, weight: float = 1.77) -> float:
        """Evaluate vapi weighted cpu_millis score for RuntimeQuota."""
        cdr_vapi_runtim_raw = (self.cpu_millis_vapi * weight) + 3.1
        cdr_vapi_runtim_clamped = max(24.0, min(195.0, cdr_vapi_runtim_raw))
        return round(cdr_vapi_runtim_clamped, 4)

    def validate_runtime_quota_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota validation_pipeline invariants and cpu_millis bounds [24.0, 195.0]."""
        cdr_vapi_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_vapi_runtim_issues.append("CDR-vapi-05: missing runtime_quota_id")
        if self.cpu_millis_vapi < 24.0 or self.cpu_millis_vapi > 195.0:
            cdr_vapi_runtim_issues.append(f"CDR-vapi-05: cpu_millis={self.cpu_millis_vapi} outside [24.0, 195.0]")
        if self.code_runner_vapi_stage not in CDR_VALIDATION_PIPELINE_STATES:
            cdr_vapi_runtim_issues.append(f"CDR-vapi-05: invalid stage {self.code_runner_vapi_stage}")
        return len(cdr_vapi_runtim_issues) == 0, cdr_vapi_runtim_issues


class CodeRunnerValidationPipelineRuntimeQuotaProcessor:
    """Business Invariant Validator processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 195
    CDR_RUNTIME_QUOTA_FACTOR = 1.77

    def __init__(self):
        self._cdr_vapi_runtim_registry: Dict[str, CodeRunnerValidationPipelineRuntimeQuotaRecord] = {}
        self._cdr_vapi_runtim_audit: List[str] = []

    def upsert_runtime_quota_vapi(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerValidationPipelineRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in validation_pipeline."""
        cdr_vapi_runtim_rec = CodeRunnerValidationPipelineRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_vapi_stage=stage,
            cpu_millis_vapi=float(value),
        )
        self._cdr_vapi_runtim_registry[rec_id] = cdr_vapi_runtim_rec
        self._cdr_vapi_runtim_audit.append(f"CDR:vapi:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_vapi_runtim_rec

    def audit_runtime_quota_drift(self, cdr_vapi_runtim_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RuntimeQuota threshold drift and integrity digest."""
        cdr_vapi_runtim_breaches = [x for x in cdr_vapi_runtim_obs if x < 24.0 or x > 195.0]
        cdr_vapi_runtim_digest_src = f"CDR:vapi:RuntimeQuota:{len(cdr_vapi_runtim_obs)}:{len(cdr_vapi_runtim_breaches)}"
        cdr_vapi_runtim_digest = hashlib.sha256(cdr_vapi_runtim_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_vapi_runtim_ratio = round(len(cdr_vapi_runtim_breaches) / float(len(cdr_vapi_runtim_obs)), 4) if cdr_vapi_runtim_obs else 0.0
        return {
            "entity": "RuntimeQuota",
            "total": len(cdr_vapi_runtim_obs),
            "breaches": len(cdr_vapi_runtim_breaches),
            "breach_ratio": cdr_vapi_runtim_ratio,
            "digest": cdr_vapi_runtim_digest,
        }

    def filter_runtime_quota_above_vapi(self, min_cpu_millis: float = 38.0) -> List[CodeRunnerValidationPipelineRuntimeQuotaRecord]:
        """Return RuntimeQuota records in validation_pipeline where cpu_millis_vapi >= threshold."""
        return [r for r in self._cdr_vapi_runtim_registry.values() if r.cpu_millis_vapi >= min_cpu_millis]

    def export_runtime_quota_snapshot_vapi(self) -> str:
        """Serialize RuntimeQuota validation_pipeline registry state as JSON snapshot."""
        cdr_vapi_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_vapi_stage,
                "cpu_millis": r.cpu_millis_vapi,
                "score": r.compute_runtime_quota_score_vapi(),
            }
            for r in self._cdr_vapi_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "validation_pipeline", "entity": "RuntimeQuota", "rows": cdr_vapi_runtim_rows}, indent=2)

@dataclass
class CodeRunnerValidationPipelineExitTraceRecord:
    """Business Invariant Validator record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_vapi_stage: str = "SANDBOXED"
    peak_kb_vapi: float = 12.2
    cdr_vapi_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "vapi", "exit_trace"])
    cdr_vapi_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_vapi(self, weight: float = 1.09) -> float:
        """Evaluate vapi weighted peak_kb score for ExitTrace."""
        cdr_vapi_exit_t_raw = (self.peak_kb_vapi * weight) + 2.2
        cdr_vapi_exit_t_clamped = max(10.0, min(74.0, cdr_vapi_exit_t_raw))
        return round(cdr_vapi_exit_t_clamped, 4)

    def validate_exit_trace_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace validation_pipeline invariants and peak_kb bounds [10.0, 74.0]."""
        cdr_vapi_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_vapi_exit_t_issues.append("CDR-vapi-06: missing exit_trace_id")
        if self.peak_kb_vapi < 10.0 or self.peak_kb_vapi > 74.0:
            cdr_vapi_exit_t_issues.append(f"CDR-vapi-06: peak_kb={self.peak_kb_vapi} outside [10.0, 74.0]")
        if self.code_runner_vapi_stage not in CDR_VALIDATION_PIPELINE_STATES:
            cdr_vapi_exit_t_issues.append(f"CDR-vapi-06: invalid stage {self.code_runner_vapi_stage}")
        return len(cdr_vapi_exit_t_issues) == 0, cdr_vapi_exit_t_issues


class CodeRunnerValidationPipelineExitTraceProcessor:
    """Business Invariant Validator processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 74
    CDR_EXIT_TRACE_FACTOR = 1.09

    def __init__(self):
        self._cdr_vapi_exit_t_registry: Dict[str, CodeRunnerValidationPipelineExitTraceRecord] = {}
        self._cdr_vapi_exit_t_audit: List[str] = []

    def upsert_exit_trace_vapi(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerValidationPipelineExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in validation_pipeline."""
        cdr_vapi_exit_t_rec = CodeRunnerValidationPipelineExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_vapi_stage=stage,
            peak_kb_vapi=float(value),
        )
        self._cdr_vapi_exit_t_registry[rec_id] = cdr_vapi_exit_t_rec
        self._cdr_vapi_exit_t_audit.append(f"CDR:vapi:ExitTrace:{rec_id}={value:.2f}")
        return cdr_vapi_exit_t_rec

    def entropy_exit_trace_buckets(self, cdr_vapi_exit_t_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ExitTrace."""
        if not cdr_vapi_exit_t_points:
            return {"entity": "ExitTrace", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        cdr_vapi_exit_t_lo, cdr_vapi_exit_t_hi = min(cdr_vapi_exit_t_points), max(cdr_vapi_exit_t_points)
        cdr_vapi_exit_t_span = (cdr_vapi_exit_t_hi - cdr_vapi_exit_t_lo) or 1.0
        cdr_vapi_exit_t_hist = [0] * bins
        for cdr_vapi_exit_t_p in cdr_vapi_exit_t_points:
            cdr_vapi_exit_t_bi = min(bins - 1, int(((cdr_vapi_exit_t_p - cdr_vapi_exit_t_lo) / cdr_vapi_exit_t_span) * bins))
            cdr_vapi_exit_t_hist[cdr_vapi_exit_t_bi] += 1
        cdr_vapi_exit_t_tot = float(len(cdr_vapi_exit_t_points))
        cdr_vapi_exit_t_ent = -sum((c / cdr_vapi_exit_t_tot) * math.log2(c / cdr_vapi_exit_t_tot) for c in cdr_vapi_exit_t_hist if c > 0)
        return {
            "entity": "ExitTrace",
            "bins": cdr_vapi_exit_t_hist,
            "entropy": round(cdr_vapi_exit_t_ent, 4),
        }

    def filter_exit_trace_above_vapi(self, min_peak_kb: float = 27.5) -> List[CodeRunnerValidationPipelineExitTraceRecord]:
        """Return ExitTrace records in validation_pipeline where peak_kb_vapi >= threshold."""
        return [r for r in self._cdr_vapi_exit_t_registry.values() if r.peak_kb_vapi >= min_peak_kb]

    def export_exit_trace_snapshot_vapi(self) -> str:
        """Serialize ExitTrace validation_pipeline registry state as JSON snapshot."""
        cdr_vapi_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_vapi_stage,
                "peak_kb": r.peak_kb_vapi,
                "score": r.compute_exit_trace_score_vapi(),
            }
            for r in self._cdr_vapi_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "validation_pipeline", "entity": "ExitTrace", "rows": cdr_vapi_exit_t_rows}, indent=2)
