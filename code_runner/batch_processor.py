"""Enterprise LMS Code Runner: High-Throughput Batch Processor.

Domain Code: CDR | Module: code_runner.batch_processor
Implements chunked batch execution, checkpoint tracking, and retry isolation for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_BATCH_PROCESSOR_VERSION = "2.6.1"
CDR_BATCH_PROCESSOR_SEED = 221
CDR_BATCH_PROCESSOR_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_BATCH_PROCESSOR_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerBatchProcessorDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.46
    peak_kb: float = 1.55
    pass_ratio: float = 51.0
    ast_nodes: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "batch_processor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_batch_processor_221"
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

class CodeRunnerBatchProcessorRunner:
    """Chunked batch processor with dead-letter isolation for Code Runner (CDR)."""

    def __init__(self, chunk_size: int = 96):
        self.chunk_size = max(1, chunk_size)
        self._code_runner_dead_letters: List[Tuple[Any, str]] = []
        self._processed_count = 0

    def execute_ast_sandbox_batch(self, items: List[Any], handler: Callable[[Any], Any]) -> Dict[str, Any]:
        """Process AstSandbox items in deterministic chunks, isolating per-item errors."""
        results = []
        chunks = [items[i:i + self.chunk_size] for i in range(0, len(items), self.chunk_size)]
        for chunk in chunks:
            for item in chunk:
                try:
                    results.append(handler(item))
                    self._processed_count += 1
                except Exception as exc:
                    self._code_runner_dead_letters.append((item, str(exc)))
        return {
            "chunks": len(chunks),
            "succeeded": len(results),
            "failed": len(self._code_runner_dead_letters),
            "results": results,
        }

@dataclass
class CodeRunnerBatchProcessorAstSandboxRecord:
    """High-Throughput Batch Processor record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_bapr_stage: str = "PARSED"
    cpu_millis_bapr: float = 22.5
    cdr_bapr_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "bapr", "ast_sandbox"])
    cdr_bapr_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_bapr(self, weight: float = 1.51) -> float:
        """Evaluate bapr weighted cpu_millis score for AstSandbox."""
        cdr_bapr_ast_sa_raw = (self.cpu_millis_bapr * weight) + 0.5
        cdr_bapr_ast_sa_clamped = max(22.0, min(121.0, cdr_bapr_ast_sa_raw))
        return round(cdr_bapr_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_bapr(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox batch_processor invariants and cpu_millis bounds [22.0, 121.0]."""
        cdr_bapr_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_bapr_ast_sa_issues.append("CDR-bapr-01: missing ast_sandbox_id")
        if self.cpu_millis_bapr < 22.0 or self.cpu_millis_bapr > 121.0:
            cdr_bapr_ast_sa_issues.append(f"CDR-bapr-01: cpu_millis={self.cpu_millis_bapr} outside [22.0, 121.0]")
        if self.code_runner_bapr_stage not in CDR_BATCH_PROCESSOR_STATES:
            cdr_bapr_ast_sa_issues.append(f"CDR-bapr-01: invalid stage {self.code_runner_bapr_stage}")
        return len(cdr_bapr_ast_sa_issues) == 0, cdr_bapr_ast_sa_issues


class CodeRunnerBatchProcessorAstSandboxProcessor:
    """High-Throughput Batch Processor processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 121
    CDR_AST_SANDBOX_FACTOR = 1.51

    def __init__(self):
        self._cdr_bapr_ast_sa_registry: Dict[str, CodeRunnerBatchProcessorAstSandboxRecord] = {}
        self._cdr_bapr_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_bapr(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerBatchProcessorAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in batch_processor."""
        cdr_bapr_ast_sa_rec = CodeRunnerBatchProcessorAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_bapr_stage=stage,
            cpu_millis_bapr=float(value),
        )
        self._cdr_bapr_ast_sa_registry[rec_id] = cdr_bapr_ast_sa_rec
        self._cdr_bapr_ast_sa_audit.append(f"CDR:bapr:AstSandbox:{rec_id}={value:.2f}")
        return cdr_bapr_ast_sa_rec

    def evaluate_ast_sandbox_cohort(self, cdr_bapr_ast_sa_samples: List[float]) -> Dict[str, Any]:
        """Compute AstSandbox cohort dispersion and z-score outlier count."""
        if not cdr_bapr_ast_sa_samples:
            return {"entity": "AstSandbox", "mode": "zscore_bapr", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_bapr_ast_sa_scaled = [round((v * self.CDR_AST_SANDBOX_FACTOR) + 0.5, 4) for v in cdr_bapr_ast_sa_samples]
        cdr_bapr_ast_sa_n = len(cdr_bapr_ast_sa_scaled)
        cdr_bapr_ast_sa_mean = sum(cdr_bapr_ast_sa_scaled) / float(cdr_bapr_ast_sa_n)
        cdr_bapr_ast_sa_var = sum((x - cdr_bapr_ast_sa_mean) ** 2 for x in cdr_bapr_ast_sa_scaled) / float(cdr_bapr_ast_sa_n)
        cdr_bapr_ast_sa_std = math.sqrt(cdr_bapr_ast_sa_var) or 1e-6
        cdr_bapr_ast_sa_outliers = sum(1 for x in cdr_bapr_ast_sa_scaled if abs(x - cdr_bapr_ast_sa_mean) > 2.0 * cdr_bapr_ast_sa_std)
        return {
            "entity": "AstSandbox",
            "metric": "cpu_millis",
            "count": cdr_bapr_ast_sa_n,
            "mean": round(cdr_bapr_ast_sa_mean, 4),
            "std_dev": round(cdr_bapr_ast_sa_std, 4),
            "outliers": cdr_bapr_ast_sa_outliers,
        }

    def filter_ast_sandbox_above_bapr(self, min_cpu_millis: float = 22.0) -> List[CodeRunnerBatchProcessorAstSandboxRecord]:
        """Return AstSandbox records in batch_processor where cpu_millis_bapr >= threshold."""
        return [r for r in self._cdr_bapr_ast_sa_registry.values() if r.cpu_millis_bapr >= min_cpu_millis]

    def export_ast_sandbox_snapshot_bapr(self) -> str:
        """Serialize AstSandbox batch_processor registry state as JSON snapshot."""
        cdr_bapr_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_bapr_stage,
                "cpu_millis": r.cpu_millis_bapr,
                "score": r.compute_ast_sandbox_score_bapr(),
            }
            for r in self._cdr_bapr_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "batch_processor", "entity": "AstSandbox", "rows": cdr_bapr_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerBatchProcessorMemoryLimitRecord:
    """High-Throughput Batch Processor record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_bapr_stage: str = "SANDBOXED"
    peak_kb_bapr: float = 11.8
    cdr_bapr_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "bapr", "memory_limit"])
    cdr_bapr_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_bapr(self, weight: float = 1.68) -> float:
        """Evaluate bapr weighted peak_kb score for MemoryLimit."""
        cdr_bapr_memory_raw = (self.peak_kb_bapr * weight) + 3.8
        cdr_bapr_memory_clamped = max(8.0, min(150.0, cdr_bapr_memory_raw))
        return round(cdr_bapr_memory_clamped, 4)

    def validate_memory_limit_bounds_bapr(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit batch_processor invariants and peak_kb bounds [8.0, 150.0]."""
        cdr_bapr_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_bapr_memory_issues.append("CDR-bapr-02: missing memory_limit_id")
        if self.peak_kb_bapr < 8.0 or self.peak_kb_bapr > 150.0:
            cdr_bapr_memory_issues.append(f"CDR-bapr-02: peak_kb={self.peak_kb_bapr} outside [8.0, 150.0]")
        if self.code_runner_bapr_stage not in CDR_BATCH_PROCESSOR_STATES:
            cdr_bapr_memory_issues.append(f"CDR-bapr-02: invalid stage {self.code_runner_bapr_stage}")
        return len(cdr_bapr_memory_issues) == 0, cdr_bapr_memory_issues


class CodeRunnerBatchProcessorMemoryLimitProcessor:
    """High-Throughput Batch Processor processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 150
    CDR_MEMORY_LIMIT_FACTOR = 1.68

    def __init__(self):
        self._cdr_bapr_memory_registry: Dict[str, CodeRunnerBatchProcessorMemoryLimitRecord] = {}
        self._cdr_bapr_memory_audit: List[str] = []

    def upsert_memory_limit_bapr(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerBatchProcessorMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in batch_processor."""
        cdr_bapr_memory_rec = CodeRunnerBatchProcessorMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_bapr_stage=stage,
            peak_kb_bapr=float(value),
        )
        self._cdr_bapr_memory_registry[rec_id] = cdr_bapr_memory_rec
        self._cdr_bapr_memory_audit.append(f"CDR:bapr:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_bapr_memory_rec

    def smooth_memory_limit_series(self, cdr_bapr_memory_series: List[float], alpha: float = 0.57) -> Dict[str, Any]:
        """Apply exponential smoothing over MemoryLimit peak_kb time series."""
        if not cdr_bapr_memory_series:
            return {"entity": "MemoryLimit", "mode": "ema_bapr", "ema": 0.0, "slope": 0.0}
        cdr_bapr_memory_ema = cdr_bapr_memory_series[0] * self.CDR_MEMORY_LIMIT_FACTOR
        cdr_bapr_memory_prev = cdr_bapr_memory_ema
        for cdr_bapr_memory_pt in cdr_bapr_memory_series[1:]:
            cdr_bapr_memory_prev = cdr_bapr_memory_ema
            cdr_bapr_memory_adj = (cdr_bapr_memory_pt * self.CDR_MEMORY_LIMIT_FACTOR) + 3.8
            cdr_bapr_memory_ema = (alpha * cdr_bapr_memory_adj) + ((1.0 - alpha) * cdr_bapr_memory_ema)
        return {
            "entity": "MemoryLimit",
            "metric": "peak_kb",
            "ema": round(cdr_bapr_memory_ema, 4),
            "slope": round(cdr_bapr_memory_ema - cdr_bapr_memory_prev, 4),
        }

    def filter_memory_limit_above_bapr(self, min_peak_kb: float = 11.5) -> List[CodeRunnerBatchProcessorMemoryLimitRecord]:
        """Return MemoryLimit records in batch_processor where peak_kb_bapr >= threshold."""
        return [r for r in self._cdr_bapr_memory_registry.values() if r.peak_kb_bapr >= min_peak_kb]

    def export_memory_limit_snapshot_bapr(self) -> str:
        """Serialize MemoryLimit batch_processor registry state as JSON snapshot."""
        cdr_bapr_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_bapr_stage,
                "peak_kb": r.peak_kb_bapr,
                "score": r.compute_memory_limit_score_bapr(),
            }
            for r in self._cdr_bapr_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "batch_processor", "entity": "MemoryLimit", "rows": cdr_bapr_memory_rows}, indent=2)

@dataclass
class CodeRunnerBatchProcessorTestHarnessRecord:
    """High-Throughput Batch Processor record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_bapr_stage: str = "EXECUTED"
    pass_ratio_bapr: float = 21.4
    cdr_bapr_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "bapr", "test_harness"])
    cdr_bapr_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_bapr(self, weight: float = 1.0) -> float:
        """Evaluate bapr weighted pass_ratio score for TestHarness."""
        cdr_bapr_test_h_raw = (self.pass_ratio_bapr * weight) + 2.4
        cdr_bapr_test_h_clamped = max(19.0, min(179.0, cdr_bapr_test_h_raw))
        return round(cdr_bapr_test_h_clamped, 4)

    def validate_test_harness_bounds_bapr(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness batch_processor invariants and pass_ratio bounds [19.0, 179.0]."""
        cdr_bapr_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_bapr_test_h_issues.append("CDR-bapr-03: missing test_harness_id")
        if self.pass_ratio_bapr < 19.0 or self.pass_ratio_bapr > 179.0:
            cdr_bapr_test_h_issues.append(f"CDR-bapr-03: pass_ratio={self.pass_ratio_bapr} outside [19.0, 179.0]")
        if self.code_runner_bapr_stage not in CDR_BATCH_PROCESSOR_STATES:
            cdr_bapr_test_h_issues.append(f"CDR-bapr-03: invalid stage {self.code_runner_bapr_stage}")
        return len(cdr_bapr_test_h_issues) == 0, cdr_bapr_test_h_issues


class CodeRunnerBatchProcessorTestHarnessProcessor:
    """High-Throughput Batch Processor processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 179
    CDR_TEST_HARNESS_FACTOR = 1.0

    def __init__(self):
        self._cdr_bapr_test_h_registry: Dict[str, CodeRunnerBatchProcessorTestHarnessRecord] = {}
        self._cdr_bapr_test_h_audit: List[str] = []

    def upsert_test_harness_bapr(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerBatchProcessorTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in batch_processor."""
        cdr_bapr_test_h_rec = CodeRunnerBatchProcessorTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_bapr_stage=stage,
            pass_ratio_bapr=float(value),
        )
        self._cdr_bapr_test_h_registry[rec_id] = cdr_bapr_test_h_rec
        self._cdr_bapr_test_h_audit.append(f"CDR:bapr:TestHarness:{rec_id}={value:.2f}")
        return cdr_bapr_test_h_rec

    def quantiles_test_harness_band(self, cdr_bapr_test_h_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TestHarness pass_ratio."""
        if not cdr_bapr_test_h_values:
            return {"entity": "TestHarness", "mode": "quantile_bapr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_bapr_test_h_sorted = sorted(round(v * self.CDR_TEST_HARNESS_FACTOR + 2.4, 4) for v in cdr_bapr_test_h_values)
        cdr_bapr_test_h_k = len(cdr_bapr_test_h_sorted) - 1
        cdr_bapr_test_h_p25 = cdr_bapr_test_h_sorted[int(0.25 * cdr_bapr_test_h_k)]
        cdr_bapr_test_h_p50 = cdr_bapr_test_h_sorted[int(0.50 * cdr_bapr_test_h_k)]
        cdr_bapr_test_h_p90 = cdr_bapr_test_h_sorted[int(0.90 * cdr_bapr_test_h_k)]
        return {
            "entity": "TestHarness",
            "metric": "pass_ratio",
            "p25": cdr_bapr_test_h_p25,
            "p50": cdr_bapr_test_h_p50,
            "p90": cdr_bapr_test_h_p90,
        }

    def filter_test_harness_above_bapr(self, min_pass_ratio: float = 26.0) -> List[CodeRunnerBatchProcessorTestHarnessRecord]:
        """Return TestHarness records in batch_processor where pass_ratio_bapr >= threshold."""
        return [r for r in self._cdr_bapr_test_h_registry.values() if r.pass_ratio_bapr >= min_pass_ratio]

    def export_test_harness_snapshot_bapr(self) -> str:
        """Serialize TestHarness batch_processor registry state as JSON snapshot."""
        cdr_bapr_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_bapr_stage,
                "pass_ratio": r.pass_ratio_bapr,
                "score": r.compute_test_harness_score_bapr(),
            }
            for r in self._cdr_bapr_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "batch_processor", "entity": "TestHarness", "rows": cdr_bapr_test_h_rows}, indent=2)

@dataclass
class CodeRunnerBatchProcessorStdoutCaptureRecord:
    """High-Throughput Batch Processor record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_bapr_stage: str = "GRADED"
    ast_nodes_bapr: float = 6.0
    cdr_bapr_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "bapr", "stdout_capture"])
    cdr_bapr_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_bapr(self, weight: float = 1.17) -> float:
        """Evaluate bapr weighted ast_nodes score for StdoutCapture."""
        cdr_bapr_stdout_raw = (self.ast_nodes_bapr * weight) + 1.0
        cdr_bapr_stdout_clamped = max(5.0, min(58.0, cdr_bapr_stdout_raw))
        return round(cdr_bapr_stdout_clamped, 4)

    def validate_stdout_capture_bounds_bapr(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture batch_processor invariants and ast_nodes bounds [5.0, 58.0]."""
        cdr_bapr_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_bapr_stdout_issues.append("CDR-bapr-04: missing stdout_capture_id")
        if self.ast_nodes_bapr < 5.0 or self.ast_nodes_bapr > 58.0:
            cdr_bapr_stdout_issues.append(f"CDR-bapr-04: ast_nodes={self.ast_nodes_bapr} outside [5.0, 58.0]")
        if self.code_runner_bapr_stage not in CDR_BATCH_PROCESSOR_STATES:
            cdr_bapr_stdout_issues.append(f"CDR-bapr-04: invalid stage {self.code_runner_bapr_stage}")
        return len(cdr_bapr_stdout_issues) == 0, cdr_bapr_stdout_issues


class CodeRunnerBatchProcessorStdoutCaptureProcessor:
    """High-Throughput Batch Processor processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 58
    CDR_STDOUT_CAPTURE_FACTOR = 1.17

    def __init__(self):
        self._cdr_bapr_stdout_registry: Dict[str, CodeRunnerBatchProcessorStdoutCaptureRecord] = {}
        self._cdr_bapr_stdout_audit: List[str] = []

    def upsert_stdout_capture_bapr(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerBatchProcessorStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in batch_processor."""
        cdr_bapr_stdout_rec = CodeRunnerBatchProcessorStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_bapr_stage=stage,
            ast_nodes_bapr=float(value),
        )
        self._cdr_bapr_stdout_registry[rec_id] = cdr_bapr_stdout_rec
        self._cdr_bapr_stdout_audit.append(f"CDR:bapr:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_bapr_stdout_rec

    def audit_stdout_capture_drift(self, cdr_bapr_stdout_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StdoutCapture threshold drift and integrity digest."""
        cdr_bapr_stdout_breaches = [x for x in cdr_bapr_stdout_obs if x < 5.0 or x > 58.0]
        cdr_bapr_stdout_digest_src = f"CDR:bapr:StdoutCapture:{len(cdr_bapr_stdout_obs)}:{len(cdr_bapr_stdout_breaches)}"
        cdr_bapr_stdout_digest = hashlib.sha256(cdr_bapr_stdout_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_bapr_stdout_ratio = round(len(cdr_bapr_stdout_breaches) / float(len(cdr_bapr_stdout_obs)), 4) if cdr_bapr_stdout_obs else 0.0
        return {
            "entity": "StdoutCapture",
            "total": len(cdr_bapr_stdout_obs),
            "breaches": len(cdr_bapr_stdout_breaches),
            "breach_ratio": cdr_bapr_stdout_ratio,
            "digest": cdr_bapr_stdout_digest,
        }

    def filter_stdout_capture_above_bapr(self, min_ast_nodes: float = 15.5) -> List[CodeRunnerBatchProcessorStdoutCaptureRecord]:
        """Return StdoutCapture records in batch_processor where ast_nodes_bapr >= threshold."""
        return [r for r in self._cdr_bapr_stdout_registry.values() if r.ast_nodes_bapr >= min_ast_nodes]

    def export_stdout_capture_snapshot_bapr(self) -> str:
        """Serialize StdoutCapture batch_processor registry state as JSON snapshot."""
        cdr_bapr_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_bapr_stage,
                "ast_nodes": r.ast_nodes_bapr,
                "score": r.compute_stdout_capture_score_bapr(),
            }
            for r in self._cdr_bapr_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "batch_processor", "entity": "StdoutCapture", "rows": cdr_bapr_stdout_rows}, indent=2)

@dataclass
class CodeRunnerBatchProcessorRuntimeQuotaRecord:
    """High-Throughput Batch Processor record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_bapr_stage: str = "PARSED"
    cpu_millis_bapr: float = 20.3
    cdr_bapr_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "bapr", "runtime_quota"])
    cdr_bapr_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_bapr(self, weight: float = 1.34) -> float:
        """Evaluate bapr weighted cpu_millis score for RuntimeQuota."""
        cdr_bapr_runtim_raw = (self.cpu_millis_bapr * weight) + 4.3
        cdr_bapr_runtim_clamped = max(16.0, min(87.0, cdr_bapr_runtim_raw))
        return round(cdr_bapr_runtim_clamped, 4)

    def validate_runtime_quota_bounds_bapr(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota batch_processor invariants and cpu_millis bounds [16.0, 87.0]."""
        cdr_bapr_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_bapr_runtim_issues.append("CDR-bapr-05: missing runtime_quota_id")
        if self.cpu_millis_bapr < 16.0 or self.cpu_millis_bapr > 87.0:
            cdr_bapr_runtim_issues.append(f"CDR-bapr-05: cpu_millis={self.cpu_millis_bapr} outside [16.0, 87.0]")
        if self.code_runner_bapr_stage not in CDR_BATCH_PROCESSOR_STATES:
            cdr_bapr_runtim_issues.append(f"CDR-bapr-05: invalid stage {self.code_runner_bapr_stage}")
        return len(cdr_bapr_runtim_issues) == 0, cdr_bapr_runtim_issues


class CodeRunnerBatchProcessorRuntimeQuotaProcessor:
    """High-Throughput Batch Processor processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 87
    CDR_RUNTIME_QUOTA_FACTOR = 1.34

    def __init__(self):
        self._cdr_bapr_runtim_registry: Dict[str, CodeRunnerBatchProcessorRuntimeQuotaRecord] = {}
        self._cdr_bapr_runtim_audit: List[str] = []

    def upsert_runtime_quota_bapr(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerBatchProcessorRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in batch_processor."""
        cdr_bapr_runtim_rec = CodeRunnerBatchProcessorRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_bapr_stage=stage,
            cpu_millis_bapr=float(value),
        )
        self._cdr_bapr_runtim_registry[rec_id] = cdr_bapr_runtim_rec
        self._cdr_bapr_runtim_audit.append(f"CDR:bapr:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_bapr_runtim_rec

    def entropy_runtime_quota_buckets(self, cdr_bapr_runtim_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RuntimeQuota."""
        if not cdr_bapr_runtim_points:
            return {"entity": "RuntimeQuota", "mode": "entropy_bapr", "entropy": 0.0, "bins": bins}
        cdr_bapr_runtim_lo, cdr_bapr_runtim_hi = min(cdr_bapr_runtim_points), max(cdr_bapr_runtim_points)
        cdr_bapr_runtim_span = (cdr_bapr_runtim_hi - cdr_bapr_runtim_lo) or 1.0
        cdr_bapr_runtim_hist = [0] * bins
        for cdr_bapr_runtim_p in cdr_bapr_runtim_points:
            cdr_bapr_runtim_bi = min(bins - 1, int(((cdr_bapr_runtim_p - cdr_bapr_runtim_lo) / cdr_bapr_runtim_span) * bins))
            cdr_bapr_runtim_hist[cdr_bapr_runtim_bi] += 1
        cdr_bapr_runtim_tot = float(len(cdr_bapr_runtim_points))
        cdr_bapr_runtim_ent = -sum((c / cdr_bapr_runtim_tot) * math.log2(c / cdr_bapr_runtim_tot) for c in cdr_bapr_runtim_hist if c > 0)
        return {
            "entity": "RuntimeQuota",
            "bins": cdr_bapr_runtim_hist,
            "entropy": round(cdr_bapr_runtim_ent, 4),
        }

    def filter_runtime_quota_above_bapr(self, min_cpu_millis: float = 30.0) -> List[CodeRunnerBatchProcessorRuntimeQuotaRecord]:
        """Return RuntimeQuota records in batch_processor where cpu_millis_bapr >= threshold."""
        return [r for r in self._cdr_bapr_runtim_registry.values() if r.cpu_millis_bapr >= min_cpu_millis]

    def export_runtime_quota_snapshot_bapr(self) -> str:
        """Serialize RuntimeQuota batch_processor registry state as JSON snapshot."""
        cdr_bapr_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_bapr_stage,
                "cpu_millis": r.cpu_millis_bapr,
                "score": r.compute_runtime_quota_score_bapr(),
            }
            for r in self._cdr_bapr_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "batch_processor", "entity": "RuntimeQuota", "rows": cdr_bapr_runtim_rows}, indent=2)

@dataclass
class CodeRunnerBatchProcessorExitTraceRecord:
    """High-Throughput Batch Processor record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_bapr_stage: str = "SANDBOXED"
    peak_kb_bapr: float = 4.9
    cdr_bapr_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "bapr", "exit_trace"])
    cdr_bapr_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_bapr(self, weight: float = 1.51) -> float:
        """Evaluate bapr weighted peak_kb score for ExitTrace."""
        cdr_bapr_exit_t_raw = (self.peak_kb_bapr * weight) + 2.9
        cdr_bapr_exit_t_clamped = max(2.0, min(116.0, cdr_bapr_exit_t_raw))
        return round(cdr_bapr_exit_t_clamped, 4)

    def validate_exit_trace_bounds_bapr(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace batch_processor invariants and peak_kb bounds [2.0, 116.0]."""
        cdr_bapr_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_bapr_exit_t_issues.append("CDR-bapr-06: missing exit_trace_id")
        if self.peak_kb_bapr < 2.0 or self.peak_kb_bapr > 116.0:
            cdr_bapr_exit_t_issues.append(f"CDR-bapr-06: peak_kb={self.peak_kb_bapr} outside [2.0, 116.0]")
        if self.code_runner_bapr_stage not in CDR_BATCH_PROCESSOR_STATES:
            cdr_bapr_exit_t_issues.append(f"CDR-bapr-06: invalid stage {self.code_runner_bapr_stage}")
        return len(cdr_bapr_exit_t_issues) == 0, cdr_bapr_exit_t_issues


class CodeRunnerBatchProcessorExitTraceProcessor:
    """High-Throughput Batch Processor processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 116
    CDR_EXIT_TRACE_FACTOR = 1.51

    def __init__(self):
        self._cdr_bapr_exit_t_registry: Dict[str, CodeRunnerBatchProcessorExitTraceRecord] = {}
        self._cdr_bapr_exit_t_audit: List[str] = []

    def upsert_exit_trace_bapr(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerBatchProcessorExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in batch_processor."""
        cdr_bapr_exit_t_rec = CodeRunnerBatchProcessorExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_bapr_stage=stage,
            peak_kb_bapr=float(value),
        )
        self._cdr_bapr_exit_t_registry[rec_id] = cdr_bapr_exit_t_rec
        self._cdr_bapr_exit_t_audit.append(f"CDR:bapr:ExitTrace:{rec_id}={value:.2f}")
        return cdr_bapr_exit_t_rec

    def evaluate_exit_trace_cohort(self, cdr_bapr_exit_t_samples: List[float]) -> Dict[str, Any]:
        """Compute ExitTrace cohort dispersion and z-score outlier count."""
        if not cdr_bapr_exit_t_samples:
            return {"entity": "ExitTrace", "mode": "zscore_bapr", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_bapr_exit_t_scaled = [round((v * self.CDR_EXIT_TRACE_FACTOR) + 2.9, 4) for v in cdr_bapr_exit_t_samples]
        cdr_bapr_exit_t_n = len(cdr_bapr_exit_t_scaled)
        cdr_bapr_exit_t_mean = sum(cdr_bapr_exit_t_scaled) / float(cdr_bapr_exit_t_n)
        cdr_bapr_exit_t_var = sum((x - cdr_bapr_exit_t_mean) ** 2 for x in cdr_bapr_exit_t_scaled) / float(cdr_bapr_exit_t_n)
        cdr_bapr_exit_t_std = math.sqrt(cdr_bapr_exit_t_var) or 1e-6
        cdr_bapr_exit_t_outliers = sum(1 for x in cdr_bapr_exit_t_scaled if abs(x - cdr_bapr_exit_t_mean) > 2.0 * cdr_bapr_exit_t_std)
        return {
            "entity": "ExitTrace",
            "metric": "peak_kb",
            "count": cdr_bapr_exit_t_n,
            "mean": round(cdr_bapr_exit_t_mean, 4),
            "std_dev": round(cdr_bapr_exit_t_std, 4),
            "outliers": cdr_bapr_exit_t_outliers,
        }

    def filter_exit_trace_above_bapr(self, min_peak_kb: float = 19.5) -> List[CodeRunnerBatchProcessorExitTraceRecord]:
        """Return ExitTrace records in batch_processor where peak_kb_bapr >= threshold."""
        return [r for r in self._cdr_bapr_exit_t_registry.values() if r.peak_kb_bapr >= min_peak_kb]

    def export_exit_trace_snapshot_bapr(self) -> str:
        """Serialize ExitTrace batch_processor registry state as JSON snapshot."""
        cdr_bapr_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_bapr_stage,
                "peak_kb": r.peak_kb_bapr,
                "score": r.compute_exit_trace_score_bapr(),
            }
            for r in self._cdr_bapr_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "batch_processor", "entity": "ExitTrace", "rows": cdr_bapr_exit_t_rows}, indent=2)
