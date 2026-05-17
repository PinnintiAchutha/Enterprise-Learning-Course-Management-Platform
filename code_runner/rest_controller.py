"""Enterprise LMS Code Runner: REST API Endpoint Controller.

Domain Code: CDR | Module: code_runner.rest_controller
Implements request validation, route dispatch, and structured response envelopes for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_REST_CONTROLLER_VERSION = "2.6.4"
CDR_REST_CONTROLLER_SEED = 214
CDR_REST_CONTROLLER_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_REST_CONTROLLER_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerRestControllerDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.39
    peak_kb: float = 1.2
    pass_ratio: float = 44.0
    ast_nodes: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_rest_controller_214"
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

class CodeRunnerRestControllerService:
    """Specialized REST API Endpoint Controller controller for Code Runner (CDR)."""

    def __init__(self, capacity: int = 314):
        self.capacity = capacity
        self._code_runner_rest_controller_items: Dict[str, CodeRunnerRestControllerDescriptor] = {}
        self._code_runner_rest_controller_events: List[str] = []

    def register_ast_sandbox_cdr(self, item: CodeRunnerRestControllerDescriptor) -> CodeRunnerRestControllerDescriptor:
        """Register AstSandbox descriptor inside Code Runner rest_controller."""
        uid = item.code_runner_uid
        self._code_runner_rest_controller_items[uid] = item
        self._code_runner_rest_controller_events.append(f"CDR:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_memory_limit_cdr(self) -> Dict[str, Any]:
        """Summarize cpu_millis and peak_kb across registered MemoryLimit records."""
        items = list(self._code_runner_rest_controller_items.values())
        if not items:
            return {"domain": "code_runner", "archetype": "rest_controller", "count": 0, "cpu_millis_avg": 0.0}
        avg_m0 = sum(getattr(it, "cpu_millis", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peak_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "code_runner",
            "archetype": "rest_controller",
            "count": len(items),
            "cpu_millis_avg": round(avg_m0, 4),
            "peak_kb_avg": round(avg_m1, 4),
        }

@dataclass
class CodeRunnerRestControllerAstSandboxRecord:
    """REST API Endpoint Controller record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_reco_stage: str = "PARSED"
    cpu_millis_reco: float = 18.1
    cdr_reco_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "reco", "ast_sandbox"])
    cdr_reco_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_reco(self, weight: float = 1.44) -> float:
        """Evaluate reco weighted cpu_millis score for AstSandbox."""
        cdr_reco_ast_sa_raw = (self.cpu_millis_reco * weight) + 3.1
        cdr_reco_ast_sa_clamped = max(15.0, min(114.0, cdr_reco_ast_sa_raw))
        return round(cdr_reco_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox rest_controller invariants and cpu_millis bounds [15.0, 114.0]."""
        cdr_reco_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_reco_ast_sa_issues.append("CDR-reco-01: missing ast_sandbox_id")
        if self.cpu_millis_reco < 15.0 or self.cpu_millis_reco > 114.0:
            cdr_reco_ast_sa_issues.append(f"CDR-reco-01: cpu_millis={self.cpu_millis_reco} outside [15.0, 114.0]")
        if self.code_runner_reco_stage not in CDR_REST_CONTROLLER_STATES:
            cdr_reco_ast_sa_issues.append(f"CDR-reco-01: invalid stage {self.code_runner_reco_stage}")
        return len(cdr_reco_ast_sa_issues) == 0, cdr_reco_ast_sa_issues


class CodeRunnerRestControllerAstSandboxProcessor:
    """REST API Endpoint Controller processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 114
    CDR_AST_SANDBOX_FACTOR = 1.44

    def __init__(self):
        self._cdr_reco_ast_sa_registry: Dict[str, CodeRunnerRestControllerAstSandboxRecord] = {}
        self._cdr_reco_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_reco(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerRestControllerAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in rest_controller."""
        cdr_reco_ast_sa_rec = CodeRunnerRestControllerAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_reco_stage=stage,
            cpu_millis_reco=float(value),
        )
        self._cdr_reco_ast_sa_registry[rec_id] = cdr_reco_ast_sa_rec
        self._cdr_reco_ast_sa_audit.append(f"CDR:reco:AstSandbox:{rec_id}={value:.2f}")
        return cdr_reco_ast_sa_rec

    def entropy_ast_sandbox_buckets(self, cdr_reco_ast_sa_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AstSandbox."""
        if not cdr_reco_ast_sa_points:
            return {"entity": "AstSandbox", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        cdr_reco_ast_sa_lo, cdr_reco_ast_sa_hi = min(cdr_reco_ast_sa_points), max(cdr_reco_ast_sa_points)
        cdr_reco_ast_sa_span = (cdr_reco_ast_sa_hi - cdr_reco_ast_sa_lo) or 1.0
        cdr_reco_ast_sa_hist = [0] * bins
        for cdr_reco_ast_sa_p in cdr_reco_ast_sa_points:
            cdr_reco_ast_sa_bi = min(bins - 1, int(((cdr_reco_ast_sa_p - cdr_reco_ast_sa_lo) / cdr_reco_ast_sa_span) * bins))
            cdr_reco_ast_sa_hist[cdr_reco_ast_sa_bi] += 1
        cdr_reco_ast_sa_tot = float(len(cdr_reco_ast_sa_points))
        cdr_reco_ast_sa_ent = -sum((c / cdr_reco_ast_sa_tot) * math.log2(c / cdr_reco_ast_sa_tot) for c in cdr_reco_ast_sa_hist if c > 0)
        return {
            "entity": "AstSandbox",
            "bins": cdr_reco_ast_sa_hist,
            "entropy": round(cdr_reco_ast_sa_ent, 4),
        }

    def filter_ast_sandbox_above_reco(self, min_cpu_millis: float = 15.0) -> List[CodeRunnerRestControllerAstSandboxRecord]:
        """Return AstSandbox records in rest_controller where cpu_millis_reco >= threshold."""
        return [r for r in self._cdr_reco_ast_sa_registry.values() if r.cpu_millis_reco >= min_cpu_millis]

    def export_ast_sandbox_snapshot_reco(self) -> str:
        """Serialize AstSandbox rest_controller registry state as JSON snapshot."""
        cdr_reco_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_reco_stage,
                "cpu_millis": r.cpu_millis_reco,
                "score": r.compute_ast_sandbox_score_reco(),
            }
            for r in self._cdr_reco_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "rest_controller", "entity": "AstSandbox", "rows": cdr_reco_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerRestControllerMemoryLimitRecord:
    """REST API Endpoint Controller record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_reco_stage: str = "SANDBOXED"
    peak_kb_reco: float = 2.0
    cdr_reco_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "reco", "memory_limit"])
    cdr_reco_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_reco(self, weight: float = 1.61) -> float:
        """Evaluate reco weighted peak_kb score for MemoryLimit."""
        cdr_reco_memory_raw = (self.peak_kb_reco * weight) + 1.0
        cdr_reco_memory_clamped = max(1.0, min(143.0, cdr_reco_memory_raw))
        return round(cdr_reco_memory_clamped, 4)

    def validate_memory_limit_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit rest_controller invariants and peak_kb bounds [1.0, 143.0]."""
        cdr_reco_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_reco_memory_issues.append("CDR-reco-02: missing memory_limit_id")
        if self.peak_kb_reco < 1.0 or self.peak_kb_reco > 143.0:
            cdr_reco_memory_issues.append(f"CDR-reco-02: peak_kb={self.peak_kb_reco} outside [1.0, 143.0]")
        if self.code_runner_reco_stage not in CDR_REST_CONTROLLER_STATES:
            cdr_reco_memory_issues.append(f"CDR-reco-02: invalid stage {self.code_runner_reco_stage}")
        return len(cdr_reco_memory_issues) == 0, cdr_reco_memory_issues


class CodeRunnerRestControllerMemoryLimitProcessor:
    """REST API Endpoint Controller processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 143
    CDR_MEMORY_LIMIT_FACTOR = 1.61

    def __init__(self):
        self._cdr_reco_memory_registry: Dict[str, CodeRunnerRestControllerMemoryLimitRecord] = {}
        self._cdr_reco_memory_audit: List[str] = []

    def upsert_memory_limit_reco(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerRestControllerMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in rest_controller."""
        cdr_reco_memory_rec = CodeRunnerRestControllerMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_reco_stage=stage,
            peak_kb_reco=float(value),
        )
        self._cdr_reco_memory_registry[rec_id] = cdr_reco_memory_rec
        self._cdr_reco_memory_audit.append(f"CDR:reco:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_reco_memory_rec

    def evaluate_memory_limit_cohort(self, cdr_reco_memory_samples: List[float]) -> Dict[str, Any]:
        """Compute MemoryLimit cohort dispersion and z-score outlier count."""
        if not cdr_reco_memory_samples:
            return {"entity": "MemoryLimit", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_reco_memory_scaled = [round((v * self.CDR_MEMORY_LIMIT_FACTOR) + 1.0, 4) for v in cdr_reco_memory_samples]
        cdr_reco_memory_n = len(cdr_reco_memory_scaled)
        cdr_reco_memory_mean = sum(cdr_reco_memory_scaled) / float(cdr_reco_memory_n)
        cdr_reco_memory_var = sum((x - cdr_reco_memory_mean) ** 2 for x in cdr_reco_memory_scaled) / float(cdr_reco_memory_n)
        cdr_reco_memory_std = math.sqrt(cdr_reco_memory_var) or 1e-6
        cdr_reco_memory_outliers = sum(1 for x in cdr_reco_memory_scaled if abs(x - cdr_reco_memory_mean) > 2.0 * cdr_reco_memory_std)
        return {
            "entity": "MemoryLimit",
            "metric": "peak_kb",
            "count": cdr_reco_memory_n,
            "mean": round(cdr_reco_memory_mean, 4),
            "std_dev": round(cdr_reco_memory_std, 4),
            "outliers": cdr_reco_memory_outliers,
        }

    def filter_memory_limit_above_reco(self, min_peak_kb: float = 4.5) -> List[CodeRunnerRestControllerMemoryLimitRecord]:
        """Return MemoryLimit records in rest_controller where peak_kb_reco >= threshold."""
        return [r for r in self._cdr_reco_memory_registry.values() if r.peak_kb_reco >= min_peak_kb]

    def export_memory_limit_snapshot_reco(self) -> str:
        """Serialize MemoryLimit rest_controller registry state as JSON snapshot."""
        cdr_reco_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_reco_stage,
                "peak_kb": r.peak_kb_reco,
                "score": r.compute_memory_limit_score_reco(),
            }
            for r in self._cdr_reco_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "rest_controller", "entity": "MemoryLimit", "rows": cdr_reco_memory_rows}, indent=2)

@dataclass
class CodeRunnerRestControllerTestHarnessRecord:
    """REST API Endpoint Controller record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_reco_stage: str = "EXECUTED"
    pass_ratio_reco: float = 15.6
    cdr_reco_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "reco", "test_harness"])
    cdr_reco_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_reco(self, weight: float = 1.78) -> float:
        """Evaluate reco weighted pass_ratio score for TestHarness."""
        cdr_reco_test_h_raw = (self.pass_ratio_reco * weight) + 3.6
        cdr_reco_test_h_clamped = max(12.0, min(172.0, cdr_reco_test_h_raw))
        return round(cdr_reco_test_h_clamped, 4)

    def validate_test_harness_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness rest_controller invariants and pass_ratio bounds [12.0, 172.0]."""
        cdr_reco_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_reco_test_h_issues.append("CDR-reco-03: missing test_harness_id")
        if self.pass_ratio_reco < 12.0 or self.pass_ratio_reco > 172.0:
            cdr_reco_test_h_issues.append(f"CDR-reco-03: pass_ratio={self.pass_ratio_reco} outside [12.0, 172.0]")
        if self.code_runner_reco_stage not in CDR_REST_CONTROLLER_STATES:
            cdr_reco_test_h_issues.append(f"CDR-reco-03: invalid stage {self.code_runner_reco_stage}")
        return len(cdr_reco_test_h_issues) == 0, cdr_reco_test_h_issues


class CodeRunnerRestControllerTestHarnessProcessor:
    """REST API Endpoint Controller processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 172
    CDR_TEST_HARNESS_FACTOR = 1.78

    def __init__(self):
        self._cdr_reco_test_h_registry: Dict[str, CodeRunnerRestControllerTestHarnessRecord] = {}
        self._cdr_reco_test_h_audit: List[str] = []

    def upsert_test_harness_reco(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerRestControllerTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in rest_controller."""
        cdr_reco_test_h_rec = CodeRunnerRestControllerTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_reco_stage=stage,
            pass_ratio_reco=float(value),
        )
        self._cdr_reco_test_h_registry[rec_id] = cdr_reco_test_h_rec
        self._cdr_reco_test_h_audit.append(f"CDR:reco:TestHarness:{rec_id}={value:.2f}")
        return cdr_reco_test_h_rec

    def smooth_test_harness_series(self, cdr_reco_test_h_series: List[float], alpha: float = 0.51) -> Dict[str, Any]:
        """Apply exponential smoothing over TestHarness pass_ratio time series."""
        if not cdr_reco_test_h_series:
            return {"entity": "TestHarness", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        cdr_reco_test_h_ema = cdr_reco_test_h_series[0] * self.CDR_TEST_HARNESS_FACTOR
        cdr_reco_test_h_prev = cdr_reco_test_h_ema
        for cdr_reco_test_h_pt in cdr_reco_test_h_series[1:]:
            cdr_reco_test_h_prev = cdr_reco_test_h_ema
            cdr_reco_test_h_adj = (cdr_reco_test_h_pt * self.CDR_TEST_HARNESS_FACTOR) + 3.6
            cdr_reco_test_h_ema = (alpha * cdr_reco_test_h_adj) + ((1.0 - alpha) * cdr_reco_test_h_ema)
        return {
            "entity": "TestHarness",
            "metric": "pass_ratio",
            "ema": round(cdr_reco_test_h_ema, 4),
            "slope": round(cdr_reco_test_h_ema - cdr_reco_test_h_prev, 4),
        }

    def filter_test_harness_above_reco(self, min_pass_ratio: float = 19.0) -> List[CodeRunnerRestControllerTestHarnessRecord]:
        """Return TestHarness records in rest_controller where pass_ratio_reco >= threshold."""
        return [r for r in self._cdr_reco_test_h_registry.values() if r.pass_ratio_reco >= min_pass_ratio]

    def export_test_harness_snapshot_reco(self) -> str:
        """Serialize TestHarness rest_controller registry state as JSON snapshot."""
        cdr_reco_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_reco_stage,
                "pass_ratio": r.pass_ratio_reco,
                "score": r.compute_test_harness_score_reco(),
            }
            for r in self._cdr_reco_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "rest_controller", "entity": "TestHarness", "rows": cdr_reco_test_h_rows}, indent=2)

@dataclass
class CodeRunnerRestControllerStdoutCaptureRecord:
    """REST API Endpoint Controller record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_reco_stage: str = "GRADED"
    ast_nodes_reco: float = 24.5
    cdr_reco_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "reco", "stdout_capture"])
    cdr_reco_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_reco(self, weight: float = 1.1) -> float:
        """Evaluate reco weighted ast_nodes score for StdoutCapture."""
        cdr_reco_stdout_raw = (self.ast_nodes_reco * weight) + 1.5
        cdr_reco_stdout_clamped = max(23.0, min(51.0, cdr_reco_stdout_raw))
        return round(cdr_reco_stdout_clamped, 4)

    def validate_stdout_capture_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture rest_controller invariants and ast_nodes bounds [23.0, 51.0]."""
        cdr_reco_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_reco_stdout_issues.append("CDR-reco-04: missing stdout_capture_id")
        if self.ast_nodes_reco < 23.0 or self.ast_nodes_reco > 51.0:
            cdr_reco_stdout_issues.append(f"CDR-reco-04: ast_nodes={self.ast_nodes_reco} outside [23.0, 51.0]")
        if self.code_runner_reco_stage not in CDR_REST_CONTROLLER_STATES:
            cdr_reco_stdout_issues.append(f"CDR-reco-04: invalid stage {self.code_runner_reco_stage}")
        return len(cdr_reco_stdout_issues) == 0, cdr_reco_stdout_issues


class CodeRunnerRestControllerStdoutCaptureProcessor:
    """REST API Endpoint Controller processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 51
    CDR_STDOUT_CAPTURE_FACTOR = 1.1

    def __init__(self):
        self._cdr_reco_stdout_registry: Dict[str, CodeRunnerRestControllerStdoutCaptureRecord] = {}
        self._cdr_reco_stdout_audit: List[str] = []

    def upsert_stdout_capture_reco(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerRestControllerStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in rest_controller."""
        cdr_reco_stdout_rec = CodeRunnerRestControllerStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_reco_stage=stage,
            ast_nodes_reco=float(value),
        )
        self._cdr_reco_stdout_registry[rec_id] = cdr_reco_stdout_rec
        self._cdr_reco_stdout_audit.append(f"CDR:reco:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_reco_stdout_rec

    def quantiles_stdout_capture_band(self, cdr_reco_stdout_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StdoutCapture ast_nodes."""
        if not cdr_reco_stdout_values:
            return {"entity": "StdoutCapture", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_reco_stdout_sorted = sorted(round(v * self.CDR_STDOUT_CAPTURE_FACTOR + 1.5, 4) for v in cdr_reco_stdout_values)
        cdr_reco_stdout_k = len(cdr_reco_stdout_sorted) - 1
        cdr_reco_stdout_p25 = cdr_reco_stdout_sorted[int(0.25 * cdr_reco_stdout_k)]
        cdr_reco_stdout_p50 = cdr_reco_stdout_sorted[int(0.50 * cdr_reco_stdout_k)]
        cdr_reco_stdout_p90 = cdr_reco_stdout_sorted[int(0.90 * cdr_reco_stdout_k)]
        return {
            "entity": "StdoutCapture",
            "metric": "ast_nodes",
            "p25": cdr_reco_stdout_p25,
            "p50": cdr_reco_stdout_p50,
            "p90": cdr_reco_stdout_p90,
        }

    def filter_stdout_capture_above_reco(self, min_ast_nodes: float = 33.5) -> List[CodeRunnerRestControllerStdoutCaptureRecord]:
        """Return StdoutCapture records in rest_controller where ast_nodes_reco >= threshold."""
        return [r for r in self._cdr_reco_stdout_registry.values() if r.ast_nodes_reco >= min_ast_nodes]

    def export_stdout_capture_snapshot_reco(self) -> str:
        """Serialize StdoutCapture rest_controller registry state as JSON snapshot."""
        cdr_reco_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_reco_stage,
                "ast_nodes": r.ast_nodes_reco,
                "score": r.compute_stdout_capture_score_reco(),
            }
            for r in self._cdr_reco_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "rest_controller", "entity": "StdoutCapture", "rows": cdr_reco_stdout_rows}, indent=2)

@dataclass
class CodeRunnerRestControllerRuntimeQuotaRecord:
    """REST API Endpoint Controller record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_reco_stage: str = "PARSED"
    cpu_millis_reco: float = 13.1
    cdr_reco_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "reco", "runtime_quota"])
    cdr_reco_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_reco(self, weight: float = 1.27) -> float:
        """Evaluate reco weighted cpu_millis score for RuntimeQuota."""
        cdr_reco_runtim_raw = (self.cpu_millis_reco * weight) + 4.1
        cdr_reco_runtim_clamped = max(9.0, min(80.0, cdr_reco_runtim_raw))
        return round(cdr_reco_runtim_clamped, 4)

    def validate_runtime_quota_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota rest_controller invariants and cpu_millis bounds [9.0, 80.0]."""
        cdr_reco_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_reco_runtim_issues.append("CDR-reco-05: missing runtime_quota_id")
        if self.cpu_millis_reco < 9.0 or self.cpu_millis_reco > 80.0:
            cdr_reco_runtim_issues.append(f"CDR-reco-05: cpu_millis={self.cpu_millis_reco} outside [9.0, 80.0]")
        if self.code_runner_reco_stage not in CDR_REST_CONTROLLER_STATES:
            cdr_reco_runtim_issues.append(f"CDR-reco-05: invalid stage {self.code_runner_reco_stage}")
        return len(cdr_reco_runtim_issues) == 0, cdr_reco_runtim_issues


class CodeRunnerRestControllerRuntimeQuotaProcessor:
    """REST API Endpoint Controller processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 80
    CDR_RUNTIME_QUOTA_FACTOR = 1.27

    def __init__(self):
        self._cdr_reco_runtim_registry: Dict[str, CodeRunnerRestControllerRuntimeQuotaRecord] = {}
        self._cdr_reco_runtim_audit: List[str] = []

    def upsert_runtime_quota_reco(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerRestControllerRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in rest_controller."""
        cdr_reco_runtim_rec = CodeRunnerRestControllerRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_reco_stage=stage,
            cpu_millis_reco=float(value),
        )
        self._cdr_reco_runtim_registry[rec_id] = cdr_reco_runtim_rec
        self._cdr_reco_runtim_audit.append(f"CDR:reco:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_reco_runtim_rec

    def audit_runtime_quota_drift(self, cdr_reco_runtim_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RuntimeQuota threshold drift and integrity digest."""
        cdr_reco_runtim_breaches = [x for x in cdr_reco_runtim_obs if x < 9.0 or x > 80.0]
        cdr_reco_runtim_digest_src = f"CDR:reco:RuntimeQuota:{len(cdr_reco_runtim_obs)}:{len(cdr_reco_runtim_breaches)}"
        cdr_reco_runtim_digest = hashlib.sha256(cdr_reco_runtim_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_reco_runtim_ratio = round(len(cdr_reco_runtim_breaches) / float(len(cdr_reco_runtim_obs)), 4) if cdr_reco_runtim_obs else 0.0
        return {
            "entity": "RuntimeQuota",
            "total": len(cdr_reco_runtim_obs),
            "breaches": len(cdr_reco_runtim_breaches),
            "breach_ratio": cdr_reco_runtim_ratio,
            "digest": cdr_reco_runtim_digest,
        }

    def filter_runtime_quota_above_reco(self, min_cpu_millis: float = 23.0) -> List[CodeRunnerRestControllerRuntimeQuotaRecord]:
        """Return RuntimeQuota records in rest_controller where cpu_millis_reco >= threshold."""
        return [r for r in self._cdr_reco_runtim_registry.values() if r.cpu_millis_reco >= min_cpu_millis]

    def export_runtime_quota_snapshot_reco(self) -> str:
        """Serialize RuntimeQuota rest_controller registry state as JSON snapshot."""
        cdr_reco_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_reco_stage,
                "cpu_millis": r.cpu_millis_reco,
                "score": r.compute_runtime_quota_score_reco(),
            }
            for r in self._cdr_reco_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "rest_controller", "entity": "RuntimeQuota", "rows": cdr_reco_runtim_rows}, indent=2)

@dataclass
class CodeRunnerRestControllerExitTraceRecord:
    """REST API Endpoint Controller record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_reco_stage: str = "SANDBOXED"
    peak_kb_reco: float = 22.0
    cdr_reco_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "reco", "exit_trace"])
    cdr_reco_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_reco(self, weight: float = 1.44) -> float:
        """Evaluate reco weighted peak_kb score for ExitTrace."""
        cdr_reco_exit_t_raw = (self.peak_kb_reco * weight) + 2.0
        cdr_reco_exit_t_clamped = max(20.0, min(109.0, cdr_reco_exit_t_raw))
        return round(cdr_reco_exit_t_clamped, 4)

    def validate_exit_trace_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace rest_controller invariants and peak_kb bounds [20.0, 109.0]."""
        cdr_reco_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_reco_exit_t_issues.append("CDR-reco-06: missing exit_trace_id")
        if self.peak_kb_reco < 20.0 or self.peak_kb_reco > 109.0:
            cdr_reco_exit_t_issues.append(f"CDR-reco-06: peak_kb={self.peak_kb_reco} outside [20.0, 109.0]")
        if self.code_runner_reco_stage not in CDR_REST_CONTROLLER_STATES:
            cdr_reco_exit_t_issues.append(f"CDR-reco-06: invalid stage {self.code_runner_reco_stage}")
        return len(cdr_reco_exit_t_issues) == 0, cdr_reco_exit_t_issues


class CodeRunnerRestControllerExitTraceProcessor:
    """REST API Endpoint Controller processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 109
    CDR_EXIT_TRACE_FACTOR = 1.44

    def __init__(self):
        self._cdr_reco_exit_t_registry: Dict[str, CodeRunnerRestControllerExitTraceRecord] = {}
        self._cdr_reco_exit_t_audit: List[str] = []

    def upsert_exit_trace_reco(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerRestControllerExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in rest_controller."""
        cdr_reco_exit_t_rec = CodeRunnerRestControllerExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_reco_stage=stage,
            peak_kb_reco=float(value),
        )
        self._cdr_reco_exit_t_registry[rec_id] = cdr_reco_exit_t_rec
        self._cdr_reco_exit_t_audit.append(f"CDR:reco:ExitTrace:{rec_id}={value:.2f}")
        return cdr_reco_exit_t_rec

    def entropy_exit_trace_buckets(self, cdr_reco_exit_t_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ExitTrace."""
        if not cdr_reco_exit_t_points:
            return {"entity": "ExitTrace", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        cdr_reco_exit_t_lo, cdr_reco_exit_t_hi = min(cdr_reco_exit_t_points), max(cdr_reco_exit_t_points)
        cdr_reco_exit_t_span = (cdr_reco_exit_t_hi - cdr_reco_exit_t_lo) or 1.0
        cdr_reco_exit_t_hist = [0] * bins
        for cdr_reco_exit_t_p in cdr_reco_exit_t_points:
            cdr_reco_exit_t_bi = min(bins - 1, int(((cdr_reco_exit_t_p - cdr_reco_exit_t_lo) / cdr_reco_exit_t_span) * bins))
            cdr_reco_exit_t_hist[cdr_reco_exit_t_bi] += 1
        cdr_reco_exit_t_tot = float(len(cdr_reco_exit_t_points))
        cdr_reco_exit_t_ent = -sum((c / cdr_reco_exit_t_tot) * math.log2(c / cdr_reco_exit_t_tot) for c in cdr_reco_exit_t_hist if c > 0)
        return {
            "entity": "ExitTrace",
            "bins": cdr_reco_exit_t_hist,
            "entropy": round(cdr_reco_exit_t_ent, 4),
        }

    def filter_exit_trace_above_reco(self, min_peak_kb: float = 37.5) -> List[CodeRunnerRestControllerExitTraceRecord]:
        """Return ExitTrace records in rest_controller where peak_kb_reco >= threshold."""
        return [r for r in self._cdr_reco_exit_t_registry.values() if r.peak_kb_reco >= min_peak_kb]

    def export_exit_trace_snapshot_reco(self) -> str:
        """Serialize ExitTrace rest_controller registry state as JSON snapshot."""
        cdr_reco_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_reco_stage,
                "peak_kb": r.peak_kb_reco,
                "score": r.compute_exit_trace_score_reco(),
            }
            for r in self._cdr_reco_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "rest_controller", "entity": "ExitTrace", "rows": cdr_reco_exit_t_rows}, indent=2)
