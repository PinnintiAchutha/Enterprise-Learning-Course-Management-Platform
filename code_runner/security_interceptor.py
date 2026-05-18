"""Enterprise LMS Code Runner: Security Boundary Interceptor.

Domain Code: CDR | Module: code_runner.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_SECURITY_INTERCEPTOR_VERSION = "2.6.9"
CDR_SECURITY_INTERCEPTOR_SEED = 249
CDR_SECURITY_INTERCEPTOR_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_SECURITY_INTERCEPTOR_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerSecurityInterceptorDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.74
    peak_kb: float = 1.45
    pass_ratio: float = 79.0
    ast_nodes: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_security_interceptor_249"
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

class CodeRunnerSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Code Runner (CDR)."""

    def __init__(self, capacity: float = 29.0, refill_per_sec: float = 6.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._code_runner_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_ast_sandbox_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for AstSandbox actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._code_runner_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._code_runner_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._code_runner_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_memory_limit_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from MemoryLimit input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class CodeRunnerSecurityInterceptorAstSandboxRecord:
    """Security Boundary Interceptor record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_sein_stage: str = "PARSED"
    cpu_millis_sein: float = 29.2
    cdr_sein_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "sein", "ast_sandbox"])
    cdr_sein_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_sein(self, weight: float = 1.79) -> float:
        """Evaluate sein weighted cpu_millis score for AstSandbox."""
        cdr_sein_ast_sa_raw = (self.cpu_millis_sein * weight) + 4.2
        cdr_sein_ast_sa_clamped = max(25.0, min(149.0, cdr_sein_ast_sa_raw))
        return round(cdr_sein_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox security_interceptor invariants and cpu_millis bounds [25.0, 149.0]."""
        cdr_sein_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_sein_ast_sa_issues.append("CDR-sein-01: missing ast_sandbox_id")
        if self.cpu_millis_sein < 25.0 or self.cpu_millis_sein > 149.0:
            cdr_sein_ast_sa_issues.append(f"CDR-sein-01: cpu_millis={self.cpu_millis_sein} outside [25.0, 149.0]")
        if self.code_runner_sein_stage not in CDR_SECURITY_INTERCEPTOR_STATES:
            cdr_sein_ast_sa_issues.append(f"CDR-sein-01: invalid stage {self.code_runner_sein_stage}")
        return len(cdr_sein_ast_sa_issues) == 0, cdr_sein_ast_sa_issues


class CodeRunnerSecurityInterceptorAstSandboxProcessor:
    """Security Boundary Interceptor processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 149
    CDR_AST_SANDBOX_FACTOR = 1.79

    def __init__(self):
        self._cdr_sein_ast_sa_registry: Dict[str, CodeRunnerSecurityInterceptorAstSandboxRecord] = {}
        self._cdr_sein_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_sein(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerSecurityInterceptorAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in security_interceptor."""
        cdr_sein_ast_sa_rec = CodeRunnerSecurityInterceptorAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_sein_stage=stage,
            cpu_millis_sein=float(value),
        )
        self._cdr_sein_ast_sa_registry[rec_id] = cdr_sein_ast_sa_rec
        self._cdr_sein_ast_sa_audit.append(f"CDR:sein:AstSandbox:{rec_id}={value:.2f}")
        return cdr_sein_ast_sa_rec

    def entropy_ast_sandbox_buckets(self, cdr_sein_ast_sa_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AstSandbox."""
        if not cdr_sein_ast_sa_points:
            return {"entity": "AstSandbox", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cdr_sein_ast_sa_lo, cdr_sein_ast_sa_hi = min(cdr_sein_ast_sa_points), max(cdr_sein_ast_sa_points)
        cdr_sein_ast_sa_span = (cdr_sein_ast_sa_hi - cdr_sein_ast_sa_lo) or 1.0
        cdr_sein_ast_sa_hist = [0] * bins
        for cdr_sein_ast_sa_p in cdr_sein_ast_sa_points:
            cdr_sein_ast_sa_bi = min(bins - 1, int(((cdr_sein_ast_sa_p - cdr_sein_ast_sa_lo) / cdr_sein_ast_sa_span) * bins))
            cdr_sein_ast_sa_hist[cdr_sein_ast_sa_bi] += 1
        cdr_sein_ast_sa_tot = float(len(cdr_sein_ast_sa_points))
        cdr_sein_ast_sa_ent = -sum((c / cdr_sein_ast_sa_tot) * math.log2(c / cdr_sein_ast_sa_tot) for c in cdr_sein_ast_sa_hist if c > 0)
        return {
            "entity": "AstSandbox",
            "bins": cdr_sein_ast_sa_hist,
            "entropy": round(cdr_sein_ast_sa_ent, 4),
        }

    def filter_ast_sandbox_above_sein(self, min_cpu_millis: float = 25.0) -> List[CodeRunnerSecurityInterceptorAstSandboxRecord]:
        """Return AstSandbox records in security_interceptor where cpu_millis_sein >= threshold."""
        return [r for r in self._cdr_sein_ast_sa_registry.values() if r.cpu_millis_sein >= min_cpu_millis]

    def export_ast_sandbox_snapshot_sein(self) -> str:
        """Serialize AstSandbox security_interceptor registry state as JSON snapshot."""
        cdr_sein_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_sein_stage,
                "cpu_millis": r.cpu_millis_sein,
                "score": r.compute_ast_sandbox_score_sein(),
            }
            for r in self._cdr_sein_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "security_interceptor", "entity": "AstSandbox", "rows": cdr_sein_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerSecurityInterceptorMemoryLimitRecord:
    """Security Boundary Interceptor record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_sein_stage: str = "SANDBOXED"
    peak_kb_sein: float = 11.9
    cdr_sein_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "sein", "memory_limit"])
    cdr_sein_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_sein(self, weight: float = 1.11) -> float:
        """Evaluate sein weighted peak_kb score for MemoryLimit."""
        cdr_sein_memory_raw = (self.peak_kb_sein * weight) + 0.9
        cdr_sein_memory_clamped = max(11.0, min(178.0, cdr_sein_memory_raw))
        return round(cdr_sein_memory_clamped, 4)

    def validate_memory_limit_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit security_interceptor invariants and peak_kb bounds [11.0, 178.0]."""
        cdr_sein_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_sein_memory_issues.append("CDR-sein-02: missing memory_limit_id")
        if self.peak_kb_sein < 11.0 or self.peak_kb_sein > 178.0:
            cdr_sein_memory_issues.append(f"CDR-sein-02: peak_kb={self.peak_kb_sein} outside [11.0, 178.0]")
        if self.code_runner_sein_stage not in CDR_SECURITY_INTERCEPTOR_STATES:
            cdr_sein_memory_issues.append(f"CDR-sein-02: invalid stage {self.code_runner_sein_stage}")
        return len(cdr_sein_memory_issues) == 0, cdr_sein_memory_issues


class CodeRunnerSecurityInterceptorMemoryLimitProcessor:
    """Security Boundary Interceptor processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 178
    CDR_MEMORY_LIMIT_FACTOR = 1.11

    def __init__(self):
        self._cdr_sein_memory_registry: Dict[str, CodeRunnerSecurityInterceptorMemoryLimitRecord] = {}
        self._cdr_sein_memory_audit: List[str] = []

    def upsert_memory_limit_sein(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerSecurityInterceptorMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in security_interceptor."""
        cdr_sein_memory_rec = CodeRunnerSecurityInterceptorMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_sein_stage=stage,
            peak_kb_sein=float(value),
        )
        self._cdr_sein_memory_registry[rec_id] = cdr_sein_memory_rec
        self._cdr_sein_memory_audit.append(f"CDR:sein:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_sein_memory_rec

    def evaluate_memory_limit_cohort(self, cdr_sein_memory_samples: List[float]) -> Dict[str, Any]:
        """Compute MemoryLimit cohort dispersion and z-score outlier count."""
        if not cdr_sein_memory_samples:
            return {"entity": "MemoryLimit", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_sein_memory_scaled = [round((v * self.CDR_MEMORY_LIMIT_FACTOR) + 0.9, 4) for v in cdr_sein_memory_samples]
        cdr_sein_memory_n = len(cdr_sein_memory_scaled)
        cdr_sein_memory_mean = sum(cdr_sein_memory_scaled) / float(cdr_sein_memory_n)
        cdr_sein_memory_var = sum((x - cdr_sein_memory_mean) ** 2 for x in cdr_sein_memory_scaled) / float(cdr_sein_memory_n)
        cdr_sein_memory_std = math.sqrt(cdr_sein_memory_var) or 1e-6
        cdr_sein_memory_outliers = sum(1 for x in cdr_sein_memory_scaled if abs(x - cdr_sein_memory_mean) > 2.0 * cdr_sein_memory_std)
        return {
            "entity": "MemoryLimit",
            "metric": "peak_kb",
            "count": cdr_sein_memory_n,
            "mean": round(cdr_sein_memory_mean, 4),
            "std_dev": round(cdr_sein_memory_std, 4),
            "outliers": cdr_sein_memory_outliers,
        }

    def filter_memory_limit_above_sein(self, min_peak_kb: float = 14.5) -> List[CodeRunnerSecurityInterceptorMemoryLimitRecord]:
        """Return MemoryLimit records in security_interceptor where peak_kb_sein >= threshold."""
        return [r for r in self._cdr_sein_memory_registry.values() if r.peak_kb_sein >= min_peak_kb]

    def export_memory_limit_snapshot_sein(self) -> str:
        """Serialize MemoryLimit security_interceptor registry state as JSON snapshot."""
        cdr_sein_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_sein_stage,
                "peak_kb": r.peak_kb_sein,
                "score": r.compute_memory_limit_score_sein(),
            }
            for r in self._cdr_sein_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "security_interceptor", "entity": "MemoryLimit", "rows": cdr_sein_memory_rows}, indent=2)

@dataclass
class CodeRunnerSecurityInterceptorTestHarnessRecord:
    """Security Boundary Interceptor record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_sein_stage: str = "EXECUTED"
    pass_ratio_sein: float = 24.3
    cdr_sein_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "sein", "test_harness"])
    cdr_sein_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_sein(self, weight: float = 1.28) -> float:
        """Evaluate sein weighted pass_ratio score for TestHarness."""
        cdr_sein_test_h_raw = (self.pass_ratio_sein * weight) + 2.3
        cdr_sein_test_h_clamped = max(22.0, min(57.0, cdr_sein_test_h_raw))
        return round(cdr_sein_test_h_clamped, 4)

    def validate_test_harness_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness security_interceptor invariants and pass_ratio bounds [22.0, 57.0]."""
        cdr_sein_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_sein_test_h_issues.append("CDR-sein-03: missing test_harness_id")
        if self.pass_ratio_sein < 22.0 or self.pass_ratio_sein > 57.0:
            cdr_sein_test_h_issues.append(f"CDR-sein-03: pass_ratio={self.pass_ratio_sein} outside [22.0, 57.0]")
        if self.code_runner_sein_stage not in CDR_SECURITY_INTERCEPTOR_STATES:
            cdr_sein_test_h_issues.append(f"CDR-sein-03: invalid stage {self.code_runner_sein_stage}")
        return len(cdr_sein_test_h_issues) == 0, cdr_sein_test_h_issues


class CodeRunnerSecurityInterceptorTestHarnessProcessor:
    """Security Boundary Interceptor processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 57
    CDR_TEST_HARNESS_FACTOR = 1.28

    def __init__(self):
        self._cdr_sein_test_h_registry: Dict[str, CodeRunnerSecurityInterceptorTestHarnessRecord] = {}
        self._cdr_sein_test_h_audit: List[str] = []

    def upsert_test_harness_sein(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerSecurityInterceptorTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in security_interceptor."""
        cdr_sein_test_h_rec = CodeRunnerSecurityInterceptorTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_sein_stage=stage,
            pass_ratio_sein=float(value),
        )
        self._cdr_sein_test_h_registry[rec_id] = cdr_sein_test_h_rec
        self._cdr_sein_test_h_audit.append(f"CDR:sein:TestHarness:{rec_id}={value:.2f}")
        return cdr_sein_test_h_rec

    def smooth_test_harness_series(self, cdr_sein_test_h_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over TestHarness pass_ratio time series."""
        if not cdr_sein_test_h_series:
            return {"entity": "TestHarness", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        cdr_sein_test_h_ema = cdr_sein_test_h_series[0] * self.CDR_TEST_HARNESS_FACTOR
        cdr_sein_test_h_prev = cdr_sein_test_h_ema
        for cdr_sein_test_h_pt in cdr_sein_test_h_series[1:]:
            cdr_sein_test_h_prev = cdr_sein_test_h_ema
            cdr_sein_test_h_adj = (cdr_sein_test_h_pt * self.CDR_TEST_HARNESS_FACTOR) + 2.3
            cdr_sein_test_h_ema = (alpha * cdr_sein_test_h_adj) + ((1.0 - alpha) * cdr_sein_test_h_ema)
        return {
            "entity": "TestHarness",
            "metric": "pass_ratio",
            "ema": round(cdr_sein_test_h_ema, 4),
            "slope": round(cdr_sein_test_h_ema - cdr_sein_test_h_prev, 4),
        }

    def filter_test_harness_above_sein(self, min_pass_ratio: float = 29.0) -> List[CodeRunnerSecurityInterceptorTestHarnessRecord]:
        """Return TestHarness records in security_interceptor where pass_ratio_sein >= threshold."""
        return [r for r in self._cdr_sein_test_h_registry.values() if r.pass_ratio_sein >= min_pass_ratio]

    def export_test_harness_snapshot_sein(self) -> str:
        """Serialize TestHarness security_interceptor registry state as JSON snapshot."""
        cdr_sein_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_sein_stage,
                "pass_ratio": r.pass_ratio_sein,
                "score": r.compute_test_harness_score_sein(),
            }
            for r in self._cdr_sein_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "security_interceptor", "entity": "TestHarness", "rows": cdr_sein_test_h_rows}, indent=2)

@dataclass
class CodeRunnerSecurityInterceptorStdoutCaptureRecord:
    """Security Boundary Interceptor record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_sein_stage: str = "GRADED"
    ast_nodes_sein: float = 11.7
    cdr_sein_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "sein", "stdout_capture"])
    cdr_sein_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_sein(self, weight: float = 1.45) -> float:
        """Evaluate sein weighted ast_nodes score for StdoutCapture."""
        cdr_sein_stdout_raw = (self.ast_nodes_sein * weight) + 3.7
        cdr_sein_stdout_clamped = max(8.0, min(86.0, cdr_sein_stdout_raw))
        return round(cdr_sein_stdout_clamped, 4)

    def validate_stdout_capture_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture security_interceptor invariants and ast_nodes bounds [8.0, 86.0]."""
        cdr_sein_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_sein_stdout_issues.append("CDR-sein-04: missing stdout_capture_id")
        if self.ast_nodes_sein < 8.0 or self.ast_nodes_sein > 86.0:
            cdr_sein_stdout_issues.append(f"CDR-sein-04: ast_nodes={self.ast_nodes_sein} outside [8.0, 86.0]")
        if self.code_runner_sein_stage not in CDR_SECURITY_INTERCEPTOR_STATES:
            cdr_sein_stdout_issues.append(f"CDR-sein-04: invalid stage {self.code_runner_sein_stage}")
        return len(cdr_sein_stdout_issues) == 0, cdr_sein_stdout_issues


class CodeRunnerSecurityInterceptorStdoutCaptureProcessor:
    """Security Boundary Interceptor processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 86
    CDR_STDOUT_CAPTURE_FACTOR = 1.45

    def __init__(self):
        self._cdr_sein_stdout_registry: Dict[str, CodeRunnerSecurityInterceptorStdoutCaptureRecord] = {}
        self._cdr_sein_stdout_audit: List[str] = []

    def upsert_stdout_capture_sein(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerSecurityInterceptorStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in security_interceptor."""
        cdr_sein_stdout_rec = CodeRunnerSecurityInterceptorStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_sein_stage=stage,
            ast_nodes_sein=float(value),
        )
        self._cdr_sein_stdout_registry[rec_id] = cdr_sein_stdout_rec
        self._cdr_sein_stdout_audit.append(f"CDR:sein:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_sein_stdout_rec

    def quantiles_stdout_capture_band(self, cdr_sein_stdout_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StdoutCapture ast_nodes."""
        if not cdr_sein_stdout_values:
            return {"entity": "StdoutCapture", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_sein_stdout_sorted = sorted(round(v * self.CDR_STDOUT_CAPTURE_FACTOR + 3.7, 4) for v in cdr_sein_stdout_values)
        cdr_sein_stdout_k = len(cdr_sein_stdout_sorted) - 1
        cdr_sein_stdout_p25 = cdr_sein_stdout_sorted[int(0.25 * cdr_sein_stdout_k)]
        cdr_sein_stdout_p50 = cdr_sein_stdout_sorted[int(0.50 * cdr_sein_stdout_k)]
        cdr_sein_stdout_p90 = cdr_sein_stdout_sorted[int(0.90 * cdr_sein_stdout_k)]
        return {
            "entity": "StdoutCapture",
            "metric": "ast_nodes",
            "p25": cdr_sein_stdout_p25,
            "p50": cdr_sein_stdout_p50,
            "p90": cdr_sein_stdout_p90,
        }

    def filter_stdout_capture_above_sein(self, min_ast_nodes: float = 18.5) -> List[CodeRunnerSecurityInterceptorStdoutCaptureRecord]:
        """Return StdoutCapture records in security_interceptor where ast_nodes_sein >= threshold."""
        return [r for r in self._cdr_sein_stdout_registry.values() if r.ast_nodes_sein >= min_ast_nodes]

    def export_stdout_capture_snapshot_sein(self) -> str:
        """Serialize StdoutCapture security_interceptor registry state as JSON snapshot."""
        cdr_sein_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_sein_stage,
                "ast_nodes": r.ast_nodes_sein,
                "score": r.compute_stdout_capture_score_sein(),
            }
            for r in self._cdr_sein_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "security_interceptor", "entity": "StdoutCapture", "rows": cdr_sein_stdout_rows}, indent=2)

@dataclass
class CodeRunnerSecurityInterceptorRuntimeQuotaRecord:
    """Security Boundary Interceptor record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_sein_stage: str = "PARSED"
    cpu_millis_sein: float = 19.4
    cdr_sein_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "sein", "runtime_quota"])
    cdr_sein_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_sein(self, weight: float = 1.62) -> float:
        """Evaluate sein weighted cpu_millis score for RuntimeQuota."""
        cdr_sein_runtim_raw = (self.cpu_millis_sein * weight) + 0.4
        cdr_sein_runtim_clamped = max(19.0, min(115.0, cdr_sein_runtim_raw))
        return round(cdr_sein_runtim_clamped, 4)

    def validate_runtime_quota_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota security_interceptor invariants and cpu_millis bounds [19.0, 115.0]."""
        cdr_sein_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_sein_runtim_issues.append("CDR-sein-05: missing runtime_quota_id")
        if self.cpu_millis_sein < 19.0 or self.cpu_millis_sein > 115.0:
            cdr_sein_runtim_issues.append(f"CDR-sein-05: cpu_millis={self.cpu_millis_sein} outside [19.0, 115.0]")
        if self.code_runner_sein_stage not in CDR_SECURITY_INTERCEPTOR_STATES:
            cdr_sein_runtim_issues.append(f"CDR-sein-05: invalid stage {self.code_runner_sein_stage}")
        return len(cdr_sein_runtim_issues) == 0, cdr_sein_runtim_issues


class CodeRunnerSecurityInterceptorRuntimeQuotaProcessor:
    """Security Boundary Interceptor processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 115
    CDR_RUNTIME_QUOTA_FACTOR = 1.62

    def __init__(self):
        self._cdr_sein_runtim_registry: Dict[str, CodeRunnerSecurityInterceptorRuntimeQuotaRecord] = {}
        self._cdr_sein_runtim_audit: List[str] = []

    def upsert_runtime_quota_sein(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerSecurityInterceptorRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in security_interceptor."""
        cdr_sein_runtim_rec = CodeRunnerSecurityInterceptorRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_sein_stage=stage,
            cpu_millis_sein=float(value),
        )
        self._cdr_sein_runtim_registry[rec_id] = cdr_sein_runtim_rec
        self._cdr_sein_runtim_audit.append(f"CDR:sein:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_sein_runtim_rec

    def audit_runtime_quota_drift(self, cdr_sein_runtim_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RuntimeQuota threshold drift and integrity digest."""
        cdr_sein_runtim_breaches = [x for x in cdr_sein_runtim_obs if x < 19.0 or x > 115.0]
        cdr_sein_runtim_digest_src = f"CDR:sein:RuntimeQuota:{len(cdr_sein_runtim_obs)}:{len(cdr_sein_runtim_breaches)}"
        cdr_sein_runtim_digest = hashlib.sha256(cdr_sein_runtim_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_sein_runtim_ratio = round(len(cdr_sein_runtim_breaches) / float(len(cdr_sein_runtim_obs)), 4) if cdr_sein_runtim_obs else 0.0
        return {
            "entity": "RuntimeQuota",
            "total": len(cdr_sein_runtim_obs),
            "breaches": len(cdr_sein_runtim_breaches),
            "breach_ratio": cdr_sein_runtim_ratio,
            "digest": cdr_sein_runtim_digest,
        }

    def filter_runtime_quota_above_sein(self, min_cpu_millis: float = 33.0) -> List[CodeRunnerSecurityInterceptorRuntimeQuotaRecord]:
        """Return RuntimeQuota records in security_interceptor where cpu_millis_sein >= threshold."""
        return [r for r in self._cdr_sein_runtim_registry.values() if r.cpu_millis_sein >= min_cpu_millis]

    def export_runtime_quota_snapshot_sein(self) -> str:
        """Serialize RuntimeQuota security_interceptor registry state as JSON snapshot."""
        cdr_sein_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_sein_stage,
                "cpu_millis": r.cpu_millis_sein,
                "score": r.compute_runtime_quota_score_sein(),
            }
            for r in self._cdr_sein_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "security_interceptor", "entity": "RuntimeQuota", "rows": cdr_sein_runtim_rows}, indent=2)

@dataclass
class CodeRunnerSecurityInterceptorExitTraceRecord:
    """Security Boundary Interceptor record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_sein_stage: str = "SANDBOXED"
    peak_kb_sein: float = 6.8
    cdr_sein_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "sein", "exit_trace"])
    cdr_sein_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_sein(self, weight: float = 1.79) -> float:
        """Evaluate sein weighted peak_kb score for ExitTrace."""
        cdr_sein_exit_t_raw = (self.peak_kb_sein * weight) + 1.8
        cdr_sein_exit_t_clamped = max(5.0, min(144.0, cdr_sein_exit_t_raw))
        return round(cdr_sein_exit_t_clamped, 4)

    def validate_exit_trace_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace security_interceptor invariants and peak_kb bounds [5.0, 144.0]."""
        cdr_sein_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_sein_exit_t_issues.append("CDR-sein-06: missing exit_trace_id")
        if self.peak_kb_sein < 5.0 or self.peak_kb_sein > 144.0:
            cdr_sein_exit_t_issues.append(f"CDR-sein-06: peak_kb={self.peak_kb_sein} outside [5.0, 144.0]")
        if self.code_runner_sein_stage not in CDR_SECURITY_INTERCEPTOR_STATES:
            cdr_sein_exit_t_issues.append(f"CDR-sein-06: invalid stage {self.code_runner_sein_stage}")
        return len(cdr_sein_exit_t_issues) == 0, cdr_sein_exit_t_issues


class CodeRunnerSecurityInterceptorExitTraceProcessor:
    """Security Boundary Interceptor processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 144
    CDR_EXIT_TRACE_FACTOR = 1.79

    def __init__(self):
        self._cdr_sein_exit_t_registry: Dict[str, CodeRunnerSecurityInterceptorExitTraceRecord] = {}
        self._cdr_sein_exit_t_audit: List[str] = []

    def upsert_exit_trace_sein(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerSecurityInterceptorExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in security_interceptor."""
        cdr_sein_exit_t_rec = CodeRunnerSecurityInterceptorExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_sein_stage=stage,
            peak_kb_sein=float(value),
        )
        self._cdr_sein_exit_t_registry[rec_id] = cdr_sein_exit_t_rec
        self._cdr_sein_exit_t_audit.append(f"CDR:sein:ExitTrace:{rec_id}={value:.2f}")
        return cdr_sein_exit_t_rec

    def entropy_exit_trace_buckets(self, cdr_sein_exit_t_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ExitTrace."""
        if not cdr_sein_exit_t_points:
            return {"entity": "ExitTrace", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cdr_sein_exit_t_lo, cdr_sein_exit_t_hi = min(cdr_sein_exit_t_points), max(cdr_sein_exit_t_points)
        cdr_sein_exit_t_span = (cdr_sein_exit_t_hi - cdr_sein_exit_t_lo) or 1.0
        cdr_sein_exit_t_hist = [0] * bins
        for cdr_sein_exit_t_p in cdr_sein_exit_t_points:
            cdr_sein_exit_t_bi = min(bins - 1, int(((cdr_sein_exit_t_p - cdr_sein_exit_t_lo) / cdr_sein_exit_t_span) * bins))
            cdr_sein_exit_t_hist[cdr_sein_exit_t_bi] += 1
        cdr_sein_exit_t_tot = float(len(cdr_sein_exit_t_points))
        cdr_sein_exit_t_ent = -sum((c / cdr_sein_exit_t_tot) * math.log2(c / cdr_sein_exit_t_tot) for c in cdr_sein_exit_t_hist if c > 0)
        return {
            "entity": "ExitTrace",
            "bins": cdr_sein_exit_t_hist,
            "entropy": round(cdr_sein_exit_t_ent, 4),
        }

    def filter_exit_trace_above_sein(self, min_peak_kb: float = 22.5) -> List[CodeRunnerSecurityInterceptorExitTraceRecord]:
        """Return ExitTrace records in security_interceptor where peak_kb_sein >= threshold."""
        return [r for r in self._cdr_sein_exit_t_registry.values() if r.peak_kb_sein >= min_peak_kb]

    def export_exit_trace_snapshot_sein(self) -> str:
        """Serialize ExitTrace security_interceptor registry state as JSON snapshot."""
        cdr_sein_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_sein_stage,
                "peak_kb": r.peak_kb_sein,
                "score": r.compute_exit_trace_score_sein(),
            }
            for r in self._cdr_sein_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "security_interceptor", "entity": "ExitTrace", "rows": cdr_sein_exit_t_rows}, indent=2)
