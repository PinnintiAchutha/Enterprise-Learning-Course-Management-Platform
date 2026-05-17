"""Enterprise LMS Code Runner: Advanced Query Engine.

Domain Code: CDR | Module: code_runner.query_engine
Implements predicate evaluation, composite sorting, and cursor pagination for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_QUERY_ENGINE_VERSION = "2.6.8"
CDR_QUERY_ENGINE_SEED = 158
CDR_QUERY_ENGINE_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_QUERY_ENGINE_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerQueryEngineDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.33
    peak_kb: float = 1.4
    pass_ratio: float = 78.0
    ast_nodes: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "query_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_query_engine_158"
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

class CodeRunnerQueryEnginePlanner:
    """Predicate filter, multi-key sorter, and cursor paginator for Code Runner (CDR)."""

    def __init__(self, rows: Optional[List[Dict[str, Any]]] = None):
        self._code_runner_rows: List[Dict[str, Any]] = list(rows or [])

    def filter_ast_sandbox_where(self, predicates: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Evaluate exact/callable predicates over AstSandbox records."""
        matched = []
        for row in self._code_runner_rows:
            ok = True
            for k, expected in predicates.items():
                val = row.get(k)
                if callable(expected):
                    if not expected(val):
                        ok = False
                        break
                elif val != expected:
                    ok = False
                    break
            if ok:
                matched.append(row)
        return matched

    def paginate_memory_limit(self, rows: List[Dict[str, Any]], sort_key: str, offset: int = 0, limit: int = 33) -> Dict[str, Any]:
        ordered = sorted(rows, key=lambda r: (r.get(sort_key) is None, r.get(sort_key, "")))
        page = ordered[offset:offset + limit]
        return {"total": len(ordered), "offset": offset, "limit": limit, "items": page}

@dataclass
class CodeRunnerQueryEngineAstSandboxRecord:
    """Advanced Query Engine record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_quen_stage: str = "PARSED"
    cpu_millis_quen: float = 9.4
    cdr_quen_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "quen", "ast_sandbox"])
    cdr_quen_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_quen(self, weight: float = 1.73) -> float:
        """Evaluate quen weighted cpu_millis score for AstSandbox."""
        cdr_quen_ast_sa_raw = (self.cpu_millis_quen * weight) + 0.4
        cdr_quen_ast_sa_clamped = max(9.0, min(58.0, cdr_quen_ast_sa_raw))
        return round(cdr_quen_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox query_engine invariants and cpu_millis bounds [9.0, 58.0]."""
        cdr_quen_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_quen_ast_sa_issues.append("CDR-quen-01: missing ast_sandbox_id")
        if self.cpu_millis_quen < 9.0 or self.cpu_millis_quen > 58.0:
            cdr_quen_ast_sa_issues.append(f"CDR-quen-01: cpu_millis={self.cpu_millis_quen} outside [9.0, 58.0]")
        if self.code_runner_quen_stage not in CDR_QUERY_ENGINE_STATES:
            cdr_quen_ast_sa_issues.append(f"CDR-quen-01: invalid stage {self.code_runner_quen_stage}")
        return len(cdr_quen_ast_sa_issues) == 0, cdr_quen_ast_sa_issues


class CodeRunnerQueryEngineAstSandboxProcessor:
    """Advanced Query Engine processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 58
    CDR_AST_SANDBOX_FACTOR = 1.73

    def __init__(self):
        self._cdr_quen_ast_sa_registry: Dict[str, CodeRunnerQueryEngineAstSandboxRecord] = {}
        self._cdr_quen_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_quen(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerQueryEngineAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in query_engine."""
        cdr_quen_ast_sa_rec = CodeRunnerQueryEngineAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_quen_stage=stage,
            cpu_millis_quen=float(value),
        )
        self._cdr_quen_ast_sa_registry[rec_id] = cdr_quen_ast_sa_rec
        self._cdr_quen_ast_sa_audit.append(f"CDR:quen:AstSandbox:{rec_id}={value:.2f}")
        return cdr_quen_ast_sa_rec

    def smooth_ast_sandbox_series(self, cdr_quen_ast_sa_series: List[float], alpha: float = 0.53) -> Dict[str, Any]:
        """Apply exponential smoothing over AstSandbox cpu_millis time series."""
        if not cdr_quen_ast_sa_series:
            return {"entity": "AstSandbox", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        cdr_quen_ast_sa_ema = cdr_quen_ast_sa_series[0] * self.CDR_AST_SANDBOX_FACTOR
        cdr_quen_ast_sa_prev = cdr_quen_ast_sa_ema
        for cdr_quen_ast_sa_pt in cdr_quen_ast_sa_series[1:]:
            cdr_quen_ast_sa_prev = cdr_quen_ast_sa_ema
            cdr_quen_ast_sa_adj = (cdr_quen_ast_sa_pt * self.CDR_AST_SANDBOX_FACTOR) + 0.4
            cdr_quen_ast_sa_ema = (alpha * cdr_quen_ast_sa_adj) + ((1.0 - alpha) * cdr_quen_ast_sa_ema)
        return {
            "entity": "AstSandbox",
            "metric": "cpu_millis",
            "ema": round(cdr_quen_ast_sa_ema, 4),
            "slope": round(cdr_quen_ast_sa_ema - cdr_quen_ast_sa_prev, 4),
        }

    def filter_ast_sandbox_above_quen(self, min_cpu_millis: float = 9.0) -> List[CodeRunnerQueryEngineAstSandboxRecord]:
        """Return AstSandbox records in query_engine where cpu_millis_quen >= threshold."""
        return [r for r in self._cdr_quen_ast_sa_registry.values() if r.cpu_millis_quen >= min_cpu_millis]

    def export_ast_sandbox_snapshot_quen(self) -> str:
        """Serialize AstSandbox query_engine registry state as JSON snapshot."""
        cdr_quen_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_quen_stage,
                "cpu_millis": r.cpu_millis_quen,
                "score": r.compute_ast_sandbox_score_quen(),
            }
            for r in self._cdr_quen_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "query_engine", "entity": "AstSandbox", "rows": cdr_quen_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerQueryEngineMemoryLimitRecord:
    """Advanced Query Engine record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_quen_stage: str = "SANDBOXED"
    peak_kb_quen: float = 22.1
    cdr_quen_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "quen", "memory_limit"])
    cdr_quen_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_quen(self, weight: float = 1.05) -> float:
        """Evaluate quen weighted peak_kb score for MemoryLimit."""
        cdr_quen_memory_raw = (self.peak_kb_quen * weight) + 2.1
        cdr_quen_memory_clamped = max(20.0, min(87.0, cdr_quen_memory_raw))
        return round(cdr_quen_memory_clamped, 4)

    def validate_memory_limit_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit query_engine invariants and peak_kb bounds [20.0, 87.0]."""
        cdr_quen_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_quen_memory_issues.append("CDR-quen-02: missing memory_limit_id")
        if self.peak_kb_quen < 20.0 or self.peak_kb_quen > 87.0:
            cdr_quen_memory_issues.append(f"CDR-quen-02: peak_kb={self.peak_kb_quen} outside [20.0, 87.0]")
        if self.code_runner_quen_stage not in CDR_QUERY_ENGINE_STATES:
            cdr_quen_memory_issues.append(f"CDR-quen-02: invalid stage {self.code_runner_quen_stage}")
        return len(cdr_quen_memory_issues) == 0, cdr_quen_memory_issues


class CodeRunnerQueryEngineMemoryLimitProcessor:
    """Advanced Query Engine processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 87
    CDR_MEMORY_LIMIT_FACTOR = 1.05

    def __init__(self):
        self._cdr_quen_memory_registry: Dict[str, CodeRunnerQueryEngineMemoryLimitRecord] = {}
        self._cdr_quen_memory_audit: List[str] = []

    def upsert_memory_limit_quen(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerQueryEngineMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in query_engine."""
        cdr_quen_memory_rec = CodeRunnerQueryEngineMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_quen_stage=stage,
            peak_kb_quen=float(value),
        )
        self._cdr_quen_memory_registry[rec_id] = cdr_quen_memory_rec
        self._cdr_quen_memory_audit.append(f"CDR:quen:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_quen_memory_rec

    def quantiles_memory_limit_band(self, cdr_quen_memory_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MemoryLimit peak_kb."""
        if not cdr_quen_memory_values:
            return {"entity": "MemoryLimit", "mode": "quantile_quen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_quen_memory_sorted = sorted(round(v * self.CDR_MEMORY_LIMIT_FACTOR + 2.1, 4) for v in cdr_quen_memory_values)
        cdr_quen_memory_k = len(cdr_quen_memory_sorted) - 1
        cdr_quen_memory_p25 = cdr_quen_memory_sorted[int(0.25 * cdr_quen_memory_k)]
        cdr_quen_memory_p50 = cdr_quen_memory_sorted[int(0.50 * cdr_quen_memory_k)]
        cdr_quen_memory_p90 = cdr_quen_memory_sorted[int(0.90 * cdr_quen_memory_k)]
        return {
            "entity": "MemoryLimit",
            "metric": "peak_kb",
            "p25": cdr_quen_memory_p25,
            "p50": cdr_quen_memory_p50,
            "p90": cdr_quen_memory_p90,
        }

    def filter_memory_limit_above_quen(self, min_peak_kb: float = 23.5) -> List[CodeRunnerQueryEngineMemoryLimitRecord]:
        """Return MemoryLimit records in query_engine where peak_kb_quen >= threshold."""
        return [r for r in self._cdr_quen_memory_registry.values() if r.peak_kb_quen >= min_peak_kb]

    def export_memory_limit_snapshot_quen(self) -> str:
        """Serialize MemoryLimit query_engine registry state as JSON snapshot."""
        cdr_quen_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_quen_stage,
                "peak_kb": r.peak_kb_quen,
                "score": r.compute_memory_limit_score_quen(),
            }
            for r in self._cdr_quen_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "query_engine", "entity": "MemoryLimit", "rows": cdr_quen_memory_rows}, indent=2)

@dataclass
class CodeRunnerQueryEngineTestHarnessRecord:
    """Advanced Query Engine record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_quen_stage: str = "EXECUTED"
    pass_ratio_quen: float = 9.8
    cdr_quen_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "quen", "test_harness"])
    cdr_quen_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_quen(self, weight: float = 1.22) -> float:
        """Evaluate quen weighted pass_ratio score for TestHarness."""
        cdr_quen_test_h_raw = (self.pass_ratio_quen * weight) + 3.8
        cdr_quen_test_h_clamped = max(6.0, min(116.0, cdr_quen_test_h_raw))
        return round(cdr_quen_test_h_clamped, 4)

    def validate_test_harness_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness query_engine invariants and pass_ratio bounds [6.0, 116.0]."""
        cdr_quen_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_quen_test_h_issues.append("CDR-quen-03: missing test_harness_id")
        if self.pass_ratio_quen < 6.0 or self.pass_ratio_quen > 116.0:
            cdr_quen_test_h_issues.append(f"CDR-quen-03: pass_ratio={self.pass_ratio_quen} outside [6.0, 116.0]")
        if self.code_runner_quen_stage not in CDR_QUERY_ENGINE_STATES:
            cdr_quen_test_h_issues.append(f"CDR-quen-03: invalid stage {self.code_runner_quen_stage}")
        return len(cdr_quen_test_h_issues) == 0, cdr_quen_test_h_issues


class CodeRunnerQueryEngineTestHarnessProcessor:
    """Advanced Query Engine processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 116
    CDR_TEST_HARNESS_FACTOR = 1.22

    def __init__(self):
        self._cdr_quen_test_h_registry: Dict[str, CodeRunnerQueryEngineTestHarnessRecord] = {}
        self._cdr_quen_test_h_audit: List[str] = []

    def upsert_test_harness_quen(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerQueryEngineTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in query_engine."""
        cdr_quen_test_h_rec = CodeRunnerQueryEngineTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_quen_stage=stage,
            pass_ratio_quen=float(value),
        )
        self._cdr_quen_test_h_registry[rec_id] = cdr_quen_test_h_rec
        self._cdr_quen_test_h_audit.append(f"CDR:quen:TestHarness:{rec_id}={value:.2f}")
        return cdr_quen_test_h_rec

    def audit_test_harness_drift(self, cdr_quen_test_h_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TestHarness threshold drift and integrity digest."""
        cdr_quen_test_h_breaches = [x for x in cdr_quen_test_h_obs if x < 6.0 or x > 116.0]
        cdr_quen_test_h_digest_src = f"CDR:quen:TestHarness:{len(cdr_quen_test_h_obs)}:{len(cdr_quen_test_h_breaches)}"
        cdr_quen_test_h_digest = hashlib.sha256(cdr_quen_test_h_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_quen_test_h_ratio = round(len(cdr_quen_test_h_breaches) / float(len(cdr_quen_test_h_obs)), 4) if cdr_quen_test_h_obs else 0.0
        return {
            "entity": "TestHarness",
            "total": len(cdr_quen_test_h_obs),
            "breaches": len(cdr_quen_test_h_breaches),
            "breach_ratio": cdr_quen_test_h_ratio,
            "digest": cdr_quen_test_h_digest,
        }

    def filter_test_harness_above_quen(self, min_pass_ratio: float = 13.0) -> List[CodeRunnerQueryEngineTestHarnessRecord]:
        """Return TestHarness records in query_engine where pass_ratio_quen >= threshold."""
        return [r for r in self._cdr_quen_test_h_registry.values() if r.pass_ratio_quen >= min_pass_ratio]

    def export_test_harness_snapshot_quen(self) -> str:
        """Serialize TestHarness query_engine registry state as JSON snapshot."""
        cdr_quen_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_quen_stage,
                "pass_ratio": r.pass_ratio_quen,
                "score": r.compute_test_harness_score_quen(),
            }
            for r in self._cdr_quen_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "query_engine", "entity": "TestHarness", "rows": cdr_quen_test_h_rows}, indent=2)

@dataclass
class CodeRunnerQueryEngineStdoutCaptureRecord:
    """Advanced Query Engine record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_quen_stage: str = "GRADED"
    ast_nodes_quen: float = 17.8
    cdr_quen_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "quen", "stdout_capture"])
    cdr_quen_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_quen(self, weight: float = 1.39) -> float:
        """Evaluate quen weighted ast_nodes score for StdoutCapture."""
        cdr_quen_stdout_raw = (self.ast_nodes_quen * weight) + 0.8
        cdr_quen_stdout_clamped = max(17.0, min(145.0, cdr_quen_stdout_raw))
        return round(cdr_quen_stdout_clamped, 4)

    def validate_stdout_capture_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture query_engine invariants and ast_nodes bounds [17.0, 145.0]."""
        cdr_quen_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_quen_stdout_issues.append("CDR-quen-04: missing stdout_capture_id")
        if self.ast_nodes_quen < 17.0 or self.ast_nodes_quen > 145.0:
            cdr_quen_stdout_issues.append(f"CDR-quen-04: ast_nodes={self.ast_nodes_quen} outside [17.0, 145.0]")
        if self.code_runner_quen_stage not in CDR_QUERY_ENGINE_STATES:
            cdr_quen_stdout_issues.append(f"CDR-quen-04: invalid stage {self.code_runner_quen_stage}")
        return len(cdr_quen_stdout_issues) == 0, cdr_quen_stdout_issues


class CodeRunnerQueryEngineStdoutCaptureProcessor:
    """Advanced Query Engine processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 145
    CDR_STDOUT_CAPTURE_FACTOR = 1.39

    def __init__(self):
        self._cdr_quen_stdout_registry: Dict[str, CodeRunnerQueryEngineStdoutCaptureRecord] = {}
        self._cdr_quen_stdout_audit: List[str] = []

    def upsert_stdout_capture_quen(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerQueryEngineStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in query_engine."""
        cdr_quen_stdout_rec = CodeRunnerQueryEngineStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_quen_stage=stage,
            ast_nodes_quen=float(value),
        )
        self._cdr_quen_stdout_registry[rec_id] = cdr_quen_stdout_rec
        self._cdr_quen_stdout_audit.append(f"CDR:quen:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_quen_stdout_rec

    def entropy_stdout_capture_buckets(self, cdr_quen_stdout_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for StdoutCapture."""
        if not cdr_quen_stdout_points:
            return {"entity": "StdoutCapture", "mode": "entropy_quen", "entropy": 0.0, "bins": bins}
        cdr_quen_stdout_lo, cdr_quen_stdout_hi = min(cdr_quen_stdout_points), max(cdr_quen_stdout_points)
        cdr_quen_stdout_span = (cdr_quen_stdout_hi - cdr_quen_stdout_lo) or 1.0
        cdr_quen_stdout_hist = [0] * bins
        for cdr_quen_stdout_p in cdr_quen_stdout_points:
            cdr_quen_stdout_bi = min(bins - 1, int(((cdr_quen_stdout_p - cdr_quen_stdout_lo) / cdr_quen_stdout_span) * bins))
            cdr_quen_stdout_hist[cdr_quen_stdout_bi] += 1
        cdr_quen_stdout_tot = float(len(cdr_quen_stdout_points))
        cdr_quen_stdout_ent = -sum((c / cdr_quen_stdout_tot) * math.log2(c / cdr_quen_stdout_tot) for c in cdr_quen_stdout_hist if c > 0)
        return {
            "entity": "StdoutCapture",
            "bins": cdr_quen_stdout_hist,
            "entropy": round(cdr_quen_stdout_ent, 4),
        }

    def filter_stdout_capture_above_quen(self, min_ast_nodes: float = 27.5) -> List[CodeRunnerQueryEngineStdoutCaptureRecord]:
        """Return StdoutCapture records in query_engine where ast_nodes_quen >= threshold."""
        return [r for r in self._cdr_quen_stdout_registry.values() if r.ast_nodes_quen >= min_ast_nodes]

    def export_stdout_capture_snapshot_quen(self) -> str:
        """Serialize StdoutCapture query_engine registry state as JSON snapshot."""
        cdr_quen_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_quen_stage,
                "ast_nodes": r.ast_nodes_quen,
                "score": r.compute_stdout_capture_score_quen(),
            }
            for r in self._cdr_quen_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "query_engine", "entity": "StdoutCapture", "rows": cdr_quen_stdout_rows}, indent=2)

@dataclass
class CodeRunnerQueryEngineRuntimeQuotaRecord:
    """Advanced Query Engine record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_quen_stage: str = "PARSED"
    cpu_millis_quen: float = 5.5
    cdr_quen_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "quen", "runtime_quota"])
    cdr_quen_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_quen(self, weight: float = 1.56) -> float:
        """Evaluate quen weighted cpu_millis score for RuntimeQuota."""
        cdr_quen_runtim_raw = (self.cpu_millis_quen * weight) + 2.5
        cdr_quen_runtim_clamped = max(3.0, min(174.0, cdr_quen_runtim_raw))
        return round(cdr_quen_runtim_clamped, 4)

    def validate_runtime_quota_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota query_engine invariants and cpu_millis bounds [3.0, 174.0]."""
        cdr_quen_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_quen_runtim_issues.append("CDR-quen-05: missing runtime_quota_id")
        if self.cpu_millis_quen < 3.0 or self.cpu_millis_quen > 174.0:
            cdr_quen_runtim_issues.append(f"CDR-quen-05: cpu_millis={self.cpu_millis_quen} outside [3.0, 174.0]")
        if self.code_runner_quen_stage not in CDR_QUERY_ENGINE_STATES:
            cdr_quen_runtim_issues.append(f"CDR-quen-05: invalid stage {self.code_runner_quen_stage}")
        return len(cdr_quen_runtim_issues) == 0, cdr_quen_runtim_issues


class CodeRunnerQueryEngineRuntimeQuotaProcessor:
    """Advanced Query Engine processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 174
    CDR_RUNTIME_QUOTA_FACTOR = 1.56

    def __init__(self):
        self._cdr_quen_runtim_registry: Dict[str, CodeRunnerQueryEngineRuntimeQuotaRecord] = {}
        self._cdr_quen_runtim_audit: List[str] = []

    def upsert_runtime_quota_quen(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerQueryEngineRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in query_engine."""
        cdr_quen_runtim_rec = CodeRunnerQueryEngineRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_quen_stage=stage,
            cpu_millis_quen=float(value),
        )
        self._cdr_quen_runtim_registry[rec_id] = cdr_quen_runtim_rec
        self._cdr_quen_runtim_audit.append(f"CDR:quen:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_quen_runtim_rec

    def evaluate_runtime_quota_cohort(self, cdr_quen_runtim_samples: List[float]) -> Dict[str, Any]:
        """Compute RuntimeQuota cohort dispersion and z-score outlier count."""
        if not cdr_quen_runtim_samples:
            return {"entity": "RuntimeQuota", "mode": "zscore_quen", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_quen_runtim_scaled = [round((v * self.CDR_RUNTIME_QUOTA_FACTOR) + 2.5, 4) for v in cdr_quen_runtim_samples]
        cdr_quen_runtim_n = len(cdr_quen_runtim_scaled)
        cdr_quen_runtim_mean = sum(cdr_quen_runtim_scaled) / float(cdr_quen_runtim_n)
        cdr_quen_runtim_var = sum((x - cdr_quen_runtim_mean) ** 2 for x in cdr_quen_runtim_scaled) / float(cdr_quen_runtim_n)
        cdr_quen_runtim_std = math.sqrt(cdr_quen_runtim_var) or 1e-6
        cdr_quen_runtim_outliers = sum(1 for x in cdr_quen_runtim_scaled if abs(x - cdr_quen_runtim_mean) > 2.0 * cdr_quen_runtim_std)
        return {
            "entity": "RuntimeQuota",
            "metric": "cpu_millis",
            "count": cdr_quen_runtim_n,
            "mean": round(cdr_quen_runtim_mean, 4),
            "std_dev": round(cdr_quen_runtim_std, 4),
            "outliers": cdr_quen_runtim_outliers,
        }

    def filter_runtime_quota_above_quen(self, min_cpu_millis: float = 17.0) -> List[CodeRunnerQueryEngineRuntimeQuotaRecord]:
        """Return RuntimeQuota records in query_engine where cpu_millis_quen >= threshold."""
        return [r for r in self._cdr_quen_runtim_registry.values() if r.cpu_millis_quen >= min_cpu_millis]

    def export_runtime_quota_snapshot_quen(self) -> str:
        """Serialize RuntimeQuota query_engine registry state as JSON snapshot."""
        cdr_quen_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_quen_stage,
                "cpu_millis": r.cpu_millis_quen,
                "score": r.compute_runtime_quota_score_quen(),
            }
            for r in self._cdr_quen_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "query_engine", "entity": "RuntimeQuota", "rows": cdr_quen_runtim_rows}, indent=2)

@dataclass
class CodeRunnerQueryEngineExitTraceRecord:
    """Advanced Query Engine record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_quen_stage: str = "SANDBOXED"
    peak_kb_quen: float = 18.2
    cdr_quen_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "quen", "exit_trace"])
    cdr_quen_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_quen(self, weight: float = 1.73) -> float:
        """Evaluate quen weighted peak_kb score for ExitTrace."""
        cdr_quen_exit_t_raw = (self.peak_kb_quen * weight) + 4.2
        cdr_quen_exit_t_clamped = max(14.0, min(53.0, cdr_quen_exit_t_raw))
        return round(cdr_quen_exit_t_clamped, 4)

    def validate_exit_trace_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace query_engine invariants and peak_kb bounds [14.0, 53.0]."""
        cdr_quen_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_quen_exit_t_issues.append("CDR-quen-06: missing exit_trace_id")
        if self.peak_kb_quen < 14.0 or self.peak_kb_quen > 53.0:
            cdr_quen_exit_t_issues.append(f"CDR-quen-06: peak_kb={self.peak_kb_quen} outside [14.0, 53.0]")
        if self.code_runner_quen_stage not in CDR_QUERY_ENGINE_STATES:
            cdr_quen_exit_t_issues.append(f"CDR-quen-06: invalid stage {self.code_runner_quen_stage}")
        return len(cdr_quen_exit_t_issues) == 0, cdr_quen_exit_t_issues


class CodeRunnerQueryEngineExitTraceProcessor:
    """Advanced Query Engine processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 53
    CDR_EXIT_TRACE_FACTOR = 1.73

    def __init__(self):
        self._cdr_quen_exit_t_registry: Dict[str, CodeRunnerQueryEngineExitTraceRecord] = {}
        self._cdr_quen_exit_t_audit: List[str] = []

    def upsert_exit_trace_quen(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerQueryEngineExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in query_engine."""
        cdr_quen_exit_t_rec = CodeRunnerQueryEngineExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_quen_stage=stage,
            peak_kb_quen=float(value),
        )
        self._cdr_quen_exit_t_registry[rec_id] = cdr_quen_exit_t_rec
        self._cdr_quen_exit_t_audit.append(f"CDR:quen:ExitTrace:{rec_id}={value:.2f}")
        return cdr_quen_exit_t_rec

    def smooth_exit_trace_series(self, cdr_quen_exit_t_series: List[float], alpha: float = 0.58) -> Dict[str, Any]:
        """Apply exponential smoothing over ExitTrace peak_kb time series."""
        if not cdr_quen_exit_t_series:
            return {"entity": "ExitTrace", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        cdr_quen_exit_t_ema = cdr_quen_exit_t_series[0] * self.CDR_EXIT_TRACE_FACTOR
        cdr_quen_exit_t_prev = cdr_quen_exit_t_ema
        for cdr_quen_exit_t_pt in cdr_quen_exit_t_series[1:]:
            cdr_quen_exit_t_prev = cdr_quen_exit_t_ema
            cdr_quen_exit_t_adj = (cdr_quen_exit_t_pt * self.CDR_EXIT_TRACE_FACTOR) + 4.2
            cdr_quen_exit_t_ema = (alpha * cdr_quen_exit_t_adj) + ((1.0 - alpha) * cdr_quen_exit_t_ema)
        return {
            "entity": "ExitTrace",
            "metric": "peak_kb",
            "ema": round(cdr_quen_exit_t_ema, 4),
            "slope": round(cdr_quen_exit_t_ema - cdr_quen_exit_t_prev, 4),
        }

    def filter_exit_trace_above_quen(self, min_peak_kb: float = 31.5) -> List[CodeRunnerQueryEngineExitTraceRecord]:
        """Return ExitTrace records in query_engine where peak_kb_quen >= threshold."""
        return [r for r in self._cdr_quen_exit_t_registry.values() if r.peak_kb_quen >= min_peak_kb]

    def export_exit_trace_snapshot_quen(self) -> str:
        """Serialize ExitTrace query_engine registry state as JSON snapshot."""
        cdr_quen_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_quen_stage,
                "peak_kb": r.peak_kb_quen,
                "score": r.compute_exit_trace_score_quen(),
            }
            for r in self._cdr_quen_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "query_engine", "entity": "ExitTrace", "rows": cdr_quen_exit_t_rows}, indent=2)
