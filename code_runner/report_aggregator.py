"""Enterprise LMS Code Runner: Analytical Report Aggregator.

Domain Code: CDR | Module: code_runner.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_REPORT_AGGREGATOR_VERSION = "2.6.3"
CDR_REPORT_AGGREGATOR_SEED = 193
CDR_REPORT_AGGREGATOR_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_REPORT_AGGREGATOR_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerReportAggregatorDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.68
    peak_kb: float = 1.65
    pass_ratio: float = 23.0
    ast_nodes: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_report_aggregator_193"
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

class CodeRunnerReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Code Runner (CDR)."""

    def __init__(self, capacity: int = 293):
        self.capacity = capacity
        self._code_runner_report_aggregator_items: Dict[str, CodeRunnerReportAggregatorDescriptor] = {}
        self._code_runner_report_aggregator_events: List[str] = []

    def register_ast_sandbox_cdr(self, item: CodeRunnerReportAggregatorDescriptor) -> CodeRunnerReportAggregatorDescriptor:
        """Register AstSandbox descriptor inside Code Runner report_aggregator."""
        uid = item.code_runner_uid
        self._code_runner_report_aggregator_items[uid] = item
        self._code_runner_report_aggregator_events.append(f"CDR:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_memory_limit_cdr(self) -> Dict[str, Any]:
        """Summarize cpu_millis and peak_kb across registered MemoryLimit records."""
        items = list(self._code_runner_report_aggregator_items.values())
        if not items:
            return {"domain": "code_runner", "archetype": "report_aggregator", "count": 0, "cpu_millis_avg": 0.0}
        avg_m0 = sum(getattr(it, "cpu_millis", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peak_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "code_runner",
            "archetype": "report_aggregator",
            "count": len(items),
            "cpu_millis_avg": round(avg_m0, 4),
            "peak_kb_avg": round(avg_m1, 4),
        }

@dataclass
class CodeRunnerReportAggregatorAstSandboxRecord:
    """Analytical Report Aggregator record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_reag_stage: str = "PARSED"
    cpu_millis_reag: float = 20.5
    cdr_reag_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "reag", "ast_sandbox"])
    cdr_reag_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_reag(self, weight: float = 1.23) -> float:
        """Evaluate reag weighted cpu_millis score for AstSandbox."""
        cdr_reag_ast_sa_raw = (self.cpu_millis_reag * weight) + 1.5
        cdr_reag_ast_sa_clamped = max(19.0, min(93.0, cdr_reag_ast_sa_raw))
        return round(cdr_reag_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox report_aggregator invariants and cpu_millis bounds [19.0, 93.0]."""
        cdr_reag_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_reag_ast_sa_issues.append("CDR-reag-01: missing ast_sandbox_id")
        if self.cpu_millis_reag < 19.0 or self.cpu_millis_reag > 93.0:
            cdr_reag_ast_sa_issues.append(f"CDR-reag-01: cpu_millis={self.cpu_millis_reag} outside [19.0, 93.0]")
        if self.code_runner_reag_stage not in CDR_REPORT_AGGREGATOR_STATES:
            cdr_reag_ast_sa_issues.append(f"CDR-reag-01: invalid stage {self.code_runner_reag_stage}")
        return len(cdr_reag_ast_sa_issues) == 0, cdr_reag_ast_sa_issues


class CodeRunnerReportAggregatorAstSandboxProcessor:
    """Analytical Report Aggregator processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 93
    CDR_AST_SANDBOX_FACTOR = 1.23

    def __init__(self):
        self._cdr_reag_ast_sa_registry: Dict[str, CodeRunnerReportAggregatorAstSandboxRecord] = {}
        self._cdr_reag_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_reag(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerReportAggregatorAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in report_aggregator."""
        cdr_reag_ast_sa_rec = CodeRunnerReportAggregatorAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_reag_stage=stage,
            cpu_millis_reag=float(value),
        )
        self._cdr_reag_ast_sa_registry[rec_id] = cdr_reag_ast_sa_rec
        self._cdr_reag_ast_sa_audit.append(f"CDR:reag:AstSandbox:{rec_id}={value:.2f}")
        return cdr_reag_ast_sa_rec

    def smooth_ast_sandbox_series(self, cdr_reag_ast_sa_series: List[float], alpha: float = 0.28) -> Dict[str, Any]:
        """Apply exponential smoothing over AstSandbox cpu_millis time series."""
        if not cdr_reag_ast_sa_series:
            return {"entity": "AstSandbox", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        cdr_reag_ast_sa_ema = cdr_reag_ast_sa_series[0] * self.CDR_AST_SANDBOX_FACTOR
        cdr_reag_ast_sa_prev = cdr_reag_ast_sa_ema
        for cdr_reag_ast_sa_pt in cdr_reag_ast_sa_series[1:]:
            cdr_reag_ast_sa_prev = cdr_reag_ast_sa_ema
            cdr_reag_ast_sa_adj = (cdr_reag_ast_sa_pt * self.CDR_AST_SANDBOX_FACTOR) + 1.5
            cdr_reag_ast_sa_ema = (alpha * cdr_reag_ast_sa_adj) + ((1.0 - alpha) * cdr_reag_ast_sa_ema)
        return {
            "entity": "AstSandbox",
            "metric": "cpu_millis",
            "ema": round(cdr_reag_ast_sa_ema, 4),
            "slope": round(cdr_reag_ast_sa_ema - cdr_reag_ast_sa_prev, 4),
        }

    def filter_ast_sandbox_above_reag(self, min_cpu_millis: float = 19.0) -> List[CodeRunnerReportAggregatorAstSandboxRecord]:
        """Return AstSandbox records in report_aggregator where cpu_millis_reag >= threshold."""
        return [r for r in self._cdr_reag_ast_sa_registry.values() if r.cpu_millis_reag >= min_cpu_millis]

    def export_ast_sandbox_snapshot_reag(self) -> str:
        """Serialize AstSandbox report_aggregator registry state as JSON snapshot."""
        cdr_reag_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_reag_stage,
                "cpu_millis": r.cpu_millis_reag,
                "score": r.compute_ast_sandbox_score_reag(),
            }
            for r in self._cdr_reag_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "report_aggregator", "entity": "AstSandbox", "rows": cdr_reag_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerReportAggregatorMemoryLimitRecord:
    """Analytical Report Aggregator record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_reag_stage: str = "SANDBOXED"
    peak_kb_reag: float = 7.0
    cdr_reag_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "reag", "memory_limit"])
    cdr_reag_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_reag(self, weight: float = 1.4) -> float:
        """Evaluate reag weighted peak_kb score for MemoryLimit."""
        cdr_reag_memory_raw = (self.peak_kb_reag * weight) + 2.0
        cdr_reag_memory_clamped = max(5.0, min(122.0, cdr_reag_memory_raw))
        return round(cdr_reag_memory_clamped, 4)

    def validate_memory_limit_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit report_aggregator invariants and peak_kb bounds [5.0, 122.0]."""
        cdr_reag_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_reag_memory_issues.append("CDR-reag-02: missing memory_limit_id")
        if self.peak_kb_reag < 5.0 or self.peak_kb_reag > 122.0:
            cdr_reag_memory_issues.append(f"CDR-reag-02: peak_kb={self.peak_kb_reag} outside [5.0, 122.0]")
        if self.code_runner_reag_stage not in CDR_REPORT_AGGREGATOR_STATES:
            cdr_reag_memory_issues.append(f"CDR-reag-02: invalid stage {self.code_runner_reag_stage}")
        return len(cdr_reag_memory_issues) == 0, cdr_reag_memory_issues


class CodeRunnerReportAggregatorMemoryLimitProcessor:
    """Analytical Report Aggregator processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 122
    CDR_MEMORY_LIMIT_FACTOR = 1.4

    def __init__(self):
        self._cdr_reag_memory_registry: Dict[str, CodeRunnerReportAggregatorMemoryLimitRecord] = {}
        self._cdr_reag_memory_audit: List[str] = []

    def upsert_memory_limit_reag(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerReportAggregatorMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in report_aggregator."""
        cdr_reag_memory_rec = CodeRunnerReportAggregatorMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_reag_stage=stage,
            peak_kb_reag=float(value),
        )
        self._cdr_reag_memory_registry[rec_id] = cdr_reag_memory_rec
        self._cdr_reag_memory_audit.append(f"CDR:reag:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_reag_memory_rec

    def quantiles_memory_limit_band(self, cdr_reag_memory_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MemoryLimit peak_kb."""
        if not cdr_reag_memory_values:
            return {"entity": "MemoryLimit", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_reag_memory_sorted = sorted(round(v * self.CDR_MEMORY_LIMIT_FACTOR + 2.0, 4) for v in cdr_reag_memory_values)
        cdr_reag_memory_k = len(cdr_reag_memory_sorted) - 1
        cdr_reag_memory_p25 = cdr_reag_memory_sorted[int(0.25 * cdr_reag_memory_k)]
        cdr_reag_memory_p50 = cdr_reag_memory_sorted[int(0.50 * cdr_reag_memory_k)]
        cdr_reag_memory_p90 = cdr_reag_memory_sorted[int(0.90 * cdr_reag_memory_k)]
        return {
            "entity": "MemoryLimit",
            "metric": "peak_kb",
            "p25": cdr_reag_memory_p25,
            "p50": cdr_reag_memory_p50,
            "p90": cdr_reag_memory_p90,
        }

    def filter_memory_limit_above_reag(self, min_peak_kb: float = 8.5) -> List[CodeRunnerReportAggregatorMemoryLimitRecord]:
        """Return MemoryLimit records in report_aggregator where peak_kb_reag >= threshold."""
        return [r for r in self._cdr_reag_memory_registry.values() if r.peak_kb_reag >= min_peak_kb]

    def export_memory_limit_snapshot_reag(self) -> str:
        """Serialize MemoryLimit report_aggregator registry state as JSON snapshot."""
        cdr_reag_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_reag_stage,
                "peak_kb": r.peak_kb_reag,
                "score": r.compute_memory_limit_score_reag(),
            }
            for r in self._cdr_reag_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "report_aggregator", "entity": "MemoryLimit", "rows": cdr_reag_memory_rows}, indent=2)

@dataclass
class CodeRunnerReportAggregatorTestHarnessRecord:
    """Analytical Report Aggregator record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_reag_stage: str = "EXECUTED"
    pass_ratio_reag: float = 18.5
    cdr_reag_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "reag", "test_harness"])
    cdr_reag_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_reag(self, weight: float = 1.57) -> float:
        """Evaluate reag weighted pass_ratio score for TestHarness."""
        cdr_reag_test_h_raw = (self.pass_ratio_reag * weight) + 2.5
        cdr_reag_test_h_clamped = max(16.0, min(151.0, cdr_reag_test_h_raw))
        return round(cdr_reag_test_h_clamped, 4)

    def validate_test_harness_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness report_aggregator invariants and pass_ratio bounds [16.0, 151.0]."""
        cdr_reag_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_reag_test_h_issues.append("CDR-reag-03: missing test_harness_id")
        if self.pass_ratio_reag < 16.0 or self.pass_ratio_reag > 151.0:
            cdr_reag_test_h_issues.append(f"CDR-reag-03: pass_ratio={self.pass_ratio_reag} outside [16.0, 151.0]")
        if self.code_runner_reag_stage not in CDR_REPORT_AGGREGATOR_STATES:
            cdr_reag_test_h_issues.append(f"CDR-reag-03: invalid stage {self.code_runner_reag_stage}")
        return len(cdr_reag_test_h_issues) == 0, cdr_reag_test_h_issues


class CodeRunnerReportAggregatorTestHarnessProcessor:
    """Analytical Report Aggregator processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 151
    CDR_TEST_HARNESS_FACTOR = 1.57

    def __init__(self):
        self._cdr_reag_test_h_registry: Dict[str, CodeRunnerReportAggregatorTestHarnessRecord] = {}
        self._cdr_reag_test_h_audit: List[str] = []

    def upsert_test_harness_reag(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerReportAggregatorTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in report_aggregator."""
        cdr_reag_test_h_rec = CodeRunnerReportAggregatorTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_reag_stage=stage,
            pass_ratio_reag=float(value),
        )
        self._cdr_reag_test_h_registry[rec_id] = cdr_reag_test_h_rec
        self._cdr_reag_test_h_audit.append(f"CDR:reag:TestHarness:{rec_id}={value:.2f}")
        return cdr_reag_test_h_rec

    def audit_test_harness_drift(self, cdr_reag_test_h_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TestHarness threshold drift and integrity digest."""
        cdr_reag_test_h_breaches = [x for x in cdr_reag_test_h_obs if x < 16.0 or x > 151.0]
        cdr_reag_test_h_digest_src = f"CDR:reag:TestHarness:{len(cdr_reag_test_h_obs)}:{len(cdr_reag_test_h_breaches)}"
        cdr_reag_test_h_digest = hashlib.sha256(cdr_reag_test_h_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_reag_test_h_ratio = round(len(cdr_reag_test_h_breaches) / float(len(cdr_reag_test_h_obs)), 4) if cdr_reag_test_h_obs else 0.0
        return {
            "entity": "TestHarness",
            "total": len(cdr_reag_test_h_obs),
            "breaches": len(cdr_reag_test_h_breaches),
            "breach_ratio": cdr_reag_test_h_ratio,
            "digest": cdr_reag_test_h_digest,
        }

    def filter_test_harness_above_reag(self, min_pass_ratio: float = 23.0) -> List[CodeRunnerReportAggregatorTestHarnessRecord]:
        """Return TestHarness records in report_aggregator where pass_ratio_reag >= threshold."""
        return [r for r in self._cdr_reag_test_h_registry.values() if r.pass_ratio_reag >= min_pass_ratio]

    def export_test_harness_snapshot_reag(self) -> str:
        """Serialize TestHarness report_aggregator registry state as JSON snapshot."""
        cdr_reag_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_reag_stage,
                "pass_ratio": r.pass_ratio_reag,
                "score": r.compute_test_harness_score_reag(),
            }
            for r in self._cdr_reag_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "report_aggregator", "entity": "TestHarness", "rows": cdr_reag_test_h_rows}, indent=2)

@dataclass
class CodeRunnerReportAggregatorStdoutCaptureRecord:
    """Analytical Report Aggregator record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_reag_stage: str = "GRADED"
    ast_nodes_reag: float = 5.0
    cdr_reag_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "reag", "stdout_capture"])
    cdr_reag_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_reag(self, weight: float = 1.74) -> float:
        """Evaluate reag weighted ast_nodes score for StdoutCapture."""
        cdr_reag_stdout_raw = (self.ast_nodes_reag * weight) + 3.0
        cdr_reag_stdout_clamped = max(2.0, min(180.0, cdr_reag_stdout_raw))
        return round(cdr_reag_stdout_clamped, 4)

    def validate_stdout_capture_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture report_aggregator invariants and ast_nodes bounds [2.0, 180.0]."""
        cdr_reag_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_reag_stdout_issues.append("CDR-reag-04: missing stdout_capture_id")
        if self.ast_nodes_reag < 2.0 or self.ast_nodes_reag > 180.0:
            cdr_reag_stdout_issues.append(f"CDR-reag-04: ast_nodes={self.ast_nodes_reag} outside [2.0, 180.0]")
        if self.code_runner_reag_stage not in CDR_REPORT_AGGREGATOR_STATES:
            cdr_reag_stdout_issues.append(f"CDR-reag-04: invalid stage {self.code_runner_reag_stage}")
        return len(cdr_reag_stdout_issues) == 0, cdr_reag_stdout_issues


class CodeRunnerReportAggregatorStdoutCaptureProcessor:
    """Analytical Report Aggregator processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 180
    CDR_STDOUT_CAPTURE_FACTOR = 1.74

    def __init__(self):
        self._cdr_reag_stdout_registry: Dict[str, CodeRunnerReportAggregatorStdoutCaptureRecord] = {}
        self._cdr_reag_stdout_audit: List[str] = []

    def upsert_stdout_capture_reag(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerReportAggregatorStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in report_aggregator."""
        cdr_reag_stdout_rec = CodeRunnerReportAggregatorStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_reag_stage=stage,
            ast_nodes_reag=float(value),
        )
        self._cdr_reag_stdout_registry[rec_id] = cdr_reag_stdout_rec
        self._cdr_reag_stdout_audit.append(f"CDR:reag:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_reag_stdout_rec

    def entropy_stdout_capture_buckets(self, cdr_reag_stdout_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for StdoutCapture."""
        if not cdr_reag_stdout_points:
            return {"entity": "StdoutCapture", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        cdr_reag_stdout_lo, cdr_reag_stdout_hi = min(cdr_reag_stdout_points), max(cdr_reag_stdout_points)
        cdr_reag_stdout_span = (cdr_reag_stdout_hi - cdr_reag_stdout_lo) or 1.0
        cdr_reag_stdout_hist = [0] * bins
        for cdr_reag_stdout_p in cdr_reag_stdout_points:
            cdr_reag_stdout_bi = min(bins - 1, int(((cdr_reag_stdout_p - cdr_reag_stdout_lo) / cdr_reag_stdout_span) * bins))
            cdr_reag_stdout_hist[cdr_reag_stdout_bi] += 1
        cdr_reag_stdout_tot = float(len(cdr_reag_stdout_points))
        cdr_reag_stdout_ent = -sum((c / cdr_reag_stdout_tot) * math.log2(c / cdr_reag_stdout_tot) for c in cdr_reag_stdout_hist if c > 0)
        return {
            "entity": "StdoutCapture",
            "bins": cdr_reag_stdout_hist,
            "entropy": round(cdr_reag_stdout_ent, 4),
        }

    def filter_stdout_capture_above_reag(self, min_ast_nodes: float = 12.5) -> List[CodeRunnerReportAggregatorStdoutCaptureRecord]:
        """Return StdoutCapture records in report_aggregator where ast_nodes_reag >= threshold."""
        return [r for r in self._cdr_reag_stdout_registry.values() if r.ast_nodes_reag >= min_ast_nodes]

    def export_stdout_capture_snapshot_reag(self) -> str:
        """Serialize StdoutCapture report_aggregator registry state as JSON snapshot."""
        cdr_reag_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_reag_stage,
                "ast_nodes": r.ast_nodes_reag,
                "score": r.compute_stdout_capture_score_reag(),
            }
            for r in self._cdr_reag_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "report_aggregator", "entity": "StdoutCapture", "rows": cdr_reag_stdout_rows}, indent=2)

@dataclass
class CodeRunnerReportAggregatorRuntimeQuotaRecord:
    """Analytical Report Aggregator record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_reag_stage: str = "PARSED"
    cpu_millis_reag: float = 16.5
    cdr_reag_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "reag", "runtime_quota"])
    cdr_reag_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_reag(self, weight: float = 1.06) -> float:
        """Evaluate reag weighted cpu_millis score for RuntimeQuota."""
        cdr_reag_runtim_raw = (self.cpu_millis_reag * weight) + 3.5
        cdr_reag_runtim_clamped = max(13.0, min(59.0, cdr_reag_runtim_raw))
        return round(cdr_reag_runtim_clamped, 4)

    def validate_runtime_quota_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota report_aggregator invariants and cpu_millis bounds [13.0, 59.0]."""
        cdr_reag_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_reag_runtim_issues.append("CDR-reag-05: missing runtime_quota_id")
        if self.cpu_millis_reag < 13.0 or self.cpu_millis_reag > 59.0:
            cdr_reag_runtim_issues.append(f"CDR-reag-05: cpu_millis={self.cpu_millis_reag} outside [13.0, 59.0]")
        if self.code_runner_reag_stage not in CDR_REPORT_AGGREGATOR_STATES:
            cdr_reag_runtim_issues.append(f"CDR-reag-05: invalid stage {self.code_runner_reag_stage}")
        return len(cdr_reag_runtim_issues) == 0, cdr_reag_runtim_issues


class CodeRunnerReportAggregatorRuntimeQuotaProcessor:
    """Analytical Report Aggregator processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 59
    CDR_RUNTIME_QUOTA_FACTOR = 1.06

    def __init__(self):
        self._cdr_reag_runtim_registry: Dict[str, CodeRunnerReportAggregatorRuntimeQuotaRecord] = {}
        self._cdr_reag_runtim_audit: List[str] = []

    def upsert_runtime_quota_reag(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerReportAggregatorRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in report_aggregator."""
        cdr_reag_runtim_rec = CodeRunnerReportAggregatorRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_reag_stage=stage,
            cpu_millis_reag=float(value),
        )
        self._cdr_reag_runtim_registry[rec_id] = cdr_reag_runtim_rec
        self._cdr_reag_runtim_audit.append(f"CDR:reag:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_reag_runtim_rec

    def evaluate_runtime_quota_cohort(self, cdr_reag_runtim_samples: List[float]) -> Dict[str, Any]:
        """Compute RuntimeQuota cohort dispersion and z-score outlier count."""
        if not cdr_reag_runtim_samples:
            return {"entity": "RuntimeQuota", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_reag_runtim_scaled = [round((v * self.CDR_RUNTIME_QUOTA_FACTOR) + 3.5, 4) for v in cdr_reag_runtim_samples]
        cdr_reag_runtim_n = len(cdr_reag_runtim_scaled)
        cdr_reag_runtim_mean = sum(cdr_reag_runtim_scaled) / float(cdr_reag_runtim_n)
        cdr_reag_runtim_var = sum((x - cdr_reag_runtim_mean) ** 2 for x in cdr_reag_runtim_scaled) / float(cdr_reag_runtim_n)
        cdr_reag_runtim_std = math.sqrt(cdr_reag_runtim_var) or 1e-6
        cdr_reag_runtim_outliers = sum(1 for x in cdr_reag_runtim_scaled if abs(x - cdr_reag_runtim_mean) > 2.0 * cdr_reag_runtim_std)
        return {
            "entity": "RuntimeQuota",
            "metric": "cpu_millis",
            "count": cdr_reag_runtim_n,
            "mean": round(cdr_reag_runtim_mean, 4),
            "std_dev": round(cdr_reag_runtim_std, 4),
            "outliers": cdr_reag_runtim_outliers,
        }

    def filter_runtime_quota_above_reag(self, min_cpu_millis: float = 27.0) -> List[CodeRunnerReportAggregatorRuntimeQuotaRecord]:
        """Return RuntimeQuota records in report_aggregator where cpu_millis_reag >= threshold."""
        return [r for r in self._cdr_reag_runtim_registry.values() if r.cpu_millis_reag >= min_cpu_millis]

    def export_runtime_quota_snapshot_reag(self) -> str:
        """Serialize RuntimeQuota report_aggregator registry state as JSON snapshot."""
        cdr_reag_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_reag_stage,
                "cpu_millis": r.cpu_millis_reag,
                "score": r.compute_runtime_quota_score_reag(),
            }
            for r in self._cdr_reag_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "report_aggregator", "entity": "RuntimeQuota", "rows": cdr_reag_runtim_rows}, indent=2)

@dataclass
class CodeRunnerReportAggregatorExitTraceRecord:
    """Analytical Report Aggregator record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_reag_stage: str = "SANDBOXED"
    peak_kb_reag: float = 28.0
    cdr_reag_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "reag", "exit_trace"])
    cdr_reag_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_reag(self, weight: float = 1.23) -> float:
        """Evaluate reag weighted peak_kb score for ExitTrace."""
        cdr_reag_exit_t_raw = (self.peak_kb_reag * weight) + 4.0
        cdr_reag_exit_t_clamped = max(24.0, min(88.0, cdr_reag_exit_t_raw))
        return round(cdr_reag_exit_t_clamped, 4)

    def validate_exit_trace_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace report_aggregator invariants and peak_kb bounds [24.0, 88.0]."""
        cdr_reag_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_reag_exit_t_issues.append("CDR-reag-06: missing exit_trace_id")
        if self.peak_kb_reag < 24.0 or self.peak_kb_reag > 88.0:
            cdr_reag_exit_t_issues.append(f"CDR-reag-06: peak_kb={self.peak_kb_reag} outside [24.0, 88.0]")
        if self.code_runner_reag_stage not in CDR_REPORT_AGGREGATOR_STATES:
            cdr_reag_exit_t_issues.append(f"CDR-reag-06: invalid stage {self.code_runner_reag_stage}")
        return len(cdr_reag_exit_t_issues) == 0, cdr_reag_exit_t_issues


class CodeRunnerReportAggregatorExitTraceProcessor:
    """Analytical Report Aggregator processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 88
    CDR_EXIT_TRACE_FACTOR = 1.23

    def __init__(self):
        self._cdr_reag_exit_t_registry: Dict[str, CodeRunnerReportAggregatorExitTraceRecord] = {}
        self._cdr_reag_exit_t_audit: List[str] = []

    def upsert_exit_trace_reag(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerReportAggregatorExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in report_aggregator."""
        cdr_reag_exit_t_rec = CodeRunnerReportAggregatorExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_reag_stage=stage,
            peak_kb_reag=float(value),
        )
        self._cdr_reag_exit_t_registry[rec_id] = cdr_reag_exit_t_rec
        self._cdr_reag_exit_t_audit.append(f"CDR:reag:ExitTrace:{rec_id}={value:.2f}")
        return cdr_reag_exit_t_rec

    def smooth_exit_trace_series(self, cdr_reag_exit_t_series: List[float], alpha: float = 0.33) -> Dict[str, Any]:
        """Apply exponential smoothing over ExitTrace peak_kb time series."""
        if not cdr_reag_exit_t_series:
            return {"entity": "ExitTrace", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        cdr_reag_exit_t_ema = cdr_reag_exit_t_series[0] * self.CDR_EXIT_TRACE_FACTOR
        cdr_reag_exit_t_prev = cdr_reag_exit_t_ema
        for cdr_reag_exit_t_pt in cdr_reag_exit_t_series[1:]:
            cdr_reag_exit_t_prev = cdr_reag_exit_t_ema
            cdr_reag_exit_t_adj = (cdr_reag_exit_t_pt * self.CDR_EXIT_TRACE_FACTOR) + 4.0
            cdr_reag_exit_t_ema = (alpha * cdr_reag_exit_t_adj) + ((1.0 - alpha) * cdr_reag_exit_t_ema)
        return {
            "entity": "ExitTrace",
            "metric": "peak_kb",
            "ema": round(cdr_reag_exit_t_ema, 4),
            "slope": round(cdr_reag_exit_t_ema - cdr_reag_exit_t_prev, 4),
        }

    def filter_exit_trace_above_reag(self, min_peak_kb: float = 41.5) -> List[CodeRunnerReportAggregatorExitTraceRecord]:
        """Return ExitTrace records in report_aggregator where peak_kb_reag >= threshold."""
        return [r for r in self._cdr_reag_exit_t_registry.values() if r.peak_kb_reag >= min_peak_kb]

    def export_exit_trace_snapshot_reag(self) -> str:
        """Serialize ExitTrace report_aggregator registry state as JSON snapshot."""
        cdr_reag_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_reag_stage,
                "peak_kb": r.peak_kb_reag,
                "score": r.compute_exit_trace_score_reag(),
            }
            for r in self._cdr_reag_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "report_aggregator", "entity": "ExitTrace", "rows": cdr_reag_exit_t_rows}, indent=2)
