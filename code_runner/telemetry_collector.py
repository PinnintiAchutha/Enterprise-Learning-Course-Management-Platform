"""Enterprise LMS Code Runner: Performance Telemetry Collector.

Domain Code: CDR | Module: code_runner.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_TELEMETRY_COLLECTOR_VERSION = "2.6.5"
CDR_TELEMETRY_COLLECTOR_SEED = 235
CDR_TELEMETRY_COLLECTOR_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_TELEMETRY_COLLECTOR_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerTelemetryCollectorDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.6
    peak_kb: float = 2.25
    pass_ratio: float = 65.0
    ast_nodes: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_telemetry_collector_235"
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

class CodeRunnerTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Code Runner (CDR)."""

    def __init__(self, window_limit: int = 435):
        self.window_limit = window_limit
        self._code_runner_samples: Dict[str, List[float]] = defaultdict(list)
        self._code_runner_counters: Dict[str, int] = defaultdict(int)

    def record_ast_sandbox_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._code_runner_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._code_runner_counters[operation] += 1

    def percentiles_memory_limit(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for MemoryLimit."""
        vals = sorted(self._code_runner_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class CodeRunnerTelemetryCollectorAstSandboxRecord:
    """Performance Telemetry Collector record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_teco_stage: str = "PARSED"
    cpu_millis_teco: float = 11.0
    cdr_teco_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "teco", "ast_sandbox"])
    cdr_teco_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_teco(self, weight: float = 1.65) -> float:
        """Evaluate teco weighted cpu_millis score for AstSandbox."""
        cdr_teco_ast_sa_raw = (self.cpu_millis_teco * weight) + 0.0
        cdr_teco_ast_sa_clamped = max(11.0, min(135.0, cdr_teco_ast_sa_raw))
        return round(cdr_teco_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox telemetry_collector invariants and cpu_millis bounds [11.0, 135.0]."""
        cdr_teco_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_teco_ast_sa_issues.append("CDR-teco-01: missing ast_sandbox_id")
        if self.cpu_millis_teco < 11.0 or self.cpu_millis_teco > 135.0:
            cdr_teco_ast_sa_issues.append(f"CDR-teco-01: cpu_millis={self.cpu_millis_teco} outside [11.0, 135.0]")
        if self.code_runner_teco_stage not in CDR_TELEMETRY_COLLECTOR_STATES:
            cdr_teco_ast_sa_issues.append(f"CDR-teco-01: invalid stage {self.code_runner_teco_stage}")
        return len(cdr_teco_ast_sa_issues) == 0, cdr_teco_ast_sa_issues


class CodeRunnerTelemetryCollectorAstSandboxProcessor:
    """Performance Telemetry Collector processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 135
    CDR_AST_SANDBOX_FACTOR = 1.65

    def __init__(self):
        self._cdr_teco_ast_sa_registry: Dict[str, CodeRunnerTelemetryCollectorAstSandboxRecord] = {}
        self._cdr_teco_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_teco(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerTelemetryCollectorAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in telemetry_collector."""
        cdr_teco_ast_sa_rec = CodeRunnerTelemetryCollectorAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_teco_stage=stage,
            cpu_millis_teco=float(value),
        )
        self._cdr_teco_ast_sa_registry[rec_id] = cdr_teco_ast_sa_rec
        self._cdr_teco_ast_sa_audit.append(f"CDR:teco:AstSandbox:{rec_id}={value:.2f}")
        return cdr_teco_ast_sa_rec

    def quantiles_ast_sandbox_band(self, cdr_teco_ast_sa_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AstSandbox cpu_millis."""
        if not cdr_teco_ast_sa_values:
            return {"entity": "AstSandbox", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_teco_ast_sa_sorted = sorted(round(v * self.CDR_AST_SANDBOX_FACTOR + 0.0, 4) for v in cdr_teco_ast_sa_values)
        cdr_teco_ast_sa_k = len(cdr_teco_ast_sa_sorted) - 1
        cdr_teco_ast_sa_p25 = cdr_teco_ast_sa_sorted[int(0.25 * cdr_teco_ast_sa_k)]
        cdr_teco_ast_sa_p50 = cdr_teco_ast_sa_sorted[int(0.50 * cdr_teco_ast_sa_k)]
        cdr_teco_ast_sa_p90 = cdr_teco_ast_sa_sorted[int(0.90 * cdr_teco_ast_sa_k)]
        return {
            "entity": "AstSandbox",
            "metric": "cpu_millis",
            "p25": cdr_teco_ast_sa_p25,
            "p50": cdr_teco_ast_sa_p50,
            "p90": cdr_teco_ast_sa_p90,
        }

    def filter_ast_sandbox_above_teco(self, min_cpu_millis: float = 11.0) -> List[CodeRunnerTelemetryCollectorAstSandboxRecord]:
        """Return AstSandbox records in telemetry_collector where cpu_millis_teco >= threshold."""
        return [r for r in self._cdr_teco_ast_sa_registry.values() if r.cpu_millis_teco >= min_cpu_millis]

    def export_ast_sandbox_snapshot_teco(self) -> str:
        """Serialize AstSandbox telemetry_collector registry state as JSON snapshot."""
        cdr_teco_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_teco_stage,
                "cpu_millis": r.cpu_millis_teco,
                "score": r.compute_ast_sandbox_score_teco(),
            }
            for r in self._cdr_teco_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "telemetry_collector", "entity": "AstSandbox", "rows": cdr_teco_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerTelemetryCollectorMemoryLimitRecord:
    """Performance Telemetry Collector record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_teco_stage: str = "SANDBOXED"
    peak_kb_teco: float = 22.0
    cdr_teco_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "teco", "memory_limit"])
    cdr_teco_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_teco(self, weight: float = 1.82) -> float:
        """Evaluate teco weighted peak_kb score for MemoryLimit."""
        cdr_teco_memory_raw = (self.peak_kb_teco * weight) + 0.0
        cdr_teco_memory_clamped = max(22.0, min(164.0, cdr_teco_memory_raw))
        return round(cdr_teco_memory_clamped, 4)

    def validate_memory_limit_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit telemetry_collector invariants and peak_kb bounds [22.0, 164.0]."""
        cdr_teco_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_teco_memory_issues.append("CDR-teco-02: missing memory_limit_id")
        if self.peak_kb_teco < 22.0 or self.peak_kb_teco > 164.0:
            cdr_teco_memory_issues.append(f"CDR-teco-02: peak_kb={self.peak_kb_teco} outside [22.0, 164.0]")
        if self.code_runner_teco_stage not in CDR_TELEMETRY_COLLECTOR_STATES:
            cdr_teco_memory_issues.append(f"CDR-teco-02: invalid stage {self.code_runner_teco_stage}")
        return len(cdr_teco_memory_issues) == 0, cdr_teco_memory_issues


class CodeRunnerTelemetryCollectorMemoryLimitProcessor:
    """Performance Telemetry Collector processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 164
    CDR_MEMORY_LIMIT_FACTOR = 1.82

    def __init__(self):
        self._cdr_teco_memory_registry: Dict[str, CodeRunnerTelemetryCollectorMemoryLimitRecord] = {}
        self._cdr_teco_memory_audit: List[str] = []

    def upsert_memory_limit_teco(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerTelemetryCollectorMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in telemetry_collector."""
        cdr_teco_memory_rec = CodeRunnerTelemetryCollectorMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_teco_stage=stage,
            peak_kb_teco=float(value),
        )
        self._cdr_teco_memory_registry[rec_id] = cdr_teco_memory_rec
        self._cdr_teco_memory_audit.append(f"CDR:teco:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_teco_memory_rec

    def audit_memory_limit_drift(self, cdr_teco_memory_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MemoryLimit threshold drift and integrity digest."""
        cdr_teco_memory_breaches = [x for x in cdr_teco_memory_obs if x < 22.0 or x > 164.0]
        cdr_teco_memory_digest_src = f"CDR:teco:MemoryLimit:{len(cdr_teco_memory_obs)}:{len(cdr_teco_memory_breaches)}"
        cdr_teco_memory_digest = hashlib.sha256(cdr_teco_memory_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_teco_memory_ratio = round(len(cdr_teco_memory_breaches) / float(len(cdr_teco_memory_obs)), 4) if cdr_teco_memory_obs else 0.0
        return {
            "entity": "MemoryLimit",
            "total": len(cdr_teco_memory_obs),
            "breaches": len(cdr_teco_memory_breaches),
            "breach_ratio": cdr_teco_memory_ratio,
            "digest": cdr_teco_memory_digest,
        }

    def filter_memory_limit_above_teco(self, min_peak_kb: float = 25.5) -> List[CodeRunnerTelemetryCollectorMemoryLimitRecord]:
        """Return MemoryLimit records in telemetry_collector where peak_kb_teco >= threshold."""
        return [r for r in self._cdr_teco_memory_registry.values() if r.peak_kb_teco >= min_peak_kb]

    def export_memory_limit_snapshot_teco(self) -> str:
        """Serialize MemoryLimit telemetry_collector registry state as JSON snapshot."""
        cdr_teco_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_teco_stage,
                "peak_kb": r.peak_kb_teco,
                "score": r.compute_memory_limit_score_teco(),
            }
            for r in self._cdr_teco_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "telemetry_collector", "entity": "MemoryLimit", "rows": cdr_teco_memory_rows}, indent=2)

@dataclass
class CodeRunnerTelemetryCollectorTestHarnessRecord:
    """Performance Telemetry Collector record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_teco_stage: str = "EXECUTED"
    pass_ratio_teco: float = 8.0
    cdr_teco_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "teco", "test_harness"])
    cdr_teco_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_teco(self, weight: float = 1.14) -> float:
        """Evaluate teco weighted pass_ratio score for TestHarness."""
        cdr_teco_test_h_raw = (self.pass_ratio_teco * weight) + 0.0
        cdr_teco_test_h_clamped = max(8.0, min(193.0, cdr_teco_test_h_raw))
        return round(cdr_teco_test_h_clamped, 4)

    def validate_test_harness_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness telemetry_collector invariants and pass_ratio bounds [8.0, 193.0]."""
        cdr_teco_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_teco_test_h_issues.append("CDR-teco-03: missing test_harness_id")
        if self.pass_ratio_teco < 8.0 or self.pass_ratio_teco > 193.0:
            cdr_teco_test_h_issues.append(f"CDR-teco-03: pass_ratio={self.pass_ratio_teco} outside [8.0, 193.0]")
        if self.code_runner_teco_stage not in CDR_TELEMETRY_COLLECTOR_STATES:
            cdr_teco_test_h_issues.append(f"CDR-teco-03: invalid stage {self.code_runner_teco_stage}")
        return len(cdr_teco_test_h_issues) == 0, cdr_teco_test_h_issues


class CodeRunnerTelemetryCollectorTestHarnessProcessor:
    """Performance Telemetry Collector processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 193
    CDR_TEST_HARNESS_FACTOR = 1.14

    def __init__(self):
        self._cdr_teco_test_h_registry: Dict[str, CodeRunnerTelemetryCollectorTestHarnessRecord] = {}
        self._cdr_teco_test_h_audit: List[str] = []

    def upsert_test_harness_teco(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerTelemetryCollectorTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in telemetry_collector."""
        cdr_teco_test_h_rec = CodeRunnerTelemetryCollectorTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_teco_stage=stage,
            pass_ratio_teco=float(value),
        )
        self._cdr_teco_test_h_registry[rec_id] = cdr_teco_test_h_rec
        self._cdr_teco_test_h_audit.append(f"CDR:teco:TestHarness:{rec_id}={value:.2f}")
        return cdr_teco_test_h_rec

    def entropy_test_harness_buckets(self, cdr_teco_test_h_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for TestHarness."""
        if not cdr_teco_test_h_points:
            return {"entity": "TestHarness", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        cdr_teco_test_h_lo, cdr_teco_test_h_hi = min(cdr_teco_test_h_points), max(cdr_teco_test_h_points)
        cdr_teco_test_h_span = (cdr_teco_test_h_hi - cdr_teco_test_h_lo) or 1.0
        cdr_teco_test_h_hist = [0] * bins
        for cdr_teco_test_h_p in cdr_teco_test_h_points:
            cdr_teco_test_h_bi = min(bins - 1, int(((cdr_teco_test_h_p - cdr_teco_test_h_lo) / cdr_teco_test_h_span) * bins))
            cdr_teco_test_h_hist[cdr_teco_test_h_bi] += 1
        cdr_teco_test_h_tot = float(len(cdr_teco_test_h_points))
        cdr_teco_test_h_ent = -sum((c / cdr_teco_test_h_tot) * math.log2(c / cdr_teco_test_h_tot) for c in cdr_teco_test_h_hist if c > 0)
        return {
            "entity": "TestHarness",
            "bins": cdr_teco_test_h_hist,
            "entropy": round(cdr_teco_test_h_ent, 4),
        }

    def filter_test_harness_above_teco(self, min_pass_ratio: float = 15.0) -> List[CodeRunnerTelemetryCollectorTestHarnessRecord]:
        """Return TestHarness records in telemetry_collector where pass_ratio_teco >= threshold."""
        return [r for r in self._cdr_teco_test_h_registry.values() if r.pass_ratio_teco >= min_pass_ratio]

    def export_test_harness_snapshot_teco(self) -> str:
        """Serialize TestHarness telemetry_collector registry state as JSON snapshot."""
        cdr_teco_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_teco_stage,
                "pass_ratio": r.pass_ratio_teco,
                "score": r.compute_test_harness_score_teco(),
            }
            for r in self._cdr_teco_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "telemetry_collector", "entity": "TestHarness", "rows": cdr_teco_test_h_rows}, indent=2)

@dataclass
class CodeRunnerTelemetryCollectorStdoutCaptureRecord:
    """Performance Telemetry Collector record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_teco_stage: str = "GRADED"
    ast_nodes_teco: float = 19.0
    cdr_teco_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "teco", "stdout_capture"])
    cdr_teco_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_teco(self, weight: float = 1.31) -> float:
        """Evaluate teco weighted ast_nodes score for StdoutCapture."""
        cdr_teco_stdout_raw = (self.ast_nodes_teco * weight) + 0.0
        cdr_teco_stdout_clamped = max(19.0, min(72.0, cdr_teco_stdout_raw))
        return round(cdr_teco_stdout_clamped, 4)

    def validate_stdout_capture_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture telemetry_collector invariants and ast_nodes bounds [19.0, 72.0]."""
        cdr_teco_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_teco_stdout_issues.append("CDR-teco-04: missing stdout_capture_id")
        if self.ast_nodes_teco < 19.0 or self.ast_nodes_teco > 72.0:
            cdr_teco_stdout_issues.append(f"CDR-teco-04: ast_nodes={self.ast_nodes_teco} outside [19.0, 72.0]")
        if self.code_runner_teco_stage not in CDR_TELEMETRY_COLLECTOR_STATES:
            cdr_teco_stdout_issues.append(f"CDR-teco-04: invalid stage {self.code_runner_teco_stage}")
        return len(cdr_teco_stdout_issues) == 0, cdr_teco_stdout_issues


class CodeRunnerTelemetryCollectorStdoutCaptureProcessor:
    """Performance Telemetry Collector processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 72
    CDR_STDOUT_CAPTURE_FACTOR = 1.31

    def __init__(self):
        self._cdr_teco_stdout_registry: Dict[str, CodeRunnerTelemetryCollectorStdoutCaptureRecord] = {}
        self._cdr_teco_stdout_audit: List[str] = []

    def upsert_stdout_capture_teco(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerTelemetryCollectorStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in telemetry_collector."""
        cdr_teco_stdout_rec = CodeRunnerTelemetryCollectorStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_teco_stage=stage,
            ast_nodes_teco=float(value),
        )
        self._cdr_teco_stdout_registry[rec_id] = cdr_teco_stdout_rec
        self._cdr_teco_stdout_audit.append(f"CDR:teco:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_teco_stdout_rec

    def evaluate_stdout_capture_cohort(self, cdr_teco_stdout_samples: List[float]) -> Dict[str, Any]:
        """Compute StdoutCapture cohort dispersion and z-score outlier count."""
        if not cdr_teco_stdout_samples:
            return {"entity": "StdoutCapture", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_teco_stdout_scaled = [round((v * self.CDR_STDOUT_CAPTURE_FACTOR) + 0.0, 4) for v in cdr_teco_stdout_samples]
        cdr_teco_stdout_n = len(cdr_teco_stdout_scaled)
        cdr_teco_stdout_mean = sum(cdr_teco_stdout_scaled) / float(cdr_teco_stdout_n)
        cdr_teco_stdout_var = sum((x - cdr_teco_stdout_mean) ** 2 for x in cdr_teco_stdout_scaled) / float(cdr_teco_stdout_n)
        cdr_teco_stdout_std = math.sqrt(cdr_teco_stdout_var) or 1e-6
        cdr_teco_stdout_outliers = sum(1 for x in cdr_teco_stdout_scaled if abs(x - cdr_teco_stdout_mean) > 2.0 * cdr_teco_stdout_std)
        return {
            "entity": "StdoutCapture",
            "metric": "ast_nodes",
            "count": cdr_teco_stdout_n,
            "mean": round(cdr_teco_stdout_mean, 4),
            "std_dev": round(cdr_teco_stdout_std, 4),
            "outliers": cdr_teco_stdout_outliers,
        }

    def filter_stdout_capture_above_teco(self, min_ast_nodes: float = 29.5) -> List[CodeRunnerTelemetryCollectorStdoutCaptureRecord]:
        """Return StdoutCapture records in telemetry_collector where ast_nodes_teco >= threshold."""
        return [r for r in self._cdr_teco_stdout_registry.values() if r.ast_nodes_teco >= min_ast_nodes]

    def export_stdout_capture_snapshot_teco(self) -> str:
        """Serialize StdoutCapture telemetry_collector registry state as JSON snapshot."""
        cdr_teco_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_teco_stage,
                "ast_nodes": r.ast_nodes_teco,
                "score": r.compute_stdout_capture_score_teco(),
            }
            for r in self._cdr_teco_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "telemetry_collector", "entity": "StdoutCapture", "rows": cdr_teco_stdout_rows}, indent=2)

@dataclass
class CodeRunnerTelemetryCollectorRuntimeQuotaRecord:
    """Performance Telemetry Collector record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_teco_stage: str = "PARSED"
    cpu_millis_teco: float = 5.0
    cdr_teco_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "teco", "runtime_quota"])
    cdr_teco_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_teco(self, weight: float = 1.48) -> float:
        """Evaluate teco weighted cpu_millis score for RuntimeQuota."""
        cdr_teco_runtim_raw = (self.cpu_millis_teco * weight) + 0.0
        cdr_teco_runtim_clamped = max(5.0, min(101.0, cdr_teco_runtim_raw))
        return round(cdr_teco_runtim_clamped, 4)

    def validate_runtime_quota_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota telemetry_collector invariants and cpu_millis bounds [5.0, 101.0]."""
        cdr_teco_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_teco_runtim_issues.append("CDR-teco-05: missing runtime_quota_id")
        if self.cpu_millis_teco < 5.0 or self.cpu_millis_teco > 101.0:
            cdr_teco_runtim_issues.append(f"CDR-teco-05: cpu_millis={self.cpu_millis_teco} outside [5.0, 101.0]")
        if self.code_runner_teco_stage not in CDR_TELEMETRY_COLLECTOR_STATES:
            cdr_teco_runtim_issues.append(f"CDR-teco-05: invalid stage {self.code_runner_teco_stage}")
        return len(cdr_teco_runtim_issues) == 0, cdr_teco_runtim_issues


class CodeRunnerTelemetryCollectorRuntimeQuotaProcessor:
    """Performance Telemetry Collector processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 101
    CDR_RUNTIME_QUOTA_FACTOR = 1.48

    def __init__(self):
        self._cdr_teco_runtim_registry: Dict[str, CodeRunnerTelemetryCollectorRuntimeQuotaRecord] = {}
        self._cdr_teco_runtim_audit: List[str] = []

    def upsert_runtime_quota_teco(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerTelemetryCollectorRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in telemetry_collector."""
        cdr_teco_runtim_rec = CodeRunnerTelemetryCollectorRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_teco_stage=stage,
            cpu_millis_teco=float(value),
        )
        self._cdr_teco_runtim_registry[rec_id] = cdr_teco_runtim_rec
        self._cdr_teco_runtim_audit.append(f"CDR:teco:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_teco_runtim_rec

    def smooth_runtime_quota_series(self, cdr_teco_runtim_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over RuntimeQuota cpu_millis time series."""
        if not cdr_teco_runtim_series:
            return {"entity": "RuntimeQuota", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        cdr_teco_runtim_ema = cdr_teco_runtim_series[0] * self.CDR_RUNTIME_QUOTA_FACTOR
        cdr_teco_runtim_prev = cdr_teco_runtim_ema
        for cdr_teco_runtim_pt in cdr_teco_runtim_series[1:]:
            cdr_teco_runtim_prev = cdr_teco_runtim_ema
            cdr_teco_runtim_adj = (cdr_teco_runtim_pt * self.CDR_RUNTIME_QUOTA_FACTOR) + 0.0
            cdr_teco_runtim_ema = (alpha * cdr_teco_runtim_adj) + ((1.0 - alpha) * cdr_teco_runtim_ema)
        return {
            "entity": "RuntimeQuota",
            "metric": "cpu_millis",
            "ema": round(cdr_teco_runtim_ema, 4),
            "slope": round(cdr_teco_runtim_ema - cdr_teco_runtim_prev, 4),
        }

    def filter_runtime_quota_above_teco(self, min_cpu_millis: float = 19.0) -> List[CodeRunnerTelemetryCollectorRuntimeQuotaRecord]:
        """Return RuntimeQuota records in telemetry_collector where cpu_millis_teco >= threshold."""
        return [r for r in self._cdr_teco_runtim_registry.values() if r.cpu_millis_teco >= min_cpu_millis]

    def export_runtime_quota_snapshot_teco(self) -> str:
        """Serialize RuntimeQuota telemetry_collector registry state as JSON snapshot."""
        cdr_teco_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_teco_stage,
                "cpu_millis": r.cpu_millis_teco,
                "score": r.compute_runtime_quota_score_teco(),
            }
            for r in self._cdr_teco_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "telemetry_collector", "entity": "RuntimeQuota", "rows": cdr_teco_runtim_rows}, indent=2)

@dataclass
class CodeRunnerTelemetryCollectorExitTraceRecord:
    """Performance Telemetry Collector record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_teco_stage: str = "SANDBOXED"
    peak_kb_teco: float = 16.0
    cdr_teco_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "teco", "exit_trace"])
    cdr_teco_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_teco(self, weight: float = 1.65) -> float:
        """Evaluate teco weighted peak_kb score for ExitTrace."""
        cdr_teco_exit_t_raw = (self.peak_kb_teco * weight) + 0.0
        cdr_teco_exit_t_clamped = max(16.0, min(130.0, cdr_teco_exit_t_raw))
        return round(cdr_teco_exit_t_clamped, 4)

    def validate_exit_trace_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace telemetry_collector invariants and peak_kb bounds [16.0, 130.0]."""
        cdr_teco_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_teco_exit_t_issues.append("CDR-teco-06: missing exit_trace_id")
        if self.peak_kb_teco < 16.0 or self.peak_kb_teco > 130.0:
            cdr_teco_exit_t_issues.append(f"CDR-teco-06: peak_kb={self.peak_kb_teco} outside [16.0, 130.0]")
        if self.code_runner_teco_stage not in CDR_TELEMETRY_COLLECTOR_STATES:
            cdr_teco_exit_t_issues.append(f"CDR-teco-06: invalid stage {self.code_runner_teco_stage}")
        return len(cdr_teco_exit_t_issues) == 0, cdr_teco_exit_t_issues


class CodeRunnerTelemetryCollectorExitTraceProcessor:
    """Performance Telemetry Collector processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 130
    CDR_EXIT_TRACE_FACTOR = 1.65

    def __init__(self):
        self._cdr_teco_exit_t_registry: Dict[str, CodeRunnerTelemetryCollectorExitTraceRecord] = {}
        self._cdr_teco_exit_t_audit: List[str] = []

    def upsert_exit_trace_teco(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerTelemetryCollectorExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in telemetry_collector."""
        cdr_teco_exit_t_rec = CodeRunnerTelemetryCollectorExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_teco_stage=stage,
            peak_kb_teco=float(value),
        )
        self._cdr_teco_exit_t_registry[rec_id] = cdr_teco_exit_t_rec
        self._cdr_teco_exit_t_audit.append(f"CDR:teco:ExitTrace:{rec_id}={value:.2f}")
        return cdr_teco_exit_t_rec

    def quantiles_exit_trace_band(self, cdr_teco_exit_t_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExitTrace peak_kb."""
        if not cdr_teco_exit_t_values:
            return {"entity": "ExitTrace", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_teco_exit_t_sorted = sorted(round(v * self.CDR_EXIT_TRACE_FACTOR + 0.0, 4) for v in cdr_teco_exit_t_values)
        cdr_teco_exit_t_k = len(cdr_teco_exit_t_sorted) - 1
        cdr_teco_exit_t_p25 = cdr_teco_exit_t_sorted[int(0.25 * cdr_teco_exit_t_k)]
        cdr_teco_exit_t_p50 = cdr_teco_exit_t_sorted[int(0.50 * cdr_teco_exit_t_k)]
        cdr_teco_exit_t_p90 = cdr_teco_exit_t_sorted[int(0.90 * cdr_teco_exit_t_k)]
        return {
            "entity": "ExitTrace",
            "metric": "peak_kb",
            "p25": cdr_teco_exit_t_p25,
            "p50": cdr_teco_exit_t_p50,
            "p90": cdr_teco_exit_t_p90,
        }

    def filter_exit_trace_above_teco(self, min_peak_kb: float = 33.5) -> List[CodeRunnerTelemetryCollectorExitTraceRecord]:
        """Return ExitTrace records in telemetry_collector where peak_kb_teco >= threshold."""
        return [r for r in self._cdr_teco_exit_t_registry.values() if r.peak_kb_teco >= min_peak_kb]

    def export_exit_trace_snapshot_teco(self) -> str:
        """Serialize ExitTrace telemetry_collector registry state as JSON snapshot."""
        cdr_teco_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_teco_stage,
                "peak_kb": r.peak_kb_teco,
                "score": r.compute_exit_trace_score_teco(),
            }
            for r in self._cdr_teco_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "telemetry_collector", "entity": "ExitTrace", "rows": cdr_teco_exit_t_rows}, indent=2)
