"""Enterprise LMS Code Runner: Business Intelligence Data Connector.

Domain Code: CDR | Module: code_runner.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_BI_CONNECTOR_VERSION = "2.6.7"
CDR_BI_CONNECTOR_SEED = 277
CDR_BI_CONNECTOR_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_BI_CONNECTOR_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerBiConnectorDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.52
    peak_kb: float = 1.35
    pass_ratio: float = 17.0
    ast_nodes: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_bi_connector_277"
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

class CodeRunnerBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Code Runner (CDR)."""

    def __init__(self, capacity: int = 377):
        self.capacity = capacity
        self._code_runner_bi_connector_items: Dict[str, CodeRunnerBiConnectorDescriptor] = {}
        self._code_runner_bi_connector_events: List[str] = []

    def register_ast_sandbox_cdr(self, item: CodeRunnerBiConnectorDescriptor) -> CodeRunnerBiConnectorDescriptor:
        """Register AstSandbox descriptor inside Code Runner bi_connector."""
        uid = item.code_runner_uid
        self._code_runner_bi_connector_items[uid] = item
        self._code_runner_bi_connector_events.append(f"CDR:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_memory_limit_cdr(self) -> Dict[str, Any]:
        """Summarize cpu_millis and peak_kb across registered MemoryLimit records."""
        items = list(self._code_runner_bi_connector_items.values())
        if not items:
            return {"domain": "code_runner", "archetype": "bi_connector", "count": 0, "cpu_millis_avg": 0.0}
        avg_m0 = sum(getattr(it, "cpu_millis", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peak_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "code_runner",
            "archetype": "bi_connector",
            "count": len(items),
            "cpu_millis_avg": round(avg_m0, 4),
            "peak_kb_avg": round(avg_m1, 4),
        }

@dataclass
class CodeRunnerBiConnectorAstSandboxRecord:
    """Business Intelligence Data Connector record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_bico_stage: str = "PARSED"
    cpu_millis_bico: float = 6.2
    cdr_bico_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "bico", "ast_sandbox"])
    cdr_bico_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_bico(self, weight: float = 1.22) -> float:
        """Evaluate bico weighted cpu_millis score for AstSandbox."""
        cdr_bico_ast_sa_raw = (self.cpu_millis_bico * weight) + 3.2
        cdr_bico_ast_sa_clamped = max(3.0, min(177.0, cdr_bico_ast_sa_raw))
        return round(cdr_bico_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox bi_connector invariants and cpu_millis bounds [3.0, 177.0]."""
        cdr_bico_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_bico_ast_sa_issues.append("CDR-bico-01: missing ast_sandbox_id")
        if self.cpu_millis_bico < 3.0 or self.cpu_millis_bico > 177.0:
            cdr_bico_ast_sa_issues.append(f"CDR-bico-01: cpu_millis={self.cpu_millis_bico} outside [3.0, 177.0]")
        if self.code_runner_bico_stage not in CDR_BI_CONNECTOR_STATES:
            cdr_bico_ast_sa_issues.append(f"CDR-bico-01: invalid stage {self.code_runner_bico_stage}")
        return len(cdr_bico_ast_sa_issues) == 0, cdr_bico_ast_sa_issues


class CodeRunnerBiConnectorAstSandboxProcessor:
    """Business Intelligence Data Connector processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 177
    CDR_AST_SANDBOX_FACTOR = 1.22

    def __init__(self):
        self._cdr_bico_ast_sa_registry: Dict[str, CodeRunnerBiConnectorAstSandboxRecord] = {}
        self._cdr_bico_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_bico(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerBiConnectorAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in bi_connector."""
        cdr_bico_ast_sa_rec = CodeRunnerBiConnectorAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_bico_stage=stage,
            cpu_millis_bico=float(value),
        )
        self._cdr_bico_ast_sa_registry[rec_id] = cdr_bico_ast_sa_rec
        self._cdr_bico_ast_sa_audit.append(f"CDR:bico:AstSandbox:{rec_id}={value:.2f}")
        return cdr_bico_ast_sa_rec

    def audit_ast_sandbox_drift(self, cdr_bico_ast_sa_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AstSandbox threshold drift and integrity digest."""
        cdr_bico_ast_sa_breaches = [x for x in cdr_bico_ast_sa_obs if x < 3.0 or x > 177.0]
        cdr_bico_ast_sa_digest_src = f"CDR:bico:AstSandbox:{len(cdr_bico_ast_sa_obs)}:{len(cdr_bico_ast_sa_breaches)}"
        cdr_bico_ast_sa_digest = hashlib.sha256(cdr_bico_ast_sa_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_bico_ast_sa_ratio = round(len(cdr_bico_ast_sa_breaches) / float(len(cdr_bico_ast_sa_obs)), 4) if cdr_bico_ast_sa_obs else 0.0
        return {
            "entity": "AstSandbox",
            "total": len(cdr_bico_ast_sa_obs),
            "breaches": len(cdr_bico_ast_sa_breaches),
            "breach_ratio": cdr_bico_ast_sa_ratio,
            "digest": cdr_bico_ast_sa_digest,
        }

    def filter_ast_sandbox_above_bico(self, min_cpu_millis: float = 3.0) -> List[CodeRunnerBiConnectorAstSandboxRecord]:
        """Return AstSandbox records in bi_connector where cpu_millis_bico >= threshold."""
        return [r for r in self._cdr_bico_ast_sa_registry.values() if r.cpu_millis_bico >= min_cpu_millis]

    def export_ast_sandbox_snapshot_bico(self) -> str:
        """Serialize AstSandbox bi_connector registry state as JSON snapshot."""
        cdr_bico_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_bico_stage,
                "cpu_millis": r.cpu_millis_bico,
                "score": r.compute_ast_sandbox_score_bico(),
            }
            for r in self._cdr_bico_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "bi_connector", "entity": "AstSandbox", "rows": cdr_bico_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerBiConnectorMemoryLimitRecord:
    """Business Intelligence Data Connector record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_bico_stage: str = "SANDBOXED"
    peak_kb_bico: float = 16.7
    cdr_bico_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "bico", "memory_limit"])
    cdr_bico_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_bico(self, weight: float = 1.39) -> float:
        """Evaluate bico weighted peak_kb score for MemoryLimit."""
        cdr_bico_memory_raw = (self.peak_kb_bico * weight) + 2.7
        cdr_bico_memory_clamped = max(14.0, min(56.0, cdr_bico_memory_raw))
        return round(cdr_bico_memory_clamped, 4)

    def validate_memory_limit_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit bi_connector invariants and peak_kb bounds [14.0, 56.0]."""
        cdr_bico_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_bico_memory_issues.append("CDR-bico-02: missing memory_limit_id")
        if self.peak_kb_bico < 14.0 or self.peak_kb_bico > 56.0:
            cdr_bico_memory_issues.append(f"CDR-bico-02: peak_kb={self.peak_kb_bico} outside [14.0, 56.0]")
        if self.code_runner_bico_stage not in CDR_BI_CONNECTOR_STATES:
            cdr_bico_memory_issues.append(f"CDR-bico-02: invalid stage {self.code_runner_bico_stage}")
        return len(cdr_bico_memory_issues) == 0, cdr_bico_memory_issues


class CodeRunnerBiConnectorMemoryLimitProcessor:
    """Business Intelligence Data Connector processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 56
    CDR_MEMORY_LIMIT_FACTOR = 1.39

    def __init__(self):
        self._cdr_bico_memory_registry: Dict[str, CodeRunnerBiConnectorMemoryLimitRecord] = {}
        self._cdr_bico_memory_audit: List[str] = []

    def upsert_memory_limit_bico(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerBiConnectorMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in bi_connector."""
        cdr_bico_memory_rec = CodeRunnerBiConnectorMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_bico_stage=stage,
            peak_kb_bico=float(value),
        )
        self._cdr_bico_memory_registry[rec_id] = cdr_bico_memory_rec
        self._cdr_bico_memory_audit.append(f"CDR:bico:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_bico_memory_rec

    def entropy_memory_limit_buckets(self, cdr_bico_memory_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for MemoryLimit."""
        if not cdr_bico_memory_points:
            return {"entity": "MemoryLimit", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        cdr_bico_memory_lo, cdr_bico_memory_hi = min(cdr_bico_memory_points), max(cdr_bico_memory_points)
        cdr_bico_memory_span = (cdr_bico_memory_hi - cdr_bico_memory_lo) or 1.0
        cdr_bico_memory_hist = [0] * bins
        for cdr_bico_memory_p in cdr_bico_memory_points:
            cdr_bico_memory_bi = min(bins - 1, int(((cdr_bico_memory_p - cdr_bico_memory_lo) / cdr_bico_memory_span) * bins))
            cdr_bico_memory_hist[cdr_bico_memory_bi] += 1
        cdr_bico_memory_tot = float(len(cdr_bico_memory_points))
        cdr_bico_memory_ent = -sum((c / cdr_bico_memory_tot) * math.log2(c / cdr_bico_memory_tot) for c in cdr_bico_memory_hist if c > 0)
        return {
            "entity": "MemoryLimit",
            "bins": cdr_bico_memory_hist,
            "entropy": round(cdr_bico_memory_ent, 4),
        }

    def filter_memory_limit_above_bico(self, min_peak_kb: float = 17.5) -> List[CodeRunnerBiConnectorMemoryLimitRecord]:
        """Return MemoryLimit records in bi_connector where peak_kb_bico >= threshold."""
        return [r for r in self._cdr_bico_memory_registry.values() if r.peak_kb_bico >= min_peak_kb]

    def export_memory_limit_snapshot_bico(self) -> str:
        """Serialize MemoryLimit bi_connector registry state as JSON snapshot."""
        cdr_bico_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_bico_stage,
                "peak_kb": r.peak_kb_bico,
                "score": r.compute_memory_limit_score_bico(),
            }
            for r in self._cdr_bico_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "bi_connector", "entity": "MemoryLimit", "rows": cdr_bico_memory_rows}, indent=2)

@dataclass
class CodeRunnerBiConnectorTestHarnessRecord:
    """Business Intelligence Data Connector record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_bico_stage: str = "EXECUTED"
    pass_ratio_bico: float = 27.2
    cdr_bico_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "bico", "test_harness"])
    cdr_bico_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_bico(self, weight: float = 1.56) -> float:
        """Evaluate bico weighted pass_ratio score for TestHarness."""
        cdr_bico_test_h_raw = (self.pass_ratio_bico * weight) + 2.2
        cdr_bico_test_h_clamped = max(25.0, min(85.0, cdr_bico_test_h_raw))
        return round(cdr_bico_test_h_clamped, 4)

    def validate_test_harness_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness bi_connector invariants and pass_ratio bounds [25.0, 85.0]."""
        cdr_bico_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_bico_test_h_issues.append("CDR-bico-03: missing test_harness_id")
        if self.pass_ratio_bico < 25.0 or self.pass_ratio_bico > 85.0:
            cdr_bico_test_h_issues.append(f"CDR-bico-03: pass_ratio={self.pass_ratio_bico} outside [25.0, 85.0]")
        if self.code_runner_bico_stage not in CDR_BI_CONNECTOR_STATES:
            cdr_bico_test_h_issues.append(f"CDR-bico-03: invalid stage {self.code_runner_bico_stage}")
        return len(cdr_bico_test_h_issues) == 0, cdr_bico_test_h_issues


class CodeRunnerBiConnectorTestHarnessProcessor:
    """Business Intelligence Data Connector processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 85
    CDR_TEST_HARNESS_FACTOR = 1.56

    def __init__(self):
        self._cdr_bico_test_h_registry: Dict[str, CodeRunnerBiConnectorTestHarnessRecord] = {}
        self._cdr_bico_test_h_audit: List[str] = []

    def upsert_test_harness_bico(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerBiConnectorTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in bi_connector."""
        cdr_bico_test_h_rec = CodeRunnerBiConnectorTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_bico_stage=stage,
            pass_ratio_bico=float(value),
        )
        self._cdr_bico_test_h_registry[rec_id] = cdr_bico_test_h_rec
        self._cdr_bico_test_h_audit.append(f"CDR:bico:TestHarness:{rec_id}={value:.2f}")
        return cdr_bico_test_h_rec

    def evaluate_test_harness_cohort(self, cdr_bico_test_h_samples: List[float]) -> Dict[str, Any]:
        """Compute TestHarness cohort dispersion and z-score outlier count."""
        if not cdr_bico_test_h_samples:
            return {"entity": "TestHarness", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_bico_test_h_scaled = [round((v * self.CDR_TEST_HARNESS_FACTOR) + 2.2, 4) for v in cdr_bico_test_h_samples]
        cdr_bico_test_h_n = len(cdr_bico_test_h_scaled)
        cdr_bico_test_h_mean = sum(cdr_bico_test_h_scaled) / float(cdr_bico_test_h_n)
        cdr_bico_test_h_var = sum((x - cdr_bico_test_h_mean) ** 2 for x in cdr_bico_test_h_scaled) / float(cdr_bico_test_h_n)
        cdr_bico_test_h_std = math.sqrt(cdr_bico_test_h_var) or 1e-6
        cdr_bico_test_h_outliers = sum(1 for x in cdr_bico_test_h_scaled if abs(x - cdr_bico_test_h_mean) > 2.0 * cdr_bico_test_h_std)
        return {
            "entity": "TestHarness",
            "metric": "pass_ratio",
            "count": cdr_bico_test_h_n,
            "mean": round(cdr_bico_test_h_mean, 4),
            "std_dev": round(cdr_bico_test_h_std, 4),
            "outliers": cdr_bico_test_h_outliers,
        }

    def filter_test_harness_above_bico(self, min_pass_ratio: float = 32.0) -> List[CodeRunnerBiConnectorTestHarnessRecord]:
        """Return TestHarness records in bi_connector where pass_ratio_bico >= threshold."""
        return [r for r in self._cdr_bico_test_h_registry.values() if r.pass_ratio_bico >= min_pass_ratio]

    def export_test_harness_snapshot_bico(self) -> str:
        """Serialize TestHarness bi_connector registry state as JSON snapshot."""
        cdr_bico_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_bico_stage,
                "pass_ratio": r.pass_ratio_bico,
                "score": r.compute_test_harness_score_bico(),
            }
            for r in self._cdr_bico_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "bi_connector", "entity": "TestHarness", "rows": cdr_bico_test_h_rows}, indent=2)

@dataclass
class CodeRunnerBiConnectorStdoutCaptureRecord:
    """Business Intelligence Data Connector record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_bico_stage: str = "GRADED"
    ast_nodes_bico: float = 12.7
    cdr_bico_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "bico", "stdout_capture"])
    cdr_bico_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_bico(self, weight: float = 1.73) -> float:
        """Evaluate bico weighted ast_nodes score for StdoutCapture."""
        cdr_bico_stdout_raw = (self.ast_nodes_bico * weight) + 1.7
        cdr_bico_stdout_clamped = max(11.0, min(114.0, cdr_bico_stdout_raw))
        return round(cdr_bico_stdout_clamped, 4)

    def validate_stdout_capture_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture bi_connector invariants and ast_nodes bounds [11.0, 114.0]."""
        cdr_bico_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_bico_stdout_issues.append("CDR-bico-04: missing stdout_capture_id")
        if self.ast_nodes_bico < 11.0 or self.ast_nodes_bico > 114.0:
            cdr_bico_stdout_issues.append(f"CDR-bico-04: ast_nodes={self.ast_nodes_bico} outside [11.0, 114.0]")
        if self.code_runner_bico_stage not in CDR_BI_CONNECTOR_STATES:
            cdr_bico_stdout_issues.append(f"CDR-bico-04: invalid stage {self.code_runner_bico_stage}")
        return len(cdr_bico_stdout_issues) == 0, cdr_bico_stdout_issues


class CodeRunnerBiConnectorStdoutCaptureProcessor:
    """Business Intelligence Data Connector processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 114
    CDR_STDOUT_CAPTURE_FACTOR = 1.73

    def __init__(self):
        self._cdr_bico_stdout_registry: Dict[str, CodeRunnerBiConnectorStdoutCaptureRecord] = {}
        self._cdr_bico_stdout_audit: List[str] = []

    def upsert_stdout_capture_bico(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerBiConnectorStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in bi_connector."""
        cdr_bico_stdout_rec = CodeRunnerBiConnectorStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_bico_stage=stage,
            ast_nodes_bico=float(value),
        )
        self._cdr_bico_stdout_registry[rec_id] = cdr_bico_stdout_rec
        self._cdr_bico_stdout_audit.append(f"CDR:bico:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_bico_stdout_rec

    def smooth_stdout_capture_series(self, cdr_bico_stdout_series: List[float], alpha: float = 0.55) -> Dict[str, Any]:
        """Apply exponential smoothing over StdoutCapture ast_nodes time series."""
        if not cdr_bico_stdout_series:
            return {"entity": "StdoutCapture", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        cdr_bico_stdout_ema = cdr_bico_stdout_series[0] * self.CDR_STDOUT_CAPTURE_FACTOR
        cdr_bico_stdout_prev = cdr_bico_stdout_ema
        for cdr_bico_stdout_pt in cdr_bico_stdout_series[1:]:
            cdr_bico_stdout_prev = cdr_bico_stdout_ema
            cdr_bico_stdout_adj = (cdr_bico_stdout_pt * self.CDR_STDOUT_CAPTURE_FACTOR) + 1.7
            cdr_bico_stdout_ema = (alpha * cdr_bico_stdout_adj) + ((1.0 - alpha) * cdr_bico_stdout_ema)
        return {
            "entity": "StdoutCapture",
            "metric": "ast_nodes",
            "ema": round(cdr_bico_stdout_ema, 4),
            "slope": round(cdr_bico_stdout_ema - cdr_bico_stdout_prev, 4),
        }

    def filter_stdout_capture_above_bico(self, min_ast_nodes: float = 21.5) -> List[CodeRunnerBiConnectorStdoutCaptureRecord]:
        """Return StdoutCapture records in bi_connector where ast_nodes_bico >= threshold."""
        return [r for r in self._cdr_bico_stdout_registry.values() if r.ast_nodes_bico >= min_ast_nodes]

    def export_stdout_capture_snapshot_bico(self) -> str:
        """Serialize StdoutCapture bi_connector registry state as JSON snapshot."""
        cdr_bico_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_bico_stage,
                "ast_nodes": r.ast_nodes_bico,
                "score": r.compute_stdout_capture_score_bico(),
            }
            for r in self._cdr_bico_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "bi_connector", "entity": "StdoutCapture", "rows": cdr_bico_stdout_rows}, indent=2)

@dataclass
class CodeRunnerBiConnectorRuntimeQuotaRecord:
    """Business Intelligence Data Connector record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_bico_stage: str = "PARSED"
    cpu_millis_bico: float = 23.2
    cdr_bico_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "bico", "runtime_quota"])
    cdr_bico_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_bico(self, weight: float = 1.05) -> float:
        """Evaluate bico weighted cpu_millis score for RuntimeQuota."""
        cdr_bico_runtim_raw = (self.cpu_millis_bico * weight) + 1.2
        cdr_bico_runtim_clamped = max(22.0, min(143.0, cdr_bico_runtim_raw))
        return round(cdr_bico_runtim_clamped, 4)

    def validate_runtime_quota_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota bi_connector invariants and cpu_millis bounds [22.0, 143.0]."""
        cdr_bico_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_bico_runtim_issues.append("CDR-bico-05: missing runtime_quota_id")
        if self.cpu_millis_bico < 22.0 or self.cpu_millis_bico > 143.0:
            cdr_bico_runtim_issues.append(f"CDR-bico-05: cpu_millis={self.cpu_millis_bico} outside [22.0, 143.0]")
        if self.code_runner_bico_stage not in CDR_BI_CONNECTOR_STATES:
            cdr_bico_runtim_issues.append(f"CDR-bico-05: invalid stage {self.code_runner_bico_stage}")
        return len(cdr_bico_runtim_issues) == 0, cdr_bico_runtim_issues


class CodeRunnerBiConnectorRuntimeQuotaProcessor:
    """Business Intelligence Data Connector processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 143
    CDR_RUNTIME_QUOTA_FACTOR = 1.05

    def __init__(self):
        self._cdr_bico_runtim_registry: Dict[str, CodeRunnerBiConnectorRuntimeQuotaRecord] = {}
        self._cdr_bico_runtim_audit: List[str] = []

    def upsert_runtime_quota_bico(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerBiConnectorRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in bi_connector."""
        cdr_bico_runtim_rec = CodeRunnerBiConnectorRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_bico_stage=stage,
            cpu_millis_bico=float(value),
        )
        self._cdr_bico_runtim_registry[rec_id] = cdr_bico_runtim_rec
        self._cdr_bico_runtim_audit.append(f"CDR:bico:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_bico_runtim_rec

    def quantiles_runtime_quota_band(self, cdr_bico_runtim_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RuntimeQuota cpu_millis."""
        if not cdr_bico_runtim_values:
            return {"entity": "RuntimeQuota", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_bico_runtim_sorted = sorted(round(v * self.CDR_RUNTIME_QUOTA_FACTOR + 1.2, 4) for v in cdr_bico_runtim_values)
        cdr_bico_runtim_k = len(cdr_bico_runtim_sorted) - 1
        cdr_bico_runtim_p25 = cdr_bico_runtim_sorted[int(0.25 * cdr_bico_runtim_k)]
        cdr_bico_runtim_p50 = cdr_bico_runtim_sorted[int(0.50 * cdr_bico_runtim_k)]
        cdr_bico_runtim_p90 = cdr_bico_runtim_sorted[int(0.90 * cdr_bico_runtim_k)]
        return {
            "entity": "RuntimeQuota",
            "metric": "cpu_millis",
            "p25": cdr_bico_runtim_p25,
            "p50": cdr_bico_runtim_p50,
            "p90": cdr_bico_runtim_p90,
        }

    def filter_runtime_quota_above_bico(self, min_cpu_millis: float = 36.0) -> List[CodeRunnerBiConnectorRuntimeQuotaRecord]:
        """Return RuntimeQuota records in bi_connector where cpu_millis_bico >= threshold."""
        return [r for r in self._cdr_bico_runtim_registry.values() if r.cpu_millis_bico >= min_cpu_millis]

    def export_runtime_quota_snapshot_bico(self) -> str:
        """Serialize RuntimeQuota bi_connector registry state as JSON snapshot."""
        cdr_bico_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_bico_stage,
                "cpu_millis": r.cpu_millis_bico,
                "score": r.compute_runtime_quota_score_bico(),
            }
            for r in self._cdr_bico_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "bi_connector", "entity": "RuntimeQuota", "rows": cdr_bico_runtim_rows}, indent=2)

@dataclass
class CodeRunnerBiConnectorExitTraceRecord:
    """Business Intelligence Data Connector record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_bico_stage: str = "SANDBOXED"
    peak_kb_bico: float = 8.7
    cdr_bico_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "bico", "exit_trace"])
    cdr_bico_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_bico(self, weight: float = 1.22) -> float:
        """Evaluate bico weighted peak_kb score for ExitTrace."""
        cdr_bico_exit_t_raw = (self.peak_kb_bico * weight) + 0.7
        cdr_bico_exit_t_clamped = max(8.0, min(172.0, cdr_bico_exit_t_raw))
        return round(cdr_bico_exit_t_clamped, 4)

    def validate_exit_trace_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace bi_connector invariants and peak_kb bounds [8.0, 172.0]."""
        cdr_bico_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_bico_exit_t_issues.append("CDR-bico-06: missing exit_trace_id")
        if self.peak_kb_bico < 8.0 or self.peak_kb_bico > 172.0:
            cdr_bico_exit_t_issues.append(f"CDR-bico-06: peak_kb={self.peak_kb_bico} outside [8.0, 172.0]")
        if self.code_runner_bico_stage not in CDR_BI_CONNECTOR_STATES:
            cdr_bico_exit_t_issues.append(f"CDR-bico-06: invalid stage {self.code_runner_bico_stage}")
        return len(cdr_bico_exit_t_issues) == 0, cdr_bico_exit_t_issues


class CodeRunnerBiConnectorExitTraceProcessor:
    """Business Intelligence Data Connector processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 172
    CDR_EXIT_TRACE_FACTOR = 1.22

    def __init__(self):
        self._cdr_bico_exit_t_registry: Dict[str, CodeRunnerBiConnectorExitTraceRecord] = {}
        self._cdr_bico_exit_t_audit: List[str] = []

    def upsert_exit_trace_bico(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerBiConnectorExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in bi_connector."""
        cdr_bico_exit_t_rec = CodeRunnerBiConnectorExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_bico_stage=stage,
            peak_kb_bico=float(value),
        )
        self._cdr_bico_exit_t_registry[rec_id] = cdr_bico_exit_t_rec
        self._cdr_bico_exit_t_audit.append(f"CDR:bico:ExitTrace:{rec_id}={value:.2f}")
        return cdr_bico_exit_t_rec

    def audit_exit_trace_drift(self, cdr_bico_exit_t_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExitTrace threshold drift and integrity digest."""
        cdr_bico_exit_t_breaches = [x for x in cdr_bico_exit_t_obs if x < 8.0 or x > 172.0]
        cdr_bico_exit_t_digest_src = f"CDR:bico:ExitTrace:{len(cdr_bico_exit_t_obs)}:{len(cdr_bico_exit_t_breaches)}"
        cdr_bico_exit_t_digest = hashlib.sha256(cdr_bico_exit_t_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_bico_exit_t_ratio = round(len(cdr_bico_exit_t_breaches) / float(len(cdr_bico_exit_t_obs)), 4) if cdr_bico_exit_t_obs else 0.0
        return {
            "entity": "ExitTrace",
            "total": len(cdr_bico_exit_t_obs),
            "breaches": len(cdr_bico_exit_t_breaches),
            "breach_ratio": cdr_bico_exit_t_ratio,
            "digest": cdr_bico_exit_t_digest,
        }

    def filter_exit_trace_above_bico(self, min_peak_kb: float = 25.5) -> List[CodeRunnerBiConnectorExitTraceRecord]:
        """Return ExitTrace records in bi_connector where peak_kb_bico >= threshold."""
        return [r for r in self._cdr_bico_exit_t_registry.values() if r.peak_kb_bico >= min_peak_kb]

    def export_exit_trace_snapshot_bico(self) -> str:
        """Serialize ExitTrace bi_connector registry state as JSON snapshot."""
        cdr_bico_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_bico_stage,
                "peak_kb": r.peak_kb_bico,
                "score": r.compute_exit_trace_score_bico(),
            }
            for r in self._cdr_bico_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "bi_connector", "entity": "ExitTrace", "rows": cdr_bico_exit_t_rows}, indent=2)
