"""Enterprise LMS Code Runner: API Integration Contract.

Domain Code: CDR | Module: code_runner.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_INTEGRATION_CONTRACT_VERSION = "2.6.4"
CDR_INTEGRATION_CONTRACT_SEED = 284
CDR_INTEGRATION_CONTRACT_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_INTEGRATION_CONTRACT_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerIntegrationContractDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.59
    peak_kb: float = 1.7
    pass_ratio: float = 24.0
    ast_nodes: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_integration_contract_284"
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

class CodeRunnerIntegrationContractService:
    """Specialized API Integration Contract controller for Code Runner (CDR)."""

    def __init__(self, capacity: int = 384):
        self.capacity = capacity
        self._code_runner_integration_contract_items: Dict[str, CodeRunnerIntegrationContractDescriptor] = {}
        self._code_runner_integration_contract_events: List[str] = []

    def register_ast_sandbox_cdr(self, item: CodeRunnerIntegrationContractDescriptor) -> CodeRunnerIntegrationContractDescriptor:
        """Register AstSandbox descriptor inside Code Runner integration_contract."""
        uid = item.code_runner_uid
        self._code_runner_integration_contract_items[uid] = item
        self._code_runner_integration_contract_events.append(f"CDR:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_memory_limit_cdr(self) -> Dict[str, Any]:
        """Summarize cpu_millis and peak_kb across registered MemoryLimit records."""
        items = list(self._code_runner_integration_contract_items.values())
        if not items:
            return {"domain": "code_runner", "archetype": "integration_contract", "count": 0, "cpu_millis_avg": 0.0}
        avg_m0 = sum(getattr(it, "cpu_millis", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peak_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "code_runner",
            "archetype": "integration_contract",
            "count": len(items),
            "cpu_millis_avg": round(avg_m0, 4),
            "peak_kb_avg": round(avg_m1, 4),
        }

@dataclass
class CodeRunnerIntegrationContractAstSandboxRecord:
    """API Integration Contract record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_inco_stage: str = "PARSED"
    cpu_millis_inco: float = 10.6
    cdr_inco_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "inco", "ast_sandbox"])
    cdr_inco_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_inco(self, weight: float = 1.29) -> float:
        """Evaluate inco weighted cpu_millis score for AstSandbox."""
        cdr_inco_ast_sa_raw = (self.cpu_millis_inco * weight) + 0.6
        cdr_inco_ast_sa_clamped = max(10.0, min(184.0, cdr_inco_ast_sa_raw))
        return round(cdr_inco_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox integration_contract invariants and cpu_millis bounds [10.0, 184.0]."""
        cdr_inco_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_inco_ast_sa_issues.append("CDR-inco-01: missing ast_sandbox_id")
        if self.cpu_millis_inco < 10.0 or self.cpu_millis_inco > 184.0:
            cdr_inco_ast_sa_issues.append(f"CDR-inco-01: cpu_millis={self.cpu_millis_inco} outside [10.0, 184.0]")
        if self.code_runner_inco_stage not in CDR_INTEGRATION_CONTRACT_STATES:
            cdr_inco_ast_sa_issues.append(f"CDR-inco-01: invalid stage {self.code_runner_inco_stage}")
        return len(cdr_inco_ast_sa_issues) == 0, cdr_inco_ast_sa_issues


class CodeRunnerIntegrationContractAstSandboxProcessor:
    """API Integration Contract processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 184
    CDR_AST_SANDBOX_FACTOR = 1.29

    def __init__(self):
        self._cdr_inco_ast_sa_registry: Dict[str, CodeRunnerIntegrationContractAstSandboxRecord] = {}
        self._cdr_inco_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_inco(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerIntegrationContractAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in integration_contract."""
        cdr_inco_ast_sa_rec = CodeRunnerIntegrationContractAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_inco_stage=stage,
            cpu_millis_inco=float(value),
        )
        self._cdr_inco_ast_sa_registry[rec_id] = cdr_inco_ast_sa_rec
        self._cdr_inco_ast_sa_audit.append(f"CDR:inco:AstSandbox:{rec_id}={value:.2f}")
        return cdr_inco_ast_sa_rec

    def entropy_ast_sandbox_buckets(self, cdr_inco_ast_sa_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AstSandbox."""
        if not cdr_inco_ast_sa_points:
            return {"entity": "AstSandbox", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        cdr_inco_ast_sa_lo, cdr_inco_ast_sa_hi = min(cdr_inco_ast_sa_points), max(cdr_inco_ast_sa_points)
        cdr_inco_ast_sa_span = (cdr_inco_ast_sa_hi - cdr_inco_ast_sa_lo) or 1.0
        cdr_inco_ast_sa_hist = [0] * bins
        for cdr_inco_ast_sa_p in cdr_inco_ast_sa_points:
            cdr_inco_ast_sa_bi = min(bins - 1, int(((cdr_inco_ast_sa_p - cdr_inco_ast_sa_lo) / cdr_inco_ast_sa_span) * bins))
            cdr_inco_ast_sa_hist[cdr_inco_ast_sa_bi] += 1
        cdr_inco_ast_sa_tot = float(len(cdr_inco_ast_sa_points))
        cdr_inco_ast_sa_ent = -sum((c / cdr_inco_ast_sa_tot) * math.log2(c / cdr_inco_ast_sa_tot) for c in cdr_inco_ast_sa_hist if c > 0)
        return {
            "entity": "AstSandbox",
            "bins": cdr_inco_ast_sa_hist,
            "entropy": round(cdr_inco_ast_sa_ent, 4),
        }

    def filter_ast_sandbox_above_inco(self, min_cpu_millis: float = 10.0) -> List[CodeRunnerIntegrationContractAstSandboxRecord]:
        """Return AstSandbox records in integration_contract where cpu_millis_inco >= threshold."""
        return [r for r in self._cdr_inco_ast_sa_registry.values() if r.cpu_millis_inco >= min_cpu_millis]

    def export_ast_sandbox_snapshot_inco(self) -> str:
        """Serialize AstSandbox integration_contract registry state as JSON snapshot."""
        cdr_inco_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_inco_stage,
                "cpu_millis": r.cpu_millis_inco,
                "score": r.compute_ast_sandbox_score_inco(),
            }
            for r in self._cdr_inco_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "integration_contract", "entity": "AstSandbox", "rows": cdr_inco_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerIntegrationContractMemoryLimitRecord:
    """API Integration Contract record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_inco_stage: str = "SANDBOXED"
    peak_kb_inco: float = 21.8
    cdr_inco_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "inco", "memory_limit"])
    cdr_inco_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_inco(self, weight: float = 1.46) -> float:
        """Evaluate inco weighted peak_kb score for MemoryLimit."""
        cdr_inco_memory_raw = (self.peak_kb_inco * weight) + 0.8
        cdr_inco_memory_clamped = max(21.0, min(63.0, cdr_inco_memory_raw))
        return round(cdr_inco_memory_clamped, 4)

    def validate_memory_limit_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit integration_contract invariants and peak_kb bounds [21.0, 63.0]."""
        cdr_inco_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_inco_memory_issues.append("CDR-inco-02: missing memory_limit_id")
        if self.peak_kb_inco < 21.0 or self.peak_kb_inco > 63.0:
            cdr_inco_memory_issues.append(f"CDR-inco-02: peak_kb={self.peak_kb_inco} outside [21.0, 63.0]")
        if self.code_runner_inco_stage not in CDR_INTEGRATION_CONTRACT_STATES:
            cdr_inco_memory_issues.append(f"CDR-inco-02: invalid stage {self.code_runner_inco_stage}")
        return len(cdr_inco_memory_issues) == 0, cdr_inco_memory_issues


class CodeRunnerIntegrationContractMemoryLimitProcessor:
    """API Integration Contract processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 63
    CDR_MEMORY_LIMIT_FACTOR = 1.46

    def __init__(self):
        self._cdr_inco_memory_registry: Dict[str, CodeRunnerIntegrationContractMemoryLimitRecord] = {}
        self._cdr_inco_memory_audit: List[str] = []

    def upsert_memory_limit_inco(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerIntegrationContractMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in integration_contract."""
        cdr_inco_memory_rec = CodeRunnerIntegrationContractMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_inco_stage=stage,
            peak_kb_inco=float(value),
        )
        self._cdr_inco_memory_registry[rec_id] = cdr_inco_memory_rec
        self._cdr_inco_memory_audit.append(f"CDR:inco:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_inco_memory_rec

    def evaluate_memory_limit_cohort(self, cdr_inco_memory_samples: List[float]) -> Dict[str, Any]:
        """Compute MemoryLimit cohort dispersion and z-score outlier count."""
        if not cdr_inco_memory_samples:
            return {"entity": "MemoryLimit", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_inco_memory_scaled = [round((v * self.CDR_MEMORY_LIMIT_FACTOR) + 0.8, 4) for v in cdr_inco_memory_samples]
        cdr_inco_memory_n = len(cdr_inco_memory_scaled)
        cdr_inco_memory_mean = sum(cdr_inco_memory_scaled) / float(cdr_inco_memory_n)
        cdr_inco_memory_var = sum((x - cdr_inco_memory_mean) ** 2 for x in cdr_inco_memory_scaled) / float(cdr_inco_memory_n)
        cdr_inco_memory_std = math.sqrt(cdr_inco_memory_var) or 1e-6
        cdr_inco_memory_outliers = sum(1 for x in cdr_inco_memory_scaled if abs(x - cdr_inco_memory_mean) > 2.0 * cdr_inco_memory_std)
        return {
            "entity": "MemoryLimit",
            "metric": "peak_kb",
            "count": cdr_inco_memory_n,
            "mean": round(cdr_inco_memory_mean, 4),
            "std_dev": round(cdr_inco_memory_std, 4),
            "outliers": cdr_inco_memory_outliers,
        }

    def filter_memory_limit_above_inco(self, min_peak_kb: float = 24.5) -> List[CodeRunnerIntegrationContractMemoryLimitRecord]:
        """Return MemoryLimit records in integration_contract where peak_kb_inco >= threshold."""
        return [r for r in self._cdr_inco_memory_registry.values() if r.peak_kb_inco >= min_peak_kb]

    def export_memory_limit_snapshot_inco(self) -> str:
        """Serialize MemoryLimit integration_contract registry state as JSON snapshot."""
        cdr_inco_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_inco_stage,
                "peak_kb": r.peak_kb_inco,
                "score": r.compute_memory_limit_score_inco(),
            }
            for r in self._cdr_inco_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "integration_contract", "entity": "MemoryLimit", "rows": cdr_inco_memory_rows}, indent=2)

@dataclass
class CodeRunnerIntegrationContractTestHarnessRecord:
    """API Integration Contract record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_inco_stage: str = "EXECUTED"
    pass_ratio_inco: float = 8.0
    cdr_inco_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "inco", "test_harness"])
    cdr_inco_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_inco(self, weight: float = 1.63) -> float:
        """Evaluate inco weighted pass_ratio score for TestHarness."""
        cdr_inco_test_h_raw = (self.pass_ratio_inco * weight) + 1.0
        cdr_inco_test_h_clamped = max(7.0, min(92.0, cdr_inco_test_h_raw))
        return round(cdr_inco_test_h_clamped, 4)

    def validate_test_harness_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness integration_contract invariants and pass_ratio bounds [7.0, 92.0]."""
        cdr_inco_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_inco_test_h_issues.append("CDR-inco-03: missing test_harness_id")
        if self.pass_ratio_inco < 7.0 or self.pass_ratio_inco > 92.0:
            cdr_inco_test_h_issues.append(f"CDR-inco-03: pass_ratio={self.pass_ratio_inco} outside [7.0, 92.0]")
        if self.code_runner_inco_stage not in CDR_INTEGRATION_CONTRACT_STATES:
            cdr_inco_test_h_issues.append(f"CDR-inco-03: invalid stage {self.code_runner_inco_stage}")
        return len(cdr_inco_test_h_issues) == 0, cdr_inco_test_h_issues


class CodeRunnerIntegrationContractTestHarnessProcessor:
    """API Integration Contract processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 92
    CDR_TEST_HARNESS_FACTOR = 1.63

    def __init__(self):
        self._cdr_inco_test_h_registry: Dict[str, CodeRunnerIntegrationContractTestHarnessRecord] = {}
        self._cdr_inco_test_h_audit: List[str] = []

    def upsert_test_harness_inco(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerIntegrationContractTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in integration_contract."""
        cdr_inco_test_h_rec = CodeRunnerIntegrationContractTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_inco_stage=stage,
            pass_ratio_inco=float(value),
        )
        self._cdr_inco_test_h_registry[rec_id] = cdr_inco_test_h_rec
        self._cdr_inco_test_h_audit.append(f"CDR:inco:TestHarness:{rec_id}={value:.2f}")
        return cdr_inco_test_h_rec

    def smooth_test_harness_series(self, cdr_inco_test_h_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over TestHarness pass_ratio time series."""
        if not cdr_inco_test_h_series:
            return {"entity": "TestHarness", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        cdr_inco_test_h_ema = cdr_inco_test_h_series[0] * self.CDR_TEST_HARNESS_FACTOR
        cdr_inco_test_h_prev = cdr_inco_test_h_ema
        for cdr_inco_test_h_pt in cdr_inco_test_h_series[1:]:
            cdr_inco_test_h_prev = cdr_inco_test_h_ema
            cdr_inco_test_h_adj = (cdr_inco_test_h_pt * self.CDR_TEST_HARNESS_FACTOR) + 1.0
            cdr_inco_test_h_ema = (alpha * cdr_inco_test_h_adj) + ((1.0 - alpha) * cdr_inco_test_h_ema)
        return {
            "entity": "TestHarness",
            "metric": "pass_ratio",
            "ema": round(cdr_inco_test_h_ema, 4),
            "slope": round(cdr_inco_test_h_ema - cdr_inco_test_h_prev, 4),
        }

    def filter_test_harness_above_inco(self, min_pass_ratio: float = 14.0) -> List[CodeRunnerIntegrationContractTestHarnessRecord]:
        """Return TestHarness records in integration_contract where pass_ratio_inco >= threshold."""
        return [r for r in self._cdr_inco_test_h_registry.values() if r.pass_ratio_inco >= min_pass_ratio]

    def export_test_harness_snapshot_inco(self) -> str:
        """Serialize TestHarness integration_contract registry state as JSON snapshot."""
        cdr_inco_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_inco_stage,
                "pass_ratio": r.pass_ratio_inco,
                "score": r.compute_test_harness_score_inco(),
            }
            for r in self._cdr_inco_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "integration_contract", "entity": "TestHarness", "rows": cdr_inco_test_h_rows}, indent=2)

@dataclass
class CodeRunnerIntegrationContractStdoutCaptureRecord:
    """API Integration Contract record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_inco_stage: str = "GRADED"
    ast_nodes_inco: float = 19.2
    cdr_inco_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "inco", "stdout_capture"])
    cdr_inco_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_inco(self, weight: float = 1.8) -> float:
        """Evaluate inco weighted ast_nodes score for StdoutCapture."""
        cdr_inco_stdout_raw = (self.ast_nodes_inco * weight) + 1.2
        cdr_inco_stdout_clamped = max(18.0, min(121.0, cdr_inco_stdout_raw))
        return round(cdr_inco_stdout_clamped, 4)

    def validate_stdout_capture_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture integration_contract invariants and ast_nodes bounds [18.0, 121.0]."""
        cdr_inco_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_inco_stdout_issues.append("CDR-inco-04: missing stdout_capture_id")
        if self.ast_nodes_inco < 18.0 or self.ast_nodes_inco > 121.0:
            cdr_inco_stdout_issues.append(f"CDR-inco-04: ast_nodes={self.ast_nodes_inco} outside [18.0, 121.0]")
        if self.code_runner_inco_stage not in CDR_INTEGRATION_CONTRACT_STATES:
            cdr_inco_stdout_issues.append(f"CDR-inco-04: invalid stage {self.code_runner_inco_stage}")
        return len(cdr_inco_stdout_issues) == 0, cdr_inco_stdout_issues


class CodeRunnerIntegrationContractStdoutCaptureProcessor:
    """API Integration Contract processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 121
    CDR_STDOUT_CAPTURE_FACTOR = 1.8

    def __init__(self):
        self._cdr_inco_stdout_registry: Dict[str, CodeRunnerIntegrationContractStdoutCaptureRecord] = {}
        self._cdr_inco_stdout_audit: List[str] = []

    def upsert_stdout_capture_inco(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerIntegrationContractStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in integration_contract."""
        cdr_inco_stdout_rec = CodeRunnerIntegrationContractStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_inco_stage=stage,
            ast_nodes_inco=float(value),
        )
        self._cdr_inco_stdout_registry[rec_id] = cdr_inco_stdout_rec
        self._cdr_inco_stdout_audit.append(f"CDR:inco:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_inco_stdout_rec

    def quantiles_stdout_capture_band(self, cdr_inco_stdout_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StdoutCapture ast_nodes."""
        if not cdr_inco_stdout_values:
            return {"entity": "StdoutCapture", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_inco_stdout_sorted = sorted(round(v * self.CDR_STDOUT_CAPTURE_FACTOR + 1.2, 4) for v in cdr_inco_stdout_values)
        cdr_inco_stdout_k = len(cdr_inco_stdout_sorted) - 1
        cdr_inco_stdout_p25 = cdr_inco_stdout_sorted[int(0.25 * cdr_inco_stdout_k)]
        cdr_inco_stdout_p50 = cdr_inco_stdout_sorted[int(0.50 * cdr_inco_stdout_k)]
        cdr_inco_stdout_p90 = cdr_inco_stdout_sorted[int(0.90 * cdr_inco_stdout_k)]
        return {
            "entity": "StdoutCapture",
            "metric": "ast_nodes",
            "p25": cdr_inco_stdout_p25,
            "p50": cdr_inco_stdout_p50,
            "p90": cdr_inco_stdout_p90,
        }

    def filter_stdout_capture_above_inco(self, min_ast_nodes: float = 28.5) -> List[CodeRunnerIntegrationContractStdoutCaptureRecord]:
        """Return StdoutCapture records in integration_contract where ast_nodes_inco >= threshold."""
        return [r for r in self._cdr_inco_stdout_registry.values() if r.ast_nodes_inco >= min_ast_nodes]

    def export_stdout_capture_snapshot_inco(self) -> str:
        """Serialize StdoutCapture integration_contract registry state as JSON snapshot."""
        cdr_inco_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_inco_stage,
                "ast_nodes": r.ast_nodes_inco,
                "score": r.compute_stdout_capture_score_inco(),
            }
            for r in self._cdr_inco_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "integration_contract", "entity": "StdoutCapture", "rows": cdr_inco_stdout_rows}, indent=2)

@dataclass
class CodeRunnerIntegrationContractRuntimeQuotaRecord:
    """API Integration Contract record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_inco_stage: str = "PARSED"
    cpu_millis_inco: float = 5.4
    cdr_inco_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "inco", "runtime_quota"])
    cdr_inco_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_inco(self, weight: float = 1.12) -> float:
        """Evaluate inco weighted cpu_millis score for RuntimeQuota."""
        cdr_inco_runtim_raw = (self.cpu_millis_inco * weight) + 1.4
        cdr_inco_runtim_clamped = max(4.0, min(150.0, cdr_inco_runtim_raw))
        return round(cdr_inco_runtim_clamped, 4)

    def validate_runtime_quota_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota integration_contract invariants and cpu_millis bounds [4.0, 150.0]."""
        cdr_inco_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_inco_runtim_issues.append("CDR-inco-05: missing runtime_quota_id")
        if self.cpu_millis_inco < 4.0 or self.cpu_millis_inco > 150.0:
            cdr_inco_runtim_issues.append(f"CDR-inco-05: cpu_millis={self.cpu_millis_inco} outside [4.0, 150.0]")
        if self.code_runner_inco_stage not in CDR_INTEGRATION_CONTRACT_STATES:
            cdr_inco_runtim_issues.append(f"CDR-inco-05: invalid stage {self.code_runner_inco_stage}")
        return len(cdr_inco_runtim_issues) == 0, cdr_inco_runtim_issues


class CodeRunnerIntegrationContractRuntimeQuotaProcessor:
    """API Integration Contract processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 150
    CDR_RUNTIME_QUOTA_FACTOR = 1.12

    def __init__(self):
        self._cdr_inco_runtim_registry: Dict[str, CodeRunnerIntegrationContractRuntimeQuotaRecord] = {}
        self._cdr_inco_runtim_audit: List[str] = []

    def upsert_runtime_quota_inco(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerIntegrationContractRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in integration_contract."""
        cdr_inco_runtim_rec = CodeRunnerIntegrationContractRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_inco_stage=stage,
            cpu_millis_inco=float(value),
        )
        self._cdr_inco_runtim_registry[rec_id] = cdr_inco_runtim_rec
        self._cdr_inco_runtim_audit.append(f"CDR:inco:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_inco_runtim_rec

    def audit_runtime_quota_drift(self, cdr_inco_runtim_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RuntimeQuota threshold drift and integrity digest."""
        cdr_inco_runtim_breaches = [x for x in cdr_inco_runtim_obs if x < 4.0 or x > 150.0]
        cdr_inco_runtim_digest_src = f"CDR:inco:RuntimeQuota:{len(cdr_inco_runtim_obs)}:{len(cdr_inco_runtim_breaches)}"
        cdr_inco_runtim_digest = hashlib.sha256(cdr_inco_runtim_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_inco_runtim_ratio = round(len(cdr_inco_runtim_breaches) / float(len(cdr_inco_runtim_obs)), 4) if cdr_inco_runtim_obs else 0.0
        return {
            "entity": "RuntimeQuota",
            "total": len(cdr_inco_runtim_obs),
            "breaches": len(cdr_inco_runtim_breaches),
            "breach_ratio": cdr_inco_runtim_ratio,
            "digest": cdr_inco_runtim_digest,
        }

    def filter_runtime_quota_above_inco(self, min_cpu_millis: float = 18.0) -> List[CodeRunnerIntegrationContractRuntimeQuotaRecord]:
        """Return RuntimeQuota records in integration_contract where cpu_millis_inco >= threshold."""
        return [r for r in self._cdr_inco_runtim_registry.values() if r.cpu_millis_inco >= min_cpu_millis]

    def export_runtime_quota_snapshot_inco(self) -> str:
        """Serialize RuntimeQuota integration_contract registry state as JSON snapshot."""
        cdr_inco_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_inco_stage,
                "cpu_millis": r.cpu_millis_inco,
                "score": r.compute_runtime_quota_score_inco(),
            }
            for r in self._cdr_inco_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "integration_contract", "entity": "RuntimeQuota", "rows": cdr_inco_runtim_rows}, indent=2)

@dataclass
class CodeRunnerIntegrationContractExitTraceRecord:
    """API Integration Contract record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_inco_stage: str = "SANDBOXED"
    peak_kb_inco: float = 16.6
    cdr_inco_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "inco", "exit_trace"])
    cdr_inco_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_inco(self, weight: float = 1.29) -> float:
        """Evaluate inco weighted peak_kb score for ExitTrace."""
        cdr_inco_exit_t_raw = (self.peak_kb_inco * weight) + 1.6
        cdr_inco_exit_t_clamped = max(15.0, min(179.0, cdr_inco_exit_t_raw))
        return round(cdr_inco_exit_t_clamped, 4)

    def validate_exit_trace_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace integration_contract invariants and peak_kb bounds [15.0, 179.0]."""
        cdr_inco_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_inco_exit_t_issues.append("CDR-inco-06: missing exit_trace_id")
        if self.peak_kb_inco < 15.0 or self.peak_kb_inco > 179.0:
            cdr_inco_exit_t_issues.append(f"CDR-inco-06: peak_kb={self.peak_kb_inco} outside [15.0, 179.0]")
        if self.code_runner_inco_stage not in CDR_INTEGRATION_CONTRACT_STATES:
            cdr_inco_exit_t_issues.append(f"CDR-inco-06: invalid stage {self.code_runner_inco_stage}")
        return len(cdr_inco_exit_t_issues) == 0, cdr_inco_exit_t_issues


class CodeRunnerIntegrationContractExitTraceProcessor:
    """API Integration Contract processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 179
    CDR_EXIT_TRACE_FACTOR = 1.29

    def __init__(self):
        self._cdr_inco_exit_t_registry: Dict[str, CodeRunnerIntegrationContractExitTraceRecord] = {}
        self._cdr_inco_exit_t_audit: List[str] = []

    def upsert_exit_trace_inco(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerIntegrationContractExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in integration_contract."""
        cdr_inco_exit_t_rec = CodeRunnerIntegrationContractExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_inco_stage=stage,
            peak_kb_inco=float(value),
        )
        self._cdr_inco_exit_t_registry[rec_id] = cdr_inco_exit_t_rec
        self._cdr_inco_exit_t_audit.append(f"CDR:inco:ExitTrace:{rec_id}={value:.2f}")
        return cdr_inco_exit_t_rec

    def entropy_exit_trace_buckets(self, cdr_inco_exit_t_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ExitTrace."""
        if not cdr_inco_exit_t_points:
            return {"entity": "ExitTrace", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        cdr_inco_exit_t_lo, cdr_inco_exit_t_hi = min(cdr_inco_exit_t_points), max(cdr_inco_exit_t_points)
        cdr_inco_exit_t_span = (cdr_inco_exit_t_hi - cdr_inco_exit_t_lo) or 1.0
        cdr_inco_exit_t_hist = [0] * bins
        for cdr_inco_exit_t_p in cdr_inco_exit_t_points:
            cdr_inco_exit_t_bi = min(bins - 1, int(((cdr_inco_exit_t_p - cdr_inco_exit_t_lo) / cdr_inco_exit_t_span) * bins))
            cdr_inco_exit_t_hist[cdr_inco_exit_t_bi] += 1
        cdr_inco_exit_t_tot = float(len(cdr_inco_exit_t_points))
        cdr_inco_exit_t_ent = -sum((c / cdr_inco_exit_t_tot) * math.log2(c / cdr_inco_exit_t_tot) for c in cdr_inco_exit_t_hist if c > 0)
        return {
            "entity": "ExitTrace",
            "bins": cdr_inco_exit_t_hist,
            "entropy": round(cdr_inco_exit_t_ent, 4),
        }

    def filter_exit_trace_above_inco(self, min_peak_kb: float = 32.5) -> List[CodeRunnerIntegrationContractExitTraceRecord]:
        """Return ExitTrace records in integration_contract where peak_kb_inco >= threshold."""
        return [r for r in self._cdr_inco_exit_t_registry.values() if r.peak_kb_inco >= min_peak_kb]

    def export_exit_trace_snapshot_inco(self) -> str:
        """Serialize ExitTrace integration_contract registry state as JSON snapshot."""
        cdr_inco_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_inco_stage,
                "peak_kb": r.peak_kb_inco,
                "score": r.compute_exit_trace_score_inco(),
            }
            for r in self._cdr_inco_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "integration_contract", "entity": "ExitTrace", "rows": cdr_inco_exit_t_rows}, indent=2)
