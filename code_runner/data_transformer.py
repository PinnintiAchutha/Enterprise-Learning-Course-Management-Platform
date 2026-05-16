"""Enterprise LMS Code Runner: ETL Data Transformer.

Domain Code: CDR | Module: code_runner.data_transformer
Implements field normalization, enrichment mapping, and schema projection for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_DATA_TRANSFORMER_VERSION = "2.6.6"
CDR_DATA_TRANSFORMER_SEED = 186
CDR_DATA_TRANSFORMER_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_DATA_TRANSFORMER_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerDataTransformerDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.61
    peak_kb: float = 1.3
    pass_ratio: float = 16.0
    ast_nodes: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_data_transformer_186"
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

class CodeRunnerDataTransformerService:
    """Specialized ETL Data Transformer controller for Code Runner (CDR)."""

    def __init__(self, capacity: int = 286):
        self.capacity = capacity
        self._code_runner_data_transformer_items: Dict[str, CodeRunnerDataTransformerDescriptor] = {}
        self._code_runner_data_transformer_events: List[str] = []

    def register_ast_sandbox_cdr(self, item: CodeRunnerDataTransformerDescriptor) -> CodeRunnerDataTransformerDescriptor:
        """Register AstSandbox descriptor inside Code Runner data_transformer."""
        uid = item.code_runner_uid
        self._code_runner_data_transformer_items[uid] = item
        self._code_runner_data_transformer_events.append(f"CDR:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_memory_limit_cdr(self) -> Dict[str, Any]:
        """Summarize cpu_millis and peak_kb across registered MemoryLimit records."""
        items = list(self._code_runner_data_transformer_items.values())
        if not items:
            return {"domain": "code_runner", "archetype": "data_transformer", "count": 0, "cpu_millis_avg": 0.0}
        avg_m0 = sum(getattr(it, "cpu_millis", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peak_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "code_runner",
            "archetype": "data_transformer",
            "count": len(items),
            "cpu_millis_avg": round(avg_m0, 4),
            "peak_kb_avg": round(avg_m1, 4),
        }

@dataclass
class CodeRunnerDataTransformerAstSandboxRecord:
    """ETL Data Transformer record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_datr_stage: str = "PARSED"
    cpu_millis_datr: float = 16.1
    cdr_datr_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "datr", "ast_sandbox"])
    cdr_datr_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_datr(self, weight: float = 1.16) -> float:
        """Evaluate datr weighted cpu_millis score for AstSandbox."""
        cdr_datr_ast_sa_raw = (self.cpu_millis_datr * weight) + 4.1
        cdr_datr_ast_sa_clamped = max(12.0, min(86.0, cdr_datr_ast_sa_raw))
        return round(cdr_datr_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox data_transformer invariants and cpu_millis bounds [12.0, 86.0]."""
        cdr_datr_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_datr_ast_sa_issues.append("CDR-datr-01: missing ast_sandbox_id")
        if self.cpu_millis_datr < 12.0 or self.cpu_millis_datr > 86.0:
            cdr_datr_ast_sa_issues.append(f"CDR-datr-01: cpu_millis={self.cpu_millis_datr} outside [12.0, 86.0]")
        if self.code_runner_datr_stage not in CDR_DATA_TRANSFORMER_STATES:
            cdr_datr_ast_sa_issues.append(f"CDR-datr-01: invalid stage {self.code_runner_datr_stage}")
        return len(cdr_datr_ast_sa_issues) == 0, cdr_datr_ast_sa_issues


class CodeRunnerDataTransformerAstSandboxProcessor:
    """ETL Data Transformer processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 86
    CDR_AST_SANDBOX_FACTOR = 1.16

    def __init__(self):
        self._cdr_datr_ast_sa_registry: Dict[str, CodeRunnerDataTransformerAstSandboxRecord] = {}
        self._cdr_datr_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_datr(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerDataTransformerAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in data_transformer."""
        cdr_datr_ast_sa_rec = CodeRunnerDataTransformerAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_datr_stage=stage,
            cpu_millis_datr=float(value),
        )
        self._cdr_datr_ast_sa_registry[rec_id] = cdr_datr_ast_sa_rec
        self._cdr_datr_ast_sa_audit.append(f"CDR:datr:AstSandbox:{rec_id}={value:.2f}")
        return cdr_datr_ast_sa_rec

    def evaluate_ast_sandbox_cohort(self, cdr_datr_ast_sa_samples: List[float]) -> Dict[str, Any]:
        """Compute AstSandbox cohort dispersion and z-score outlier count."""
        if not cdr_datr_ast_sa_samples:
            return {"entity": "AstSandbox", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_datr_ast_sa_scaled = [round((v * self.CDR_AST_SANDBOX_FACTOR) + 4.1, 4) for v in cdr_datr_ast_sa_samples]
        cdr_datr_ast_sa_n = len(cdr_datr_ast_sa_scaled)
        cdr_datr_ast_sa_mean = sum(cdr_datr_ast_sa_scaled) / float(cdr_datr_ast_sa_n)
        cdr_datr_ast_sa_var = sum((x - cdr_datr_ast_sa_mean) ** 2 for x in cdr_datr_ast_sa_scaled) / float(cdr_datr_ast_sa_n)
        cdr_datr_ast_sa_std = math.sqrt(cdr_datr_ast_sa_var) or 1e-6
        cdr_datr_ast_sa_outliers = sum(1 for x in cdr_datr_ast_sa_scaled if abs(x - cdr_datr_ast_sa_mean) > 2.0 * cdr_datr_ast_sa_std)
        return {
            "entity": "AstSandbox",
            "metric": "cpu_millis",
            "count": cdr_datr_ast_sa_n,
            "mean": round(cdr_datr_ast_sa_mean, 4),
            "std_dev": round(cdr_datr_ast_sa_std, 4),
            "outliers": cdr_datr_ast_sa_outliers,
        }

    def filter_ast_sandbox_above_datr(self, min_cpu_millis: float = 12.0) -> List[CodeRunnerDataTransformerAstSandboxRecord]:
        """Return AstSandbox records in data_transformer where cpu_millis_datr >= threshold."""
        return [r for r in self._cdr_datr_ast_sa_registry.values() if r.cpu_millis_datr >= min_cpu_millis]

    def export_ast_sandbox_snapshot_datr(self) -> str:
        """Serialize AstSandbox data_transformer registry state as JSON snapshot."""
        cdr_datr_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_datr_stage,
                "cpu_millis": r.cpu_millis_datr,
                "score": r.compute_ast_sandbox_score_datr(),
            }
            for r in self._cdr_datr_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "data_transformer", "entity": "AstSandbox", "rows": cdr_datr_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerDataTransformerMemoryLimitRecord:
    """ETL Data Transformer record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_datr_stage: str = "SANDBOXED"
    peak_kb_datr: float = 26.9
    cdr_datr_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "datr", "memory_limit"])
    cdr_datr_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_datr(self, weight: float = 1.33) -> float:
        """Evaluate datr weighted peak_kb score for MemoryLimit."""
        cdr_datr_memory_raw = (self.peak_kb_datr * weight) + 3.9
        cdr_datr_memory_clamped = max(23.0, min(115.0, cdr_datr_memory_raw))
        return round(cdr_datr_memory_clamped, 4)

    def validate_memory_limit_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit data_transformer invariants and peak_kb bounds [23.0, 115.0]."""
        cdr_datr_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_datr_memory_issues.append("CDR-datr-02: missing memory_limit_id")
        if self.peak_kb_datr < 23.0 or self.peak_kb_datr > 115.0:
            cdr_datr_memory_issues.append(f"CDR-datr-02: peak_kb={self.peak_kb_datr} outside [23.0, 115.0]")
        if self.code_runner_datr_stage not in CDR_DATA_TRANSFORMER_STATES:
            cdr_datr_memory_issues.append(f"CDR-datr-02: invalid stage {self.code_runner_datr_stage}")
        return len(cdr_datr_memory_issues) == 0, cdr_datr_memory_issues


class CodeRunnerDataTransformerMemoryLimitProcessor:
    """ETL Data Transformer processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 115
    CDR_MEMORY_LIMIT_FACTOR = 1.33

    def __init__(self):
        self._cdr_datr_memory_registry: Dict[str, CodeRunnerDataTransformerMemoryLimitRecord] = {}
        self._cdr_datr_memory_audit: List[str] = []

    def upsert_memory_limit_datr(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerDataTransformerMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in data_transformer."""
        cdr_datr_memory_rec = CodeRunnerDataTransformerMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_datr_stage=stage,
            peak_kb_datr=float(value),
        )
        self._cdr_datr_memory_registry[rec_id] = cdr_datr_memory_rec
        self._cdr_datr_memory_audit.append(f"CDR:datr:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_datr_memory_rec

    def smooth_memory_limit_series(self, cdr_datr_memory_series: List[float], alpha: float = 0.22) -> Dict[str, Any]:
        """Apply exponential smoothing over MemoryLimit peak_kb time series."""
        if not cdr_datr_memory_series:
            return {"entity": "MemoryLimit", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        cdr_datr_memory_ema = cdr_datr_memory_series[0] * self.CDR_MEMORY_LIMIT_FACTOR
        cdr_datr_memory_prev = cdr_datr_memory_ema
        for cdr_datr_memory_pt in cdr_datr_memory_series[1:]:
            cdr_datr_memory_prev = cdr_datr_memory_ema
            cdr_datr_memory_adj = (cdr_datr_memory_pt * self.CDR_MEMORY_LIMIT_FACTOR) + 3.9
            cdr_datr_memory_ema = (alpha * cdr_datr_memory_adj) + ((1.0 - alpha) * cdr_datr_memory_ema)
        return {
            "entity": "MemoryLimit",
            "metric": "peak_kb",
            "ema": round(cdr_datr_memory_ema, 4),
            "slope": round(cdr_datr_memory_ema - cdr_datr_memory_prev, 4),
        }

    def filter_memory_limit_above_datr(self, min_peak_kb: float = 26.5) -> List[CodeRunnerDataTransformerMemoryLimitRecord]:
        """Return MemoryLimit records in data_transformer where peak_kb_datr >= threshold."""
        return [r for r in self._cdr_datr_memory_registry.values() if r.peak_kb_datr >= min_peak_kb]

    def export_memory_limit_snapshot_datr(self) -> str:
        """Serialize MemoryLimit data_transformer registry state as JSON snapshot."""
        cdr_datr_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_datr_stage,
                "peak_kb": r.peak_kb_datr,
                "score": r.compute_memory_limit_score_datr(),
            }
            for r in self._cdr_datr_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "data_transformer", "entity": "MemoryLimit", "rows": cdr_datr_memory_rows}, indent=2)

@dataclass
class CodeRunnerDataTransformerTestHarnessRecord:
    """ETL Data Transformer record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_datr_stage: str = "EXECUTED"
    pass_ratio_datr: float = 12.7
    cdr_datr_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "datr", "test_harness"])
    cdr_datr_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_datr(self, weight: float = 1.5) -> float:
        """Evaluate datr weighted pass_ratio score for TestHarness."""
        cdr_datr_test_h_raw = (self.pass_ratio_datr * weight) + 3.7
        cdr_datr_test_h_clamped = max(9.0, min(144.0, cdr_datr_test_h_raw))
        return round(cdr_datr_test_h_clamped, 4)

    def validate_test_harness_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness data_transformer invariants and pass_ratio bounds [9.0, 144.0]."""
        cdr_datr_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_datr_test_h_issues.append("CDR-datr-03: missing test_harness_id")
        if self.pass_ratio_datr < 9.0 or self.pass_ratio_datr > 144.0:
            cdr_datr_test_h_issues.append(f"CDR-datr-03: pass_ratio={self.pass_ratio_datr} outside [9.0, 144.0]")
        if self.code_runner_datr_stage not in CDR_DATA_TRANSFORMER_STATES:
            cdr_datr_test_h_issues.append(f"CDR-datr-03: invalid stage {self.code_runner_datr_stage}")
        return len(cdr_datr_test_h_issues) == 0, cdr_datr_test_h_issues


class CodeRunnerDataTransformerTestHarnessProcessor:
    """ETL Data Transformer processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 144
    CDR_TEST_HARNESS_FACTOR = 1.5

    def __init__(self):
        self._cdr_datr_test_h_registry: Dict[str, CodeRunnerDataTransformerTestHarnessRecord] = {}
        self._cdr_datr_test_h_audit: List[str] = []

    def upsert_test_harness_datr(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerDataTransformerTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in data_transformer."""
        cdr_datr_test_h_rec = CodeRunnerDataTransformerTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_datr_stage=stage,
            pass_ratio_datr=float(value),
        )
        self._cdr_datr_test_h_registry[rec_id] = cdr_datr_test_h_rec
        self._cdr_datr_test_h_audit.append(f"CDR:datr:TestHarness:{rec_id}={value:.2f}")
        return cdr_datr_test_h_rec

    def quantiles_test_harness_band(self, cdr_datr_test_h_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TestHarness pass_ratio."""
        if not cdr_datr_test_h_values:
            return {"entity": "TestHarness", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_datr_test_h_sorted = sorted(round(v * self.CDR_TEST_HARNESS_FACTOR + 3.7, 4) for v in cdr_datr_test_h_values)
        cdr_datr_test_h_k = len(cdr_datr_test_h_sorted) - 1
        cdr_datr_test_h_p25 = cdr_datr_test_h_sorted[int(0.25 * cdr_datr_test_h_k)]
        cdr_datr_test_h_p50 = cdr_datr_test_h_sorted[int(0.50 * cdr_datr_test_h_k)]
        cdr_datr_test_h_p90 = cdr_datr_test_h_sorted[int(0.90 * cdr_datr_test_h_k)]
        return {
            "entity": "TestHarness",
            "metric": "pass_ratio",
            "p25": cdr_datr_test_h_p25,
            "p50": cdr_datr_test_h_p50,
            "p90": cdr_datr_test_h_p90,
        }

    def filter_test_harness_above_datr(self, min_pass_ratio: float = 16.0) -> List[CodeRunnerDataTransformerTestHarnessRecord]:
        """Return TestHarness records in data_transformer where pass_ratio_datr >= threshold."""
        return [r for r in self._cdr_datr_test_h_registry.values() if r.pass_ratio_datr >= min_pass_ratio]

    def export_test_harness_snapshot_datr(self) -> str:
        """Serialize TestHarness data_transformer registry state as JSON snapshot."""
        cdr_datr_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_datr_stage,
                "pass_ratio": r.pass_ratio_datr,
                "score": r.compute_test_harness_score_datr(),
            }
            for r in self._cdr_datr_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "data_transformer", "entity": "TestHarness", "rows": cdr_datr_test_h_rows}, indent=2)

@dataclass
class CodeRunnerDataTransformerStdoutCaptureRecord:
    """ETL Data Transformer record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_datr_stage: str = "GRADED"
    ast_nodes_datr: float = 23.5
    cdr_datr_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "datr", "stdout_capture"])
    cdr_datr_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_datr(self, weight: float = 1.67) -> float:
        """Evaluate datr weighted ast_nodes score for StdoutCapture."""
        cdr_datr_stdout_raw = (self.ast_nodes_datr * weight) + 3.5
        cdr_datr_stdout_clamped = max(20.0, min(173.0, cdr_datr_stdout_raw))
        return round(cdr_datr_stdout_clamped, 4)

    def validate_stdout_capture_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture data_transformer invariants and ast_nodes bounds [20.0, 173.0]."""
        cdr_datr_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_datr_stdout_issues.append("CDR-datr-04: missing stdout_capture_id")
        if self.ast_nodes_datr < 20.0 or self.ast_nodes_datr > 173.0:
            cdr_datr_stdout_issues.append(f"CDR-datr-04: ast_nodes={self.ast_nodes_datr} outside [20.0, 173.0]")
        if self.code_runner_datr_stage not in CDR_DATA_TRANSFORMER_STATES:
            cdr_datr_stdout_issues.append(f"CDR-datr-04: invalid stage {self.code_runner_datr_stage}")
        return len(cdr_datr_stdout_issues) == 0, cdr_datr_stdout_issues


class CodeRunnerDataTransformerStdoutCaptureProcessor:
    """ETL Data Transformer processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 173
    CDR_STDOUT_CAPTURE_FACTOR = 1.67

    def __init__(self):
        self._cdr_datr_stdout_registry: Dict[str, CodeRunnerDataTransformerStdoutCaptureRecord] = {}
        self._cdr_datr_stdout_audit: List[str] = []

    def upsert_stdout_capture_datr(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerDataTransformerStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in data_transformer."""
        cdr_datr_stdout_rec = CodeRunnerDataTransformerStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_datr_stage=stage,
            ast_nodes_datr=float(value),
        )
        self._cdr_datr_stdout_registry[rec_id] = cdr_datr_stdout_rec
        self._cdr_datr_stdout_audit.append(f"CDR:datr:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_datr_stdout_rec

    def audit_stdout_capture_drift(self, cdr_datr_stdout_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StdoutCapture threshold drift and integrity digest."""
        cdr_datr_stdout_breaches = [x for x in cdr_datr_stdout_obs if x < 20.0 or x > 173.0]
        cdr_datr_stdout_digest_src = f"CDR:datr:StdoutCapture:{len(cdr_datr_stdout_obs)}:{len(cdr_datr_stdout_breaches)}"
        cdr_datr_stdout_digest = hashlib.sha256(cdr_datr_stdout_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_datr_stdout_ratio = round(len(cdr_datr_stdout_breaches) / float(len(cdr_datr_stdout_obs)), 4) if cdr_datr_stdout_obs else 0.0
        return {
            "entity": "StdoutCapture",
            "total": len(cdr_datr_stdout_obs),
            "breaches": len(cdr_datr_stdout_breaches),
            "breach_ratio": cdr_datr_stdout_ratio,
            "digest": cdr_datr_stdout_digest,
        }

    def filter_stdout_capture_above_datr(self, min_ast_nodes: float = 30.5) -> List[CodeRunnerDataTransformerStdoutCaptureRecord]:
        """Return StdoutCapture records in data_transformer where ast_nodes_datr >= threshold."""
        return [r for r in self._cdr_datr_stdout_registry.values() if r.ast_nodes_datr >= min_ast_nodes]

    def export_stdout_capture_snapshot_datr(self) -> str:
        """Serialize StdoutCapture data_transformer registry state as JSON snapshot."""
        cdr_datr_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_datr_stage,
                "ast_nodes": r.ast_nodes_datr,
                "score": r.compute_stdout_capture_score_datr(),
            }
            for r in self._cdr_datr_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "data_transformer", "entity": "StdoutCapture", "rows": cdr_datr_stdout_rows}, indent=2)

@dataclass
class CodeRunnerDataTransformerRuntimeQuotaRecord:
    """ETL Data Transformer record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_datr_stage: str = "PARSED"
    cpu_millis_datr: float = 9.3
    cdr_datr_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "datr", "runtime_quota"])
    cdr_datr_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_datr(self, weight: float = 1.84) -> float:
        """Evaluate datr weighted cpu_millis score for RuntimeQuota."""
        cdr_datr_runtim_raw = (self.cpu_millis_datr * weight) + 3.3
        cdr_datr_runtim_clamped = max(6.0, min(52.0, cdr_datr_runtim_raw))
        return round(cdr_datr_runtim_clamped, 4)

    def validate_runtime_quota_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota data_transformer invariants and cpu_millis bounds [6.0, 52.0]."""
        cdr_datr_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_datr_runtim_issues.append("CDR-datr-05: missing runtime_quota_id")
        if self.cpu_millis_datr < 6.0 or self.cpu_millis_datr > 52.0:
            cdr_datr_runtim_issues.append(f"CDR-datr-05: cpu_millis={self.cpu_millis_datr} outside [6.0, 52.0]")
        if self.code_runner_datr_stage not in CDR_DATA_TRANSFORMER_STATES:
            cdr_datr_runtim_issues.append(f"CDR-datr-05: invalid stage {self.code_runner_datr_stage}")
        return len(cdr_datr_runtim_issues) == 0, cdr_datr_runtim_issues


class CodeRunnerDataTransformerRuntimeQuotaProcessor:
    """ETL Data Transformer processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 52
    CDR_RUNTIME_QUOTA_FACTOR = 1.84

    def __init__(self):
        self._cdr_datr_runtim_registry: Dict[str, CodeRunnerDataTransformerRuntimeQuotaRecord] = {}
        self._cdr_datr_runtim_audit: List[str] = []

    def upsert_runtime_quota_datr(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerDataTransformerRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in data_transformer."""
        cdr_datr_runtim_rec = CodeRunnerDataTransformerRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_datr_stage=stage,
            cpu_millis_datr=float(value),
        )
        self._cdr_datr_runtim_registry[rec_id] = cdr_datr_runtim_rec
        self._cdr_datr_runtim_audit.append(f"CDR:datr:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_datr_runtim_rec

    def entropy_runtime_quota_buckets(self, cdr_datr_runtim_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RuntimeQuota."""
        if not cdr_datr_runtim_points:
            return {"entity": "RuntimeQuota", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        cdr_datr_runtim_lo, cdr_datr_runtim_hi = min(cdr_datr_runtim_points), max(cdr_datr_runtim_points)
        cdr_datr_runtim_span = (cdr_datr_runtim_hi - cdr_datr_runtim_lo) or 1.0
        cdr_datr_runtim_hist = [0] * bins
        for cdr_datr_runtim_p in cdr_datr_runtim_points:
            cdr_datr_runtim_bi = min(bins - 1, int(((cdr_datr_runtim_p - cdr_datr_runtim_lo) / cdr_datr_runtim_span) * bins))
            cdr_datr_runtim_hist[cdr_datr_runtim_bi] += 1
        cdr_datr_runtim_tot = float(len(cdr_datr_runtim_points))
        cdr_datr_runtim_ent = -sum((c / cdr_datr_runtim_tot) * math.log2(c / cdr_datr_runtim_tot) for c in cdr_datr_runtim_hist if c > 0)
        return {
            "entity": "RuntimeQuota",
            "bins": cdr_datr_runtim_hist,
            "entropy": round(cdr_datr_runtim_ent, 4),
        }

    def filter_runtime_quota_above_datr(self, min_cpu_millis: float = 20.0) -> List[CodeRunnerDataTransformerRuntimeQuotaRecord]:
        """Return RuntimeQuota records in data_transformer where cpu_millis_datr >= threshold."""
        return [r for r in self._cdr_datr_runtim_registry.values() if r.cpu_millis_datr >= min_cpu_millis]

    def export_runtime_quota_snapshot_datr(self) -> str:
        """Serialize RuntimeQuota data_transformer registry state as JSON snapshot."""
        cdr_datr_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_datr_stage,
                "cpu_millis": r.cpu_millis_datr,
                "score": r.compute_runtime_quota_score_datr(),
            }
            for r in self._cdr_datr_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "data_transformer", "entity": "RuntimeQuota", "rows": cdr_datr_runtim_rows}, indent=2)

@dataclass
class CodeRunnerDataTransformerExitTraceRecord:
    """ETL Data Transformer record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_datr_stage: str = "SANDBOXED"
    peak_kb_datr: float = 20.1
    cdr_datr_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "datr", "exit_trace"])
    cdr_datr_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_datr(self, weight: float = 1.16) -> float:
        """Evaluate datr weighted peak_kb score for ExitTrace."""
        cdr_datr_exit_t_raw = (self.peak_kb_datr * weight) + 3.1
        cdr_datr_exit_t_clamped = max(17.0, min(81.0, cdr_datr_exit_t_raw))
        return round(cdr_datr_exit_t_clamped, 4)

    def validate_exit_trace_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace data_transformer invariants and peak_kb bounds [17.0, 81.0]."""
        cdr_datr_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_datr_exit_t_issues.append("CDR-datr-06: missing exit_trace_id")
        if self.peak_kb_datr < 17.0 or self.peak_kb_datr > 81.0:
            cdr_datr_exit_t_issues.append(f"CDR-datr-06: peak_kb={self.peak_kb_datr} outside [17.0, 81.0]")
        if self.code_runner_datr_stage not in CDR_DATA_TRANSFORMER_STATES:
            cdr_datr_exit_t_issues.append(f"CDR-datr-06: invalid stage {self.code_runner_datr_stage}")
        return len(cdr_datr_exit_t_issues) == 0, cdr_datr_exit_t_issues


class CodeRunnerDataTransformerExitTraceProcessor:
    """ETL Data Transformer processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 81
    CDR_EXIT_TRACE_FACTOR = 1.16

    def __init__(self):
        self._cdr_datr_exit_t_registry: Dict[str, CodeRunnerDataTransformerExitTraceRecord] = {}
        self._cdr_datr_exit_t_audit: List[str] = []

    def upsert_exit_trace_datr(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerDataTransformerExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in data_transformer."""
        cdr_datr_exit_t_rec = CodeRunnerDataTransformerExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_datr_stage=stage,
            peak_kb_datr=float(value),
        )
        self._cdr_datr_exit_t_registry[rec_id] = cdr_datr_exit_t_rec
        self._cdr_datr_exit_t_audit.append(f"CDR:datr:ExitTrace:{rec_id}={value:.2f}")
        return cdr_datr_exit_t_rec

    def evaluate_exit_trace_cohort(self, cdr_datr_exit_t_samples: List[float]) -> Dict[str, Any]:
        """Compute ExitTrace cohort dispersion and z-score outlier count."""
        if not cdr_datr_exit_t_samples:
            return {"entity": "ExitTrace", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_datr_exit_t_scaled = [round((v * self.CDR_EXIT_TRACE_FACTOR) + 3.1, 4) for v in cdr_datr_exit_t_samples]
        cdr_datr_exit_t_n = len(cdr_datr_exit_t_scaled)
        cdr_datr_exit_t_mean = sum(cdr_datr_exit_t_scaled) / float(cdr_datr_exit_t_n)
        cdr_datr_exit_t_var = sum((x - cdr_datr_exit_t_mean) ** 2 for x in cdr_datr_exit_t_scaled) / float(cdr_datr_exit_t_n)
        cdr_datr_exit_t_std = math.sqrt(cdr_datr_exit_t_var) or 1e-6
        cdr_datr_exit_t_outliers = sum(1 for x in cdr_datr_exit_t_scaled if abs(x - cdr_datr_exit_t_mean) > 2.0 * cdr_datr_exit_t_std)
        return {
            "entity": "ExitTrace",
            "metric": "peak_kb",
            "count": cdr_datr_exit_t_n,
            "mean": round(cdr_datr_exit_t_mean, 4),
            "std_dev": round(cdr_datr_exit_t_std, 4),
            "outliers": cdr_datr_exit_t_outliers,
        }

    def filter_exit_trace_above_datr(self, min_peak_kb: float = 34.5) -> List[CodeRunnerDataTransformerExitTraceRecord]:
        """Return ExitTrace records in data_transformer where peak_kb_datr >= threshold."""
        return [r for r in self._cdr_datr_exit_t_registry.values() if r.peak_kb_datr >= min_peak_kb]

    def export_exit_trace_snapshot_datr(self) -> str:
        """Serialize ExitTrace data_transformer registry state as JSON snapshot."""
        cdr_datr_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_datr_stage,
                "peak_kb": r.peak_kb_datr,
                "score": r.compute_exit_trace_score_datr(),
            }
            for r in self._cdr_datr_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "data_transformer", "entity": "ExitTrace", "rows": cdr_datr_exit_t_rows}, indent=2)
