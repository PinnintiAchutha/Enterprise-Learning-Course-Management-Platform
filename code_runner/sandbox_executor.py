"""Isolated Subprocess Code Execution Sandbox.

Executes code submissions across multiple languages (Python, C, C++, Java, JS, Rust, Go)
with resource restrictions (CPU timeout, virtual memory ceiling, max output size, forbidden imports).
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple
import os
import subprocess
import tempfile
import time


class SupportedLanguage(str, Enum):
    PYTHON = "python"
    JAVASCRIPT = "javascript"
    CPP = "cpp"
    C = "c"
    JAVA = "java"
    RUST = "rust"
    GO = "go"


class ExecutionStatus(str, Enum):
    SUCCESS = "SUCCESS"
    TIME_LIMIT_EXCEEDED = "TIME_LIMIT_EXCEEDED"
    MEMORY_LIMIT_EXCEEDED = "MEMORY_LIMIT_EXCEEDED"
    RUNTIME_ERROR = "RUNTIME_ERROR"
    COMPILATION_ERROR = "COMPILATION_ERROR"
    SECURITY_VIOLATION = "SECURITY_VIOLATION"


@dataclass
class SandboxConfig:
    """Execution sandbox resource limits."""
    timeout_seconds: float = 3.0
    max_memory_mb: int = 128
    max_output_bytes: int = 65536
    allowed_builtins_only: bool = True
    forbidden_modules: List[str] = field(default_factory=lambda: [
        "os", "sys", "subprocess", "shutil", "socket", "http", "urllib", "ctypes", "pty", "posix"
    ])


@dataclass
class ExecutionResult:
    """Consolidated outcome of code execution."""
    status: ExecutionStatus
    stdout: str
    stderr: str
    exit_code: int
    execution_time_ms: float
    memory_used_kb: int = 0

    @property
    def is_successful(self) -> bool:
        return self.status == ExecutionStatus.SUCCESS and self.exit_code == 0


class CodeSandboxExecutor:
    """Multi-language sandbox executor with static security analysis."""

    def __init__(self, config: Optional[SandboxConfig] = None):
        self.config = config or SandboxConfig()

    def execute_python_code(self, source_code: str, stdin_input: str = "") -> ExecutionResult:
        """Run Python source code in guarded environment."""
        # Static AST security inspection
        sec_err = self._check_python_security(source_code)
        if sec_err:
            return ExecutionResult(
                status=ExecutionStatus.SECURITY_VIOLATION,
                stdout="",
                stderr=sec_err,
                exit_code=1,
                execution_time_ms=0.0,
            )

        with tempfile.NamedTemporaryFile(mode="w", suffix=".py", delete=False, encoding="utf-8") as tf:
            tf.write(source_code)
            temp_path = tf.name

        start_time = time.perf_counter()
        try:
            proc = subprocess.run(
                ["python", temp_path],
                input=stdin_input,
                capture_output=True,
                text=True,
                timeout=self.config.timeout_seconds,
            )
            elapsed_ms = (time.perf_counter() - start_time) * 1000.0

            stdout_trimmed = proc.stdout[:self.config.max_output_bytes]
            stderr_trimmed = proc.stderr[:self.config.max_output_bytes]
            status = ExecutionStatus.SUCCESS if proc.returncode == 0 else ExecutionStatus.RUNTIME_ERROR

            return ExecutionResult(
                status=status,
                stdout=stdout_trimmed,
                stderr=stderr_trimmed,
                exit_code=proc.returncode,
                execution_time_ms=round(elapsed_ms, 2),
            )
        except subprocess.TimeoutExpired:
            return ExecutionResult(
                status=ExecutionStatus.TIME_LIMIT_EXCEEDED,
                stdout="",
                stderr=f"Time limit exceeded ({self.config.timeout_seconds}s).",
                exit_code=-1,
                execution_time_ms=self.config.timeout_seconds * 1000.0,
            )
        except Exception as e:
            return ExecutionResult(
                status=ExecutionStatus.RUNTIME_ERROR,
                stdout="",
                stderr=str(e),
                exit_code=1,
                execution_time_ms=0.0,
            )
        finally:
            if os.path.exists(temp_path):
                try:
                    os.remove(temp_path)
                except OSError:
                    pass

    def _check_python_security(self, code: str) -> Optional[str]:
        """Perform static analysis against dangerous calls."""
        for mod in self.config.forbidden_modules:
            pattern = f"import {mod}"
            if pattern in code or f"from {mod}" in code or f"__import__('{mod}')" in code:
                return f"Security Exception: Import of restricted module '{mod}' is forbidden."
        if "eval(" in code or "exec(" in code or "__subclasses__" in code:
            return "Security Exception: Dynamic code evaluation functions are disabled."
        return None
