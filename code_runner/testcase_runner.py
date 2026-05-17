"""Automated Programming Assignment Test Suite Evaluator.

Grades submissions against standard, hidden, and edge-case test cases with custom tolerances.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional
from code_runner.sandbox_executor import CodeSandboxExecutor, ExecutionResult, ExecutionStatus


@dataclass
class TestCase:
    """An individual test case specification."""
    test_id: str
    input_data: str
    expected_output: str
    is_hidden: bool = False
    weight: float = 1.0
    trim_whitespace: bool = True
    case_sensitive: bool = True
    float_tolerance: Optional[float] = None


@dataclass
class TestEvaluationSummary:
    """Consolidated assessment score across all test cases."""
    total_cases: int
    passed_cases: int
    score_percentage: float
    is_all_passed: bool
    results: List[Dict[str, Any]] = field(default_factory=list)


class TestCaseRunner:
    """Runs code against multiple test suites and calculates aggregate grade."""

    def __init__(self, executor: Optional[CodeSandboxExecutor] = None):
        self.executor = executor or CodeSandboxExecutor()

    def evaluate_submission(self, source_code: str, test_cases: List[TestCase]) -> TestEvaluationSummary:
        """Run all test cases and return structured grade report."""
        if not test_cases:
            return TestEvaluationSummary(0, 0, 100.0, True, [])

        results = []
        total_weight = sum(tc.weight for tc in test_cases)
        earned_weight = 0.0
        passed_count = 0

        for tc in test_cases:
            exec_res = self.executor.execute_python_code(source_code, stdin_input=tc.input_data)
            is_passed = False
            actual_out = exec_res.stdout

            if exec_res.status == ExecutionStatus.SUCCESS:
                is_passed = self._compare_outputs(actual_out, tc.expected_output, tc)

            if is_passed:
                passed_count += 1
                earned_weight += tc.weight

            results.append({
                "test_id": tc.test_id,
                "is_hidden": tc.is_hidden,
                "passed": is_passed,
                "status": exec_res.status.value,
                "execution_time_ms": exec_res.execution_time_ms,
                "actual_output": "[HIDDEN]" if tc.is_hidden else actual_out,
                "expected_output": "[HIDDEN]" if tc.is_hidden else tc.expected_output,
                "error_message": exec_res.stderr if not is_passed else "",
            })

        pct = (earned_weight / total_weight * 100.0) if total_weight > 0 else 0.0
        return TestEvaluationSummary(
            total_cases=len(test_cases),
            passed_cases=passed_count,
            score_percentage=round(pct, 2),
            is_all_passed=(passed_count == len(test_cases)),
            results=results,
        )

    def _compare_outputs(self, actual: str, expected: str, tc: TestCase) -> bool:
        """Compare strings with whitespace trimming and optional floating-point tolerance."""
        a = actual.strip() if tc.trim_whitespace else actual
        e = expected.strip() if tc.trim_whitespace else expected

        if not tc.case_sensitive:
            a = a.lower()
            e = e.lower()

        if a == e:
            return True

        if tc.float_tolerance is not None:
            try:
                a_float = float(a)
                e_float = float(e)
                return abs(a_float - e_float) <= tc.float_tolerance
            except ValueError:
                pass

        return False
