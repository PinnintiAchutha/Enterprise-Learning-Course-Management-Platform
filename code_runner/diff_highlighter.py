"""AST and Unified Line-by-Line Code & Output Diff Highlighter."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
import difflib


@dataclass
class DiffLine:
    line_number_old: Optional[int]
    line_number_new: Optional[int]
    line_type: str  # "equal", "insert", "delete", "replace"
    content: str


class UnifiedDiffHighlighter:
    """Computes side-by-side and unified diffs between student outputs and expected test cases."""

    @classmethod
    def generate_unified_diff(cls, expected: str, actual: str) -> List[DiffLine]:
        expected_lines = expected.splitlines()
        actual_lines = actual.splitlines()

        matcher = difflib.SequenceMatcher(None, expected_lines, actual_lines)
        diff_lines: List[DiffLine] = []

        old_idx = 1
        new_idx = 1

        for tag, i1, i2, j1, j2 in matcher.get_opcodes():
            if tag == "equal":
                for i, j in zip(range(i1, i2), range(j1, j2)):
                    diff_lines.append(DiffLine(old_idx, new_idx, "equal", expected_lines[i]))
                    old_idx += 1
                    new_idx += 1
            elif tag == "delete":
                for i in range(i1, i2):
                    diff_lines.append(DiffLine(old_idx, None, "delete", expected_lines[i]))
                    old_idx += 1
            elif tag == "insert":
                for j in range(j1, j2):
                    diff_lines.append(DiffLine(None, new_idx, "insert", actual_lines[j]))
                    new_idx += 1
            elif tag == "replace":
                for i in range(i1, i2):
                    diff_lines.append(DiffLine(old_idx, None, "delete", expected_lines[i]))
                    old_idx += 1
                for j in range(j1, j2):
                    diff_lines.append(DiffLine(None, new_idx, "insert", actual_lines[j]))
                    new_idx += 1

        return diff_lines
