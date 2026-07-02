"""Abstract Syntax Tree (AST) Python Code Plagiarism Detector."""

import ast
from dataclasses import dataclass
from typing import Any, Dict, List, Set, Tuple


@dataclass
class CodeComparisonReport:
    """AST structure comparison metrics between two code submissions."""
    structural_similarity: float
    node_count_doc_a: int
    node_count_doc_b: int
    shared_structure_hashes: int
    is_plagiarized: bool


class ASTCodeComparator:
    """Normalizes variable identifiers and compares AST tree structure."""

    class _NormalizingTransformer(ast.NodeTransformer):
        """Replaces variable names and function names with generic tokens."""
        def visit_Name(self, node: ast.Name):
            return ast.copy_location(ast.Name(id="_v", ctx=node.ctx), node)

        def visit_FunctionDef(self, node: ast.FunctionDef):
            node.name = "_func"
            self.generic_visit(node)
            return node

    @classmethod
    def _extract_ast_sequence(cls, source_code: str) -> List[str]:
        """Parse, normalize, and extract sequence of AST node type names."""
        try:
            tree = ast.parse(source_code)
            transformer = cls._NormalizingTransformer()
            transformed = transformer.visit(tree)
            nodes = []
            for n in ast.walk(transformed):
                nodes.append(type(n).__name__)
            return nodes
        except Exception:
            return []

    @classmethod
    def compare_submissions(
        cls, code_a: str, code_b: str, threshold: float = 0.70
    ) -> CodeComparisonReport:
        """Compare two Python source codes based on structural AST token overlap."""
        seq_a = cls._extract_ast_sequence(code_a)
        seq_b = cls._extract_ast_sequence(code_b)

        if not seq_a or not seq_b:
            return CodeComparisonReport(0.0, len(seq_a), len(seq_b), 0, False)

        set_a = set(seq_a)
        set_b = set(seq_b)

        shared = set_a.intersection(set_b)
        union = set_a.union(set_b)

        sim = len(shared) / float(len(union)) if union else 0.0

        return CodeComparisonReport(
            structural_similarity=round(sim, 3),
            node_count_doc_a=len(seq_a),
            node_count_doc_b=len(seq_b),
            shared_structure_hashes=len(shared),
            is_plagiarized=sim >= threshold
        )
