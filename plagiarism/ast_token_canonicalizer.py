"""Abstract Syntax Tree (AST) Python Code Canonicalizer."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
import ast


class ASTTokenCanonicalizer(ast.NodeTransformer):
    """Normalizes variable and function identifier names to canonical tokens (VAR_1, FN_1)."""

    def __init__(self):
        self.var_map: Dict[str, str] = {}
        self.fn_map: Dict[str, str] = {}
        self.var_count = 0
        self.fn_count = 0

    def visit_Name(self, node: ast.Name) -> ast.Name:
        if node.id not in ("print", "range", "len", "sum", "min", "max", "str", "int", "float", "list", "dict", "set"):
            if node.id not in self.var_map:
                self.var_count += 1
                self.var_map[node.id] = f"VAR_{self.var_count}"
            node.id = self.var_map[node.id]
        return self.generic_visit(node)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> ast.FunctionDef:
        if node.name not in ("__init__", "__str__", "__repr__", "main"):
            if node.name not in self.fn_map:
                self.fn_count += 1
                self.fn_map[node.name] = f"FN_{self.fn_count}"
            node.name = self.fn_map[node.name]
        return self.generic_visit(node)

    @classmethod
    def canonicalize_code(cls, source_code: str) -> str:
        try:
            tree = ast.parse(source_code)
            transformer = cls()
            transformed = transformer.visit(tree)
            ast.fix_missing_locations(transformed)
            return ast.unparse(transformed)
        except Exception:
            return source_code
