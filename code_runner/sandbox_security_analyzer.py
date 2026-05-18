"""AST Security Analyzer and Whitelist Inspector for Sandboxed Code Execution."""

import ast
from dataclasses import dataclass
from typing import Any, Dict, List, Set


@dataclass
class CodeSecurityAudit:
    """Security verification report for submitted Python script."""
    is_safe: bool
    violations: List[str]
    detected_imports: List[str]
    detected_functions: List[str]


class ASTCodeSecurityValidator(ast.NodeVisitor):
    """Inspects Python Abstract Syntax Trees for disallowed operations and imports."""

    DISALLOWED_IMPORTS: Set[str] = {
        "os", "sys", "subprocess", "shutil", "socket", "http", "urllib",
        "requests", "ctypes", "multiprocessing", "threading", "pty", "posix"
    }

    DISALLOWED_CALLS: Set[str] = {
        "eval", "exec", "compile", "open", "input", "__import__", "getattr", "setattr"
    }

    def __init__(self):
        self.violations: List[str] = []
        self.imports: List[str] = []
        self.functions: List[str] = []

    def visit_Import(self, node: ast.Import):
        for alias in node.names:
            self.imports.append(alias.name)
            if alias.name.split(".")[0] in self.DISALLOWED_IMPORTS:
                self.violations.append(f"Disallowed import: '{alias.name}' at line {node.lineno}")
        self.generic_visit(node)

    def visit_ImportFrom(self, node: ast.ImportFrom):
        if node.module:
            self.imports.append(node.module)
            if node.module.split(".")[0] in self.DISALLOWED_IMPORTS:
                self.violations.append(f"Disallowed from-import: '{node.module}' at line {node.lineno}")
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call):
        if isinstance(node.func, ast.Name):
            func_name = node.func.id
            self.functions.append(func_name)
            if func_name in self.DISALLOWED_CALLS:
                self.violations.append(f"Disallowed function call: '{func_name}' at line {node.lineno}")
        self.generic_visit(node)

    @classmethod
    def audit_code(cls, source_code: str) -> CodeSecurityAudit:
        """Parse source string and execute AST security audit."""
        try:
            tree = ast.parse(source_code)
            visitor = cls()
            visitor.visit(tree)
            return CodeSecurityAudit(
                is_safe=len(visitor.violations) == 0,
                violations=visitor.violations,
                detected_imports=visitor.imports,
                detected_functions=visitor.functions
            )
        except SyntaxError as e:
            return CodeSecurityAudit(
                is_safe=False,
                violations=[f"Syntax error in code: {str(e)}"],
                detected_imports=[],
                detected_functions=[]
            )
