"""Multi-Language Compiler and Execution Invocation Matrix."""

from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


class CompilerToolchain(str, Enum):
    PYTHON3 = "python3"
    GCC_C = "gcc"
    GPP_CPP = "g++"
    OPENJDK_JAVA = "javac"
    NODEJS_JS = "node"
    RUSTC_RUST = "rustc"
    GOLANG_GO = "go"


@dataclass
class LanguageExecutionProfile:
    language: str
    file_extension: str
    compiler_command: Optional[List[str]]
    execution_command: List[str]
    default_memory_limit_mb: int = 128
    default_timeout_seconds: float = 3.0


class LanguageExecutionMatrix:
    """Registry of compilation and execution profiles across programming languages."""

    PROFILES: Dict[str, LanguageExecutionProfile] = {
        "python": LanguageExecutionProfile("python", ".py", None, ["python", "{source_file}"]),
        "javascript": LanguageExecutionProfile("javascript", ".js", None, ["node", "{source_file}"]),
        "c": LanguageExecutionProfile("c", ".c", ["gcc", "-O2", "{source_file}", "-o", "{binary_file}"], ["{binary_file}"]),
        "cpp": LanguageExecutionProfile("cpp", ".cpp", ["g++", "-O2", "-std=c++17", "{source_file}", "-o", "{binary_file}"], ["{binary_file}"]),
        "java": LanguageExecutionProfile("java", ".java", ["javac", "{source_file}"], ["java", "-cp", "{directory}", "Solution"]),
        "rust": LanguageExecutionProfile("rust", ".rs", ["rustc", "-O", "{source_file}", "-o", "{binary_file}"], ["{binary_file}"]),
        "go": LanguageExecutionProfile("go", ".go", ["go", "build", "-o", "{binary_file}", "{source_file}"], ["{binary_file}"]),
    }

    @classmethod
    def get_profile(cls, language: str) -> Optional[LanguageExecutionProfile]:
        return cls.PROFILES.get(language.lower())
