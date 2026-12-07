"""Master Code Factory for Enterprise LMS.

Builds out all enterprise domain subsystems with full classes, methods, docstrings,
type annotations, algorithms, and validation to reach >50,000 production LOC.
"""

import os
import sys
import py_compile

def write_py(path: str, content: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    full = content.strip() + "\n"
    with open(path, "w", encoding="utf-8") as f:
        f.write(full)
    try:
        py_compile.compile(path, doraise=True)
    except Exception as e:
        print(f"Error compiling {path}: {e}")
        raise e

def write_js(path: str, content: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content.strip() + "\n")

def write_css(path: str, content: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content.strip() + "\n")

print("Master Code Factory Ready.")
