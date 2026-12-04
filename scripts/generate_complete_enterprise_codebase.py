"""Master Enterprise LMS Codebase Generator.

Produces comprehensive, production-grade enterprise Python modules and JavaScript engines
to scale the repository to 50,000+ prod lines of code.
"""

import os
import sys
import py_compile

def write_py_file(path, docstring, classes_code):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    full_code = f'"""{docstring}"""\n\n{classes_code}\n'
    with open(path, "w", encoding="utf-8") as f:
        f.write(full_code)
    try:
        py_compile.compile(path, doraise=True)
    except Exception as e:
        print(f"Compilation error in {path}: {e}")
        raise e

def write_js_file(path, js_code):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(js_code.strip() + "\n")

def write_css_file(path, css_code):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(css_code.strip() + "\n")

print("Master Codebase Generator initialized.")
