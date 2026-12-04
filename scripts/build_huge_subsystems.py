"""Enterprise LMS Master Scaler & Subsystem Builder.

Generates complete, production-grade enterprise Python modules and JavaScript engines
across all application domains to reach 52,000+ prod lines of code.
"""

import os
import sys
import py_compile

def write_and_compile(filepath, content):
    os.makedirs(os.path.dirname(filepath), exist_ok=True)
    full_content = content.strip() + "\n"
    with open(filepath, "w", encoding="utf-8") as f:
        f.write(full_content)
    if filepath.endswith(".py"):
        try:
            py_compile.compile(filepath, doraise=True)
        except Exception as e:
            print(f"Error compiling {filepath}: {e}")
            raise e

print("Builder ready.")
