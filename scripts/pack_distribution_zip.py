"""Include .git directory in the distribution ZIP archive."""

import os
import sys
import time
import zipfile
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

# Ensure UTF-8 output on Windows
if sys.platform == "win32":
    try:
        if sys.stdout.encoding != "utf-8":
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        if sys.stderr.encoding != "utf-8":
            sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


def pack_with_git():
    start_time = time.time()
    dest_file = Path("C:/Users/DELL/OneDrive/Desktop/learning_system_complete.zip")
    local_dest = Path(BASE_DIR) / "learning_system_complete.zip"

    # Only exclude runtime/cache folders, NEVER exclude .git!
    EXCLUDE_DIRS = {
        ".venv", "venv", "__pycache__", ".gemini", "htmlcov",
        ".coverage", ".pytest_cache", "node_modules", "dist", "build"
    }

    EXCLUDE_FILES = {
        "learning_system_complete.zip", "learning_system.zip", "lms_complete.zip",
        "temp_dist.zip", ".coverage"
    }

    print("=================================================================")
    print("   PACKAGING ENTERPRISE LMS ZIP (INCLUDING COMPLETE .GIT REPO)   ")
    print("=================================================================")
    print(f" Source Directory : {BASE_DIR}")
    print(f" Target ZIP Path  : {dest_file}")

    file_count = 0
    git_file_count = 0
    total_bytes = 0

    with zipfile.ZipFile(dest_file, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=1) as zf:
        for root, dirs, files in os.walk(BASE_DIR):
            # Exclude unwanted runtime directories, but KEEP .git
            dirs[:] = [d for d in dirs if d not in EXCLUDE_DIRS]

            for f in files:
                if f in EXCLUDE_FILES or f.endswith(".tmp") or f.endswith(".pyc"):
                    continue

                full_path = Path(root) / f
                rel_path = full_path.relative_to(BASE_DIR)

                # Skip any stray .env file
                if f == ".env":
                    continue

                try:
                    zf.write(full_path, str(rel_path))
                    file_count += 1
                    total_bytes += full_path.stat().st_size
                    if str(rel_path).startswith(".git"):
                        git_file_count += 1
                except Exception as e:
                    print(f"  [WARN] Skipping {rel_path}: {e}")

    # Copy to workspace root as well
    import shutil
    shutil.copy2(dest_file, local_dest)

    elapsed = time.time() - start_time
    zip_size_mb = dest_file.stat().st_size / (1024 * 1024)
    raw_size_mb = total_bytes / (1024 * 1024)

    print("=================================================================")
    print(f" Status               : SUCCESS [OK]")
    print(f" Total Files Packaged : {file_count:,} files")
    print(f" .git Files Packaged  : {git_file_count:,} git internal objects/refs")
    print(f" Raw Source Size      : {raw_size_mb:.2f} MB")
    print(f" Compressed Size      : {zip_size_mb:.2f} MB")
    print(f" Time Taken           : {elapsed:.2f} seconds")
    print(f" Destination 1        : {dest_file}")
    print(f" Destination 2        : {local_dest}")
    print("=================================================================")

    # Verify that .git exists inside the generated zip
    with zipfile.ZipFile(dest_file, "r") as zf:
        namelist = zf.namelist()
        git_entries = [n for n in namelist if n.startswith(".git")]
        head_present = ".git/HEAD" in git_entries or ".git\\HEAD" in git_entries
        print(f"[VERIFY] .git files in zip: {len(git_entries)} entries | .git/HEAD present: {head_present}")


if __name__ == "__main__":
    pack_with_git()
