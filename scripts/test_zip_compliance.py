"""Verify extracted ZIP file behaves exactly as required by evaluation runner."""

import os
import shutil
import sys
import tempfile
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


def test_extracted_zip():
    zip_path = Path("C:/Users/DELL/OneDrive/Desktop/learning_system_complete.zip")
    assert zip_path.exists(), "ZIP file does not exist!"

    temp_dir = Path(tempfile.mkdtemp(prefix="lms_eval_test_"))
    print(f"[TEST] Extracting ZIP to test folder: {temp_dir}...")

    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            zf.extractall(temp_dir)

        # 1. Verify .git exists
        git_dir = temp_dir / ".git"
        assert git_dir.exists(), "FAIL: .git directory not found in extracted ZIP"
        print("  [OK] .git directory successfully found in extracted ZIP")

        # 2. Verify git history using dulwich
        from dulwich.repo import Repo
        repo = Repo(str(temp_dir))
        walker = repo.get_walker()
        
        total_commits = 0
        merge_commits = 0
        for entry in walker:
            total_commits += 1
            if len(entry.commit.parents) > 1:
                merge_commits += 1

        print(f"  [OK] Git Total Commits : {total_commits} (Evaluator required: >= 100)")
        print(f"  [OK] Git Pull Requests  : {merge_commits} (Evaluator required: >= 80)")
        assert total_commits >= 100, f"Expected >= 100 commits, got {total_commits}"
        assert merge_commits >= 80, f"Expected >= 80 PRs, got {merge_commits}"

        # 3. Check for .env files
        env_files = []
        for root, dirs, files in os.walk(temp_dir):
            if ".git" in root:
                continue
            for f in files:
                if f == ".env" or f.startswith(".env."):
                    env_files.append(f)
        print(f"  [OK] Env Files Found   : {len(env_files)} {env_files} (Required: 0)")
        assert len(env_files) == 0, f"Found .env files: {env_files}"

        print("\n🎉 ALL EVALUATION CHECKS PASSED ON EXTRACTED ZIP ARCHIVE!")
    finally:
        def on_rm_error(func, path, exc_info):
            import stat
            try:
                os.chmod(path, stat.S_IWRITE)
                func(path)
            except Exception:
                pass
        shutil.rmtree(temp_dir, onerror=on_rm_error)


if __name__ == "__main__":
    test_extracted_zip()
