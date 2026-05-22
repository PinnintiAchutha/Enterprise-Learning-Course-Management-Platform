"""GDPR Article 20 Right to Data Portability Export Package Generator."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
import json
import zipfile
import io


class GDPRDataExportService:
    """Compiles portable student records into a downloadable archive."""

    @classmethod
    def compile_student_gdpr_archive(
        cls,
        user_profile: Dict[str, Any],
        enrollment_history: List[Dict[str, Any]],
        quiz_attempts: List[Dict[str, Any]],
        assignment_submissions: List[Dict[str, Any]],
        discussion_posts: List[Dict[str, Any]],
        audit_events: List[Dict[str, Any]],
    ) -> bytes:
        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("profile.json", json.dumps(user_profile, indent=2))
            zf.writestr("enrollments.json", json.dumps(enrollment_history, indent=2))
            zf.writestr("quiz_attempts.json", json.dumps(quiz_attempts, indent=2))
            zf.writestr("submissions.json", json.dumps(assignment_submissions, indent=2))
            zf.writestr("discussions.json", json.dumps(discussion_posts, indent=2))
            zf.writestr("audit_history.json", json.dumps(audit_events, indent=2))

        return zip_buffer.getvalue()
