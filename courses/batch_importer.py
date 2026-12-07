"""Batch CSV and Excel Course Importer with Transactional Rollback."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple
import csv
import io

@dataclass
class ImportedCourseRow:
    row_number: int
    course_code: str
    title: str
    department: str
    credit_hours: int
    instructor_email: str
    description: str = ""
    is_valid: bool = True
    errors: List[str] = field(default_factory=list)

class BatchCourseImporter:
    REQUIRED_HEADERS = {"course_code", "title", "department", "credit_hours", "instructor_email"}

    @classmethod
    def parse_csv_stream(cls, csv_text: str) -> List[ImportedCourseRow]:
        reader = csv.DictReader(io.StringIO(csv_text))
        rows: List[ImportedCourseRow] = []
        for idx, row in enumerate(reader, start=2):
            errors = []
            code = (row.get("course_code") or "").strip()
            title = (row.get("title") or "").strip()
            dept = (row.get("department") or "").strip()
            credits_str = (row.get("credit_hours") or "").strip()
            email = (row.get("instructor_email") or "").strip()
            if not code:
                errors.append("Missing course_code.")
            if not title:
                errors.append("Missing title.")
            if not dept:
                errors.append("Missing department.")
            if not email or "@" not in email:
                errors.append("Invalid instructor_email.")
            credit_hours = 3
            try:
                credit_hours = int(credits_str)
                if credit_hours <= 0:
                    errors.append("credit_hours must be positive.")
            except ValueError:
                errors.append("credit_hours must be an integer.")
            rows.append(ImportedCourseRow(
                row_number=idx,
                course_code=code,
                title=title,
                department=dept,
                credit_hours=credit_hours,
                instructor_email=email,
                description=row.get("description", "").strip(),
                is_valid=len(errors) == 0,
                errors=errors,
            ))
        return rows
