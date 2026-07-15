"""Enterprise Multi-Sheet Excel Academic Report Generator using OpenPyXL."""

from typing import Any, Dict, List, Optional
import io
import openpyxl
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter


class ExcelReportBuilder:
    """Generates styled institutional spreadsheets."""

    HEADER_FILL = PatternFill(start_color="1E3A8A", end_color="1E3A8A", fill_type="solid")
    HEADER_FONT = Font(name="Calibri", size=11, bold=True, color="FFFFFF")
    ZEBRA_FILL = PatternFill(start_color="F8FAFC", end_color="F8FAFC", fill_type="solid")
    BORDER_THIN = Border(
        left=Side(style="thin", color="E2E8F0"),
        right=Side(style="thin", color="E2E8F0"),
        top=Side(style="thin", color="E2E8F0"),
        bottom=Side(style="thin", color="E2E8F0"),
    )

    @classmethod
    def generate_gradebook_sheet(
        cls,
        course_name: str,
        student_records: List[Dict[str, Any]], # keys: name, email, attendance, quiz_avg, assignment_avg, final_grade, letter_grade
    ) -> bytes:
        """Create styled gradebook workbook."""
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "Gradebook"

        # Title banner
        ws.merge_cells("A1:G1")
        title_cell = ws["A1"]
        title_cell.value = f"Academic Performance Ledger: {course_name}"
        title_cell.font = Font(name="Calibri", size=14, bold=True, color="1E3A8A")
        title_cell.alignment = Alignment(horizontal="left", vertical="center")
        ws.row_dimensions[1].height = 30

        headers = ["Student Name", "Email Address", "Attendance %", "Quiz Avg", "Assignment Avg", "Final Score", "Letter Grade"]
        ws.append([]) # Row 2 empty
        ws.append(headers) # Row 3

        for col_idx in range(1, len(headers) + 1):
            cell = ws.cell(row=3, column=col_idx)
            cell.fill = cls.HEADER_FILL
            cell.font = cls.HEADER_FONT
            cell.alignment = Alignment(horizontal="center", vertical="center")
        ws.row_dimensions[3].height = 24

        for r_idx, s in enumerate(student_records, start=4):
            row_data = [
                s.get("name", ""),
                s.get("email", ""),
                s.get("attendance", 0.0),
                s.get("quiz_avg", 0.0),
                s.get("assignment_avg", 0.0),
                s.get("final_grade", 0.0),
                s.get("letter_grade", "F"),
            ]
            ws.append(row_data)
            is_even = (r_idx % 2 == 0)
            for c_idx in range(1, len(row_data) + 1):
                cell = ws.cell(row=r_idx, column=c_idx)
                cell.border = cls.BORDER_THIN
                if is_even:
                    cell.fill = cls.ZEBRA_FILL
                if c_idx >= 3 and c_idx <= 6:
                    cell.number_format = "0.0"
                    cell.alignment = Alignment(horizontal="right")
                elif c_idx == 7:
                    cell.alignment = Alignment(horizontal="center")

        # Auto-fit column widths
        for col in ws.columns:
            max_len = max(len(str(cell.value or '')) for cell in col)
            col_letter = get_column_letter(col[0].column)
            ws.column_dimensions[col_letter].width = max(max_len + 3, 12)

        buf = io.BytesIO()
        wb.save(buf)
        return buf.getvalue()
