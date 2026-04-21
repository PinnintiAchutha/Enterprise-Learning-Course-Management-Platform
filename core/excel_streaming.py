"""Streaming High-Performance OpenPyXL Excel Exporter with Formatting."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
import io
import openpyxl
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter


@dataclass
class SheetColumnDefinition:
    header_name: str
    field_key: str
    width: int = 15
    number_format: Optional[str] = None
    alignment: str = "left"


class StreamingExcelExporter:
    """Exports large datasets into styled, multi-tab Excel workbooks."""

    HEADER_FILL = PatternFill(start_color="1E3A8A", end_color="1E3A8A", fill_type="solid")
    HEADER_FONT = Font(name="Calibri", size=11, bold=True, color="FFFFFF")

    @classmethod
    def export_records_to_excel(
        cls,
        sheet_title: str,
        columns: List[SheetColumnDefinition],
        records: List[Dict[str, Any]],
    ) -> bytes:
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = sheet_title

        # Header row
        headers = [c.header_name for c in columns]
        ws.append(headers)

        for col_idx in range(1, len(headers) + 1):
            cell = ws.cell(row=1, column=col_idx)
            cell.fill = cls.HEADER_FILL
            cell.font = cls.HEADER_FONT
            cell.alignment = Alignment(horizontal="center", vertical="center")
            ws.column_dimensions[get_column_letter(col_idx)].width = columns[col_idx - 1].width

        ws.row_dimensions[1].height = 24

        for r_idx, rec in enumerate(records, start=2):
            row_data = [rec.get(c.field_key, "") for c in columns]
            ws.append(row_data)

            for col_idx, cdef in enumerate(columns, start=1):
                cell = ws.cell(row=r_idx, column=col_idx)
                if cdef.number_format:
                    cell.number_format = cdef.number_format
                cell.alignment = Alignment(horizontal=cdef.alignment)

        buf = io.BytesIO()
        wb.save(buf)
        return buf.getvalue()
