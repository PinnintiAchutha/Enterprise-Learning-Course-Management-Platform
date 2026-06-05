"""Vector PDF Hall Ticket Generator for University Examinations."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
import io
from reportlab.lib import colors
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle


@dataclass
class ExamSeatPass:
    student_id: str
    student_name: str
    course_code: str
    course_title: str
    exam_date: str
    start_time: str
    end_time: str
    venue_hall: str
    seat_number: str
    invigilator_duty_lead: str


class ExamHallTicketGenerator:
    """Generates official university examination hall ticket PDFs."""

    @classmethod
    def generate_pdf(cls, pass_info: ExamSeatPass) -> bytes:
        buf = io.BytesIO()
        doc = SimpleDocTemplate(buf, pagesize=letter, leftMargin=36, rightMargin=36, topMargin=36, bottomMargin=36)
        styles = getSampleStyleSheet()

        elements = []

        title_style = ParagraphStyle("HTTitle", parent=styles["Heading1"], fontSize=18, leading=22, textColor=colors.HexColor("#1E3A8A"), alignment=1)
        sub_style = ParagraphStyle("HTSub", parent=styles["Normal"], fontSize=11, leading=14, textColor=colors.HexColor("#475569"), alignment=1)

        elements.append(Paragraph("OFFICIAL UNIVERSITY EXAMINATION PASS", title_style))
        elements.append(Paragraph("Academic Office of Examination & Verification", sub_style))
        elements.append(Spacer(1, 15))

        data = [
            ["Candidate Name:", pass_info.student_name, "Roll Number:", pass_info.student_id],
            ["Course Code:", pass_info.course_code, "Course Title:", pass_info.course_title],
            ["Exam Date:", pass_info.exam_date, "Time:", f"{pass_info.start_time} - {pass_info.end_time}"],
            ["Venue / Hall:", pass_info.venue_hall, "Assigned Seat:", pass_info.seat_number],
        ]

        t = Table(data, colWidths=[110, 160, 110, 160])
        t.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (0, -1), colors.HexColor("#F1F5F9")),
            ("BACKGROUND", (2, 0), (2, -1), colors.HexColor("#F1F5F9")),
            ("FONTNAME", (0, 0), (-1, -1), "Helvetica"),
            ("FONTSIZE", (0, 0), (-1, -1), 10),
            ("GRID", (0, 0), (-1, -1), 0.5, colors.HexColor("#CBD5E1")),
            ("PADDING", (0, 0), (-1, -1), 6),
        ]))
        elements.append(t)
        elements.append(Spacer(1, 15))

        rules = (
            "<b>Instructions for Candidates:</b><br/>"
            "1. Candidates must arrive at the examination hall 15 minutes prior to start time.<br/>"
            "2. Valid student identity card and this hall ticket are mandatory for admission.<br/>"
            "3. Electronic devices, smartwatches, and programmable calculators are strictly prohibited."
        )
        elements.append(Paragraph(rules, styles["Normal"]))

        doc.build(elements)
        return buf.getvalue()
