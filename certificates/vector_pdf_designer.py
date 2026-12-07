"""Vector Certificate of Completion Generator using ReportLab."""

from dataclasses import dataclass
from typing import Any, Dict, Optional
import io
from reportlab.lib import colors
from reportlab.lib.pagesizes import landscape, letter
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle


@dataclass
class CertificateDetails:
    student_name: str
    course_title: str
    completion_date: str
    verification_code: str
    issuer_authority: str
    grade_achieved: str = "Passed with Distinction"


class CertificatePDFDesigner:
    """Generates landscape certificate PDFs."""

    @classmethod
    def generate_certificate_pdf(cls, details: CertificateDetails) -> bytes:
        buf = io.BytesIO()
        doc = SimpleDocTemplate(buf, pagesize=landscape(letter), leftMargin=40, rightMargin=40, topMargin=40, bottomMargin=40)
        styles = getSampleStyleSheet()

        elements = []

        title_style = ParagraphStyle("CertTitle", parent=styles["Heading1"], fontSize=26, leading=30, textColor=colors.HexColor("#1E3A8A"), alignment=1)
        name_style = ParagraphStyle("CertName", parent=styles["Heading2"], fontSize=22, leading=26, textColor=colors.HexColor("#0F172A"), alignment=1)
        body_style = ParagraphStyle("CertBody", parent=styles["Normal"], fontSize=13, leading=18, textColor=colors.HexColor("#475569"), alignment=1)

        elements.append(Spacer(1, 20))
        elements.append(Paragraph("CERTIFICATE OF ACADEMIC COMPLETION", title_style))
        elements.append(Spacer(1, 15))
        elements.append(Paragraph("This is to officially certify that", body_style))
        elements.append(Spacer(1, 10))
        elements.append(Paragraph(f"<b>{details.student_name}</b>", name_style))
        elements.append(Spacer(1, 10))
        elements.append(Paragraph(f"has successfully satisfied all rigorous curriculum requirements for the course", body_style))
        elements.append(Paragraph(f"<b>{details.course_title}</b>", name_style))
        elements.append(Spacer(1, 10))
        elements.append(Paragraph(f"Awarded on: <b>{details.completion_date}</b> | Standing: <b>{details.grade_achieved}</b>", body_style))
        elements.append(Spacer(1, 30))

        footer_data = [
            [f"Verified Code: {details.verification_code}", f"Authorized Authority: {details.issuer_authority}"]
        ]
        ft = Table(footer_data, colWidths=[350, 350])
        ft.setStyle(TableStyle([
            ("ALIGN", (0, 0), (0, 0), "LEFT"),
            ("ALIGN", (1, 0), (1, 0), "RIGHT"),
            ("FONTNAME", (0, 0), (-1, -1), "Helvetica"),
            ("FONTSIZE", (0, 0), (-1, -1), 10),
            ("TEXTCOLOR", (0, 0), (-1, -1), colors.HexColor("#64748B")),
        ]))
        elements.append(ft)

        doc.build(elements)
        return buf.getvalue()
