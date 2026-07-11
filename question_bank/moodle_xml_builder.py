"""Moodle XML Question Bank Importer and Exporter."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional
import xml.etree.ElementTree as ET
import xml.dom.minidom as minidom


@dataclass
class MoodleXMLQuestion:
    qtype: str  # "multichoice", "truefalse", "shortanswer", "numerical", "essay"
    name: str
    question_text: str
    general_feedback: str = ""
    default_grade: float = 1.0
    penalty: float = 0.3333333
    answers: List[Dict[str, Any]] = field(default_factory=list) # text, fraction, feedback


class MoodleXMLBuilder:
    """Exports questions to Moodle XML format conforming to Moodle Question schema."""

    @classmethod
    def export_to_moodle_xml(cls, category_name: str, questions: List[MoodleXMLQuestion]) -> str:
        root = ET.Element("quiz")

        # Category question
        cat_q = ET.SubElement(root, "question", {"type": "category"})
        cat_elem = ET.SubElement(cat_q, "category")
        cat_text = ET.SubElement(cat_elem, "text")
        cat_text.text = f"$course$/top/{category_name}"

        for q in questions:
            q_elem = ET.SubElement(root, "question", {"type": q.qtype})

            # Name
            name_elem = ET.SubElement(q_elem, "name")
            name_text = ET.SubElement(name_elem, "text")
            name_text.text = q.name

            # Questiontext
            qt_elem = ET.SubElement(q_elem, "questiontext", {"format": "html"})
            qt_text = ET.SubElement(qt_elem, "text")
            qt_text.text = q.question_text

            # Generalfeedback
            gf_elem = ET.SubElement(q_elem, "generalfeedback", {"format": "html"})
            gf_text = ET.SubElement(gf_elem, "text")
            gf_text.text = q.general_feedback

            # Defaultgrade
            dg_elem = ET.SubElement(q_elem, "defaultgrade")
            dg_elem.text = str(q.default_grade)

            # Penalty
            pen_elem = ET.SubElement(q_elem, "penalty")
            pen_elem.text = str(q.penalty)

            # Answers
            for ans in q.answers:
                ans_elem = ET.SubElement(q_elem, "answer", {
                    "fraction": str(ans.get("fraction", 0)),
                    "format": "html",
                })
                ans_text = ET.SubElement(ans_elem, "text")
                ans_text.text = ans.get("text", "")

                fb_elem = ET.SubElement(ans_elem, "feedback", {"format": "html"})
                fb_text = ET.SubElement(fb_elem, "text")
                fb_text.text = ans.get("feedback", "")

        rough = ET.tostring(root, encoding="utf-8")
        reparsed = minidom.parseString(rough)
        return reparsed.toprettyxml(indent="  ")
