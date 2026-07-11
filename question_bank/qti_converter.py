"""IMS QTI 2.1 (Question and Test Interoperability) XML Converter.

Provides XML parsing and serialization between IMS QTI 2.1 standard packages
and LMS QuestionBank domain objects.
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
import xml.etree.ElementTree as ET


@dataclass
class QTIQuestionItem:
    """Interoperable assessment question metadata."""
    identifier: str
    title: str
    question_type: str  # multiple_choice, true_false, essay
    prompt_text: str
    choices: List[Dict[str, str]]
    correct_identifier: str
    points: float


class QTIConverter:
    """Parses and exports QTI 2.1 XML item representations."""

    @staticmethod
    def parse_qti_xml(xml_content: str) -> Optional[QTIQuestionItem]:
        """Parse single QTI 2.1 assessmentItem XML string."""
        try:
            root = ET.fromstring(xml_content)
            identifier = root.attrib.get("identifier", "q1")
            title = root.attrib.get("title", "Question")

            # Extract prompt
            prompt_elem = root.find(".//itemBody//p")
            prompt_text = prompt_elem.text if prompt_elem is not None else ""

            # Extract choices
            choices = []
            for choice in root.findall(".//choiceInteraction//simpleChoice"):
                c_id = choice.attrib.get("identifier", "")
                c_text = choice.text or ""
                choices.append({"id": c_id, "text": c_text.strip()})

            # Extract correct answer
            correct_val = root.find(".//responseDeclaration//correctResponse//value")
            correct_id = correct_val.text.strip() if correct_val is not None else ""

            return QTIQuestionItem(
                identifier=identifier,
                title=title,
                question_type="multiple_choice",
                prompt_text=prompt_text,
                choices=choices,
                correct_identifier=correct_id,
                points=1.0
            )
        except Exception:
            return None

    @staticmethod
    def export_qti_xml(item: QTIQuestionItem) -> str:
        """Render QTIQuestionItem as compliant QTI 2.1 XML document."""
        root = ET.Element("assessmentItem", {
            "xmlns": "http://www.imsglobal.org/xsd/imsqti_v2p1",
            "identifier": item.identifier,
            "title": item.title,
            "adaptive": "false",
            "timeDependent": "false"
        })

        # Response declaration
        resp_decl = ET.SubElement(root, "responseDeclaration", {
            "identifier": "RESPONSE",
            "cardinality": "single",
            "baseType": "identifier"
        })
        correct_resp = ET.SubElement(resp_decl, "correctResponse")
        val = ET.SubElement(correct_resp, "value")
        val.text = item.correct_identifier

        # Outcome declaration
        ET.SubElement(root, "outcomeDeclaration", {
            "identifier": "SCORE",
            "cardinality": "single",
            "baseType": "float"
        })

        # Item body
        body = ET.SubElement(root, "itemBody")
        p = ET.SubElement(body, "p")
        p.text = item.prompt_text

        choice_int = ET.SubElement(body, "choiceInteraction", {
            "responseIdentifier": "RESPONSE",
            "shuffle": "true",
            "maxChoices": "1"
        })

        for c in item.choices:
            sc = ET.SubElement(choice_int, "simpleChoice", {"identifier": c["id"]})
            sc.text = c["text"]

        return ET.tostring(root, encoding="unicode")
