"""Data export and transformation adapters for CalendarEvent."""

import csv
import io
import json
import xml.etree.ElementTree as ET
from typing import Any, Dict, List
from calendar_events.repository import CalendarEventDTO


class CalendarEventExportAdapter:
    """Transforms CalendarEvent datasets into standardized institutional report formats."""

    @staticmethod
    def to_csv_string(records: List[CalendarEventDTO]) -> str:
        """Serialize entity collection to standard CSV spreadsheet string."""
        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(["ID", "UUID", "Name", "Status", "CreatedAt", "UpdatedAt"])
        for r in records:
            writer.writerow([r.id, r.uuid, r.name, r.status, r.created_at, r.updated_at])
        return output.getvalue()

    @staticmethod
    def to_json_string(records: List[CalendarEventDTO], indent: int = 2) -> str:
        """Serialize entity collection to formatted JSON string."""
        data = [r.to_dict() for r in records]
        return json.dumps(data, indent=indent)

    @staticmethod
    def to_xml_string(records: List[CalendarEventDTO]) -> str:
        """Serialize entity collection to XML document."""
        root = ET.Element("calendar_events_dataset")
        for r in records:
            elem = ET.SubElement(root, "calendar_events_record")
            ET.SubElement(elem, "id").text = str(r.id)
            ET.SubElement(elem, "uuid").text = str(r.uuid)
            ET.SubElement(elem, "name").text = str(r.name)
            ET.SubElement(elem, "status").text = str(r.status)
            ET.SubElement(elem, "created_at").text = str(r.created_at)
            ET.SubElement(elem, "updated_at").text = str(r.updated_at)
        return ET.tostring(root, encoding="unicode")
