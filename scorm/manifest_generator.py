"""SCORM 1.2 and SCORM 2004 imsmanifest.xml Generator.

Builds standard compliant XML packages from course modules, lessons, and asset files.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional
import xml.etree.ElementTree as ET
import xml.dom.minidom as minidom


@dataclass
class ManifestResourceItem:
    identifier: str
    title: str
    href: str
    scorm_type: str = "sco"
    mastery_score: Optional[float] = None
    parameters: Optional[str] = None
    files: List[str] = field(default_factory=list)


@dataclass
class ManifestModuleGroup:
    identifier: str
    title: str
    items: List[ManifestResourceItem] = field(default_factory=list)


class SCORMManifestGenerator:
    """Generates standard imsmanifest.xml for SCORM course export."""

    @classmethod
    def generate_manifest_xml(
        cls,
        course_id: str,
        course_title: str,
        modules: List[ManifestModuleGroup],
        version: str = "2004 4th Edition",
    ) -> str:
        """Construct full XML document string."""
        root = ET.Element("manifest", {
            "identifier": f"MANIFEST_{course_id}",
            "version": "1.0",
            "xmlns": "http://www.imsproject.org/xsd/imscp_rootv1p1p2",
            "xmlns:adlcp": "http://www.adlnet.org/xsd/adlcp_rootv1p2",
            "xmlns:xsi": "http://www.w3.org/2001/XMLSchema-instance",
        })

        # Metadata
        metadata = ET.SubElement(root, "metadata")
        schema = ET.SubElement(metadata, "schema")
        schema.text = "ADL SCORM"
        schemaversion = ET.SubElement(metadata, "schemaversion")
        schemaversion.text = "2004 4th Edition" if "2004" in version else "1.2"

        # Organizations
        organizations = ET.SubElement(root, "organizations", {"default": f"ORG_{course_id}"})
        org = ET.SubElement(organizations, "organization", {
            "identifier": f"ORG_{course_id}",
            "structure": "hierarchical",
        })
        org_title = ET.SubElement(org, "title")
        org_title.text = course_title

        # Resources container
        resources = ET.SubElement(root, "resources")

        for mod in modules:
            mod_item = ET.SubElement(org, "item", {"identifier": mod.identifier})
            mod_title = ET.SubElement(mod_item, "title")
            mod_title.text = mod.title

            for it in mod.items:
                res_id = f"RES_{it.identifier}"
                item_node = ET.SubElement(mod_item, "item", {
                    "identifier": it.identifier,
                    "identifierref": res_id,
                })
                it_title = ET.SubElement(item_node, "title")
                it_title.text = it.title

                if it.mastery_score is not None:
                    ms_elem = ET.SubElement(item_node, "adlcp:masteryscore")
                    ms_elem.text = str(it.mastery_score)

                # Resource element
                res_elem = ET.SubElement(resources, "resource", {
                    "identifier": res_id,
                    "type": "webcontent",
                    "adlcp:scormtype": it.scorm_type,
                    "href": it.href,
                })
                res_file = ET.SubElement(res_elem, "file", {"href": it.href})
                for extra_f in it.files:
                    if extra_f != it.href:
                        ET.SubElement(res_elem, "file", {"href": extra_f})

        rough_string = ET.tostring(root, encoding="utf-8")
        reparsed = minidom.parseString(rough_string)
        return reparsed.toprettyxml(indent="  ")
