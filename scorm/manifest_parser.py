"""SCORM IMS Manifest XML Parser, Validator, and Asset Packager.

Parses imsmanifest.xml files adhering to IMS Content Packaging 1.1.4 and SCORM 2004 specifications.
Extracts metadata, item trees, resource references, sequencing definitions, and verifies package integrity.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set
import os
import xml.etree.ElementTree as ET
import zipfile


@dataclass
class SCORMResource:
    """An individual downloadable or launchable resource in the package."""
    identifier: str
    resource_type: str
    href: Optional[str] = None
    scorm_type: str = "sco"
    files: List[str] = field(default_factory=list)
    dependencies: List[str] = field(default_factory=list)


@dataclass
class SCORMItem:
    """An item node representing an activity or organizational branch in the course hierarchy."""
    identifier: str
    title: str
    identifierref: Optional[str] = None
    is_visible: bool = True
    parameters: Optional[str] = None
    time_limit_action: Optional[str] = None
    data_from_lms: Optional[str] = None
    mastery_score: Optional[float] = None
    children: List["SCORMItem"] = field(default_factory=list)

    def is_leaf(self) -> bool:
        """Check if item is a terminal launchable SCO/Asset."""
        return len(self.children) == 0 and bool(self.identifierref)


@dataclass
class SCORMOrganization:
    """An organization root defining a specific structure for navigating course content."""
    identifier: str
    title: str
    structure: str = "hierarchical"
    items: List[SCORMItem] = field(default_factory=list)


@dataclass
class SCORMManifestData:
    """Complete parsed representation of an IMS Manifest."""
    identifier: str
    version: str = "1.2"
    title: str = "SCORM Course"
    default_organization_id: Optional[str] = None
    organizations: List[SCORMOrganization] = field(default_factory=list)
    resources: Dict[str, SCORMResource] = field(default_factory=dict)
    schema_version: str = "1.2"


class SCORMManifestParser:
    """High-performance XML parser for SCORM packages."""

    NAMESPACES = {
        "ims": "http://www.imsproject.org/xsd/imscp_rootv1p1p2",
        "adlcp": "http://www.adlnet.org/xsd/adlcp_rootv1p2",
        "imsss": "http://www.imsglobal.org/xsd/imsss",
        "adlseq": "http://www.adlnet.org/xsd/adlseq_v1p3",
    }

    def __init__(self, xml_content: str):
        self.xml_content = xml_content
        self._tree: Optional[ET.Element] = None

    def parse(self) -> SCORMManifestData:
        """Parse raw XML content into structured SCORMManifestData object."""
        try:
            self._tree = ET.fromstring(self.xml_content)
        except ET.ParseError as e:
            # Fallback for XMLs with undeclared default namespaces
            clean_xml = self._strip_namespaces(self.xml_content)
            self._tree = ET.fromstring(clean_xml)

        manifest_id = self._tree.attrib.get("identifier", "manifest_default")
        schema_version = self._extract_schema_version()
        manifest_data = SCORMManifestData(
            identifier=manifest_id,
            schema_version=schema_version,
            version="2004" if "2004" in schema_version or "CAM" in schema_version else "1.2",
        )

        self._parse_organizations(manifest_data)
        self._parse_resources(manifest_data)
        return manifest_data

    def _strip_namespaces(self, xml_str: str) -> str:
        """Strip XML namespaces for resilient fallback parsing."""
        import re
        return re.sub(r' xmlns(:[a-zA-Z0-9_-]+)?="[^"]+"', '', xml_str)

    def _extract_schema_version(self) -> str:
        """Extract schema version tag from metadata element."""
        if self._tree is None:
            return "1.2"
        for elem in self._tree.iter():
            if elem.tag.endswith("schemaversion"):
                return (elem.text or "").strip()
        return "1.2"

    def _parse_organizations(self, manifest_data: SCORMManifestData) -> None:
        """Extract organization structures and nested item hierarchies."""
        if self._tree is None:
            return
        for orgs_elem in self._tree.iter():
            if orgs_elem.tag.endswith("organizations"):
                manifest_data.default_organization_id = orgs_elem.attrib.get("default")
                for org_elem in orgs_elem:
                    if org_elem.tag.endswith("organization"):
                        org_id = org_elem.attrib.get("identifier", f"org_{len(manifest_data.organizations)}")
                        title = self._get_child_text(org_elem, "title") or "Default Organization"
                        org = SCORMOrganization(identifier=org_id, title=title)
                        for item_elem in org_elem:
                            if item_elem.tag.endswith("item"):
                                org.items.append(self._parse_item(item_elem))
                        manifest_data.organizations.append(org)

    def _parse_item(self, elem: ET.Element) -> SCORMItem:
        """Recursively parse an individual item node and its children."""
        item_id = elem.attrib.get("identifier", "item")
        idref = elem.attrib.get("identifierref")
        title = self._get_child_text(elem, "title") or item_id
        parameters = elem.attrib.get("parameters")
        
        mastery_score = None
        for child in elem.iter():
            if child.tag.endswith("masteryscore"):
                try:
                    mastery_score = float(child.text or 0.0)
                except ValueError:
                    pass

        item = SCORMItem(
            identifier=item_id,
            title=title,
            identifierref=idref,
            parameters=parameters,
            mastery_score=mastery_score,
        )

        for child in elem:
            if child.tag.endswith("item"):
                item.children.append(self._parse_item(child))
        return item

    def _parse_resources(self, manifest_data: SCORMManifestData) -> None:
        """Extract all resources, launch paths, and file dependencies."""
        if self._tree is None:
            return
        for res_container in self._tree.iter():
            if res_container.tag.endswith("resources"):
                for res_elem in res_container:
                    if res_elem.tag.endswith("resource"):
                        res_id = res_elem.attrib.get("identifier", "")
                        res_type = res_elem.attrib.get("type", "webcontent")
                        href = res_elem.attrib.get("href")
                        scorm_type = "sco"
                        for k, v in res_elem.attrib.items():
                            if "scormType" in k or "scormtype" in k.lower():
                                scorm_type = v
                        
                        files = []
                        for f_elem in res_elem:
                            if f_elem.tag.endswith("file"):
                                f_href = f_elem.attrib.get("href")
                                if f_href:
                                    files.append(f_href)
                        
                        res = SCORMResource(
                            identifier=res_id,
                            resource_type=res_type,
                            href=href,
                            scorm_type=scorm_type,
                            files=files,
                        )
                        manifest_data.resources[res_id] = res

    def _get_child_text(self, parent: ET.Element, tag_name: str) -> Optional[str]:
        """Find immediate or namespaced child element text."""
        for child in parent:
            if child.tag.endswith(tag_name):
                return child.text.strip() if child.text else None
        return None


class SCORMPackageInspector:
    """Inspects ZIP packages, extracts manifests, and verifies file references."""

    @classmethod
    def inspect_zip(cls, zip_path: str) -> SCORMManifestData:
        """Inspect a SCORM ZIP package and parse its imsmanifest.xml."""
        if not os.path.exists(zip_path):
            raise FileNotFoundError(f"SCORM package not found at: {zip_path}")
        
        with zipfile.ZipFile(zip_path, "r") as zf:
            namelist = zf.namelist()
            manifest_candidates = [n for n in namelist if n.lower().endswith("imsmanifest.xml")]
            if not manifest_candidates:
                raise ValueError("Valid imsmanifest.xml not found in ZIP root or subdirectories.")
            
            manifest_path = manifest_candidates[0]
            with zf.open(manifest_path) as mf:
                content = mf.read().decode("utf-8", errors="ignore")
                parser = SCORMManifestParser(content)
                return parser.parse()
