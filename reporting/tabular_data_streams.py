"""High-Throughput Tabular CSV and JSON Stream Serializers."""

import csv
import io
import json
from typing import Any, Dict, Iterator, List


class TabularDataStreamSerializer:
    """Encodes large datasets into streaming format for web HTTP responses."""

    @staticmethod
    def serialize_to_csv_string(headers: List[str], rows: List[List[Any]]) -> str:
        """Render in-memory CSV formatted string."""
        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(headers)
        for row in rows:
            writer.writerow(row)
        return output.getvalue()

    @staticmethod
    def serialize_to_jsonl_stream(records: List[Dict[str, Any]]) -> Iterator[str]:
        """Yield newline-delimited JSON (JSONL) records."""
        for rec in records:
            yield json.dumps(rec) + "\n"
