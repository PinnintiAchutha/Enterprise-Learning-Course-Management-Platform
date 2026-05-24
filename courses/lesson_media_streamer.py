"""Chunked Range-Request Media Streaming Service."""

from dataclasses import dataclass
from typing import Any, Dict, Generator, Optional, Tuple
import os


@dataclass
class HTTPRangeRequest:
    start_byte: int
    end_byte: Optional[int] = None


class MediaStreamerService:
    """Handles HTTP 206 Partial Content video streaming for lecture recordings."""

    CHUNK_SIZE = 1024 * 1024  # 1 MB chunk

    @classmethod
    def parse_range_header(cls, range_header: str, file_size: int) -> HTTPRangeRequest:
        if not range_header or not range_header.startswith("bytes="):
            return HTTPRangeRequest(0, file_size - 1)

        raw = range_header.replace("bytes=", "").strip()
        parts = raw.split("-")
        start = int(parts[0]) if parts[0] else 0
        end = int(parts[1]) if len(parts) > 1 and parts[1] else file_size - 1
        return HTTPRangeRequest(start=max(0, start), end=min(file_size - 1, end))

    @classmethod
    def stream_file_chunk(cls, file_path: str, range_req: HTTPRangeRequest) -> Generator[bytes, None, None]:
        with open(file_path, "rb") as f:
            f.seek(range_req.start_byte)
            bytes_left = (range_req.end_byte - range_req.start_byte + 1) if range_req.end_byte else cls.CHUNK_SIZE
            while bytes_left > 0:
                chunk = f.read(min(bytes_left, cls.CHUNK_SIZE))
                if not chunk:
                    break
                bytes_left -= len(chunk)
                yield chunk
