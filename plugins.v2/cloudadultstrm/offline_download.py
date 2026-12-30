"""Read CloudDrive2 offline states and match download identities without logging URLs."""

from __future__ import annotations

import base64
import re
import struct
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import datetime

ED2K = re.compile(r"ed2k://\|file\|[^|]+\|[1-9]\d*\|[a-f0-9]{32}\|(?:[^/]*\|)?/", re.I)
BTIH = re.compile(r"urn:btih:(?:[a-f0-9]{40}|[a-z2-7]{32})", re.I)
OFFLINE_ERROR = 3
MAX_RESPONSE = 16 * 1024 * 1024


def file_id(link):
    """Normalize the file identifier for alias detection, not the filename."""
    if ED2K.fullmatch(link):
        return "ed2k:" + link.split("|")[4].lower()
    if link.lower().startswith("magnet:?"):
        q = urllib.parse.parse_qs(link.split("?", 1)[1])
        ids = [v[9:] for v in q.get("xt", []) if BTIH.fullmatch(v)]
        if len(ids) == 1:
            h = ids[0]
            if len(h) == 32:
                h = base64.b32decode(h.upper()).hex()
            return "btih:" + h.lower()
    return ""


def resource_identity(value: str) -> str:
    if re.fullmatch(r"(?:ed2k:[a-f0-9]{32}|btih:[a-f0-9]{40})", value, re.I):
        return value.lower()
    return file_id(value) or file_id(urllib.parse.unquote(value))


def _varint(n):
    data = bytearray()
    while n >= 128:
        data.append((n & 127) | 128)
        n >>= 7
    data.append(n)
    return bytes(data)


def _read_varint(data, offset):
    result = 0
    for shift in range(0, 70, 7):
        byte = data[offset]
        offset += 1
        result |= (byte & 127) << shift
        if byte < 128:
            return result, offset
    raise ValueError("invalid protobuf varint")


def _fields(data):
    offset = 0
    while offset < len(data):
        tag, offset = _read_varint(data, offset)
        field, wire = tag >> 3, tag & 7
        if wire == 0:
            value, offset = _read_varint(data, offset)
        elif wire == 2:
            length, offset = _read_varint(data, offset)
            value = data[offset:offset + length]
            offset += length
        elif wire in (1, 5):
            length = 8 if wire == 1 else 4
            value = data[offset:offset + length]
            offset += length
        else:
            raise ValueError("invalid protobuf wire type")
        if offset > len(data):
            raise ValueError("truncated protobuf message")
        yield field, value


def _encode_string(field_number: int, value: str) -> bytes:
    raw = value.encode("utf-8")
    return _varint((field_number << 3) | 2) + _varint(len(raw)) + raw


def _response(data, header_status):
    status = header_status
    messages = []
    offset = 0
    while offset < len(data):
        flag, size = struct.unpack_from(">BI", data, offset)
        offset += 5
        frame = data[offset:offset + size]
        offset += size
        if len(frame) != size:
            raise ValueError("truncated gRPC-Web frame")
        if flag == 0:
            messages.append(frame)
        elif flag == 128:
            for line in frame.decode("ascii", errors="replace").splitlines():
                if line.lower().startswith("grpc-status:"):
                    status = line.split(":", 1)[1].strip()
        else:
            raise ValueError("unsupported gRPC-Web frame")
    if status != "0" or len(messages) != 1:
        raise ValueError("CloudDrive2 did not return offline status")
    return messages[0]


class OfflineDownloadClient:
    def __init__(self, url, token):
        self._url = url.rstrip("/")
        self._token = token

    def list_by_path(self, path):
        # FileRequest.path and OfflineFileListResult.offlineFiles from clouddrive.proto.
        raw_path = path.encode()
        payload = b"\x0a" + _varint(len(raw_path)) + raw_path
        request = urllib.request.Request(
            self._url + "/clouddrive.CloudDriveFileSrv/ListOfflineFilesByPath",
            data=struct.pack(">BI", 0, len(payload)) + payload,
            headers={
                "Authorization": f"Bearer {self._token}",
                "Content-Type": "application/grpc-web+proto",
                "Accept": "application/grpc-web+proto",
                "X-Grpc-Web": "1",
            },
            method="POST",
        )
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(request, timeout=15) as response:
            raw = response.read(MAX_RESPONSE + 1)
            if len(raw) > MAX_RESPONSE:
                raise ValueError("CloudDrive2 response too large")
            data = _response(raw, response.headers.get("grpc-status"))
        tasks = defaultdict(list)
        for field, item in _fields(data):
            if field != 1:
                continue
            values = dict(_fields(item))
            identity = resource_identity(values.get(3, b"").decode("utf-8", errors="replace"))
            if identity:
                tasks[identity].append((values.get(7, 0), values.get(4, 0)))
        return tasks

    def add_offline_files(self, urls: str, to_folder: str) -> None:
        """Submit offline download URL(s) directly to CloudDrive2 via gRPC-Web AddOfflineFiles.

        Never includes raw URLs or tokens in raised error messages.
        """
        clean_urls = (urls or "").strip()
        clean_folder = (to_folder or "").strip()
        if not clean_urls or not clean_folder:
            raise ValueError("CloudDrive2 offline submit requires urls and to_folder")
        # AddOfflineFileRequest { string urls = 1; string toFolder = 2; }
        payload = _encode_string(1, clean_urls) + _encode_string(2, clean_folder)
        request = urllib.request.Request(
            self._url + "/clouddrive.CloudDriveFileSrv/AddOfflineFiles",
            data=struct.pack(">BI", 0, len(payload)) + payload,
            headers={
                "Authorization": f"Bearer {self._token}",
                "Content-Type": "application/grpc-web+proto",
                "Accept": "application/grpc-web+proto",
                "X-Grpc-Web": "1",
            },
            method="POST",
        )
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(request, timeout=20) as response:
            raw = response.read(MAX_RESPONSE + 1)
            if len(raw) > MAX_RESPONSE:
                raise ValueError("CloudDrive2 response too large")
            data = _response(raw, response.headers.get("grpc-status"))
        # FileOperationResult { bool success = 1; string errorMessage = 2; }
        values = dict(_fields(data))
        if not values.get(1):
            err_msg = values.get(2, b"")
            if isinstance(err_msg, bytes):
                err_text = err_msg.decode("utf-8", errors="replace").strip()
            else:
                err_text = ""
            # Avoid echoing any link or secret that an upstream error string might include
            safe_err = err_text[:120] if err_text and "://" not in err_text else "CloudDrive2 未确认受理离线任务"
            raise RuntimeError(safe_err or "CloudDrive2 未确认受理离线任务")


def download_failed(tasks, identity, submitted_at):
    """Only a confirmed error for this submission may blacklist a resource."""
    try:
        submitted = datetime.fromisoformat(submitted_at).timestamp()
    except (TypeError, ValueError):
        return False
    # CloudDrive2 creates its task just before AVdb returns the submission receipt.
    states = {state for stamp, state in tasks.get(identity, []) if stamp >= submitted - 90}
    return states == {OFFLINE_ERROR}
