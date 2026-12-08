import json
from http import HTTPStatus

from .batches import json_bytes
from .faults import Rejected, invalid

MAX_BODY = 96 * 1024


def json_read(handler):
    if handler.headers.get("Transfer-Encoding") or len(handler.headers.get_all("Content-Length", [])) != 1:
        raise invalid("body_length", "请提供唯一的 Content-Length")
    if handler.headers.get_content_type() != "application/json":
        raise Rejected(HTTPStatus.UNSUPPORTED_MEDIA_TYPE, "body_type", "请提交 JSON")
    try:
        size = int(handler.headers["Content-Length"])
    except ValueError:
        raise invalid("body_length", "正文长度无效") from None
    if not 0 < size <= MAX_BODY:
        raise Rejected(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, "body_limit", "正文超出接收范围")
    try:
        data = handler.rfile.read(size)
        if len(data) == size:
            return json.loads(data)
    except (ValueError, TimeoutError, RecursionError):
        pass
    raise invalid("bad_json", "请求正文不是完整 JSON")


def send(handler, status, payload, mime=None):
    body = json_bytes(payload) if mime is None else payload
    handler.send_response(status)
    handler.send_header("Content-Type", mime or "application/json; charset=utf-8")
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("Connection", "close")
    handler.send_header("X-Content-Type-Options", "nosniff")
    handler.end_headers()
    handler.wfile.write(body)
