from http import HTTPStatus
from urllib.parse import parse_qs, urlsplit

from .assets import load
from .faults import Rejected, invalid
from .profile import Profile
from .reconcile import MAX_SPAN
from .sample import MAX_TICK, integer
from .windows import WIDTH

PREFIX = "/pulse/v1"


def fields(body, names):
    if not isinstance(body, dict) or set(body) != set(names):
        raise invalid("body_fields", "输入字段与操作不匹配")
    return body


def query_count(query):
    values = parse_qs(query, keep_blank_values=True).get("limit", ["4"])
    if len(values) != 1 or not values[0].isascii() or not values[0].isdigit() or len(values[0]) > 2:
        raise invalid("tail_limit", "留证条数须为 1 至 16")
    return integer(int(values[0]), "limit", 1, 16)


def _single(values, name):
    if len(values) != 1 or not values[0] or not values[0].isascii():
        raise invalid("reconcile_query", f"核对参数 {name} 无效")
    return values[0]


def reconcile_query(query):
    parsed = parse_qs(query, keep_blank_values=True)
    if set(parsed) != {"left", "right", "start", "span"}:
        raise invalid("reconcile_query", "核对须提供 left、right、start 与 span")
    left = _single(parsed["left"], "left")
    right = _single(parsed["right"], "right")
    start_text = _single(parsed["start"], "start")
    span_text = _single(parsed["span"], "span")
    if not start_text.isascii() or not start_text.isdigit() or len(start_text) > 15:
        raise invalid("reconcile_start", "核对起点须为非负整数拍号")
    if not span_text.isascii() or not span_text.isdigit() or len(span_text) > 2:
        raise invalid("reconcile_span", f"核对窗数须为 1 至 {MAX_SPAN}")
    start = integer(int(start_text), "start", 0, MAX_TICK)
    span = integer(int(span_text), "span", 1, MAX_SPAN)
    if start % WIDTH:
        raise invalid("reconcile_start", "核对起点必须与拍窗边缘对齐")
    return left, right, start, span


def route_request(station, method, target, read):
    url = urlsplit(target)
    path = url.path
    if method == "GET":
        asset = load(path)
        if asset is not None:
            content, mime = asset
            return HTTPStatus.OK, content, mime
        if path == f"{PREFIX}/live":
            return HTTPStatus.OK, station.snapshot(), None
        if path == f"{PREFIX}/evidence":
            return HTTPStatus.OK, station.journal.tail(query_count(url.query)), None
        if path == f"{PREFIX}/medium":
            return HTTPStatus.OK, station.journal.metrics(), None
        if path == f"{PREFIX}/reconcile":
            left, right, start, span = reconcile_query(url.query)
            return HTTPStatus.OK, station.reconcile.compare(left, right, start, span), None
    if method == "POST" and path in (f"{PREFIX}/publish", f"{PREFIX}/restore"):
        publish = path.endswith("/publish")
        body = fields(read(), ("expected", "profile") if publish else ("expected",))
        expected = integer(body["expected"], "expected", 1, 2**53 - 1)
        result = station.admission.adjust(expected, Profile.decode(body["profile"]) if publish else None)
        return HTTPStatus.OK, result, None
    base = f"{PREFIX}/probes/"
    if path.startswith(base):
        probe, _, action = path[len(base):].partition("/")
        if method == "POST" and action == "batches":
            result = station.accept(probe, read())
            return HTTPStatus.OK if result["replayed"] else HTTPStatus.CREATED, result, None
        if method == "POST" and action == "frontier":
            result = station.registry.find(probe).advance(fields(read(), ("frontier",))["frontier"])
            return HTTPStatus.OK, result, None
        if method == "GET" and not action:
            return HTTPStatus.OK, station.registry.find(probe).read(), None
    raise Rejected(HTTPStatus.NOT_FOUND, "unknown_route", "没有该操作入口")
