from http import HTTPStatus
from urllib.parse import parse_qs, urlsplit

from .assets import load
from .context import context as build_context
from .context import query_params as context_params
from .faults import Rejected, invalid
from .profile import Profile
from .sample import integer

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
        if method == "GET" and action == "context":
            station.registry.find(probe)
            sequence, index, before, after = context_params(url.query)
            return HTTPStatus.OK, build_context(station, probe, sequence, index, before, after), None
        if method == "GET" and not action:
            return HTTPStatus.OK, station.registry.find(probe).read(), None
    raise Rejected(HTTPStatus.NOT_FOUND, "unknown_route", "没有该操作入口")
