from http import HTTPStatus
from urllib.parse import parse_qs, urlsplit

from .assets import load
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


def observation_id(query):
    values = parse_qs(query, keep_blank_values=True).get("session", [])
    if not values:
        return None
    if len(values) != 1 or not values[0].isascii() or not values[0].isdigit() or len(values[0]) > 12:
        raise invalid("observation_session", "对照场次号须为整数")
    return int(values[0])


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
        if path == f"{PREFIX}/observation":
            return HTTPStatus.OK, station.observation.report(observation_id(url.query)), None
        if path == f"{PREFIX}/observation/evidence":
            return HTTPStatus.OK, station.observation.evidence(
                observation_id(url.query), query_count(url.query)), None
    if method == "POST" and path in (f"{PREFIX}/publish", f"{PREFIX}/restore"):
        publish = path.endswith("/publish")
        body = fields(read(), ("expected", "profile") if publish else ("expected",))
        expected = integer(body["expected"], "expected", 1, 2**53 - 1)
        result = station.admission.adjust(expected, Profile.decode(body["profile"]) if publish else None)
        return HTTPStatus.OK, result, None
    if method == "POST" and path == f"{PREFIX}/observation/start":
        return HTTPStatus.OK, station.observation.start(read()), None
    if method == "POST" and path == f"{PREFIX}/observation/stop":
        return HTTPStatus.OK, station.observation.stop(read()), None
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
