from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent / "web"
ENTRY = ("index.html", "text/html; charset=utf-8")
MAP = {"/": ENTRY, **{f"/panel/{name}": (name, mime) for name, mime in (
    ("theme.css", "text/css"), ("layout.css", "text/css"), ("workbench.js", "text/javascript"),
    ("http.js", "text/javascript"), ("plot.js", "text/javascript"), ("overview.js", "text/javascript"),
    ("operations.js", "text/javascript"), ("evidence.js", "text/javascript"),
    ("observation.js", "text/javascript"),
)}}


def load(path):
    if path in MAP:
        name, mime = MAP[path]
        return (ROOT / name).read_bytes(), mime
    return None
