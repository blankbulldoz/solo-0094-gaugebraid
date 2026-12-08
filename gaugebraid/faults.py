from http import HTTPStatus


class Rejected(Exception):
    def __init__(self, status: HTTPStatus, code: str, detail: str):
        super().__init__(detail)
        self.status = status
        self.code = code
        self.detail = detail

    def body(self):
        return {"error": self.code, "detail": self.detail}


def invalid(code, detail):
    return Rejected(HTTPStatus.BAD_REQUEST, code, detail)


def conflict(code, detail):
    return Rejected(HTTPStatus.CONFLICT, code, detail)
