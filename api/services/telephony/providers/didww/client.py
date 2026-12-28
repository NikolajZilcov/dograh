"""Production DIDWW JSON:API. A client (and its tokens) lives for one operation."""

import asyncio
import re
import time
from uuid import UUID

import httpx

VERSION = "2026-11-19"
AUDIENCE = "api.didww.com"
BASE = f"https://{AUDIENCE}/v3"
MEDIA = "application/vnd.api+json"


class DidwwError(Exception):
    """Only locally defined messages may cross the provider boundary."""

    def __init__(self, message: str, status: int = 502):
        super().__init__(message)
        self.status = status


class RequestNotSent(DidwwError):
    """The resource request cannot have reached DIDWW."""


def require_valid(condition):
    if not condition:
        raise DidwwError("Incomplete or unexpected DIDWW response. Refresh and retry.")


def resource_id(resource, kind):
    require_valid(isinstance(resource, dict) and resource.get("type") == kind)
    value = resource.get("id")
    require_valid(isinstance(value, str))
    try:
        require_valid(str(UUID(value)) == value)
    except ValueError:
        raise DidwwError("Invalid DIDWW resource ID.") from None
    return value


def address(did):
    number = did["attributes"].get("number")
    require_valid(
        isinstance(number, str) and re.fullmatch(r"\+?[1-9][0-9]{6,14}", number)
    )
    return "+" + number.removeprefix("+")


class Client:
    def __init__(self, key: str, http: httpx.AsyncClient):
        self.key = key
        self.http = http
        self.tokens = {}

    async def _send(self, method, url, **kwargs):
        try:
            async with asyncio.timeout(10):
                response = await self.http.request(
                    method, url, follow_redirects=False, **kwargs
                )
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
            raise RequestNotSent(
                "Could not connect to DIDWW. Check connectivity and retry."
            ) from None
        except (httpx.HTTPError, TimeoutError, ValueError, UnicodeError):
            raise DidwwError(
                "DIDWW request failed. Check connectivity and retry."
            ) from None
        status = response.status_code
        if status == 401:
            if url == "https://auth.didww.com/token":
                raise DidwwError(
                    "Check the DIDWW production API key, enabled status and IP restrictions.",
                    401,
                )
            raise DidwwError(
                "DIDWW rejected the access token. Check IP restrictions and retry.", 401
            )
        if status == 403:
            raise DidwwError(
                "DIDWW access denied. Check API permissions or enter manual SIP credentials.",
                403,
            )
        if status == 429:
            delay = response.headers.get("Retry-After", "")
            wait = (
                f"in {delay} seconds" if re.fullmatch("[0-9]{1,6}", delay) else "later"
            )
            raise DidwwError(f"DIDWW rate limit reached. Retry {wait}.", 429)
        if status in (400, 404, 409, 422):
            raise DidwwError(
                "DIDWW rejected the request. Verify the number, trunk settings and quotas.",
                status,
            )
        require_valid(response.is_success)
        try:
            body = response.json()
        except (ValueError, RecursionError):
            raise DidwwError("Invalid DIDWW response.") from None
        require_valid(isinstance(body, dict) and "errors" not in body)
        return body

    async def token(self, scope):
        token, expires = self.tokens.get(scope, (None, 0))
        now = time.monotonic()
        if token and expires > now + 30:
            return token
        body = await self._send(
            "POST",
            "https://auth.didww.com/token",
            headers={"Api-Key": self.key},
            json={"aud": AUDIENCE, "scope": scope, "api_version": VERSION},
        )
        token = body.get("access_token")
        ttl = body.get("expires_in")
        require_valid(
            body.get("aud") == [AUDIENCE]
            and body.get("token_type") == "Bearer"
            and body.get("api_version") == VERSION
            and body.get("scope") == scope
            and isinstance(ttl, int)
            and 60 <= ttl <= 3600
            and isinstance(token, str)
            and re.fullmatch(r"[!-~]+", token)
        )
        self.tokens[scope] = (token, now + ttl)
        return token

    async def request(self, method, path, *, params=None, data=None):
        scope = "read" if method == "GET" else "full"
        try:
            token = await self.token(scope)
        except DidwwError as exc:
            # Even a lost token refresh response precedes the resource write.
            raise RequestNotSent(str(exc), exc.status) from None
        body = await self._send(
            method,
            f"{BASE}/{path}",
            params=params,
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": MEDIA,
                "Content-Type": MEDIA,
            },
            json={"data": data} if data is not None else None,
        )
        meta = body.get("meta")
        require_valid(
            isinstance(meta, dict)
            and meta.get("api_version") == VERSION
            and "data" in body
        )
        return body

    async def get(self, kind, identifier, **params):
        resource_id({"id": identifier, "type": kind}, kind)
        body = await self.request("GET", f"{kind}/{identifier}", params=params)
        row = body["data"]
        require_valid(
            resource_id(row, kind) == identifier
            and isinstance(row.get("attributes"), dict)
        )
        return row

    async def listing(self, kind, **filters):
        params = {f"filter[{key}]": value for key, value in filters.items()}
        rows = {}
        total = None
        for page in range(1, 101):
            body = await self.request(
                "GET", kind, params={**params, "page[number]": page, "page[size]": 100}
            )
            count = body["meta"].get("total_records")
            batch = body["data"]
            require_valid(
                type(count) is int and 0 <= count <= 10000 and total in (None, count)
            )
            total = count
            require_valid(
                isinstance(batch, list) and len(batch) == min(100, total - len(rows))
            )
            for row in batch:
                key = resource_id(row, kind)
                require_valid(
                    key not in rows and isinstance(row.get("attributes"), dict)
                )
                rows[key] = row
            links = body.get("links", {})
            require_valid(isinstance(links, dict))
            if "next" in links or "last" in links:
                more = len(rows) < total
                require_valid(bool(links.get("next")) == more)
                if more:
                    next_link = links["next"]
                    require_valid(isinstance(next_link, str))
                    try:
                        url = httpx.URL(next_link)
                    except httpx.InvalidURL:
                        raise DidwwError("Invalid DIDWW pagination.") from None
                    require_valid(
                        str(url.copy_with(query=None)) == f"{BASE}/{kind}"
                        and url.params.get("page[number]") == str(page + 1)
                    )
            if len(rows) == total:
                return list(rows.values())
        raise DidwwError("Too many DIDWW records to sync.")


async def check_access(client):
    # A token-service denial is not a partial grant on a single resource.
    await client.token("read")
    access = {}
    for kind in ("dids", "voice_in_trunks", "voice_out_trunks"):
        try:
            page = await client.request("GET", kind, params={"page[size]": 1})
            require_valid(isinstance(page["data"], list))
            access[kind] = True
        except DidwwError as exc:
            if exc.status != 403:
                raise
            access[kind] = False
    return access
