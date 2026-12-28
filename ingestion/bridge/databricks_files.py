"""Minimal client for the Databricks Files API (Unity Catalog volumes), standard library only.

Implements just what the bridge needs, with the same method names as the Databricks SDK's
`WorkspaceClient().files`, so `s3_to_volume.bridge()` works unchanged (adapter pattern).
No third-party packages, so it runs in AWS Lambda without dependency packaging.
"""
import json
import time
import urllib.error
import urllib.parse
import urllib.request


class NotFound(Exception):
    """The path does not exist (HTTP 404)."""


class AlreadyExists(Exception):
    """The file already exists and overwrite was false (HTTP 409)."""


class ApiError(Exception):
    """Any other API failure. The message never contains the token."""


class Entry:
    def __init__(self, name, file_size, is_directory):
        self.name, self.file_size, self.is_directory = name, file_size, is_directory


RETRY_STATUS = {429, 500, 502, 503, 504}


class FilesClient:
    def __init__(self, host, token, timeout=60, attempts=3, backoff_s=2.0):
        host = (host or "").strip().rstrip("/")
        if not host.startswith("https://"):
            raise ValueError("Databricks host must start with https://")
        if not token:
            raise ValueError("Databricks token is empty")
        self._host, self._token = host, token.strip()
        self._timeout, self._attempts, self._backoff = timeout, attempts, backoff_s

    def _request(self, method, api_path, query=None, data=None, content_type=None):
        url = self._host + api_path + ("?" + urllib.parse.urlencode(query) if query else "")
        headers = {"Authorization": f"Bearer {self._token}", "Accept": "application/json"}
        if content_type:
            headers["Content-Type"] = content_type
        for attempt in range(1, self._attempts + 1):
            req = urllib.request.Request(url, data=data, method=method, headers=headers)
            try:
                with urllib.request.urlopen(req, timeout=self._timeout) as r:
                    body = r.read()
                    return json.loads(body) if body else {}
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    raise NotFound(api_path) from None
                if e.code == 409:
                    raise AlreadyExists(api_path) from None
                if e.code not in RETRY_STATUS or attempt == self._attempts:
                    detail = e.read()[:200].decode("utf-8", "replace") if e.fp else ""
                    raise ApiError(f"HTTP {e.code} on {method} {api_path}: {detail}") from None
            except (urllib.error.URLError, TimeoutError) as e:
                if attempt == self._attempts:
                    raise ApiError(f"connection failed on {method} {api_path}: {type(e).__name__}") from None
            time.sleep(self._backoff * attempt)

    @staticmethod
    def _quote(path):
        return urllib.parse.quote(path)              # keeps "/", encodes "=" and spaces, as the SDK does

    def list_directory_contents(self, directory):
        token = None
        while True:
            resp = self._request("GET", "/api/2.0/fs/directories" + self._quote(directory),
                                 query={"page_token": token} if token else None)
            for c in resp.get("contents", []):
                yield Entry(c.get("name") or c.get("path", "").rsplit("/", 1)[-1],
                            int(c["file_size"]) if c.get("file_size") is not None else None,
                            bool(c.get("is_directory")))
            token = resp.get("next_page_token")
            if not token:
                return

    def create_directory(self, directory):
        self._request("PUT", "/api/2.0/fs/directories" + self._quote(directory))

    def upload(self, path, contents, overwrite=None):
        query = {"overwrite": "true" if overwrite else "false"} if overwrite is not None else None
        self._request("PUT", "/api/2.0/fs/files" + self._quote(path), query=query,
                      data=contents.read(), content_type="application/octet-stream")
