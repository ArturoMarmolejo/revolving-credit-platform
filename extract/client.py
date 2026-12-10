"""HTTP client for the credit source API: cursor paging + retries with backoff and jitter."""
import json
import random
import time
import urllib.error
import urllib.request

RETRY_STATUS = {429, 500, 502, 503, 504}


class ApiError(Exception):
    pass


class CreditApiClient:
    def __init__(self, base_url, api_key, max_retries=6, base_delay=0.5, sleep=time.sleep):
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.max_retries = max_retries
        self.base_delay = base_delay
        self.sleep = sleep            # injectable so tests do not really wait
        self.retries_used = 0

    def _get(self, path, params, body=None):
        query = "&".join(f"{k}={urllib.request.quote(str(v))}" for k, v in params.items() if v is not None)
        url = f"{self.base_url}{path}" + (f"?{query}" if query else "")
        for attempt in range(self.max_retries + 1):
            headers = {"X-API-Key": self.api_key}
            data = None
            if body is not None:                       # a body makes it a POST (used by GraphQL)
                data = json.dumps(body).encode()
                headers["Content-Type"] = "application/json"
            req = urllib.request.Request(url, data=data, headers=headers)
            try:
                with urllib.request.urlopen(req, timeout=60) as resp:
                    return json.loads(resp.read())
            except urllib.error.HTTPError as e:
                if e.code not in RETRY_STATUS or attempt == self.max_retries:
                    raise ApiError(f"{e.code} on {url}") from e
                wait = float(e.headers.get("Retry-After", 0)) or self.base_delay * (2 ** attempt)
            except (urllib.error.URLError, TimeoutError) as e:
                if attempt == self.max_retries:
                    raise ApiError(f"network error on {url}: {e}") from e
                wait = self.base_delay * (2 ** attempt)
            self.retries_used += 1
            self.sleep(wait + random.uniform(0, wait / 2))   # exponential backoff with jitter

    def pages(self, resource, updated_since=None, first=5000):
        """Yield (request_cursor, response) for every page, following end_cursor."""
        after = None
        while True:
            params = {"first": first}
            if after is None:
                params["updated_since"] = updated_since
            else:
                params["after"] = after
            body = self._get(f"/v1/{resource}", params)
            yield after, body
            if not body["page_info"]["has_next"]:
                return
            after = body["page_info"]["end_cursor"]
