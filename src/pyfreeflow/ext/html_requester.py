from .types import FreeFlowExt
from curl_cffi.requests import AsyncSession, RequestsError
import yarl
import multidict
import json
import asyncio
import logging
# import babel.dates
import re
import random
import urllib.parse
from ..utils import MimeTypeParser, SecureXMLParser

__TYPENAME__ = "HtmlRequester"


"""
run parameter:
{
  "state": { ... },
  "data": {
    "headers": {},
    "body": {}
  }
}
"""


class HtmlRequesterV1_0(FreeFlowExt):
    __typename__ = __TYPENAME__
    __version__ = "1.0"

    CONTENT_TYPE_PATTERN = re.compile(r';\s*')
    CONTENT_TYPE_PATTERN2 = re.compile(r'\s*=\s*')

    def __init__(self, name, url, method="GET",
                 user_agent=["chrome", "firefox", "safari", "edge"],
                 headers={}, timeout=300, max_retries=5, max_retry_sleep=10,
                 max_response_size=10485760, sslenabled=True, insecure=False,
                 cafile=None, capath=None, huge=False, cadata=None,
                 max_tasks=4):
        super().__init__(name, max_tasks=max_tasks)

        self._url = url
        self._timeout = timeout
        self._max_retries = max_retries
        self._max_retry_sleep = max_retry_sleep
        self._headers = headers
        self._method = method.upper()
        self._user_agent = user_agent
        self._user_agent_len = len(user_agent)
        self._max_resp_size = max_response_size
        self._huge = huge

        self._logger = logging.getLogger(".".join([__name__, self.__typename__,
                                                   self._name]))

        self._ssl_verify = True
        if insecure:
            self._ssl_verify = False
        elif cafile:
            self._ssl_verify = cafile

        self._session = None

        self._method_op = {
            "GET": self._do_get,
            "POST": self._do_post,
        }

    def __str__(self):
        return "{typ}(name: {n}, version: {v}, url: {u}, headers: {h}, timeout: {tm_out})".format(
            typ=self.__typename__, n=self._name, v=self.__version__,
            u=self._url, h=self._headers, tm_out=self._timeout)

    def _validate_ssl_ca_config(self, config):
        keys = ["file", "path", "data"]
        return isinstance(config, dict) and len([k for k in config.keys()
                                                 if k in keys]) > 0

    async def _on_request_start(
            self, session, trace_config_ctx, params):
        trace_config_ctx.url = params.url
        trace_config_ctx.start = asyncio.get_event_loop().time()

    async def _on_request_end(self, session, trace_config_ctx, params):
        elapsed = asyncio.get_event_loop().time() - trace_config_ctx.start
        self._logger.debug(
            "Request to {} took {} s".format(trace_config_ctx.url, elapsed))

    async def _ensure_session(self):
        if self._session is None or self._session._closed:
            self._logger.debug(
                "Creating new async session with max {} clients".format(
                    self._max_tasks))
            self._session = AsyncSession(timeout=self._timeout,
                                         max_clients=self._max_tasks)

    async def _close(self):
        if self._session and not self._session._closed:
            await self._session.close()

    async def __aenter__(self):
        await self._ensure_session()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self._close()

    def __del__(self):
        if self._session and not self._session._closed:
            self._logger.warning("object deleted before calling its fini()")

    async def fini(self):
        await self._close()

    def _multidict_to_dict(self, x):
        if isinstance(x, yarl.URL):
            return urllib.parse.unquote(str(x))
        elif isinstance(x, multidict._multidict.CIMultiDictProxy):
            return dict(x)
        return x

    def _prepare_request_p(self, x):
        return {k: str(v) for k, v in x.items()} if x is not None else x

    def _split_mimetype(self, mimetype):
        t = self.CONTENT_TYPE_PATTERN.split(mimetype)
        m = {"type": t[0]}
        for x in t[1:]:
            kv = self.CONTENT_TYPE_PATTERN2.split(x)
            m[kv[0]] = kv[1]
        return m

    async def _try_request(self, method, url, headers, params, data):
        sleep = 0
        max_sleep = int(self._max_retry_sleep / self._max_retries)

        for i in range(1, self._max_retries + 1):
            user_agent = self._user_agent[random.randrange(
                0, self._user_agent_len)]
            try:
                self._logger.debug(
                    "Trying connect as '{}' to '{}' ".format(user_agent, url) +
                    "headers: '{}' params: '{}' data: '{}'".format(
                        json.dumps(headers), json.dumps(params),
                        json.dumps(data)))

                t0 = asyncio.get_event_loop().time()
                resp = await self._session.request(
                    method,
                    url,
                    impersonate=user_agent,
                    headers=headers,
                    params=params,
                    data=data,
                    verify=self._ssl_verify,
                    allow_redirects=True
                )
                elapsed = asyncio.get_event_loop().time() - t0
                self._logger.debug(
                    "Request to {} took {} s".format(url, elapsed))
                return user_agent, resp

            except RequestsError as ex:
                sleep = random.randint(sleep + 1, i * max_sleep)
                self._logger.warning(
                    f"error connecting '{url}' as '{user_agent}' " +
                    f"try {i}/{self._max_retries} " +
                    f"retry in {sleep}s: {ex}")
                await asyncio.sleep(sleep)

        raise RequestsError(f"cannot connect to {url}")

    async def _do_request(self, method, url, headers=None, params=None,
                          data=None, huge=False):
        try:
            await self._ensure_session()
            user_agent, resp = await self._try_request(
                method, url, headers, params, data)
            redirect = [urllib.parse.unquote(str(x.url)) for x in resp.history]

            if resp.status_code >= 400:
                self._logger.error(
                    f"user agent '{user_agent}' connecting to '{url}' " +
                    f"got response code: {resp.status_code}")
                return (
                    {"req": {}, "redirect": redirect, "headers": {},
                     "body": {}}, 102)

            content_length = int(resp.headers.get('Content-Length', 0))
            if content_length > self._max_resp_size:
                self._logger.error("response size %d exceeded max size %s",
                                   content_length, self._max_resp_size)
                return (
                    {"req": {}, "redirect": redirect, "headers": {},
                     "body": {}}, 101)

            raw = resp.content
            if len(raw) > self._max_resp_size:
                self._logger.error(
                    "real response size %d exceeded max size %s",
                    len(raw), self._max_resp_size)
                return (
                    {"req": {}, "redirect": redirect, "headers": {},
                     "body": {}}, 101)

            req_info = {
                "url": url,
                "method": method,
                "headers": headers,
                "real_url": resp.url,
            }
            try:
                mimetype = self._split_mimetype(
                    resp.headers.get("Content-Type"))
                if content_length > 0 and MimeTypeParser.is_html(
                        mimetype.get("type")):
                    body = SecureXMLParser.parse_string(
                        raw.decode(mimetype.get("charset", "utf-8")),
                        huge_tree=self._huge or huge,
                        html=True)
                else:
                    self._logger.warning(
                        "curl-cffi request %s warning: " +
                        "response length %d type '%s'",
                        url, content_length, mimetype)
                    body = {}
            except Exception as ex:
                self._logger.error("feed load %s error: %s", url, ex)
                return (
                    {"req": req_info, "redirect": redirect,
                     "headers": {k.lower(): v for k, v in resp.headers.items()},
                     "body": {}}, 106)

            return (
                {"req": req_info, "redirect": redirect,
                 "headers": {k.lower(): v for k, v in resp.headers.items()},
                 "body": body}, 0)

        except RequestsError as ex:
            self._logger.error("curl-cffi request %s error: %s", url, ex)
            return (
                {"req": {}, "redirect": [], "headers": {},
                 "body": {}}, 101)
        except asyncio.exceptions.TimeoutError as ex:
            self._logger.error("curl-cffi timeout on %s error: %s", url, ex)
            return (
                {"req": {}, "redirect": [], "headers": {},
                 "body": {}}, 104)
        except Exception as ex:
            self._logger.error("curl-cffi request %s error: %s", url, ex)
            return (
                {"req": {}, "redirect": [],
                 "headers": {k.lower(): v for k, v in resp.headers.items()},
                 "body": {}}, 106)

    async def _do_get(self, state, data):
        headers = self._headers | {k.replace("_", "-"): v for k, v in data.get("headers", {}).items()}

        url = self._url.format(**data.get("urlcomp", {}))
        query_params = data.get("body", {})

        return await self._do_request(
            "GET", url, headers=headers, params=query_params,
            huge=data.get("huge", False))

    async def _do_post(self, state, data):
        headers = self._headers | {k.replace("_", "-"): v for k, v in data.get("headers", {}).items()}

        url = self._url.format(**data.get("urlcomp", {}))
        body_bytes = json.dumps(data.get("body", {})).encode("utf-8")

        return await self._do_request("POST", url, headers=headers,
                                      data=body_bytes,
                                      huge=data.get("huge", False))

    async def do(self, state, data):
        if isinstance(data, dict):
            rval = await self._method_op[self._method](state, data)
            return state, rval
        self._logger.error(
            "Bad request expected 'dict' got '{}'".format(type(data)))
        return (state, ({"headers": {}, "body": {}}, 103))
