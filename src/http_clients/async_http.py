# -*- coding: utf-8 -*-
import asyncio
import json
import httpx
from typing import Any, Dict
from .. import utils

OptionalStr = str | None
OptionalDict = Dict[str, Any] | None


class HttpRequestError(RuntimeError):
    """请求没有拿到可用响应（连接被中断、超时、或返回体不是 JSON）。"""


async def async_req(
        url: str,
        proxy_addr: OptionalStr = None,
        headers: OptionalDict = None,
        data: dict | bytes | None = None,
        json_data: dict | list | None = None,
        timeout: int = 20,
        redirect_url: bool = False,
        return_cookies: bool = False,
        include_cookies: bool = False,
        abroad: bool = False,
        content_conding: str = 'utf-8',
        verify: bool = False,
        http2: bool = True,
        raise_on_error: bool = False
) -> OptionalDict | OptionalStr | tuple:
    if headers is None:
        headers = {}
    try:
        proxy_addr = utils.handle_proxy_addr(proxy_addr)
        if data or json_data:
            async with httpx.AsyncClient(proxy=proxy_addr, timeout=timeout, verify=verify, http2=http2, follow_redirects=True) as client:
                response = await client.post(url, data=data, json=json_data, headers=headers)
        else:
            async with httpx.AsyncClient(proxy=proxy_addr, timeout=timeout, verify=verify, http2=http2, follow_redirects=True) as client:
                response = await client.get(url, headers=headers)

        if redirect_url:
            return str(response.url)
        elif return_cookies:
            cookies_dict = {name: value for name, value in response.cookies.items()}
            return (response.text, cookies_dict) if include_cookies else cookies_dict
        else:
            resp_str = response.text
    except Exception as e:
        if raise_on_error:
            # 传输层失败（如 HTTP/2 的 ConnectionTerminated / GOAWAY、超时）
            # 不能当成响应体交给调用方，否则 json.loads 会报出误导性的错误。
            raise
        resp_str = str(e)

    return resp_str


async def async_req_json(
        url: str,
        proxy_addr: OptionalStr = None,
        headers: OptionalDict = None,
        data: dict | bytes | None = None,
        timeout: int = 20,
        retries: int = 2,
        retry_delay: float = 0.5,
        http2: bool = True,
        verify: bool = False
) -> Any:
    """请求一个 JSON 接口，传输层失败时重试，并返回解析后的对象。

    HTTP/2 连接常被 CDN 以 GOAWAY（httpcore 表现为
    ``<ConnectionTerminated error_code:0 ...>``）在响应前关闭，所以第一次重试
    会降级到 HTTP/1.1，而不是原样重放同一条注定失败的连接。返回体不是 JSON
    时不再重试（换协议也改不了服务端给的内容），直接抛出带响应片段的错误。
    """
    attempts = max(1, retries + 1)
    last_error: Exception | None = None
    last_body: str | None = None

    for attempt in range(attempts):
        use_http2 = http2 and attempt == 0
        try:
            body = await async_req(
                url=url,
                proxy_addr=proxy_addr,
                headers=headers,
                data=data,
                timeout=timeout,
                verify=verify,
                http2=use_http2,
                raise_on_error=True,
            )
        except Exception as e:
            last_error = e
        else:
            last_body = body
            try:
                return json.loads(body)
            except json.JSONDecodeError as e:
                last_error = e
                break

        if attempt + 1 < attempts:
            await asyncio.sleep(retry_delay * (attempt + 1))

    if last_body is not None and isinstance(last_error, json.JSONDecodeError):
        raise HttpRequestError(
            f"接口未返回有效JSON内容 (url: {url}, 响应内容: {last_body[:150]!r}): {last_error}"
        ) from last_error
    raise HttpRequestError(f"请求失败（已尝试 {attempts} 次）: {url} -> {last_error}") from last_error


async def get_response_status(url: str, proxy_addr: OptionalStr = None, headers: OptionalDict = None,
                              timeout: int = 10, abroad: bool = False, verify: bool = False, http2=False) -> bool:

    try:
        proxy_addr = utils.handle_proxy_addr(proxy_addr)
        async with httpx.AsyncClient(proxy=proxy_addr, timeout=timeout, verify=verify) as client:
            response = await client.head(url, headers=headers, follow_redirects=True)
            return response.status_code == 200
    except Exception as e:
        print(e)
    return False
