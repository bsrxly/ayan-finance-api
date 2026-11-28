# -*- coding: utf-8 -*-
"""
理财净值抓取 API —— 把本地 PowerShell（helper.ps1 / update.ps1）的抓取逻辑搬到云端

抓取口径与本地脚本完全一致：
  1) 中国银行（boc）
     POST https://ebsnew.boc.cn/BMPS/_bfwajax.do?rnd=xxxxx&_locale=zh_CN
     body: json=<整段 JSON 的 URL 编码>
       method = PsnxWmpProductDetailQueryOutlay  -> 产品名 / 经理 / 风险等级 / 最新净值
       method = PsnxWmpHistoryNavQueryOutlay     -> circle=3Y 历史净值
       returnCode 为空或 00000000 视为成功
  2) 广发银行（cgb）
     GET https://www.cgbchina.com.cn/jsp/financing_details.jsp?channelId=16684283&pno=<代码>&pkind=0
     页面是 GBK(936) 编码，正则取「产品名 / 最新净值 / 净值日期」

接口：
  GET /api/update                              抓全部产品，返回最新净值 JSON
  GET /api/update?source=boc&code=5811226055   只抓一只
  GET /api/update?source=cgb&code=XFTLD96A     只抓一只（部署完先用这个验证跨域）
  GET /api/update?force=1                      跳过缓存强制重抓

部署：Vercel Python（同时兼容 AWS Lambda）
  - Vercel 认 `app`（ASGI），AWS Lambda 认 `handler`（Mangum），两个都导出了
"""

from __future__ import annotations

import json
import os
import random
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import requests
from fastapi import FastAPI, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from mangum import Mangum

# ----------------------------------------------------------------------------
# 基础配置
# ----------------------------------------------------------------------------

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"
)

BOC_ENDPOINT = "https://ebsnew.boc.cn/BMPS/_bfwajax.do"
BOC_REFERER = "https://ebsnew.boc.cn/bocphone/VueLocalCli4/bocFinanceDetail/index.html"

CGB_ENDPOINT = "https://www.cgbchina.com.cn/jsp/financing_details.jsp"
CGB_CHANNEL_ID = "16684283"

HISTORY_LIMIT = int(os.getenv("HISTORY_LIMIT", "120"))
CACHE_TTL = int(os.getenv("CACHE_TTL_SECONDS", "60"))
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "8"))
REQUEST_TIMEOUT = (10, 35)  # (连接, 读取)

BJT = timezone(timedelta(hours=8))

# 与 config.json 里启用的产品一一对应；可用环境变量 NAV_PRODUCTS（JSON 数组）整体覆盖
DEFAULT_PRODUCTS: List[Dict[str, str]] = [
    {"source": "boc", "code": "122510D", "alias": "招睿颐丰润特别款90天持有期4号"},
    {"source": "boc", "code": "668313D", "alias": "招睿金鼎90天(多元)持有期1号"},
    {"source": "boc", "code": "668326D", "alias": "招睿金鼎(安鑫)90天持有期6号"},
    {"source": "boc", "code": "5811226055", "alias": "稳享灵动慧利日开51号(14天持有期)"},
    {"source": "boc", "code": "5811226344", "alias": "稳享慧选日开38号(180天持有期)"},
    {"source": "boc", "code": "AF266842G", "alias": "安盈象固收稳利青绿共绘ESG一个月持有期25号G"},
    {"source": "boc", "code": "CYQESGYX7DA", "alias": "ESG优享7天持有期A"},
    {"source": "boc", "code": "CYQWFZQDXCL14D2A", "alias": "(新城镇惠盈)稳富固收增强打新策略14天持有期2号A"},
    {"source": "boc", "code": "CYQWFZQDXCL30D1A", "alias": "稳富固收增强打新策略30天持有期A"},
    {"source": "boc", "code": "CYQWFZQDXCL60DA", "alias": "稳富固收增强打新策略60天持有期A"},
    {"source": "boc", "code": "CYQWFZQDXCL90D2A", "alias": "稳富固收增强打新策略90天持有期2号A"},
    {"source": "boc", "code": "CYQWFZQHYLD14D03A", "alias": "稳富固收增强行业轮动策略14天持有期3号A"},
    {"source": "boc", "code": "CYQWFZQQQPZ30D05A", "alias": "稳富固收增强全球配置30天持有期5号A"},
    {"source": "boc", "code": "CYQWFZQZSLD30D2A", "alias": "稳富固收增强指数轮动策略30天持有期2号A"},
    {"source": "boc", "code": "WFCZRK06A", "alias": "(新城镇惠盈)稳富纯债日开6号A"},
    {"source": "boc", "code": "5811226597", "alias": "稳享灵动慧利日日开35号"},
    {"source": "cgb", "code": "XFTLD96A", "alias": "幸福添利日开固定收益类理财产品第96号"},
    {"source": "cgb", "code": "XFTLD95A", "alias": "幸福添利日开固定收益类理财产品第95号"},
]

CGB_NAME_RE = re.compile(r'<div class="product_right">\s*<h2>([^<]+)</h2>')
CGB_NAV_RE = re.compile(r"最新净值：</dt>\s*<dd>([^<]+)</dd>")
CGB_DATE_RE = re.compile(r"净值日期：</dt>\s*<dd>([^<]+)</dd>")


# ----------------------------------------------------------------------------
# 小工具
# ----------------------------------------------------------------------------


def _to_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip().replace(",", "")
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _norm_date(value: Any) -> str:
    """把 2026-11-25 / 2026.11.25 / 2026/11/25 统一成 yyyy/MM/dd（与本地脚本一致）。"""
    text = str(value or "").strip()
    matched = re.match(r"^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})", text)
    if not matched:
        return ""
    return "%s/%02d/%02d" % (matched.group(1), int(matched.group(2)), int(matched.group(3)))


def _now_text() -> str:
    return datetime.now(BJT).strftime("%Y-%m-%d %H:%M:%S")


class BocError(RuntimeError):
    """中国银行接口返回的业务错误（区别于网络异常）。"""


# 每个线程一条 Session：复用连接，避免 36 次请求都重新握手 TLS
_local = threading.local()


def _session() -> requests.Session:
    session = getattr(_local, "session", None)
    if session is None:
        session = requests.Session()
        session.headers.update(
            {
                "User-Agent": USER_AGENT,
                "Accept": "application/json, text/plain, */*",
                "Accept-Language": "zh-CN,zh;q=0.9",
                "Connection": "keep-alive",
            }
        )
        _local.session = session
    return session


def _build_item(
    source: str,
    code: str,
    name: str,
    manager: str,
    risk: str,
    nav: Optional[float],
    nav_date: str,
    day_ratio: Optional[float],
    since: Optional[float],
    history: List[Dict[str, Any]],
) -> Dict[str, Any]:
    return {
        "source": source,
        "code": code,
        "name": name,
        "manager": manager,
        "riskLevel": risk,
        "nav": nav,
        "navDate": nav_date,
        "dayRatio": day_ratio,
        "sinceInceptionYield": since,
        "history": history,
        "error": None,
    }


def _error_item(source: str, code: str, alias: str, message: str) -> Dict[str, Any]:
    return {
        "source": source,
        "code": code,
        "name": alias or code,
        "manager": "",
        "riskLevel": "",
        "nav": None,
        "navDate": None,
        "dayRatio": None,
        "sinceInceptionYield": None,
        "history": [],
        "error": message,
    }


# ----------------------------------------------------------------------------
# 中国银行
# ----------------------------------------------------------------------------


def _boc_call(method: str, params: Dict[str, Any]) -> Dict[str, Any]:
    """对应 PowerShell 的 Invoke-BocApi：把 JSON 塞进 json= 表单字段 POST 出去。"""
    payload = {
        "header": {
            "agent": "WEB15",
            "version": "3.1.9",
            "device": "WEB15",
            "platform": "WEB15",
            "plugins": "5",
            "page": "6",
            "local": "zh_CN",
            "uuid": uuid.uuid4().hex,
            "ext": "8",
            "cipherType": "0",
            "appSequence": "",
        },
        "method": method,
        "params": params,
    }
    body = "json=" + quote(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), safe="")

    last_error: Optional[Exception] = None
    for attempt in range(3):
        try:
            response = _session().post(
                BOC_ENDPOINT,
                params={"rnd": random.randint(10000, 99999), "_locale": "zh_CN"},
                data=body,
                headers={
                    "Referer": BOC_REFERER,
                    "Origin": "https://ebsnew.boc.cn",
                    "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
                },
                timeout=REQUEST_TIMEOUT,
            )
            response.raise_for_status()
            # 本地脚本是显式按 UTF-8 解码的，这里保持一致，避免 requests 猜错编码
            data = json.loads(response.content.decode("utf-8", "replace"))
            return_code = str(data.get("returnCode") or "")
            if return_code and return_code != "00000000":
                raise BocError("中行接口错误 %s %s" % (return_code, data.get("returnMessage") or ""))
            return data
        except BocError:
            raise  # 业务错误重试也没用
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt < 2:
                time.sleep(0.4 * (attempt + 1))
    raise BocError("中行接口请求失败：%s" % last_error)


def fetch_boc(product_id: str, limit: int = HISTORY_LIMIT) -> Dict[str, Any]:
    code = product_id.strip().upper()
    if not code:
        raise ValueError("缺少中行产品代码")

    detail = _boc_call(
        "PsnxWmpProductDetailQueryOutlay",
        {"productId": code, "subChannelId": "31", "isNewVersion": "Y"},
    ).get("result") or {}
    if not str(detail.get("productId") or "").strip():
        raise BocError("中行产品不存在：%s" % code)

    history_body = _boc_call(
        "PsnxWmpHistoryNavQueryOutlay",
        {"productId": code, "subChannelId": "31", "circle": "3Y"},
    ).get("result") or {}

    rows = [row for row in (history_body.get("list") or []) if isinstance(row, dict)]
    rows.sort(key=lambda row: _norm_date(row.get("updateDate")))

    points: List[Dict[str, Any]] = []
    prev_nav: Optional[float] = None
    for row in rows:
        nav = _to_float(row.get("nav"))
        nav_date = _norm_date(row.get("updateDate"))
        if nav is None or nav <= 0 or not nav_date:
            continue
        ratio = _to_float(row.get("dayIncomeRatio"))
        if ratio is None and prev_nav and prev_nav > 0:
            ratio = round((nav / prev_nav - 1) * 100, 4)
        points.append({"date": nav_date, "nav": nav, "dayRatio": ratio})
        prev_nav = nav

    # 历史拉空时退回详情里的最新净值（与安卓端 NavUpdater 的兜底一致）
    if not points:
        nav = _to_float(detail.get("nav"))
        nav_date = _norm_date(detail.get("updateDate"))
        if nav is None or nav <= 0 or not nav_date:
            raise BocError("中行没有可用净值：%s" % code)
        points.append({"date": nav_date, "nav": nav, "dayRatio": None})

    if limit > 0:
        points = points[-limit:]
    latest = points[-1]

    return _build_item(
        source="boc",
        code=code,
        name=str(detail.get("productName") or "").strip() or code,
        manager=str(detail.get("managerName") or "").strip(),
        risk=str(detail.get("riskLevel") or "").strip(),
        nav=latest["nav"],
        nav_date=latest["date"],
        day_ratio=latest["dayRatio"],
        since=_to_float(detail.get("newYield")),
        history=points,
    )


# ----------------------------------------------------------------------------
# 广发银行
# ----------------------------------------------------------------------------


def fetch_cgb(
    product_code: str,
    limit: int = HISTORY_LIMIT,
    prev_nav: Optional[float] = None,
) -> Dict[str, Any]:
    """
    广发页面只有「最新净值」一条，历史要靠客户端自己累积。
    如果调用方把上一份净值用 prevNav 传进来，这里会顺带算好 dayRatio。
    """
    code = product_code.strip().upper()
    if not code:
        raise ValueError("缺少广发产品代码")

    response = _session().get(
        CGB_ENDPOINT,
        params={"channelId": CGB_CHANNEL_ID, "pno": code, "pkind": "0"},
        headers={"Referer": "https://www.cgbchina.com.cn/", "Accept": "text/html,*/*"},
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()
    # 页面是 GBK(936)；用 gb18030 解码可以兼容 GBK 的全部字符
    text = response.content.decode("gb18030", "ignore")

    nav_match = CGB_NAV_RE.search(text)
    date_match = CGB_DATE_RE.search(text)
    if not nav_match or not date_match:
        raise RuntimeError("广发页面没有净值：%s" % code)

    nav = _to_float(nav_match.group(1))
    if nav is None or nav <= 0:
        raise RuntimeError("广发净值解析失败：%s" % code)

    nav_date = _norm_date(date_match.group(1))
    if not nav_date:
        raise RuntimeError("广发净值日期解析失败：%s" % code)

    name_match = CGB_NAME_RE.search(text)
    name = name_match.group(1).strip() if name_match else code

    ratio = None
    if prev_nav is not None and prev_nav > 0:
        ratio = round((nav / prev_nav - 1) * 100, 4)

    history = [{"date": nav_date, "nav": nav, "dayRatio": ratio}]

    return _build_item(
        source="cgb",
        code=code,
        name=name,
        manager="",
        risk="",
        nav=nav,
        nav_date=nav_date,
        day_ratio=ratio,
        since=None,
        history=history,
    )


# ----------------------------------------------------------------------------
# 产品清单 + 缓存
# ----------------------------------------------------------------------------


def _products() -> List[Dict[str, str]]:
    raw = os.getenv("NAV_PRODUCTS")
    if not raw:
        return DEFAULT_PRODUCTS
    try:
        parsed = json.loads(raw)
        items = [
            {"source": str(item["source"]).lower(), "code": str(item["code"]), "alias": str(item.get("alias") or "")}
            for item in parsed
            if isinstance(item, dict) and item.get("source") and item.get("code")
        ]
        return items or DEFAULT_PRODUCTS
    except (ValueError, TypeError, KeyError):
        return DEFAULT_PRODUCTS


_cache: Dict[str, Any] = {}
_cache_at: Dict[str, float] = {}
_cache_lock = threading.Lock()


def _cache_get(key: str) -> Optional[Dict[str, Any]]:
    with _cache_lock:
        hit = _cache.get(key)
        if not hit:
            return None
        if time.time() - _cache_at.get(key, 0) > CACHE_TTL:
            _cache.pop(key, None)
            _cache_at.pop(key, None)
            return None
        return hit


def _cache_set(key: str, value: Dict[str, Any]) -> None:
    with _cache_lock:
        _cache[key] = value
        _cache_at[key] = time.time()
        if len(_cache) > 16:  # Serverless 容器里别无限涨
            oldest = min(_cache_at, key=_cache_at.get)
            _cache.pop(oldest, None)
            _cache_at.pop(oldest, None)


# ----------------------------------------------------------------------------
# FastAPI
# ----------------------------------------------------------------------------


app = FastAPI(
    title="理财净值抓取 API",
    description="把本地 PowerShell 抓取脚本搬到云端，供手机 App / WebView 跨域调用",
    version="1.0.0",
)

# 全局 CORS：手机 WebView 里 fetch 直接就能用
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,  # 和 "*" 搭配必须为 False，否则浏览器会拒
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
    expose_headers=["*"],
    max_age=86400,
)

COMMON_HEADERS = {
    "Access-Control-Allow-Origin": "*",
    "Cache-Control": "no-store",
    "Content-Type": "application/json; charset=utf-8",
}


@app.exception_handler(Exception)
async def _unhandled_error(request: Request, exc: Exception) -> JSONResponse:
    # 兜底：未捕获异常也带上 CORS 头，否则前端只能看到「CORS 报错」看不到真实原因
    return JSONResponse(
        status_code=500,
        content={"ok": False, "error": "%s: %s" % (type(exc).__name__, exc)},
        headers=COMMON_HEADERS,
    )


def _run_update(
    source: Optional[str],
    code: Optional[str],
    limit: int,
    force: bool,
    prev_nav: Optional[float],
) -> Dict[str, Any]:
    if code:
        single_source = (source or "boc").strip().lower()
        cache_key = "single:%s:%s:%s:%s" % (single_source, code.strip().upper(), limit, prev_nav)
        if not force:
            cached = _cache_get(cache_key)
            if cached:
                return cached

        alias = next(
            (p["alias"] for p in _products() if p["code"].upper() == code.strip().upper()),
            "",
        )
        try:
            if single_source == "cgb":
                item = fetch_cgb(code, limit, prev_nav)
            elif single_source == "boc":
                item = fetch_boc(code, limit)
            else:
                raise ValueError("未知 source：%s（只支持 boc / cgb）" % single_source)
        except Exception as exc:  # noqa: BLE001 —— 单只失败也要给前端结构化结果
            item = _error_item(single_source, code.strip().upper(), alias, str(exc))
        items = [item]
    else:
        cache_key = "all:%s" % limit
        if not force:
            cached = _cache_get(cache_key)
            if cached:
                return cached

        def task(product: Dict[str, str]) -> Dict[str, Any]:
            try:
                if product["source"] == "boc":
                    return fetch_boc(product["code"], limit)
                if product["source"] == "cgb":
                    return fetch_cgb(product["code"], limit)
                raise ValueError("未知 source：%s" % product["source"])
            except Exception as exc:  # noqa: BLE001 —— 单只失败不影响整体
                return _error_item(product["source"], product["code"], product.get("alias", ""), str(exc))

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            items = list(pool.map(task, _products()))

    nav_dates = [item["navDate"] for item in items if item.get("navDate")]
    failed = sum(1 for item in items if item.get("error"))

    payload = {
        "ok": failed == 0,
        "updatedAt": _now_text(),
        "latestNavDate": max(nav_dates) if nav_dates else None,
        "count": len(items),
        "failed": failed,
        "items": items,
    }
    _cache_set(cache_key, payload)
    return payload


@app.get("/api/update", summary="抓取并返回最新净值")
@app.get("/api/index", include_in_schema=False)  # 兼容 vercel.json 的 rewrite 落到 /api/index
@app.get("/api", include_in_schema=False)
@app.get("/", include_in_schema=False)
def update(
    source: Optional[str] = Query(None, description="boc（中国银行）/ cgb（广发银行），不传则抓全部"),
    code: Optional[str] = Query(None, description="产品代码，传了就只抓这一只"),
    limit: int = Query(HISTORY_LIMIT, ge=1, le=500, description="历史净值条数上限"),
    force: bool = Query(False, description="true 时跳过 60 秒缓存强制重抓"),
    prevNav: Optional[float] = Query(None, description="广发用：上一份净值，用于算 dayRatio"),
) -> JSONResponse:
    started = time.time()
    payload = _run_update(source, code, limit, force, prevNav)
    payload["elapsedMs"] = int((time.time() - started) * 1000)
    return JSONResponse(content=payload, headers=COMMON_HEADERS)


# Vercel 用上面的 ASGI `app`；AWS Lambda 用下面的 Mangum `handler`，两者都导出即可通用
handler = Mangum(app, lifespan="off")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=int(os.getenv("PORT", "8322")))
