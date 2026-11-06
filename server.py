# -*- coding: utf-8 -*-
"""
美股盘前盘后看板 - 本地服务
=================================
后台线程定时抓取新浪行情, 前端通过 /api/quotes 每秒拉取。
浏览器打开 http://127.0.0.1:8899/ 即可。

数据抓取逻辑复用同目录 monitor.py, 避免两套代码不同步。
"""

import datetime
import json
import os
import sys
import threading
import time
import traceback
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from zoneinfo import ZoneInfo

# ================================================================
# 行情抓取（原 monitor.py 的必要部分，已合并进来）
# ================================================================
NY = ZoneInfo("America/New_York")
CN = ZoneInfo("Asia/Shanghai")

API = "https://hq.sinajs.cn/list="
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Referer": "https://finance.sina.com.cn",
}


def session_of(dt_ny):
    """判断当前美东时段"""
    if dt_ny.weekday() >= 5:
        return "休市(周末)", False
    m = dt_ny.hour * 60 + dt_ny.minute
    if 240 <= m < 570:        # 04:00-09:30
        return "盘前", True
    if 570 <= m < 960:        # 09:30-16:00
        return "盘中", True
    if 960 <= m < 1200:       # 16:00-20:00
        return "盘后", True
    if m >= 1200 or m < 240:  # 20:00-04:00
        return "隔夜(无数据)", False
    return "休市", False


def parse_et(s, year):
    """解析 'Nov 04 06:20AM EST' -> 带纽约时区的 datetime"""
    if not s or not s.strip():
        return None
    core = s.strip().rsplit(" ", 1)[0]
    try:
        dt = datetime.datetime.strptime(f"{year} {core}", "%Y %b %d %I:%M%p")
        return dt.replace(tzinfo=NY)
    except Exception:
        return None


def load_watchlist(path):
    """解析股票池, 支持 [分组]; 分组名以「期货」「指数」开头决定接口类型"""
    if not os.path.exists(path):
        return []
    out, group, seen = [], "其他", set()
    with open(path, "r", encoding="utf-8") as f:
        for raw in f:
            line = raw.split("#", 1)[0].strip()
            if not line:
                continue
            if line.startswith("[") and line.endswith("]"):
                group = line[1:-1].strip()
                continue
            code = line.upper()
            if code in seen:
                continue
            seen.add(code)
            if group.startswith("期货"):
                kind = "future"
            elif group.startswith("指数"):
                kind = "index"
            else:
                kind = "stock"
            out.append({"group": group, "code": code, "kind": kind})
    return out


def _parse_gb(text):
    """解析 gb_ 前缀(个股/ETF/指数)"""
    out = {}
    for line in text.strip().split("\n"):
        if '="' not in line:
            continue
        code = line.split('="')[0].split("_")[-1].lstrip("$").upper()
        body = line.split('="')[1].rstrip('";')
        f = body.split(",")
        if len(f) < 27:
            continue
        try:
            out[code] = {
                "name": f[0],
                "last": float(f[1] or 0),
                "chg_pct": float(f[2] or 0),
                "open": float(f[5] or 0),
                "high": float(f[6] or 0),
                "low": float(f[7] or 0),
                "volume": float(f[10] or 0),
                "prev_close": float(f[26] or 0),
                "ext_price": float(f[21] or 0),
                "ext_chg_pct": float(f[22] or 0),
                "ext_chg": float(f[23] or 0),
                "ext_time": f[24],
                "close_time": f[25],
            }
        except (ValueError, IndexError):
            continue
    return out


def _parse_hf(text):
    """解析 hf_ 前缀(外盘期货)"""
    out = {}
    for line in text.strip().split("\n"):
        if '="' not in line:
            continue
        code = line.split('="')[0].split("_")[-1].upper()
        f = line.split('="')[1].rstrip('";').split(",")
        if len(f) < 14:
            continue
        try:
            last = float(f[0] or 0)
            prev = float(f[7] or 0)
            out[code] = {
                "name": (f[13] or code).strip(),
                "last": last,
                "prev_close": prev,
                "chg_pct": round((last - prev) / prev * 100, 3) if prev else 0.0,
                "open": float(f[8] or 0),
                "high": float(f[4] or 0),
                "low": float(f[5] or 0),
                "volume": 0.0,
                "time_cn": f[6],
                "date": f[12],
                "ext_price": 0.0, "ext_chg_pct": 0.0, "ext_chg": 0.0,
                "ext_time": "", "close_time": "",
            }
        except (ValueError, IndexError):
            continue
    return out


def fetch_multi(items, batch=60):
    """批量抓取, 自动区分个股/指数/期货, 返回 {code: dict}"""
    gb_codes = [it["code"] for it in items if it["kind"] != "future"]
    hf_codes = [it["code"] for it in items if it["kind"] == "future"]

    out = {}
    for i in range(0, len(gb_codes), batch):
        chunk = gb_codes[i:i + batch]
        params = ["gb_" + c.lower() for c in chunk]
        try:
            req = urllib.request.Request(API + ",".join(params), headers=HEADERS)
            txt = urllib.request.urlopen(req, timeout=15).read().decode("gbk", errors="replace")
            out.update(_parse_gb(txt))
        except Exception:
            pass

    for i in range(0, len(hf_codes), 30):
        chunk = hf_codes[i:i + 30]
        try:
            req = urllib.request.Request(
                API + ",".join("hf_" + c for c in chunk), headers=HEADERS)
            txt = urllib.request.urlopen(req, timeout=15).read().decode("gbk", errors="replace")
            out.update(_parse_hf(txt))
        except Exception:
            pass

    meta = {it["code"].lstrip("$"): it for it in items}
    for code, d in out.items():
        m = meta.get(code)
        if m:
            d["group"] = m["group"]
            d["kind"] = m["kind"]
    return out


PORT = 8898   # 美股用 8898，黄金用 8899，两个服务互不干扰
_hits = {"gold": 0, "chart": 0, "account": 0, "quotes": 0}
POLL_INTERVAL = 0.8          # 后端抓取间隔(秒)
WATCHLIST_RELOAD = 10.0      # 股票池文件重载检查间隔(秒)

# 打包成 exe 后: index.html 内嵌在 _MEIPASS, watchlist/log 放在 exe 旁边方便用户改
if getattr(sys, "frozen", False):
    RES_DIR = getattr(sys, "_MEIPASS", os.path.dirname(sys.executable))
    ROOT = os.path.dirname(sys.executable)
else:
    RES_DIR = ROOT = os.path.dirname(os.path.abspath(__file__))

INDEX_HTML = os.path.join(RES_DIR, "index.html")
LOG_FILE = os.path.join(ROOT, "server.log")

_state = {
    "data": {},
    "ts": 0.0,
    "err": None,
    "items": [],
    "polls": 0,
    "fails": 0,
}
_lock = threading.Lock()
_running = True


def log(msg):
    line = f"[{datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n"
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(line)
    except Exception:
        pass


def poller():
    """后台抓取线程"""
    wl_path = os.path.join(ROOT, "watchlist.txt")
    items = load_watchlist(wl_path)
    last_reload = time.time()

    while _running:
        # 周期性检查股票池是否被修改
        if time.time() - last_reload > WATCHLIST_RELOAD:
            last_reload = time.time()
            try:
                if os.path.getmtime(wl_path) >= last_reload - WATCHLIST_RELOAD:
                    new = load_watchlist(wl_path)
                    if new and new != items:
                        items = new
                        log(f"股票池已更新: {len(items)} 项")
            except Exception:
                pass

        if not items:
            time.sleep(2)
            continue

        try:
            data = fetch_multi(items)
            with _lock:
                _state["data"] = data
                _state["ts"] = time.time()
                _state["err"] = None
                _state["items"] = items
                _state["polls"] += 1
        except Exception as e:
            with _lock:
                _state["err"] = f"{type(e).__name__}: {e}"
                _state["fails"] += 1
            log(f"抓取失败: {_state['err']}")

        time.sleep(POLL_INTERVAL)


def build_payload():
    """组装给前端的 JSON"""
    now_ny = datetime.datetime.now(NY)
    now_cn = datetime.datetime.now(CN)
    session, alive = session_of(now_ny)

    with _lock:
        data = dict(_state["data"])
        items = list(_state["items"])
        ts = _state["ts"]
        err = _state["err"]

    rows = []
    for it in items:
        code = it["code"].lstrip("$")
        d = data.get(code)
        if not d:
            continue

        kind = it["kind"]

        if kind == "future":
            # 外盘期货: 字段本身就是实时连续报价, 无盘前/盘后之分
            # 注意 time_cn 是北京时间, 与美东时间不同, 前端需区分标注
            price, pct, base = d["last"], d["chg_pct"], d["prev_close"]
            stamp, lag, stale, ext = "北京 " + (d.get("time_cn") or ""), "实时", False, False

        elif kind == "index":
            # 指数不参与盘前交易。换日后新浪会把 f[2] 涨跌幅和 f[26] 基准
            # 都重置成当前价, 此时没有参考意义, 传 None 让前端显示 "—"
            price = d["last"]
            try:
                ok_ref = abs(float(d.get("prev_close") or 0) - price) > 0.001
            except (TypeError, ValueError):
                ok_ref = False
            if d.get("chg_pct") and ok_ref:
                pct, base = d["chg_pct"], d["prev_close"]
            else:
                pct, base = None, None
            # 盘前说"无盘前"，盘后/夜盘说"已收盘"，别一律写"无盘前"
            stamp = "无盘前" if session == "盘前" else "已收盘"
            lag, stale, ext = "—", False, False

        else:
            use_ext = d["ext_price"] > 0 and d["ext_time"] != d["close_time"]
            if use_ext:
                price, pct, base = d["ext_price"], d["ext_chg_pct"], d["last"]
            else:
                price, pct, base = d["last"], d["chg_pct"], d["prev_close"]

            et_dt = parse_et(d["ext_time"], now_ny.year)
            if session == "盘中":
                # 盘中是连续撮合, 直接算新鲜, 不用看盘前/盘后的成交时间戳
                lag, stale = "✓", False
            elif et_dt is None:
                lag, stale = "—", False
            else:
                lag_min = int((now_ny - et_dt).total_seconds() // 60)
                if lag_min <= 0:
                    lag, stale = "✓", False
                else:
                    lag, stale = f"{lag_min}m", lag_min > 2

            stamp, ext = d["ext_time"], use_ext

        rows.append({
            "s": code,
            "n": d["name"],
            "p": round(price, 4),
            "pc": round(pct, 3) if pct is not None else None,
            "b": round(base, 4) if base is not None else 0.0,
            "t": stamp,
            "lag": lag,
            "stale": stale,
            "ext": ext,
            "g": it["group"],
            "k": kind,
        })

    # 顶部「纳指」卡片: 优先用 NQ 期货(全天候交易, 夜盘也在动),
    # 拿不到期货才退回 IXIC 指数(夜盘/盘前是静止的昨收值)
    nasdaq = None
    fut = data.get("NQ")
    idx = data.get("IXIC")
    if fut and fut.get("last"):
        nasdaq = {
            "p": round(fut["last"], 2),
            "pc": round(fut["chg_pct"], 2),
            "src": "纳指期货",
            "live": True,
            "t": fut.get("time_cn", ""),
        }
    elif idx and idx.get("last"):
        nasdaq = {
            "p": round(idx["last"], 2),
            "pc": round(idx["chg_pct"], 2),
            "src": "纳指指数",
            "live": False,
            "t": "",
        }

    return {
        "ny": now_ny.strftime("%H:%M:%S"),
        "ny_zone": now_ny.strftime("%Z"),
        "bj": now_cn.strftime("%H:%M:%S"),
        "session": session,
        "alive": alive,
        "age": round(time.time() - ts, 1) if ts else -1,
        "err": err,
        "rows": rows,
        "stale_count": sum(1 for r in rows if r["stale"]),
        "nasdaq": nasdaq,
    }


# ---------------------------------------------------------------- 分时数据
# 期货走新浪 GlobalFuturesService(北京 07:00 起, 覆盖整个 CME 交易日)
# 个股/ETF 走腾讯 usMinute
_MINLINE_CACHE = {}
_MINLINE_TTL = 20.0
FUTURES = {"NQ", "ES", "YM", "CL", "GC", "SI", "HG"}


def _strip_wrapper(text):
    """去掉 jsonp 外壳 / 新浪的 /*<script>*/ 前缀 / var x= 赋值, 取出纯 JSON"""
    t = text.strip()
    if t.startswith("/*"):
        k = t.find("*/")
        if k != -1:
            t = t[k + 2:].strip()
    eq = t.find("=")
    if eq != -1:
        t = t[eq + 1:].strip()
    t = t.rstrip().rstrip(";").strip()
    if t.startswith("("):
        t = t[1:]
    if t.endswith(")"):
        t = t[:-1]
    return t.strip()


def fetch_minline(sym):
    """当日分时走势, 结果缓存 20 秒(分时数据本身 1 分钟才更新一次)"""
    sym = sym.upper()
    now = time.time()
    hit = _MINLINE_CACHE.get(sym)
    if hit and now - hit[0] < _MINLINE_TTL:
        return hit[1]

    if sym in FUTURES:
        url = ("https://stock2.finance.sina.com.cn/futures/api/jsonp.php/"
               f"var%20_N=/GlobalFuturesService.getGlobalFuturesMinLine?symbol={sym}")
        raw = urllib.request.urlopen(
            urllib.request.Request(url, headers=HEADERS), timeout=15
        ).read().decode("utf-8", errors="replace")
        obj = json.loads(_strip_wrapper(raw))
        ml = obj.get("minLine_1d") or []
        if not ml:
            raise ValueError("分时返回为空")

        # 第 1 条是完整行: [日期, 昨结, 交易所, "", "07:00", 价格, ... , 均价, ...]
        # 后续是简行:     ["07:01", 价格, "0", "0", 均价, ...]
        # 这个「均价」是累计成交均价(类似 VWAP), 期货日内最有用的那条线
        prev = float(ml[0][1])
        pts, avgs = [], []
        for i, row in enumerate(ml):
            if i == 0:
                t, p, a = row[4], row[5], row[8]
            else:
                t, p, a = row[0], row[1], row[4]
            try:
                pts.append([t, round(float(p), 3)])
                avgs.append(round(float(a), 3))
            except (TypeError, ValueError, IndexError):
                continue
        out = {"sym": sym, "kind": "future", "prev": round(prev, 3),
               "pts": pts, "avg": avgs}

    elif sym.startswith("SH") or sym.startswith("SZ"):
        # A股/ETF: 腾讯分时, 字段为 "HHMM 价格 累计量 累计额", 可用量额算真实 VWAP
        code = sym.lower()
        url = f"https://web.ifzq.gtimg.cn/appstock/app/minute/query?code={code}"
        raw = urllib.request.urlopen(
            urllib.request.Request(url, headers=HEADERS), timeout=15
        ).read().decode("utf-8", errors="replace")
        obj = json.loads(_strip_wrapper(raw))
        node = ((obj.get("data") or {}).get(code) or {}).get("data") or {}
        rows = node.get("data") or []
        if not rows:
            raise ValueError("A股分时返回为空")
        # 开盘前腾讯会返回「上一个交易日」的分时, 必须拦掉, 否则基准价会对不上
        today = datetime.datetime.now(CN).strftime("%Y%m%d")
        if node.get("date") and node["date"] != today:
            raise ValueError(f"今日尚无分时（返回的是 {node['date']}）")

        pts, avgs = [], []
        for r in rows:
            parts = str(r).split()
            if len(parts) < 2:
                continue
            hhmm = parts[0]
            if len(hhmm) != 4:
                continue
            t = f"{hhmm[:2]}:{hhmm[2:]}"
            try:
                p_ = round(float(parts[1]), 3)
            except ValueError:
                continue
            if not ("09:30" <= t <= "11:30" or "13:00" <= t <= "15:00"):
                continue
            pts.append([t, p_])
            # VWAP = 累计成交额 / 累计成交量
            try:
                vol = float(parts[2]); amt = float(parts[3])
                avgs.append(round(amt / vol, 3) if vol > 0 else p_)
            except (ValueError, IndexError):
                avgs.append(p_)

        prev = 0.0
        for k in ("preclose", "pre_close", "yclose"):
            if node.get(k):
                try:
                    prev = float(node[k]); break
                except (TypeError, ValueError):
                    pass
        if not prev:
            try:
                q = _fetch_cn(code)
                prev = q["prev"] if q else 0.0
            except Exception:
                prev = 0.0
        out = {"sym": sym, "kind": "stock", "prev": round(prev, 3),
               "pts": pts, "avg": avgs}

    else:
        url = ("https://web.ifzq.gtimg.cn/appstock/app/usMinute/query"
               f"?_var=min_data_us{sym}&code=us{sym}")
        raw = urllib.request.urlopen(
            urllib.request.Request(url, headers=HEADERS), timeout=15
        ).read().decode("utf-8", errors="replace")
        obj = json.loads(_strip_wrapper(raw))
        node = ((obj.get("data") or {}).get(f"us{sym}") or {}).get("data") or {}
        rows = node.get("data") or []
        if not rows:
            raise ValueError("分时返回为空")

        prev = 0.0
        for k in ("preclose", "pre_close", "yclose"):
            if node.get(k):
                try:
                    prev = float(node[k])
                    break
                except (TypeError, ValueError):
                    pass

        pts = []
        for r in rows:
            parts = str(r).split()
            if len(parts) < 2:
                continue
            hhmm = parts[0]
            if len(hhmm) != 4:
                continue
            try:
                pts.append([f"{hhmm[:2]}:{hhmm[2:]}", round(float(parts[1]), 3)])
            except ValueError:
                continue
        out = {"sym": sym, "kind": "stock", "prev": round(prev, 3),
               "pts": pts, "avg": []}

    _MINLINE_CACHE[sym] = (now, out)
    return out








# ---------------------------------------------------------------- 模拟账本
ACCOUNT_FILE = os.path.join(ROOT, "account.json")
_acc_lock = threading.Lock()
FEE = 0.0002          # 单边成本：佣金万二（含滑点估算）










# ================================================================
# 信号引擎（固化逻辑，不依赖 AI，无人值守）
#
# 逻辑：ETF 相对 COMEX 的【秒级价差】张开买入，收敛卖出
#   价差 = 过去30秒 (ETF涨幅 - COMEX涨幅)  ← 负值=ETF跑输金价
#   入场：价差 <= 均值 - 2.0σ
#   出场：价差 >= 均值 - 0.3σ（收敛）或持满60秒（超时）
#
# 回测依据（2026-11-06 上午 65 分钟秒级数据）：
#   价差回归率 100%，alpha +0.021%/笔，beta -0.004%/笔
#   成本 0.04% → 净 -0.023%/笔（成本过高，靠记录验证）
# ================================================================
SIG_WINDOW = 30        # 价差回看窗口（秒）
SIG_K_ENTRY = 2.0      # 入场：价差 <= mu - K*σ
SIG_K_EXIT = 0.3       # 出场：价差 >= mu - K*σ（视为已收敛）
SIG_MAXHOLD = 60       # 最长持有（秒），到点无条件平仓
SIG_TICK = 0.5         # 采样间隔（秒）
SIG_KEEP = 1800        # tick 保留时长（秒）
SIG_SD_WIN = 1200      # σ 估计窗口（秒）
SIG_MIN_SD_N = 60      # 至少这么多价差点才敢交易
SIG_WARMUP = 300       # 启动预热（秒）
COST_ROUND = 0.04      # 双边成本（佣金+滑点，%）

_sig_lock = threading.Lock()
_sig = {
    "ticks": [],         # [(ts, comex, etf)]
    "spread_hist": [],   # [(ts, spread)] 用于估 mu/sigma
    "pos": None,
    "hist": [],
    "ok": 0,
    "fail": 0,
    "last_ok": 0.0,
    "err": None,
    "day": "",
    "cum": 1.0,
    "base": 10000.0,
    "wins": 0,
    "total": 0,
    "spread": None,
    "mu": 0.0,
    "sd": 0.0,
    "z": None,
    "ready": False,
    "t_start": 0.0,
}




SIG_LOG_DIR = os.path.join(ROOT, "log")
















class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, fmt, *args):
        pass  # 静音访问日志

    def _send(self, code, body, ctype="application/json; charset=utf-8"):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_POST(self):
        path = self.path.split("?")[0]
        if path != "/api/trade":
            self._send(404, '{"err":"not found"}')
            return
        try:
            n = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(n).decode("utf-8") if n else "{}"
            req = json.loads(body or "{}")
            action = (req.get("action") or "").lower()
            price = float(req.get("price") or 0)
            dev = req.get("dev")
            dev = float(dev) if dev is not None else None
            gold = req.get("gold")
            gold = float(gold) if gold else None
            out = do_trade(action, price, dev, gold)
            self._send(200, json.dumps(out, ensure_ascii=False))
        except Exception:
            self._send(500, json.dumps({"ok": False, "err": traceback.format_exc()},
                                       ensure_ascii=False))

    def do_GET(self):
        path = self.path.split("?")[0]

        if path == "/api/quotes":
            try:
                payload = json.dumps(build_payload(), ensure_ascii=False)
                self._send(200, payload)
            except Exception:
                self._send(500, json.dumps({"err": traceback.format_exc()}, ensure_ascii=False))
            return

        if path == "/api/ping":
            self._send(200, json.dumps({"ok": True, "hits": dict(_hits)}).encode())
            return

        if path == "/api/minline":
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            sym = (qs.get("s", ["NQ"])[0] or "NQ").upper()
            try:
                self._send(200, json.dumps(fetch_minline(sym), ensure_ascii=False))
            except Exception as e:
                self._send(200, json.dumps(
                    {"err": f"{type(e).__name__}: {str(e)[:150]}"}, ensure_ascii=False))
            return

        if path == "/api/chart":
            _hits["chart"] = _hits.get("chart", 0) + 1
            # 本服务只管美股，黄金图表已移到 桌面/黄金套利系统
            self._send(404, '{"err":"moved to 黄金套利系统"}')
            return

        if path in ("/trade", "/gold", "/api/account", "/api/signal", "/api/gold"):
            # 黄金专用接口/页面已移走
            self._send(404, '{"err":"moved to 黄金套利系统"}')
            return

        if path in ("/", "/index.html"):
            try:
                with open(INDEX_HTML, "rb") as f:
                    self._send(200, f.read(), "text/html; charset=utf-8")
            except FileNotFoundError:
                self._send(404, "index.html 不存在", "text/plain; charset=utf-8")
            return

        self._send(404, '{"err":"not found"}')


PID_FILE = os.path.join(ROOT, "server.pid")


def port_in_use(port):
    """Windows 的 SO_REUSEADDR 允许两个进程绑同一端口,
    会导致请求被两个实例轮流处理(表现为数据忽新忽旧、已删的接口还在)。
    所以绑定前先探一下端口有没有人监听。"""
    import socket
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(0.4)
    try:
        return s.connect_ex(("127.0.0.1", port)) == 0
    except Exception:
        return False
    finally:
        s.close()


def main():
    global _running
    log(f"===== 启动, 端口 {PORT} =====")

    if port_in_use(PORT):
        log(f"端口 {PORT} 已被占用, 拒绝重复启动")
        print(f"看板已在运行, 直接打开: http://127.0.0.1:{PORT}/")
        return 1

    t = threading.Thread(target=poller, daemon=True)
    t.start()

    # 黄金信号引擎已移走（桌面/黄金套利系统），本服务只跑美股轮询

    try:
        httpd = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    except OSError as e:
        log(f"端口 {PORT} 绑定失败: {e} (可能已有实例在运行)")
        print(f"端口 {PORT} 已被占用, 服务可能已在运行。")
        return 1

    # 记录 PID, 供停止脚本精确结束本进程(避免误杀其他 python 程序)
    try:
        with open(PID_FILE, "w", encoding="utf-8") as f:
            f.write(str(os.getpid()))
    except Exception:
        pass

    print(f"看板已启动: http://127.0.0.1:{PORT}/")
    print("关闭此窗口即停止服务。")

    # 双击 exe 的场景: 自己把浏览器打开
    if getattr(sys, "frozen", False):
        import webbrowser

        def _open():
            try:
                webbrowser.open(f"http://127.0.0.1:{PORT}/")
            except Exception:
                pass

        threading.Timer(1.2, _open).start()
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        _running = False
        httpd.server_close()
        try:
            if os.path.exists(PID_FILE):
                os.remove(PID_FILE)
        except Exception:
            pass
        log("===== 停止 =====")
    return 0


if __name__ == "__main__":
    sys.exit(main())
