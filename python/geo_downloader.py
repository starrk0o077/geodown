#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
GEO 数据集全量下载器（分段并行版）
====================================================================
与原始脚本的核心区别
  * 原脚本：-c 8 表示「8 个文件同时下，每个文件 1 条连接」。
    遇到 GSE62452_RAW.tar 这种 452MB 大文件时，实际只有 1 条连接在跑，
    慢到无法接受（本機实测到 NCBI 单连接仅 10~14 KiB/s）。
  * 本版：-c 8 表示「全局 8 条连接」，并发单位是「段」而不是「文件」。
    一个 452MB 的文件会被切成 8 段、8 条连接同时拉，吃满并发；
    文件小、数量多时才退化成多文件并行。

功能
  - 输入 GSE 编号，递归解析该数据集下所有可下载内容
      matrix/  miniml/  soft/  suppl/
  - 分段并行下载（默认 8 连接，可按需调整）
  - 断点续传：逐段记录进度的 JSON 状态文件 + HTTP Range
  - 无 Range / 小文件 / 单段场景自动降级为单流续传
  - 落盘校验：与 HEAD 得到的精确字节数比对；.gz/.tgz 可选深度校验
    （截断的 gz 只比文件头查不出来，必须读到 EOF）
  - 已完整的文件自动跳过；失败文件可重跑续传

用法示例
  python geo_downloader.py GSE1009 --list
  python3 geo_downloader.py GSE62452 -o ~/geo -y --parts suppl,matrix
  python geo_downloader.py GSE62452 -c 8                 # 8 条连接全力拉
  python geo_downloader.py GSE62452 --force              # 覆盖重下
  python geo_downloader.py GSE62452 --verify off         # 跳过落盘校验
  python geo_downloader.py GSE1009 --backend ftp         # 换 FTP 后端

依赖
  无：仅使用 Python 3 标准库（macOS 下自动加载系统钥匙串根证书）
====================================================================
"""

from __future__ import annotations

import argparse
import ftplib
import gzip
import json
import os
import re
import ssl
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import zlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urljoin, unquote, urlsplit

# --------------------------------------------------------------------------
# 常量
# --------------------------------------------------------------------------
FTP_BASE = "https://ftp.ncbi.nlm.nih.gov/geo/series/"
USER_AGENT = (
    "Mozilla/5.0 (compatible; GEO-Downloader/2.0; "
    "+https://www.ncbi.nlm.nih.gov/geo/)"
)
DEFAULT_PARTS = ("matrix", "miniml", "soft", "suppl")
ALL_PARTS = "all"
SIZE_UNITS = {"": 1, "K": 1024, "M": 1024 ** 2, "G": 1024 ** 3}
DEFAULT_OUTDIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")

# 分段下载相关
CHUNK = 32 << 10          # 单次 read 上限；慢链路上 1MB 的 read 会阻塞上百秒
MIN_SEGMENT = 4 << 20     # 每段至少 4MB，避免小文件被切碎
SAVE_INTERVAL = 1.0       # 段进度落盘间隔（秒）
STATE_VERSION = 2
DEEP_VERIFY_LIMIT = 256 << 20  # auto 模式下超过这个体积就不做深度校验

try:  # Windows 控制台默认 GBK，强制 UTF-8 避免中文/符号乱码
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]
except Exception:
    pass


class RangeUnsupported(Exception):
    """服务器忽略 Range 请求（返回 200 而不是 206）"""


# --------------------------------------------------------------------------
# 小工具函数
# --------------------------------------------------------------------------
def fmt_size(n) -> str:
    try:
        n = float(n)
    except (TypeError, ValueError):
        return "?"
    if n < 0:
        return "?"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{int(n)}B" if unit == "B" else f"{n:.1f}{unit}"
        n /= 1024
    return f"{n:.1f}TB"


def fmt_speed(bps: float) -> str:
    return f"{fmt_size(bps)}/s" if bps > 0 else "-"


def fmt_eta(seconds: float) -> str:
    if seconds is None or seconds <= 0 or seconds == float("inf"):
        return "-"
    seconds = int(seconds)
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m{seconds % 60:02d}s"
    return f"{seconds // 3600}h{(seconds % 3600) // 60:02d}m"


def normalize_gse(text: str) -> str:
    m = re.search(r"(\d+)", str(text).strip().upper())
    if not m:
        raise ValueError(f"无法识别的 GSE 编号：{text!r}")
    return "GSE" + m.group(1)


def series_root_url(gse: str) -> str:
    num = gse[3:]
    prefix = "GSEnnn" if len(num) <= 3 else "GSE" + num[:-3] + "nnn"
    return urljoin(FTP_BASE, f"{prefix}/{gse}/")


def rel_to_local(outdir: str, rel_posix: str) -> str:
    parts = [p for p in rel_posix.split("/") if p not in ("", ".")]
    return os.path.join(outdir, *parts)


def collect_parts(files: list) -> dict:
    """把文件按顶层前缀分组，返回 {prefix: {"count": n, "bytes": total}}"""
    groups = {}
    for rel, _url, size in files:
        prefix = rel.split("/", 1)[0]
        g = groups.setdefault(prefix, {"count": 0, "bytes": 0})
        g["count"] += 1
        g["bytes"] += size or 0
    return groups


# --------------------------------------------------------------------------
# macOS 兼容层：仅标准库，无需 pip install requests
# --------------------------------------------------------------------------
class RequestException(Exception):
    """网络请求失败（兼容原 requests 异常名）"""


class HTTPError(RequestException):
    def __init__(self, status_code: int, url: str, reason: str = "", response=None):
        self.status_code = status_code
        self.response = response
        super().__init__(f"{status_code} Error for url: {url} ({reason})")


class CompatResponse:
    """最小 requests.Response 兼容对象：支持流式读取、文本/字节、上下文管理"""

    def __init__(self, status_code, headers, raw, url, encoding="utf-8"):
        self.status_code = status_code
        self.headers = headers          # email.message.Message，get() 大小写不敏感
        self._raw = raw
        self.url = url
        self.encoding = encoding
        self._content = None

    def raise_for_status(self):
        if self.status_code >= 400:
            raise HTTPError(self.status_code, self.url, response=self)

    def iter_content(self, chunk_size=32768):
        while True:
            buf = self._raw.read(chunk_size)
            if not buf:
                break
            yield buf

    @property
    def content(self):
        if self._content is None:
            self._content = self._raw.read()
        return self._content

    @property
    def text(self):
        enc = self.encoding
        m = re.search(r"charset=([\w-]+)", self.headers.get("Content-Type", ""), re.I)
        if m:
            enc = m.group(1)
        try:
            return self.content.decode(enc, errors="replace")
        except LookupError:
            return self.content.decode("utf-8", errors="replace")

    def close(self):
        self._raw.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False


def mac_ssl_context(insecure: bool = False) -> ssl.SSLContext:
    """构造 macOS 下可用的 TLS 上下文。

    python.org 版 Python 的 OpenSSL 默认不带 CA 根证书，直接访问 https 会报
    CERTIFICATE_VERIFY_FAILED。这里加载 macOS 系统钥匙串中的根证书（以及
    certifi，如已安装），无需运行 Install Certificates.command 或 pip install。
    """
    if insecure:
        ctx = ssl._create_unverified_context()
        print("  [warn] 已关闭 TLS 证书校验（--insecure），存在安全风险！")
        return ctx

    ctx = ssl.create_default_context()
    try:
        import certifi  # type: ignore
        ctx.load_verify_locations(cafile=certifi.where())
    except Exception:
        pass

    if sys.platform == "darwin":
        for keychain in (
            "/System/Library/Keychains/SystemRootCertificates.keychain",
            "/Library/Keychains/System.keychain",
        ):
            if not os.path.exists(keychain):
                continue
            try:
                pem = subprocess.check_output(
                    ["security", "find-certificate", "-a", "-p", keychain],
                    stderr=subprocess.DEVNULL,
                    timeout=20,
                ).decode("ascii", errors="ignore")
                if "BEGIN CERTIFICATE" in pem:
                    ctx.load_verify_locations(cadata=pem)
            except Exception:
                pass
    return ctx


class Session:
    """基于 urllib.request 的轻量 Session，兼容本脚本用到的 requests API"""

    RETRY_STATUS = frozenset((429, 500, 502, 503, 504))
    MAX_RETRIES = 4

    def __init__(self, insecure: bool = False):
        self.headers: dict[str, str] = {}
        self._opener = urllib.request.build_opener(
            urllib.request.HTTPSHandler(context=mac_ssl_context(insecure))
        )

    def mount(self, *args, **kwargs):
        pass  # 标准库 opener 无需挂载适配器，保留以兼容原调用

    def request(self, method, url, headers=None, timeout=30, stream=False,
                allow_redirects=True):
        merged = dict(self.headers)
        if headers:
            merged.update(headers)
        req = urllib.request.Request(url, headers=merged, method=method)
        if isinstance(timeout, (tuple, list)):
            timeout = timeout[1] if len(timeout) > 1 else timeout[0]
        if timeout is not None:
            timeout = float(timeout)

        last_exc = None
        for attempt in range(1, self.MAX_RETRIES + 1):
            try:
                raw = self._opener.open(req, timeout=timeout)
                resp = CompatResponse(raw.status, raw.headers, raw, url)
                if raw.status in self.RETRY_STATUS and attempt < self.MAX_RETRIES:
                    resp.close()
                    last_exc = RequestException(f"HTTP {raw.status}")
                    time.sleep(min(2 ** attempt, 8))
                    continue
                return resp
            except urllib.error.HTTPError as exc:
                resp = CompatResponse(exc.code, exc.headers, exc, url)
                if exc.code in self.RETRY_STATUS and attempt < self.MAX_RETRIES:
                    resp.close()
                    last_exc = RequestException(f"HTTP {exc.code}")
                    time.sleep(min(2 ** attempt, 8))
                    continue
                return resp
            except (urllib.error.URLError, OSError, RequestException) as exc:
                last_exc = exc
                if attempt < self.MAX_RETRIES:
                    time.sleep(min(2 ** attempt, 8))
        raise RequestException(f"请求失败：{url}  ({last_exc})")

    def get(self, url, **kwargs):
        return self.request("GET", url, **kwargs)

    def head(self, url, **kwargs):
        return self.request("HEAD", url, **kwargs)

    def close(self):
        pass


def build_session(insecure: bool = False) -> Session:
    s = Session(insecure=insecure)
    s.headers.update({"User-Agent": USER_AGENT})
    return s


# --------------------------------------------------------------------------
# 目录解析
# --------------------------------------------------------------------------


_PRE_RE = re.compile(r"<pre>(.*?)</pre>", re.I | re.S)
_HREF_RE = re.compile(r'<a href="([^"]+)"', re.I)
_SIZE_RE = re.compile(r"([\d.]+)\s*([KMG]?)\s*$")


def list_dir(session: Session, url: str, timeout: float = 30.0, retries: int = 3):
    """列目录，带重试：NCBI 偶发返回空页/瞬断，一次空结果不能直接当『没有文件』。"""
    last = None
    for attempt in range(1, retries + 1):
        try:
            with session.get(url, timeout=timeout) as resp:
                resp.raise_for_status()
                html = resp.text

            m = _PRE_RE.search(html)
            body = m.group(1) if m else html

            items = []
            for line in body.splitlines():
                hm = _HREF_RE.search(line)
                if not hm:
                    continue
                href = hm.group(1)
                if (
                    href.startswith("/")
                    or href.startswith("http")
                    or href.startswith("../")
                    or href.startswith("?")
                    or href.startswith("#")
                ):
                    continue
                name = unquote(href).rstrip("/")
                if not name:
                    continue
                is_dir = href.endswith("/")

                size = 0
                if not is_dir:
                    sm = _SIZE_RE.search(line.rstrip())
                    if sm:
                        try:
                            size = int(float(sm.group(1)) * SIZE_UNITS.get(sm.group(2), 1))
                        except ValueError:
                            size = 0
                items.append((name, urljoin(url, href), is_dir, size))
            if items:
                return items
            last = RuntimeError("目录页解析为空（可能是瞬断）")
        except Exception as exc:  # noqa: BLE001
            last = exc
        if attempt < retries:
            time.sleep(1.5 * attempt)
    raise last if isinstance(last, Exception) else RuntimeError(str(last))


def walk_dataset(session, root_url, parts, timeout=30.0):
    files = []
    stack = [(root_url, "")]
    seen = set()

    while stack:
        url, rel = stack.pop()
        if url in seen:
            continue
        seen.add(url)
        try:
            items = list_dir(session, url, timeout=timeout)
        except Exception as exc:
            print(f"  [warn] 无法列出目录：{url}  ({exc})")
            continue

        for name, full, is_dir, size in items:
            child_rel = f"{rel}/{name}" if rel else name
            if is_dir:
                top = child_rel.split("/", 1)[0]
                if parts is not None and top not in parts:
                    continue
                stack.append((full, child_rel))
            else:
                files.append((child_rel, full, size))

    files.sort(key=lambda x: x[0])
    return files


# --------------------------------------------------------------------------
# 远端探测（精确体积 / 是否支持 Range）
# --------------------------------------------------------------------------
def probe(session: Session, url: str, timeout=30.0):
    """返回 (size, etag, supports_range)。size 可能为 None。"""
    size = etag = None
    ranges = False
    try:
        r = session.head(url, timeout=timeout, allow_redirects=True)
        if r.status_code < 400:
            cl = r.headers.get("Content-Length")
            size = int(cl) if cl and cl.isdigit() else None
            etag = r.headers.get("ETag")
            ranges = "bytes" in (r.headers.get("Accept-Ranges") or "").lower()
        r.close()
    except Exception:
        pass

    if size is None:
        # HEAD 不靠谱时用 Range: bytes=0-0 的 GET 探一下
        try:
            with session.get(
                url, headers={"Range": "bytes=0-0"}, stream=True, timeout=timeout
            ) as r:
                cr = r.headers.get("Content-Range")
                if cr and "/" in cr:
                    total = cr.split("/")[-1]
                    if total.isdigit():
                        size = int(total)
                    ranges = True
                elif r.status_code == 200:
                    cl = r.headers.get("Content-Length")
                    size = int(cl) if cl and cl.isdigit() else None
                etag = etag or r.headers.get("ETag")
        except Exception:
            pass
    return size, etag, ranges


# --------------------------------------------------------------------------
# 连接分配：并发单位是「段」，不是「文件」
# --------------------------------------------------------------------------
def split_range(size: int, count: int) -> list[list]:
    count = max(1, min(count, size))
    step = size // count
    out = []
    pos = 0
    for i in range(count):
        end = size - 1 if i == count - 1 else pos + step - 1
        out.append([pos, end, 0])  # [start, end, done]
        pos = end + 1
    return out


# --------------------------------------------------------------------------
# 状态文件（逐段进度）
# --------------------------------------------------------------------------
class Counters:
    def __init__(self, total_files: int, total_bytes: int):
        self.total_files = total_files
        self.total_bytes = total_bytes
        self.bytes = 0          # 只累计「本次新取」的字节，用于真实速度
        self.prior_bytes = 0    # 落盘已有的字节（跳过的整文件 / 续传前已完成的段）
        self.files_done = 0
        self.lock = threading.Lock()

    @property
    def done_bytes(self) -> int:
        """进度口径：已到手的总字节 = 新取 + 原本就在盘上的。"""
        return self.bytes + self.prior_bytes


class SegState:
    """一个文件的分段下载状态，落盘为 <dest>.part.json"""

    def __init__(self, path: str, url: str, size: int, etag, segs):
        self.path = path
        self.url = url
        self.size = size
        self.etag = etag
        self.segs = segs
        self.lock = threading.Lock()
        self.last_save = 0.0

    @property
    def done(self) -> int:
        return sum(s[2] for s in self.segs)

    def save(self, force=False):
        now = time.time()
        if not force and now - self.last_save < SAVE_INTERVAL:
            return
        with self.lock:
            self.last_save = now
            payload = {
                "v": STATE_VERSION,
                "url": self.url,
                "size": self.size,
                "etag": self.etag,
                "segs": self.segs,
            }
            tmp = self.path + ".tmp"
            try:
                with open(tmp, "w", encoding="utf-8") as fh:
                    json.dump(payload, fh)
                os.replace(tmp, self.path)
            except Exception:
                pass

    @classmethod
    def load(cls, path: str, url: str, size: int, etag):
        """状态文件有效（同源、同体积）才复用，否则返回 None"""
        if not os.path.exists(path):
            return None
        try:
            with open(path, encoding="utf-8") as fh:
                d = json.load(fh)
            if d.get("v") != STATE_VERSION or d.get("url") != url:
                return None
            if size and d.get("size") != size:
                return None
            return cls(path, url, d.get("size") or size, d.get("etag"), d.get("segs"))
        except Exception:
            return None


def preallocate(path: str, size: int):
    if os.path.exists(path) and os.path.getsize(path) == size:
        return
    with open(path, "wb") as fh:
        if size > 0:
            fh.truncate(size)


# --------------------------------------------------------------------------
# 分段下载
# --------------------------------------------------------------------------
def fetch_segment(
    session, url, part: str, idx: int, state: SegState, counters: Counters,
    timeout=(20, 120), chunk=CHUNK,
):
    start, end, done = state.segs[idx]
    pos = start + done
    if pos > end:
        return True

    headers = {"Range": f"bytes={pos}-{end}"}
    with session.get(url, headers=headers, stream=True, timeout=timeout) as resp:
        if resp.status_code == 200:
            raise RangeUnsupported("服务器忽略 Range（返回 200）")
        resp.raise_for_status()
        with open(part, "r+b") as fh:
            fh.seek(pos)
            for buf in resp.iter_content(chunk):
                if not buf:
                    continue
                fh.write(buf)
                pos += len(buf)
                state.segs[idx][2] = pos - start
                with counters.lock:
                    counters.bytes += len(buf)
                state.save()
    state.save(force=True)
    return True


def download_segmented(
    session, url, dest, size, etag, counters: Counters,
    seg_count=8, retries=3, timeout=(20, 120), min_segment=MIN_SEGMENT,
):
    """多段并行 + 逐段续传。返回 (status, dest, info)"""
    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    part = dest + ".part"
    state_path = part + ".json"

    nseg = max(1, min(seg_count, max(1, size // min_segment)))
    state = SegState.load(state_path, url, size, etag)
    if state is None:
        state = SegState(state_path, url, size, etag, split_range(size, nseg))
        if os.path.exists(part) and os.path.getsize(part) != size:
            os.remove(part)  # 旧 .part 体积对不上，作废重来
    elif len(state.segs) != nseg:
        # 段数变了（连接数调整），把已有进度折算到新分段——保守起见从头
        state = SegState(state_path, url, size, etag, split_range(size, nseg))
        if os.path.exists(part):
            os.remove(part)

    preallocate(part, size)
    state.save(force=True)
    if state.done > 0:
        # 断点续传：上一轮已完成的段计入进度基线，否则百分比永远到不了 100%
        with counters.lock:
            counters.prior_bytes += state.done

    remaining = [i for i, s in enumerate(state.segs) if s[2] < s[1] - s[0] + 1]
    last_err = None

    with ThreadPoolExecutor(max_workers=max(1, len(remaining))) as pool:
        futs = {}
        for i in remaining:
            futs[pool.submit(
                _seg_worker, session, url, part, i, state, counters,
                retries, timeout, CHUNK,
            )] = i
        for fut in as_completed(futs):
            i = futs[fut]
            try:
                fut.result()
            except RangeUnsupported as exc:
                # 该服务器不支持分段：回退单流
                return ("fallback", dest, str(exc))
            except Exception as exc:
                last_err = exc

    if state.done < size:
        return ("fail", dest, repr(last_err))

    os.replace(part, dest)
    try:
        os.remove(state_path)
    except OSError:
        pass
    with counters.lock:
        counters.files_done += 1
    return ("ok", dest, size)


def _seg_worker(session, url, part, idx, state, counters, retries, timeout, chunk):
    last = None
    for attempt in range(1, retries + 1):
        try:
            return fetch_segment(
                session, url, part, idx, state, counters, timeout, chunk
            )
        except RangeUnsupported:
            raise
        except Exception as exc:
            last = exc
            if attempt < retries:
                time.sleep(min(2 ** attempt, 10))
    raise last if last is not None else RuntimeError("分段下载失败（未知原因）")


def download_stream(
    session, url, dest, counters: Counters, retries=3, timeout=(20, 120),
    chunk=CHUNK, force=False, expected=None,
):
    """单流下载（小文件 / 不支持 Range 时的降级路径），带续传。"""
    if not force and os.path.exists(dest) and os.path.getsize(dest) > 0:
        if expected is None or os.path.getsize(dest) == expected:
            size = os.path.getsize(dest)
            with counters.lock:
                counters.files_done += 1
                counters.prior_bytes += size
            return ("skip", dest, size)

    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    tmp = dest + ".part"
    last_err = None

    base_pos = os.path.getsize(tmp) if os.path.exists(tmp) else 0
    if base_pos > 0:
        with counters.lock:
            counters.prior_bytes += base_pos   # 续传基线只记一次，防进度条卡住

    for attempt in range(1, retries + 1):
        try:
            pos = os.path.getsize(tmp) if os.path.exists(tmp) else 0
            headers = {"Range": f"bytes={pos}-"} if pos > 0 else {}
            with session.get(
                url, headers=headers, stream=True, timeout=timeout
            ) as resp:
                if pos > 0 and resp.status_code == 206:
                    mode = "ab"
                else:
                    mode = "wb"
                    pos = 0
                resp.raise_for_status()
                with open(tmp, mode) as fh:
                    for buf in resp.iter_content(chunk):
                        if not buf:
                            continue
                        fh.write(buf)
                        with counters.lock:
                            counters.bytes += len(buf)

            got = os.path.getsize(tmp)
            if expected and got != expected:
                raise IOError(f"体积不符：本地 {got} != 远端 {expected}")
            os.replace(tmp, dest)
            size = os.path.getsize(dest)
            with counters.lock:
                counters.files_done += 1
            return ("ok", dest, size)
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            if attempt < retries:
                time.sleep(min(2 ** attempt, 10))
    return ("fail", dest, repr(last_err))


# --------------------------------------------------------------------------
# 落盘校验
# --------------------------------------------------------------------------
def _stream_gzip_ok(path: str) -> tuple[bool, str]:
    try:
        n = 0
        with gzip.open(path, "rb") as fh:
            while True:
                buf = fh.read(1 << 20)
                if not buf:
                    break
                n += len(buf)
        return True, f"gzip 完整（解压 {fmt_size(n)}）"
    except (OSError, EOFError, zlib.error) as exc:
        return False, f"gzip 损坏：{exc}"


def verify_file(path: str, expected: int | None, mode: str = "auto"):
    if mode == "off":
        return True, "已跳过校验"
    size = os.path.getsize(path)
    if expected and size != expected:
        return False, f"体积不符：本地 {size:,}B != 远端 {expected:,}B"
    if mode == "size":
        return True, f"体积一致 {fmt_size(size)}"
    low = path.lower()
    if low.endswith((".gz", ".tgz")):
        if mode == "deep" or size <= DEEP_VERIFY_LIMIT:
            return _stream_gzip_ok(path)
        return True, f"体积一致 {fmt_size(size)}（过大，未做深度校验）"
    return True, f"体积一致 {fmt_size(size)}"


# --------------------------------------------------------------------------
# FTP / Aspera 后端（仍是每文件一连接；分段只对 https 生效）
# --------------------------------------------------------------------------
def download_ftp(
    host, remote_path, dest, counters: Counters, retries=3, port=21,
    chunk_size=1 << 16, force=False, timeout=30.0,
):
    if not force and os.path.exists(dest) and os.path.getsize(dest) > 0:
        size = os.path.getsize(dest)
        with counters.lock:
            counters.files_done += 1
        return ("skip", dest, size)

    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    tmp = dest + ".part"
    last_err = None
    for attempt in range(1, retries + 1):
        conn = None
        try:
            pos = os.path.getsize(tmp) if os.path.exists(tmp) else 0
            conn = ftplib.FTP()
            conn.connect(host, port, timeout=timeout)
            conn.login("anonymous", "anonymous@geo.user")
            conn.voidcmd("TYPE I")
            if pos > 0:
                try:
                    conn.voidcmd(f"REST {pos}")
                except ftplib.error_perm:
                    pos = 0
            with open(tmp, "ab" if pos > 0 else "wb") as fh:
                def _cb(buf):
                    fh.write(buf)
                    with counters.lock:
                        counters.bytes += len(buf)
                conn.retrbinary(f"RETR {remote_path}", _cb, blocksize=chunk_size)
            conn.quit()
            os.replace(tmp, dest)
            with counters.lock:
                counters.files_done += 1
            return ("ok", dest, os.path.getsize(dest))
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            if conn is not None:
                try:
                    conn.quit()
                except Exception:
                    pass
            if attempt < retries:
                time.sleep(min(2 ** attempt, 10))
    return ("fail", dest, repr(last_err))


ASPERA_KEY_URL = "http://ftp.ncbi.nlm.nih.gov/entrez/entrezdirect/asperaweb_id_dsa.openssh"


def ensure_ascp_key(explicit):
    candidates = []
    if explicit:
        candidates.append(explicit)
    home = os.path.expanduser("~")
    candidates += [
        os.path.join(home, ".aspera", "asperaweb_id_dsa.openssh"),
        os.path.join(home, ".ssh", "asperaweb_id_dsa.openssh"),
        "/opt/aspera/connect/etc/asperaweb_id_dsa.openssh",
    ]
    for c in candidates:
        if c and os.path.exists(c):
            return c
    cache = os.path.join(home, ".cache", "geo_downloader")
    os.makedirs(cache, exist_ok=True)
    key_path = os.path.join(cache, "asperaweb_id_dsa.openssh")
    if os.path.exists(key_path):
        return key_path
    print("  [info] 未找到 Aspera 密钥，正在从 NCBI 下载 ...")
    with build_session().get(ASPERA_KEY_URL, timeout=30) as resp:
        resp.raise_for_status()
        with open(key_path, "wb") as fh:
            fh.write(resp.content)
    return key_path


def download_ascp(
    remote_path, dest, counters: Counters, ascp_bin, key, retries=3, force=False,
):
    if not force and os.path.exists(dest) and os.path.getsize(dest) > 0:
        size = os.path.getsize(dest)
        with counters.lock:
            counters.files_done += 1
        return ("skip", dest, size)

    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    src = f"anonftp@ftp.ncbi.nlm.nih.gov:{remote_path}"
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            cmd = [ascp_bin, "-i", key, "-k", "1", "-T", "-l", "300m", src, dest]
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
            if r.returncode != 0:
                msg = r.stderr.strip().splitlines()[-1] if r.stderr.strip() else f"ascp rc={r.returncode}"
                raise RuntimeError(msg)
            size = os.path.getsize(dest)
            with counters.lock:
                counters.files_done += 1
                counters.bytes += size
            return ("ok", dest, size)
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            if attempt < retries:
                time.sleep(min(2 ** attempt, 10))
    return ("fail", dest, repr(last_err))


# --------------------------------------------------------------------------
# 进度显示
# --------------------------------------------------------------------------
def progress_printer(counters: Counters, stop_event: threading.Event,
                     interval=0.4, line_mode=False):
    t0 = time.time()
    last_bytes = 0      # 速度口径：只看「新取」字节的增量
    last_t = t0
    speed = 0.0
    while not stop_event.is_set():
        with counters.lock:
            done, b = counters.files_done, counters.done_bytes
            new_bytes = counters.bytes
        now = time.time()
        dt = now - last_t
        if dt >= min(0.5, interval) and new_bytes > last_bytes:
            speed = (new_bytes - last_bytes) / dt if dt > 0 else 0.0
            last_bytes, last_t = new_bytes, now
        elif dt >= 3.0:
            speed = 0.0
            last_bytes, last_t = new_bytes, now

        pct = (b / counters.total_bytes * 100) if counters.total_bytes else 0.0
        eta = (counters.total_bytes - b) / speed if speed > 0 and counters.total_bytes else None
        bar_len = 28
        filled = int(bar_len * pct / 100) if counters.total_bytes else 0
        bar = "█" * filled + "░" * (bar_len - filled)

        line = (f"  [{bar}] {pct:5.1f}%  "
                f"{done}/{counters.total_files} files  "
                f"{fmt_size(b)}/{fmt_size(counters.total_bytes)}  "
                f"{fmt_speed(speed)}  ETA {fmt_eta(eta)}")
        if line_mode:
            print(line, flush=True)
        else:
            sys.stdout.write("\r" + line + "   ")
            sys.stdout.flush()
        stop_event.wait(interval)
    if not line_mode:
        sys.stdout.write("\r" + " " * 100 + "\r")
        sys.stdout.flush()


def progress_reporter(counters: Counters, stop_event: threading.Event, interval=1.0):
    """--no-progress 模式下输出机器可读进度，每秒一行。
    格式: [PROGRESS] <done_bytes> <done_files>
    done_bytes = 新取字节 + 落盘已有字节（跳过/续传基线），即进度口径的总到手字节。
    """
    while not stop_event.is_set():
        with counters.lock:
            b = counters.done_bytes
            done = counters.files_done
        print(f"[PROGRESS] {b} {done}", flush=True)
        stop_event.wait(interval)


# --------------------------------------------------------------------------
# 主流程
# --------------------------------------------------------------------------
def parse_args(argv=None):
    p = argparse.ArgumentParser(
        description="GEO 数据集全量下载器（分段并行版）",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "示例:\n"
            "  python geo_downloader.py GSE1009 --list\n"
            "  python geo_downloader.py GSE62452 -c 8 -y\n"
            "  python geo_downloader.py GSE62452 --parts suppl,matrix\n"
        ),
    )
    p.add_argument("gse", help="GSE 编号，例如 GSE1009（也接受纯数字 1009）")
    p.add_argument(
        "-o", "--outdir", default=DEFAULT_OUTDIR,
        help="输出根目录（默认 <脚本目录>/data）",
    )
    p.add_argument(
        "-f", "--files", type=int, default=2,
        help="同时下载几个文件（默认 2）",
    )
    p.add_argument(
        "-s", "--segments", type=int, default=2,
        help="每个文件开几条连接（分段数，默认 2）。总连接数 = files × segments",
    )
    p.add_argument(
        "-c", "--connections", type=int, default=0,
        help="总连接数快捷方式：0=取 files×segments；指定则反推每段连接数 "
             "（segments = connections // files）",
    )
    p.add_argument(
        "--min-segment", type=float, default=float(MIN_SEGMENT >> 20),
        help="单段最小体积 MB（默认 4）；文件小于它就不切段",
    )
    p.add_argument("--parts", default=ALL_PARTS, help="要下载的子目录：matrix,miniml,soft,suppl（默认全下）")
    p.add_argument("--list", action="store_true", help="只列出文件清单，不下载")
    p.add_argument("-y", "--yes", action="store_true", help="跳过下载前确认")
    p.add_argument("--force", action="store_true", help="覆盖已存在的文件（默认跳过）")
    p.add_argument("--retries", type=int, default=3, help="单段/单文件失败重试次数（默认 3）")
    p.add_argument("--timeout", type=float, default=30.0, help="连接/目录列表超时秒数（默认 30）")
    p.add_argument(
        "--verify", choices=["auto", "deep", "size", "off"], default="auto",
        help="落盘校验：auto=比体积+小 gz 深校验；deep=一律深校验；size=只比体积；off=不校验",
    )
    p.add_argument(
        "--backend", choices=["https", "ftp", "ascp"], default="https",
        help="https(默认,支持分段) | ftp(匿名,每文件一连接) | ascp(需装 ascp)",
    )
    p.add_argument("--ftp-host", default="ftp.ncbi.nlm.nih.gov", help="FTP 后端主机")
    p.add_argument("--ascp-bin", default="ascp", help="ascp 可执行文件路径")
    p.add_argument("--ascp-key", default=None, help="Aspera 私钥路径")
    p.add_argument("--no-progress", action="store_true", help="关闭内置进度条（供外部脚本接管）")
    p.add_argument("--insecure", action="store_true",
                   help="跳过 TLS 证书校验（仅当系统钥匙串证书仍验证失败时作最后手段）")
    p.add_argument(
        "--progress-mode", choices=["auto", "bar", "line", "off"], default="auto",
        help="进度显示：auto=终端单行刷新/非终端按间隔每行一条（默认）, "
             "bar=始终单行刷新, line=按间隔每行一条, off=输出 [PROGRESS] 机器可读行",
    )
    p.add_argument(
        "--progress-interval", type=float, default=None,
        help="进度刷新间隔秒（bar 默认 0.4，line 默认 10，off 默认 1）",
    )
    return p.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)

    try:
        gse = normalize_gse(args.gse)
    except ValueError as exc:
        print(f"[错误] {exc}")
        return 2

    if args.parts.strip().lower() in ("", ALL_PARTS, "*"):
        parts = None
    else:
        parts = {x.strip().lower() for x in args.parts.split(",") if x.strip()}

    root_url = series_root_url(gse)
    outdir = os.path.join(args.outdir, gse)

    # 连接数换算必须在横幅之前，否则横幅显示的是没换算过的旧值（-c 8 显示成 4）
    args.files = max(1, args.files)
    if args.connections and args.connections > 0:
        args.segments = max(1, args.connections // args.files)
    args.segments = max(1, args.segments)
    min_segment = max(1, int(args.min_segment * 1048576))

    print("=" * 68)
    print(f"  GEO 数据集下载器（分段并行版）")
    print(f"  数据集   : {gse}")
    print(f"  源       : {root_url}")
    print(f"  保存到   : {os.path.abspath(outdir)}")
    print(f"  并发     : {args.files} 文件 × {args.segments} 段"
          f" = {args.files * args.segments} 连接")
    print(f"  后端     : {args.backend}")
    print(f"  子目录   : {'全部' if parts is None else ', '.join(sorted(parts))}")
    print("=" * 68)

    session = build_session(insecure=args.insecure)

    # 1) 枚举所有文件
    print("\n[1/4] 正在扫描目录 ...")
    try:
        files = walk_dataset(session, root_url, parts, timeout=args.timeout)
    except HTTPError as exc:
        print(f"[错误] 无法访问 {root_url}（{exc}）。请确认 GSE 编号是否正确。")
        return 1
    except RequestException as exc:
        print(f"[错误] 网络请求失败：{exc}")
        return 1

    if not files:
        print("[提示] 没有扫描到任何可下载文件。请检查 GSE 编号，或换用 --parts all。")
        return 1

    # 2) 探测精确体积（目录页里的 14.0MB 是四舍五入的，不能用来校验）
    print("\n[2/4] 正在探测远端文件体积 ...")
    probe_cache = {}
    exact = []
    rough_map = {}
    for rel, url, rough in files:
        size, etag, ranges = probe(session, url, timeout=args.timeout)
        if size is None:
            # 探测失败：体积未知。绝不能拿目录页估值冒充精确值，
            # 否则落盘校验必报「体积不符」把好文件判死；未知体积不走分段。
            print(f"  [warn] 无法探测精确体积：{rel}（按估值 {fmt_size(rough)} 展示，"
                  f"跳过体积校验与分段）")
        rough_map[url] = rough
        probe_cache[url] = (size, etag, ranges)
        exact.append((rel, url, size))

    total_bytes = sum(sz or 0 for _, _, sz in exact)

    # 3) 列清单
    print(f"\n[3/4] 共发现 {len(exact)} 个文件，合计约 {fmt_size(total_bytes)}")
    width = max(len(r) for r, _, _ in exact)
    for rel, url, sz in exact:
        _, _, ranges = probe_cache[url]
        shown = sz if sz is not None else rough_map.get(url, 0)
        flag = "分段" if ranges and sz and sz >= int(args.min_segment * 1048576) else "单流"
        mark = "" if sz is not None else "~"
        print(f"    {rel:<{width}}   {mark}{fmt_size(shown):>9}   {flag}")

    # --- 分组汇总 ---
    groups = collect_parts(exact)
    part_names = sorted(groups.keys())   # 稳定顺序
    if args.no_progress:
        print("[PARTS] " + "|".join(
            f"{n}:{groups[n]['count']}:{groups[n]['bytes']}" for n in part_names
        ))

    # --- 交互式选择数据类型 ---
    # 触发条件：stdin 是 tty（未被重定向）、parts 未显式指定、非 --list、非 -y
    interactive_parts = (
        parts is None
        and sys.stdin.isatty()
        and not args.list
        and not args.yes
        and len(part_names) > 1
    )

    if interactive_parts:
        print()
        print("=" * 40)
        print("  选择要下载的数据类型（可多选，逗号分隔）")
        print("=" * 40)
        print("  0) 全部（默认）")
        for i, name in enumerate(part_names, 1):
            g = groups[name]
            print(f"  {i}) {name:<8}  {g['count']} 文件  {fmt_size(g['bytes'])}")
        print()
        try:
            raw = input("请输入编号（例: 1,3  或直接回车=全部）: ").strip()
        except EOFError:
            raw = ""

        if raw == "" or raw == "0":
            parts = None   # 全下
        else:
            chosen = set()
            for tok in raw.split(","):
                tok = tok.strip()
                if tok.isdigit():
                    idx = int(tok) - 1
                    if 0 <= idx < len(part_names):
                        chosen.add(part_names[idx])
            if not chosen:
                print("[warn] 没有匹配到任何编号，将下载全部。")
                parts = None
            else:
                parts = chosen
                print(f"  -> 已选择: {', '.join(sorted(parts))}")

        # 根据选择重新过滤 exact / probe_cache
        if parts is not None:
            new_exact = [(r, u, s) for (r, u, s) in exact
                         if r.split("/", 1)[0] in parts]
            if not new_exact:
                print("[错误] 你的选择过滤后没有文件可下载。")
                return 1
            # probe_cache 包含所有 URL，exact 过滤就够了
            exact = new_exact
            total_bytes = sum(sz for _, _, sz in exact)

        # 重新输出机器可读元数据（因为 exact 可能变了）
        if args.no_progress:
            # 先覆盖写，保证外部脚本读取到最后一组最新元数据
            print(f"[TOTAL_BYTES] {total_bytes}")
            print(f"[TOTAL_FILES] {len(exact)}")
            groups = collect_parts(exact)
            part_names = sorted(groups.keys())
            print("[PARTS] " + "|".join(
                f"{n}:{groups[n]['count']}:{groups[n]['bytes']}" for n in part_names
            ))

    if args.no_progress and not interactive_parts:
        # 非交互场景：正常输出一次即可
        print(f"[TOTAL_BYTES] {total_bytes}")
        print(f"[TOTAL_FILES] {len(exact)}")

    if args.list:
        print("\n（--list 模式：仅列清单，未下载任何文件）")
        return 0

    if not args.yes and not interactive_parts:
        try:
            ans = input(f"\n开始下载 {len(exact)} 个文件（约 {fmt_size(total_bytes)}）? [y/N] ").strip().lower()
        except EOFError:
            ans = "n"
        if ans not in ("y", "yes"):
            print("已取消。")
            return 0
    elif interactive_parts and not args.yes:
        # 交互模式下，用户已经做了 parts 选择，再确认一次总大小
        try:
            ans = input(f"\n确认下载 {len(exact)} 个文件（约 {fmt_size(total_bytes)}）? [y/N] ").strip().lower()
        except EOFError:
            ans = "n"
        if ans not in ("y", "yes"):
            print("已取消。")
            return 0

    # 4) 下载
    counters = Counters(total_files=len(exact), total_bytes=total_bytes)
    stop_event = threading.Event()
    if args.no_progress:
        progress_mode = "off"
    elif args.progress_mode == "auto":
        progress_mode = "bar" if sys.stdout.isatty() else "line"
    else:
        progress_mode = args.progress_mode
    if args.progress_interval is None:
        interval = {"bar": 0.4, "line": 10.0, "off": 1.0}[progress_mode]
    else:
        interval = max(0.1, args.progress_interval)

    reporter = None
    printer = None
    if progress_mode == "off":
        reporter = threading.Thread(target=progress_reporter,
                                    args=(counters, stop_event, interval), daemon=True)
        reporter.start()
    else:
        printer = threading.Thread(
            target=progress_printer,
            args=(counters, stop_event, interval, progress_mode == "line"),
            daemon=True,
        )
        printer.start()

    print(f"\n[4/4] 开始下载（{args.files} 文件 × {args.segments} 段 "
          f"= {args.files * args.segments} 连接）...\n")
    ok = skipped = failed = 0
    failures = []
    t_start = time.time()

    try:
        with ThreadPoolExecutor(max_workers=args.files) as pool:
            if args.backend == "ftp":
                futs = {}
                for rel, url, sz in exact:
                    path = "/" + urlsplit(url).path.lstrip("/")
                    futs[pool.submit(
                        download_ftp, args.ftp_host, path,
                        rel_to_local(outdir, rel), counters, args.retries,
                        21, 1 << 16, args.force, args.timeout,
                    )] = (rel, url)
            elif args.backend == "ascp":
                ascp_key = ensure_ascp_key(args.ascp_key)
                futs = {}
                for rel, url, sz in exact:
                    futs[pool.submit(
                        download_ascp, urlsplit(url).path,
                        rel_to_local(outdir, rel), counters, args.ascp_bin,
                        ascp_key, args.retries, args.force,
                    )] = (rel, url)
            else:
                futs = {}
                for rel, url, sz in exact:
                    futs[pool.submit(
                        _download_one_https, session, url,
                        rel_to_local(outdir, rel), sz, probe_cache[url],
                        counters, args, min_segment,
                    )] = (rel, url)

            for fut in as_completed(futs):
                rel, url = futs[fut]
                try:
                    status, dest, info = fut.result()
                except Exception as exc:  # noqa: BLE001
                    status, dest, info = "fail", rel, repr(exc)

                if status == "skip":
                    skipped += 1
                elif status == "ok":
                    ok += 1
                else:
                    failed += 1
                    failures.append((rel, info))
                    print(f"  [FAIL] {rel}  ({info})")
    except KeyboardInterrupt:
        print("\n[中断] 收到 Ctrl+C，正在停止 ...（.part 与 .part.json 保留，下次自动续传）")
        stop_event.set()
        return 130
    finally:
        stop_event.set()
        if reporter is not None:
            reporter.join(timeout=2)
        if printer is not None:
            printer.join(timeout=2)

    elapsed = time.time() - t_start
    print(f"\n完成：新下载 {ok} 个，跳过已存在 {skipped} 个，失败 {failed} 个。")
    if elapsed > 0 and counters.bytes:
        print(f"实际新取 {fmt_size(counters.bytes)}，耗时 {fmt_eta(elapsed)}，"
              f"均速 {fmt_speed(counters.bytes / elapsed)}")
    print(f"保存位置：{os.path.abspath(outdir)}")
    if failures:
        print("\n失败清单（重跑自动续传）：")
        for rel, info in failures:
            print(f"  - {rel}: {info}")
        return 1
    return 0


def _download_one_https(session, url, dest, size, info, counters, args, min_segment):
    """单个文件的 https 下载调度：能分段就分段，否则降级单流。"""
    size_exact, etag, ranges = info

    # 已完成且校验通过 -> 跳过
    if not args.force and os.path.exists(dest):
        v_ok, _ = verify_file(dest, size_exact, args.verify)
        if v_ok:
            with counters.lock:
                counters.files_done += 1
                counters.prior_bytes += os.path.getsize(dest)
            return ("skip", dest, os.path.getsize(dest))

    want_seg = (
        ranges
        and size_exact
        and size_exact >= min_segment
        and args.segments > 1
    )

    if want_seg:
        status, d, info2 = download_segmented(
            session, url, dest, size_exact, etag, counters,
            seg_count=args.segments, retries=args.retries,
            timeout=(20, 120), min_segment=min_segment,
        )
        if status == "fallback":
            status, d, info2 = download_stream(
                session, url, dest, counters, args.retries, (20, 120),
                CHUNK, True, size_exact,
            )
    else:
        status, d, info2 = download_stream(
            session, url, dest, counters, args.retries, (20, 120),
            CHUNK, args.force, size_exact,
        )

    if status in ("ok", "skip"):
        v_ok, v_msg = verify_file(dest, size_exact, args.verify)
        if not v_ok:
            print(f"  [FAIL-verify] {os.path.basename(dest)}: {v_msg}")
            return ("fail", dest, v_msg)
        fname = os.path.basename(dest)
        fsize = os.path.getsize(dest)
        if status == "ok":
            print(f"  [OK] {fname}  {fmt_size(fsize)}  {v_msg}")
        print(f"[FILE_DONE] {fname} {fsize}")
        return (status, dest, info2)
    return (status, d, info2)


if __name__ == "__main__":
    sys.exit(main())
