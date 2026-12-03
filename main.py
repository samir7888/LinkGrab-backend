"""Linkgrab API: detects the platform, lists qualities, and STREAMS the file
straight to the user's browser. Nothing is ever written to disk."""
import asyncio, io, ipaddress, logging, os, random, re, shutil, socket, subprocess, tempfile, time
from collections import defaultdict, deque
from typing import Callable, TypeVar
from urllib.parse import quote, urlparse, urlunparse

import httpx
import yt_dlp
from fastapi import BackgroundTasks, FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

ORIGINS = [o.strip() for o in os.getenv("ALLOWED_ORIGINS", "http://localhost:3000").split(",")]
LOCALHOST_ORIGIN = r"^https?://(localhost|127\.0\.0\.1)(:\d+)?$"
PROXY_URL = os.getenv("PROXY_URL") or os.getenv("YTDLP_PROXY") or None
PROXY_LIST = [p.strip() for p in os.getenv("PROXY_LIST", "").split(",") if p.strip()]
COOKIES = os.getenv("YTDLP_COOKIES_FILE") or None
MAX_STREAMS = int(os.getenv("MAX_CONCURRENT_DOWNLOADS", "6"))
RATE_INFO = int(os.getenv("RATE_LIMIT_INFO_PER_MIN", "20"))
RATE_DL = int(os.getenv("RATE_LIMIT_DL_PER_MIN", "8"))
CHUNK = 256 * 1024
MAX_PROXY_ATTEMPTS = 3
TMP_DIR = "/tmp" if os.path.isdir("/tmp") else tempfile.gettempdir()
T = TypeVar("T")

app = FastAPI(title="Linkgrab API", docs_url=None, redoc_url=None)
app.add_middleware(CORSMiddleware, allow_origins=ORIGINS, allow_methods=["GET", "POST"],
                   allow_origin_regex=LOCALHOST_ORIGIN, allow_headers=["*"],
                   expose_headers=["Content-Disposition"])
slots = asyncio.Semaphore(MAX_STREAMS)
hits: dict = defaultdict(deque)
logger = logging.getLogger(__name__)


def limit(request: Request, bucket: str, per_min: int):
    # Behind a reverse proxy, make sure it sets X-Forwarded-For and strips client-supplied values.
    ip = (request.headers.get("x-forwarded-for") or request.client.host).split(",")[0].strip()
    now, q = time.time(), hits[(bucket, ip)]
    while q and now - q[0] > 60:
        q.popleft()
    if len(q) >= per_min:
        raise HTTPException(429, "Too many requests. Wait a minute and try again.")
    q.append(now)


def check_url(url: str) -> str:
    url = url.strip()
    p = urlparse(url)
    if p.scheme not in ("http", "https") or not p.hostname:
        raise HTTPException(400, "Enter a full link that starts with http:// or https://")
    try:
        addrs = socket.getaddrinfo(p.hostname, None)
    except socket.gaierror:
        raise HTTPException(400, "We couldn't find that website. Check the link and try again.")
    for a in addrs:  # SSRF guard
        ip = ipaddress.ip_address(a[4][0])
        if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_multicast:
            raise HTTPException(400, "That link isn't supported.")
    return url


def friendly(e: Exception) -> str:
    m = str(e).lower()
    if "private" in m or "login" in m or "sign in" in m or "cookies" in m:
        return "This content is private or needs a login, so we can't download it."
    if "unsupported url" in m:
        return "We don't support that website yet."
    if "not available" in m or "removed" in m or "unavailable" in m:
        return "This content is unavailable or has been removed."
    if re.search(r"\b429\b|\b403\b|bot|reloaded|blocked|player response", m):
        return "The platform is limiting or blocking requests right now. Try again in a few minutes."
    return "We couldn't read that link. Check it and try again."


def mask_proxy(proxy: str | None) -> str:
    """Return a log-safe proxy URL with username and password masked as ***."""
    if not proxy:
        return "direct"
    p = urlparse(proxy)
    host = p.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    port = f":{p.port}" if p.port else ""
    if p.username is not None or p.password is not None:
        auth = "***:***" if p.password is not None else "***"
        netloc = f"{auth}@{host}{port}"
    else:
        netloc = f"{host}{port}"
    return urlunparse((p.scheme, netloc, p.path, "", "", ""))


def choose_proxy_attempts(preferred: str | None = None) -> list[str | None]:
    """Select proxy attempts per request: random rotation over PROXY_LIST, rotating PROXY_URL, or direct."""
    if PROXY_LIST:
        pool = random.sample(PROXY_LIST, len(PROXY_LIST))
        if PROXY_URL and PROXY_URL not in pool:
            pool.append(PROXY_URL)
        if preferred and preferred in pool:
            pool = [preferred] + [p for p in pool if p != preferred]
        while len(pool) < MAX_PROXY_ATTEMPTS:
            pool.append(pool[len(pool) % len(PROXY_LIST)])
        return pool[:MAX_PROXY_ATTEMPTS]
    if PROXY_URL:
        return [PROXY_URL] * MAX_PROXY_ATTEMPTS
    return [None]


def get_ydl_opts(base_opts: dict | None = None, proxy: str | None = None) -> dict:
    """Build consistent yt-dlp options with timeouts, retries, proxy, and read-only-safe cookies."""
    opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "allowed_extractors": ["default", "-generic"],
        "socket_timeout": 15,
        "retries": 2,
        "extractor_retries": 2,
    }
    if base_opts:
        opts.update(base_opts)
    if proxy:
        opts["proxy"] = proxy
    if COOKIES:
        with open(COOKIES, encoding="utf-8") as cf:
            opts["cookiefile"] = io.StringIO(cf.read())
    return opts


def is_retryable_proxy_error(err: Exception) -> bool:
    """Return True when a DownloadError looks like a proxy, timeout, or 429/403 block."""
    m = str(err).lower()
    return bool(re.search(
        r"proxy|tunnel|socks|timed?\s*out|connection\s+(refused|reset|aborted)|"
        r"remote end closed|broken pipe|\beof\b|\b429\b|\b403\b|"
        r"too many requests|reloaded|blocked|\bbot\b|player response",
        m,
    ))


def run_ydl_with_retry(
    url: str,
    base_opts: dict,
    action: Callable[[yt_dlp.YoutubeDL], T],
    label: str,
    preferred_proxy: str | None = None,
) -> tuple[T, str | None]:
    """Run a yt-dlp action with up to MAX_PROXY_ATTEMPTS across rotated proxies/sessions."""
    attempts = choose_proxy_attempts(preferred_proxy)
    host = urlparse(url).hostname
    for idx, proxy in enumerate(attempts, 1):
        masked = mask_proxy(proxy)
        logger.info("yt-dlp %s attempt %d/%d for %s using %s", label, idx, len(attempts), host, masked)
        opts = get_ydl_opts(base_opts, proxy=proxy)
        try:
            with yt_dlp.YoutubeDL(opts) as y:
                return action(y), proxy
        except yt_dlp.utils.DownloadError as e:
            logger.warning(
                "yt-dlp %s failed (attempt %d/%d, proxy=%s) for %s: %s",
                label, idx, len(attempts), masked, host, e,
            )
            if idx < len(attempts) and is_retryable_proxy_error(e):
                continue
            raise HTTPException(422, friendly(e))
    raise HTTPException(422, "We couldn't read that link. Check it and try again.")


def extract(url: str, fmt: str | None = None) -> tuple[dict, str | None]:
    url = check_url(url)
    base_opts: dict = {"skip_download": True, "ignore_no_formats_error": True}
    if fmt:
        base_opts["format"] = fmt
    info, proxy = run_ydl_with_retry(
        url, base_opts, lambda y: y.extract_info(url, download=False), "extract"
    )
    if info and info.get("entries"):
        info = next(iter(info["entries"]), None)
    if not info:
        raise HTTPException(422, "Nothing downloadable was found at that link.")
    return info, proxy


async def extract_async(url: str, fmt: str | None = None) -> tuple[dict, str | None]:
    try:
        return await asyncio.to_thread(extract, url, fmt)
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Unexpected error while extracting media information")
        raise HTTPException(
            502, "The backend couldn't process this link. Check the backend terminal for details."
        ) from e


def has(f, k): return f.get(k) not in (None, "none")


def build_options(info: dict) -> list[dict]:
    fmts = info.get("formats") or []
    vids = [f for f in fmts if has(f, "vcodec") and f.get("height")]
    auds = [f for f in fmts if has(f, "acodec") and not has(f, "vcodec")]
    size_of = lambda f: f.get("filesize") or f.get("filesize_approx") or 0
    best_a = max((size_of(f) for f in auds), default=0)
    by_h: dict[int, int] = {}
    for f in vids:
        total = size_of(f) + (0 if has(f, "acodec") else best_a)
        by_h[f["height"]] = max(by_h.get(f["height"], 0), total)
    opts = [{"id": f"v{h}", "kind": "video", "height": h, "label": f"{h}p", "ext": "mp4",
             "size": s or None} for h, s in sorted(by_h.items(), reverse=True) if h >= 144]
    if opts or auds:
        opts.append({"id": "audio", "kind": "audio", "label": "Audio only", "ext": "mp3", "size": None})
    if not opts and info.get("url"):
        opts.append({"id": "best", "kind": "best", "label": "Original file",
                     "ext": info.get("ext") or "file", "size": size_of(info) or None})
    return opts


class InfoReq(BaseModel):
    url: str


@app.get("/health")
def health():
    return {
        "ok": True,
        "ffmpeg": shutil.which("ffmpeg") is not None,
        "deno": shutil.which("deno") is not None,
    }


@app.post("/api/info")
async def info(req: InfoReq, request: Request):
    limit(request, "info", RATE_INFO)
    d, _ = await extract_async(req.url)
    options = build_options(d)
    if not options:
        raise HTTPException(422, "No downloadable media was found at that link.")
    return {"platform": d.get("extractor_key") or "Unknown", "title": d.get("title") or "Untitled",
            "thumbnail": d.get("thumbnail"), "duration": d.get("duration"),
            "uploader": d.get("uploader"), "options": options}


def selector(kind: str, h: int | None) -> str:
    if kind == "audio":
        return "ba/b"
    if kind == "best":
        return "best/bv*+ba"
    f = f"[height<={h}]" if h else ""
    return f"bv*{f}[ext=mp4]+ba[ext=m4a]/bv*{f}+ba/b{f}/b"


async def proxy_stream(fmt: dict, proxy: str | None = None):
    async with httpx.AsyncClient(timeout=httpx.Timeout(20, read=60), follow_redirects=True, proxy=proxy) as c:
        async with c.stream("GET", fmt["url"], headers=fmt.get("http_headers") or {}) as r:
            r.raise_for_status()
            async for chunk in r.aiter_bytes(CHUNK):
                yield chunk


async def ffmpeg_stream(fmts: list[dict], kind: str, proxy: str | None = None):
    cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin"]
    fmts = sorted(fmts, key=lambda f: not has(f, "vcodec"))  # video first, audio second
    for f in fmts:
        hdr = "".join(f"{k}: {v}\r\n" for k, v in (f.get("http_headers") or {}).items())
        if proxy and proxy.startswith("http"):
            cmd += ["-http_proxy", proxy]
        if hdr:
            cmd += ["-headers", hdr]
        cmd += ["-i", f["url"]]
    if kind == "audio":
        cmd += ["-vn", "-c:a", "libmp3lame", "-b:a", "192k", "-f", "mp3"]
    else:
        if len(fmts) > 1:
            cmd += ["-map", "0:v:0", "-map", "1:a:0"]
        cmd += ["-c:v", "copy", "-c:a", "aac", "-b:a", "192k",
                "-movflags", "frag_keyframe+empty_moov+default_base_moof", "-f", "mp4"]
    cmd.append("pipe:1")
    p = await asyncio.to_thread(subprocess.Popen, cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if p.stdout is None or p.stderr is None:
        p.kill()
        await asyncio.to_thread(p.wait)
        raise RuntimeError("FFmpeg output streams could not be opened.")
    stdout, stderr = p.stdout, p.stderr
    stderr_tail = bytearray()

    async def collect_stderr():
        while chunk := await asyncio.to_thread(stderr.read, 4096):
            stderr_tail.extend(chunk)
            if len(stderr_tail) > 8192:
                del stderr_tail[:-8192]

    stderr_task = asyncio.create_task(collect_stderr())
    try:
        while chunk := await asyncio.to_thread(stdout.read, CHUNK):
            yield chunk
        return_code = await asyncio.to_thread(p.wait)
        await stderr_task
        if return_code:
            detail = stderr_tail.decode("utf-8", errors="replace").strip()
            detail = re.sub(r"https?://[^\s'\"<>]+", "<media-url>", detail)
            logger.error("FFmpeg exited with code %s: %s", return_code, detail or "no diagnostic output")
            if re.search(r"\b403\b|forbidden", detail, re.IGNORECASE):
                raise RuntimeError("The media platform returned HTTP 403 (access denied).")
            raise RuntimeError("FFmpeg exited before completing the download.")
    finally:
        if p.returncode is None:
            try:
                p.kill()
            except OSError:
                if p.poll() is None:
                    raise
        await asyncio.to_thread(p.wait)
        await stderr_task
        stdout.close()
        stderr.close()


async def stream_after_first(first: bytes, rest):
    try:
        yield first
        async for chunk in rest:
            yield chunk
    finally:
        await rest.aclose()


async def guarded(gen):
    """Hold a slot while streaming; always clean up if the browser disconnects."""
    try:
        async for chunk in gen:
            yield chunk
    finally:
        await gen.aclose()
        slots.release()


def cleanup_tmp_dir(path: str):
    shutil.rmtree(path, ignore_errors=True)


def download_to_tmp(
    url: str,
    kind: str,
    height: int | None,
    tmp_dir: str,
    preferred_proxy: str | None = None,
) -> tuple[str, str]:
    """Download via yt-dlp (used for SOCKS5 proxies where FFmpeg cannot proxy directly) into /tmp."""
    base_opts: dict = {
        "format": selector(kind, height),
        "outtmpl": os.path.join(tmp_dir, "media.%(ext)s"),
    }
    if kind == "audio":
        base_opts["postprocessors"] = [{
            "key": "FFmpegExtractAudio",
            "preferredcodec": "mp3",
            "preferredquality": "192",
        }]
    elif kind == "video":
        base_opts["merge_output_format"] = "mp4"

    run_ydl_with_retry(
        url, base_opts, lambda y: y.download([url]), "download", preferred_proxy=preferred_proxy
    )
    files = sorted(f for f in os.listdir(tmp_dir) if not f.endswith((".part", ".ytdl")))
    if not files:
        raise RuntimeError("yt-dlp did not produce an output file.")
    file_path = os.path.join(tmp_dir, files[0])
    ext = os.path.splitext(files[0])[1].lstrip(".").lower() or "mp4"
    return file_path, ext


async def stream_tmp_file(path: str):
    with open(path, "rb") as f:
        while chunk := await asyncio.to_thread(f.read, CHUNK):
            yield chunk


@app.get("/api/download")
async def download(
    request: Request,
    background_tasks: BackgroundTasks,
    url: str,
    kind: str = "video",
    height: int | None = None,
):
    limit(request, "dl", RATE_DL)
    if kind not in ("video", "audio", "best"):
        raise HTTPException(400, "Invalid download type.")
    d, selected_proxy = await extract_async(url, selector(kind, height))
    fmts = d.get("requested_formats") or [d]
    if not all(f.get("url") for f in fmts):
        raise HTTPException(422, "This item can't be downloaded.")

    # Respect yt-dlp's available_at timestamp (e.g., YouTube pre-roll ad delay) to avoid HTTP 403.
    avail = max((f.get("available_at") or 0) for f in fmts)
    wait = avail - time.time()
    if wait > 0:
        await asyncio.sleep(min(wait + 0.5, 60))

    direct = len(fmts) == 1 and kind != "audio" and fmts[0].get("protocol") in ("http", "https")
    if not direct and shutil.which("ffmpeg") is None:
        raise HTTPException(503, "FFmpeg is required to prepare this download. Install FFmpeg and restart the backend.")

    try:
        await asyncio.wait_for(slots.acquire(), timeout=0.2)
    except asyncio.TimeoutError:
        raise HTTPException(503, "We're busy right now. Try again in a minute.")

    name = re.sub(r"[^\w\- ]", "", d.get("title") or "download", flags=re.UNICODE).strip()[:80] or "download"
    is_socks = bool(selected_proxy and selected_proxy.lower().startswith("socks"))
    if is_socks:
        tmp_dir = tempfile.mkdtemp(prefix="linkgrab-", dir=TMP_DIR)
        try:
            file_path, ext = await asyncio.to_thread(download_to_tmp, url, kind, height, tmp_dir, selected_proxy)
        except Exception:
            slots.release()
            cleanup_tmp_dir(tmp_dir)
            raise
        background_tasks.add_task(cleanup_tmp_dir, tmp_dir)
        mime = "audio/mpeg" if ext == "mp3" else "video/mp4" if ext == "mp4" else "application/octet-stream"
        return StreamingResponse(guarded(stream_tmp_file(file_path)), media_type=mime, headers={
            "Content-Disposition": f"attachment; filename=\"download.{ext}\"; filename*=UTF-8''{quote(name)}.{ext}",
            "Cache-Control": "no-store", "X-Accel-Buffering": "no"})

    gen = guarded(proxy_stream(fmts[0], selected_proxy) if direct else ffmpeg_stream(fmts, kind, selected_proxy))
    try:
        first_chunk = await anext(gen)
    except StopAsyncIteration as e:
        raise HTTPException(502, "The media source returned an empty download.") from e
    except (httpx.HTTPError, OSError, RuntimeError) as e:
        if (
            isinstance(e, httpx.HTTPStatusError) and e.response.status_code == 403
        ) or re.search(r"\b403\b|forbidden", str(e), re.IGNORECASE):
            logger.warning("Media source denied the download with HTTP 403")
            raise HTTPException(
                502,
                "The media platform denied this download (HTTP 403). Update yt-dlp and check Deno; if it persists, YouTube may require authorized cookies or be blocking your network.",
            ) from e
        logger.exception("Download stream failed before producing output")
        raise HTTPException(502, "The download couldn't start. Check the backend terminal for details.") from e

    ext = {"audio": "mp3"}.get(kind) or (d.get("ext") if direct else "mp4") or "mp4"
    mime = "audio/mpeg" if ext == "mp3" else "video/mp4" if ext == "mp4" else "application/octet-stream"
    return StreamingResponse(stream_after_first(first_chunk, gen), media_type=mime, headers={
        "Content-Disposition": f"attachment; filename=\"download.{ext}\"; filename*=UTF-8''{quote(name)}.{ext}",
        "Cache-Control": "no-store", "X-Accel-Buffering": "no"})
