"""Linkgrab API: detects the platform, lists qualities, and STREAMS the file
straight to the user's browser. Nothing is ever written to disk."""
import asyncio, io, ipaddress, logging, os, re, shutil, socket, subprocess, time
from collections import defaultdict, deque
from urllib.parse import quote, urlparse

import httpx
import yt_dlp
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

ORIGINS = [o.strip() for o in os.getenv("ALLOWED_ORIGINS", "http://localhost:3000").split(",")]
LOCALHOST_ORIGIN = r"^https?://(localhost|127\.0\.0\.1)(:\d+)?$"
PROXY = os.getenv("YTDLP_PROXY") or None
COOKIES = os.getenv("YTDLP_COOKIES_FILE") or None
MAX_STREAMS = int(os.getenv("MAX_CONCURRENT_DOWNLOADS", "6"))
RATE_INFO = int(os.getenv("RATE_LIMIT_INFO_PER_MIN", "20"))
RATE_DL = int(os.getenv("RATE_LIMIT_DL_PER_MIN", "8"))
CHUNK = 256 * 1024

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


def extract(url: str, fmt: str | None = None) -> dict:
    url = check_url(url)
    opts = {"quiet": True, "no_warnings": True, "noplaylist": True, "skip_download": True,
            "allowed_extractors": ["default", "-generic"], "socket_timeout": 15,
            "extractor_retries": 2, "ignore_no_formats_error": True}
    if fmt:
        opts["format"] = fmt
    if PROXY:
        opts["proxy"] = PROXY
    if COOKIES:
        with open(COOKIES, encoding="utf-8") as cf:
            opts["cookiefile"] = io.StringIO(cf.read())
    try:
        with yt_dlp.YoutubeDL(opts) as y:
            info = y.extract_info(url, download=False)
    except yt_dlp.utils.DownloadError as e:
        logger.warning("yt-dlp DownloadError for %s: %s", urlparse(url).hostname, e)
        raise HTTPException(422, friendly(e))
    if info and info.get("entries"):
        info = next(iter(info["entries"]), None)
    if not info:
        raise HTTPException(422, "Nothing downloadable was found at that link.")
    return info


async def extract_async(url: str, fmt: str | None = None) -> dict:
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
    d = await extract_async(req.url)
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


async def proxy_stream(fmt: dict):
    async with httpx.AsyncClient(timeout=httpx.Timeout(20, read=60), follow_redirects=True, proxy=PROXY) as c:
        async with c.stream("GET", fmt["url"], headers=fmt.get("http_headers") or {}) as r:
            r.raise_for_status()
            async for chunk in r.aiter_bytes(CHUNK):
                yield chunk


async def ffmpeg_stream(fmts: list[dict], kind: str):
    cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin"]
    fmts = sorted(fmts, key=lambda f: not has(f, "vcodec"))  # video first, audio second
    for f in fmts:
        hdr = "".join(f"{k}: {v}\r\n" for k, v in (f.get("http_headers") or {}).items())
        if PROXY and PROXY.startswith("http"):
            cmd += ["-http_proxy", PROXY]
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


@app.get("/api/download")
async def download(request: Request, url: str, kind: str = "video", height: int | None = None):
    limit(request, "dl", RATE_DL)
    if kind not in ("video", "audio", "best"):
        raise HTTPException(400, "Invalid download type.")
    d = await extract_async(url, selector(kind, height))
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

    gen = guarded(proxy_stream(fmts[0]) if direct else ffmpeg_stream(fmts, kind))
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
    name = re.sub(r"[^\w\- ]", "", d.get("title") or "download", flags=re.UNICODE).strip()[:80] or "download"
    mime = "audio/mpeg" if ext == "mp3" else "video/mp4" if ext == "mp4" else "application/octet-stream"
    return StreamingResponse(stream_after_first(first_chunk, gen), media_type=mime, headers={
        "Content-Disposition": f"attachment; filename=\"download.{ext}\"; filename*=UTF-8''{quote(name)}.{ext}",
        "Cache-Control": "no-store", "X-Accel-Buffering": "no"})
