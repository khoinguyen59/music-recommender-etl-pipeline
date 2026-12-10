"""Bounded I/O. No credentials, audio downloads or unbounded response.content calls."""

from contextlib import contextmanager
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import shutil
import stat
import tempfile
import time
from urllib.parse import urlsplit

import requests
from urllib3.exceptions import HTTPError as UrllibError


MIB = 1024**2
GIB = 1024**3
UA = "MusicRecommenderETL/2.7 (https://github.com/UIT23521830; public academic dataset collection)"


class CapacityError(RuntimeError):
    pass


class SourceChanged(RuntimeError):
    pass


class UnexpectedResponse(requests.RequestException):
    """A successful HTTP status did not contain the requested representation."""

    def __init__(self, message, *, diagnostic=None, retry_after_seconds=300):
        super().__init__(message)
        self.diagnostic = diagnostic or {}
        self.retry_after_seconds = retry_after_seconds


def representation_diagnostic(body, info):
    # No raw body/headers/tokens in logs. Classify known verification pages so
    # they retain a long cooldown instead of rapid representation retries.
    sample = body[:8192].decode('utf-8', errors='replace')
    title = re.search(r'<title[^>]*>(.*?)</title>', sample, re.I | re.S)
    title = re.sub(r'\s+', ' ', title.group(1)).strip()[:120] if title else None
    challenge = any(marker in sample.casefold() for marker in
                    ('verifying your browser','verify you are human','just a moment',
                     'captcha','cf-chl-','challenge-platform','access denied','attention required'))
    return {'url': info.get('url'), 'status': info.get('status'), 'bytes': len(body),
            'sha256': sha(body), 'content_type': info.get('content_type'), 'page_title': title,
            'response_class': 'verification_or_denial' if challenge else 'invalid_representation'}


def utcnow():
    return datetime.now(timezone.utc).isoformat()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def ephemeral_path(path):
    """Only replaceable HTTP-cache files and atomic publication temporaries."""
    p=Path(path);parts=p.parts
    cache=any(parts[i] in ('api-cache','source-api-cache') and parts[i+1]=='http-cache' for i in range(len(parts)-1))
    return cache or p.name.endswith('.tmp') or p.name.startswith('.write-') and p.name.endswith('.part')


def regular_files(root, *, recursive=True, allow_disappearing=False):
    """Read file sizes once using directory-entry metadata, without cached totals."""
    pending = [os.fspath(root)]
    while pending:
        directory=pending.pop()
        try:entries=os.scandir(directory)
        except FileNotFoundError:
            if allow_disappearing and directory!=os.fspath(root):continue
            raise
        with entries as entries:
            for entry in entries:
                try:info = entry.stat(follow_symlinks=False)
                except FileNotFoundError:
                    if allow_disappearing or ephemeral_path(entry.path):continue
                    raise
                reparse = getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
                if stat.S_ISLNK(info.st_mode) or reparse:
                    raise ValueError("State directory must not contain symlinks or reparse points")
                if stat.S_ISDIR(info.st_mode):
                    if recursive:
                        pending.append(entry.path)
                elif stat.S_ISREG(info.st_mode):
                    yield entry.path, info


class Budget:
    def __init__(self, root, max_bytes=4 * GIB, min_free=5 * GIB):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.max_bytes, self.min_free = int(max_bytes), int(min_free)

    def used(self):
        return sum(info.st_size for _, info in regular_files(self.root,allow_disappearing=True))

    def check(self, growth=0):
        if self.used() + growth > self.max_bytes:
            raise CapacityError("State directory budget reached; checkpoint preserved. Move state to a larger disk or increase --max-state-gib deliberately.")
        if shutil.disk_usage(self.root).free - growth < self.min_free:
            raise CapacityError("Free-space reserve reached; checkpoint preserved. Free disk space before resuming.")


def atomic_bytes(path, data, budget=None):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if budget:
        budget.check(len(data))  # Both old destination and new temporary file coexist.
    handle, name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    temp = Path(name)
    try:
        with os.fdopen(handle, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        for attempt in range(6):
            try:
                os.replace(temp, path)
                break
            except PermissionError:
                if attempt == 5:
                    raise
                # Windows readers/antivirus can briefly hold a delete-sharing lock.
                time.sleep(0.02 * 2**attempt)
    finally:
        if temp.exists():
            temp.unlink()  # Only the exact temporary file created above.


def atomic_json(path, value, budget=None):
    atomic_bytes(path, (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode("utf-8"), budget)


def retry_delay(headers, attempt):
    values = []
    for key in ("Retry-After", "X-RateLimit-Reset-In"):
        text = headers.get(key)
        if text is None:
            continue
        try:
            number = float(text)
            if math.isfinite(number):
                values.append(max(0, number))
        except (ValueError, TypeError):
            if key == "Retry-After":
                try:
                    target = parsedate_to_datetime(text)
                    if target.tzinfo is None:
                        target = target.replace(tzinfo=timezone.utc)
                    values.append(max(0, target.timestamp() - time.time()))
                except (ValueError, TypeError, OverflowError):
                    pass
    return max(values + [min(60, 2 ** (attempt + 1)) + random.uniform(0, 0.25)])


def pause(seconds, heartbeat=None):
    # A callback keeps progress live during a long, server-requested wait.
    remaining = max(0, seconds)
    while remaining > 0:
        step = min(5, remaining)
        time.sleep(step)
        remaining -= step
        if heartbeat:
            heartbeat()


def fetch_bytes(session, url, params=None, *, method="GET", max_bytes=4_000_000,
                headers=None, attempts=4, intervals=None, last_call=None,
                heartbeat=None, validate=None, audit=None, expected_length=None):
    """GET or explicitly read-only POST; retry transport/read failures and 429/5xx."""
    last_call = {} if last_call is None else last_call
    host = urlsplit(url).netloc
    interval = (intervals or {}).get(host, 1.2 if host in ("musicbrainz.org", "api.listenbrainz.org", "listenbrainz.org", "www.wikidata.org") else 0.05)
    transport_errors = (requests.RequestException, UrllibError, OSError)
    for attempt in range(attempts):
        pause(max(0, interval - (time.monotonic() - last_call.get(host, 0))), heartbeat)
        last_call[host] = time.monotonic()
        try:
            call = session.get if method == "GET" else session.post
            with call(url, params=params, headers=headers or {}, stream=True, timeout=(15, 45)) as response:
                info = {"url": response.url, "method": method, "status": response.status_code, "fetched_at_utc": utcnow()}
                if audit is not None:
                    audit.append(info)
                if response.status_code in (429, 500, 502, 503, 504) and attempt + 1 < attempts:
                    delay = retry_delay(response.headers, attempt)
                    if heartbeat:
                        heartbeat(wait_seconds=delay, wait_reason=f"HTTP {response.status_code}",
                                  http_host=host,http_status=response.status_code,retry_after_seconds=delay)
                    pause(delay, heartbeat)
                    continue
                if response.status_code in (429, 500, 502, 503, 504) and any(k in response.headers for k in ("Retry-After", "X-RateLimit-Reset-In")):
                    # Honor a final response's cooldown too, before a supervising
                    # runner can restart this command and issue another request.
                    delay = retry_delay(response.headers, attempt)
                    if heartbeat:
                        heartbeat(wait_seconds=delay, wait_reason=f"HTTP {response.status_code}; retry budget exhausted",
                                  http_host=host,http_status=response.status_code,retry_after_seconds=delay)
                    pause(delay, heartbeat)
                response.raise_for_status()
                if validate:
                    validate(response)
                response.raw.decode_content = True
                chunks, total = [], 0
                while True:
                    block = response.raw.read(min(64 * 1024, max_bytes + 1 - total))
                    if not block:
                        break
                    chunks.append(block)
                    total += len(block)
                    if total > max_bytes:
                        raise ValueError(f"Refusing response larger than {max_bytes} bytes")
                    if heartbeat:
                        heartbeat()
                body = b"".join(chunks)
                if expected_length is not None and len(body) != expected_length:
                    raise requests.ConnectionError(f"Truncated response: expected {expected_length}, got {len(body)}")
                info.update(bytes=len(body), sha256=sha(body), etag=response.headers.get("ETag"), last_modified=response.headers.get("Last-Modified"),
                            content_type=response.headers.get('Content-Type'))
                if any(k in response.headers for k in ('Retry-After','X-RateLimit-Reset-In')):
                    info['retry_after_seconds'] = retry_delay(response.headers, attempt)
                if heartbeat:
                    heartbeat(wait_seconds=0, wait_reason=None)
                return body, info
        except transport_errors as error:
            status = getattr(getattr(error, "response", None), "status_code", None)
            # Permanent HTTP errors and exhausted retries must reach the caller.
            if status is not None and status not in (429, 500, 502, 503, 504):
                raise
            if attempt + 1 == attempts:
                raise
            pause(retry_delay({}, attempt), heartbeat)
    raise RuntimeError("Retry budget exhausted")


class Http:
    def __init__(self, root, budget, heartbeat=None):
        self.root, self.budget = Path(root), budget
        self.heartbeat = heartbeat
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": UA, "Accept-Encoding": "identity", "Accept-Language": "en"})
        self.last_call = {}
        self.audit = []
        self.network_bytes = 0
        self.network_requests = self.cache_hits = self.representation_retries = 0

    def metrics(self):
        return {'http_requests_this_process':self.network_requests,
                'http_cache_hits_this_process':self.cache_hits,
                'representation_retries_this_process':self.representation_retries}

    def bytes(self, url, params=None, **kwargs):
        self.budget.check()
        before = len(self.audit)
        try:
            body, info = fetch_bytes(self.session, url, params, last_call=self.last_call,
                                     heartbeat=self.heartbeat, audit=self.audit, **kwargs)
        finally:
            self.network_requests += len(self.audit) - before
            if len(self.audit) > 100:
                self.audit[:] = self.audit[-100:]
        self.network_bytes += len(body)
        return body, info

    def cached(self, url, params=None, *, method="GET", text=False, max_bytes=4_000_000):
        prepared = requests.Request(method, url, params=params).prepare().url
        key = sha((method + " " + prepared).encode())
        cache = self.root / "http-cache" / (key + ".json")
        if cache.exists():
            try:
                entry = json.loads(cache.read_text(encoding="utf-8"))
                if entry["url"] != prepared or "data" not in entry:
                    raise ValueError("Cache identity/schema mismatch")
                self.cache_hits += 1
                return entry["data"], entry["source"]
            except (ValueError, KeyError, TypeError):
                # A broken cache is derivative; remove this exact key and re-fetch.
                cache.unlink()
        for attempt in range(3):
            body, info = self.bytes(url, params, method=method, max_bytes=max_bytes)
            try:
                data = body.decode('utf-8') if text else json.loads(body)
                break
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                diagnostic = representation_diagnostic(body,info)
                challenge = diagnostic['response_class']=='verification_or_denial'
                requested_wait = info.get('retry_after_seconds') or 0
                if not challenge and attempt<2 and requested_wait<30:
                    delay = max((5,15)[attempt], requested_wait)
                    self.representation_retries += 1
                    if self.heartbeat:
                        self.heartbeat(wait_seconds=delay,wait_reason='Invalid JSON; retrying this request only',
                                       response_diagnostic=diagnostic,**self.metrics())
                    pause(delay,self.heartbeat)
                    continue
                raise UnexpectedResponse(
                    f"Expected {'UTF-8 text' if text else 'JSON'} from {prepared}; "
                    f"received an undecodable response ({len(body)} bytes); "
                    f"class={diagnostic['response_class']}; title={diagnostic['page_title']!r}. "
                    'Response was not cached; committed state is preserved.',
                    diagnostic=diagnostic, retry_after_seconds=max(requested_wait,300 if challenge else 30)) from error
        if self.heartbeat:
            self.heartbeat(wait_seconds=0,wait_reason=None,response_diagnostic=None,**self.metrics())
        atomic_json(cache, {"url": prepared, "source": info, "data": data}, self.budget)
        return data, info

    def invalidate_cached(self, url, params=None, *, method="GET"):
        """Discard exactly one derivative response, preserving committed data."""
        prepared = requests.Request(method, url, params=params).prepare().url
        key = sha((method + " " + prepared).encode())
        (self.root / "http-cache" / (key + ".json")).unlink(missing_ok=True)

    def prune_cache(self, max_bytes=128 * MIB):
        folder = self.root / "http-cache"
        if not folder.exists():
            return
        files = [(path, info) for path, info in regular_files(folder, recursive=False) if Path(path).match("*.json")]
        total = sum(info.st_size for _, info in files)
        if total <= max_bytes:
            return
        for path, info in sorted(files, key=lambda item: item[1].st_mtime):
            if total <= max_bytes:
                break
            total -= info.st_size
            Path(path).unlink()  # Only derivative response cache; committed DB data remains.


@contextmanager
def writer_lock(root):
    """An OS lock is released on process termination; stale lock files are harmless."""
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    with (root / "writer.lock").open("a+b") as stream:
        if os.fstat(stream.fileno()).st_size == 0:
            stream.write(b"0")
            stream.flush()
        stream.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            raise RuntimeError("Another writer is already running in this state directory") from error
        try:
            yield
        finally:
            stream.seek(0)
            if os.name == "nt":
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
