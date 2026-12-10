"""Seek inside an uncompressed Spark TAR using bounded HTTP ranges."""

from collections import OrderedDict
from io import RawIOBase
import hashlib
import os
from pathlib import Path
import re
import tarfile
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from .io import MIB, SourceChanged


BASE = "https://ftp.musicbrainz.org/pub/musicbrainz/listenbrainz/"


def links(http, url):
    body, _ = http.bytes(url, max_bytes=MIB)
    return [urljoin(url, a["href"]) for a in BeautifulSoup(body, "html.parser").select("a[href]")]


def latest(http):
    full = sorted(u for u in links(http, BASE + "fullexport/") if re.search(r"listenbrainz-dump-\d+-\d{8}-\d+-full/$", u))
    # Sort by timestamp, not by lexicographic dump ID length.
    full.sort(key=lambda u: re.search(r"-(\d{8}-\d+)-full/$", u).group(1))
    feedback = sorted(u for u in links(http, BASE + "spark/") if re.search(r"listenbrainz-feedback-\d{8}-\d+-full/$", u))
    if not full or not feedback:
        raise ValueError("Cannot discover full Spark or feedback dump; inspect official directory layout")
    spark_files = [u for u in links(http, full[-1]) if u.endswith(".tar") and "/listenbrainz-spark-dump-" in u]
    feedback_files = [u for u in links(http, feedback[-1]) if u.endswith(".tar.zst")]
    if len(spark_files) != 1 or len(feedback_files) != 1:
        raise ValueError("Ambiguous dump listing; refusing to guess a source")
    return {"listens": pin(http, spark_files[0]), "feedback": pin(http, feedback_files[0])}


def pin(http, url):
    source = {"url": url}

    def validate(response):
        match = re.fullmatch(r"bytes 0-0/(\d+)", response.headers.get("Content-Range", ""))
        if response.status_code != 206 or not match:
            raise SourceChanged("Server did not honor byte ranges; refusing a whole-archive download")
        source["bytes"] = int(match.group(1))
        etag = response.headers.get("ETag", "")
        source["etag"] = etag if etag and not etag.startswith("W/") else None
        source["last_modified"] = response.headers.get("Last-Modified")
        if not source["etag"] and not source["last_modified"]:
            raise SourceChanged("Archive has no stable validator for safe resume")

    _, info = http.bytes(url, max_bytes=1, headers={"Range": "bytes=0-0"}, validate=validate)
    source["observed_at_utc"] = info["fetched_at_utc"]
    return source


def range_bytes(http, source, offset, length):
    if length == 0:
        return b""
    if offset < 0 or offset + length > source["bytes"] or length > 4 * MIB:
        raise ValueError("Invalid or oversized remote range")
    expected = f"bytes {offset}-{offset + length - 1}/{source['bytes']}"

    def validate(response):
        if response.status_code != 206 or response.headers.get("Content-Range") != expected:
            raise SourceChanged("Range ignored or archive size changed; checkpoint was not advanced")
        if source.get("etag") and response.headers.get("ETag") != source["etag"]:
            raise SourceChanged("Archive ETag changed; start a new state directory for the new snapshot")
        if not source.get("etag") and response.headers.get("Last-Modified") != source.get("last_modified"):
            raise SourceChanged("Archive Last-Modified changed")
        if response.headers.get("Content-Encoding", "identity") != "identity":
            raise SourceChanged("Unexpected encoding for byte-range response")

    headers = {"Range": f"bytes={offset}-{offset + length - 1}"}
    headers["If-Range"] = source.get("etag") or source["last_modified"]
    body, _ = http.bytes(source["url"], max_bytes=length, headers=headers, validate=validate, expected_length=length)
    if len(body) != length:
        # Treat a truncated body as a transport failure; no caller may commit it.
        import requests
        raise requests.ConnectionError(f"Truncated range: expected {length}, got {len(body)}")
    return body


def next_member(http, source, offset):
    """Parse PAX/GNU long names without extracting any paths from the archive."""
    extended = {}
    long_name = None
    start = offset
    while offset + 512 <= source["bytes"]:
        block = range_bytes(http, source, offset, 512)
        if block == b"\0" * 512:
            return None
        entry = tarfile.TarInfo.frombuf(block, "utf-8", "surrogateescape")
        data_offset = offset + 512
        following = data_offset + ((entry.size + 511) // 512) * 512
        if following > source["bytes"]:
            raise ValueError("TAR member extends beyond pinned archive size")
        if entry.type in (tarfile.XHDTYPE, tarfile.XGLTYPE, tarfile.GNUTYPE_LONGNAME):
            if entry.size > 64 * 1024:
                raise ValueError("Oversized extended TAR header")
            data = range_bytes(http, source, data_offset, entry.size)
            if entry.type == tarfile.GNUTYPE_LONGNAME:
                long_name = data.rstrip(b"\0").decode("utf-8")
            else:
                position = 0
                while position < len(data):
                    boundary = data.index(b" ", position)
                    length = int(data[position:boundary])
                    if length <= boundary - position + 1 or position + length > len(data):
                        raise ValueError("Invalid PAX record length")
                    key, value = data[boundary + 1:position + length - 1].split(b"=", 1)
                    extended[key.decode()] = value.decode()
                    position += length
            offset = following
            continue
        size = int(extended.get("size", entry.size))
        following = data_offset + ((size + 511) // 512) * 512
        if size < 0 or following > source["bytes"]:
            raise ValueError("Invalid PAX member size")
        return {"header_offset": start, "data_offset": data_offset, "size": size,
                "name": extended.get("path", long_name or entry.name), "next_offset": following,
                "regular": entry.isfile()}
    raise ValueError("Unexpected EOF before TAR end marker")


class RangeFile(RawIOBase):
    def __init__(self, http, source, offset, size, block_size=MIB, cache_blocks=16):
        super().__init__()
        self.http, self.source = http, source
        self.start, self.size, self.position = offset, size, 0
        self.block_size, self.cache_blocks = block_size, cache_blocks
        self.cache = OrderedDict()

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=0):
        position = offset if whence == 0 else self.position + offset if whence == 1 else self.size + offset
        if position < 0:
            raise ValueError("Negative seek")
        self.position = position
        return position

    def read(self, size=-1):
        if self.closed:
            raise ValueError("Read from closed range file")
        size = max(0, self.size - self.position) if size < 0 else min(size, max(0, self.size - self.position))
        if size > 128 * MIB:
            raise ValueError("Parquet requested a buffer above 128 MiB; refusing an unbounded allocation")
        result = bytearray()
        while len(result) < size:
            index, within = divmod(self.position, self.block_size)
            if index not in self.cache:
                begin = index * self.block_size
                self.cache[index] = range_bytes(self.http, self.source, self.start + begin, min(self.block_size, self.size - begin))
                while len(self.cache) > self.cache_blocks:
                    self.cache.popitem(last=False)
            self.cache.move_to_end(index)
            data = self.cache[index]
            piece = data[within:within + size - len(result)]
            if not piece:
                raise ValueError("Remote range made no progress")
            result.extend(piece)
            self.position += len(piece)
        return bytes(result)

    def readinto(self, target):
        body = self.read(len(target))
        target[:len(body)] = body
        return len(body)


def download_feedback(http, source, root, heartbeat=None, max_bytes=256 * MIB):
    if source["bytes"] > max_bytes:
        raise ValueError("Feedback archive exceeds --max-feedback-mib; no download started")
    target = Path(root) / "feedback-source.tar.zst"
    checksum_body, _ = http.bytes(source["url"] + ".sha256", max_bytes=4096)
    expected = checksum_body.decode().strip().split()[0].lower()
    if not re.fullmatch(r"[0-9a-f]{64}", expected):
        raise ValueError("Invalid official feedback SHA-256")
    partial = target.with_suffix(".part")
    if not target.exists():
        done = partial.stat().st_size if partial.exists() else 0
        if done > source["bytes"]:
            raise SourceChanged("Partial feedback file exceeds pinned source size")
        with partial.open("ab") as stream:
            while done < source["bytes"]:
                size = min(4 * MIB, source["bytes"] - done)
                http.budget.check(size)
                block = range_bytes(http, source, done, size)
                stream.write(block)
                stream.flush()
                os.fsync(stream.fileno())
                done += len(block)
                if heartbeat:
                    heartbeat(feedback_download_bytes=done, feedback_download_total=source["bytes"])
        os.replace(partial, target)
    digest = hashlib.sha256()
    with target.open("rb") as stream:
        for block in iter(lambda: stream.read(MIB), b""):
            digest.update(block)
    if digest.hexdigest() != expected:
        target.unlink()  # Corrupt, regenerable source archive only; never a checkpoint.
        raise ValueError("Feedback checksum mismatch; corrupt source removed; rerun to download afresh")
    return target, expected
