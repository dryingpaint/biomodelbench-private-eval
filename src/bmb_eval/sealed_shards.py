"""Format v3. An authenticated manifest commits an immutable set of split shards."""

from __future__ import annotations

import base64
import errno
import hashlib
import io
import json
import os
import re
import stat
import struct
import tempfile
import uuid
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from itertools import groupby
from pathlib import Path
from typing import NamedTuple

import pyarrow as pa
from nacl import bindings as sodium

from .sealed_stream import exact

MAGIC = b"BMB-SEAL\x03\r\n"
SHARD_RAW_LIMIT = 64 << 20
MAX_TOTAL_BYTES = 88 << 30
MAX_FILES = 200_000
MAX_WRAPPED = 64 << 10
MAX_MANIFEST = 64 << 20
NONCE_BYTES = sodium.crypto_aead_xchacha20poly1305_ietf_NPUBBYTES
TAG_BYTES = sodium.crypto_aead_xchacha20poly1305_ietf_ABYTES
MANIFEST_SUFFIX = ".v3.manifest.enc"
SPLIT_PREFIXES = {
    "meta": ("task/",),
    "ans": ("data/answers.parquet", "data/answers_files/"),
    "val": ("data/inputs_validation/", "data/inputs/"),
    "test": ("data/inputs_test/",),
}
PATH_LEN = struct.Struct(">H")
SLICE = struct.Struct(">QQI")


def _safe_path(name):
    if (not isinstance(name, str) or "\\" in name or "\0" in name
            or any(part in ("", ".", "..") for part in name.split("/"))):
        raise ValueError("unsafe sealed path")


def _check_path(split, name):
    _safe_path(name)
    if not any(name == p or (p.endswith("/") and name.startswith(p)) for p in SPLIT_PREFIXES[split]):
        raise ValueError("file outside sealed split")


def _seal(plain, aad, dek):
    nonce = os.urandom(NONCE_BYTES)
    return nonce + sodium.crypto_aead_xchacha20poly1305_ietf_encrypt(plain, aad, nonce, dek)


def _open(cipher, aad, dek):
    return sodium.crypto_aead_xchacha20poly1305_ietf_decrypt(
        cipher[NONCE_BYTES:], aad, cipher[:NONCE_BYTES], dek)


def _aad(task, upload_id, split, index, raw_len):
    return MAGIC + f"shard:{task}:{upload_id}:{split}:{index}:{raw_len}".encode()


def _files_under(top):
    def fail(error):
        raise error

    # Fail on unreadable directories instead of committing a partial inventory.
    for folder, dirs, files in os.walk(top, onerror=fail):
        base = Path(folder)
        if any((base / name).is_symlink() for name in dirs):
            raise ValueError("symlink in sealed data")
        dirs.sort()
        for name in sorted(files):
            yield base / name


def _sources(task_dir, data_dir, task_files):
    for rel in sorted(task_files):
        yield "meta", task_dir, rel
    for split in ("ans", "val", "test"):
        for prefix in SPLIT_PREFIXES[split]:
            rel = prefix.removeprefix("data/").rstrip("/")
            top = data_dir / rel
            if top.is_symlink():
                raise ValueError("symlink in sealed data")
            if not top.exists():
                continue
            if prefix.endswith("/"):
                if not top.is_dir():
                    raise ValueError("expected a directory in sealed data")
                for path in _files_under(top):
                    yield split, data_dir, path.relative_to(data_dir).as_posix()
                if split == "val":
                    break  # inputs_validation takes precedence over unsplit inputs
            else:
                yield split, data_dir, rel


def _source_file(base, rel):
    # Open each component relative to the previous descriptor. A replaced parent
    # directory or final symlink cannot redirect an approved path during upload.
    dirs = os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW
    parent = os.open(base, dirs)
    try:
        parts = rel.split("/")
        for part in parts[:-1]:
            child = os.open(part, dirs, dir_fd=parent)
            os.close(parent)
            parent = child
        fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    except OSError as e:
        if e.errno in (errno.ELOOP, errno.ENOTDIR):
            raise ValueError("symlink or invalid directory in sealed path") from e
        raise
    finally:
        os.close(parent)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise ValueError("expected regular sealed file")
    return os.fdopen(fd, "rb")


def _source_path(split, rel):
    path = ("task/" if split == "meta" else "data/") + rel
    _check_path(split, path)
    return path


def _inventory(entries):
    """One set of limits for the provider and reader, including deferred test files."""
    sizes = {}
    total = 0
    for path, size in entries:
        if not isinstance(path, str) or path in sizes or type(size) is not int or size < 0:
            raise ValueError("invalid sealed file inventory")
        if len(sizes) >= MAX_FILES:
            raise ValueError("sealed inventory exceeds file limit")
        total += size
        if total > MAX_TOTAL_BYTES:
            raise ValueError("sealed inventory exceeds byte limit")
        sizes[path] = size
    return sizes


def _manifest_inventory(files):
    return _inventory((e["path"], e["size"]) for entries in files.values() for e in entries)


class _UploadInventory(NamedTuple):
    sizes: dict[str, int]
    stamps: dict[str, tuple[int, ...]]
    package: dict[str, str]


def _stamp(st):
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


class PreparedLinks:
    """Remember unique declared file references during preparation, not a scan of leftovers."""

    def __init__(self, root):
        self.root = root
        self.expected = {}
        self.path_bytes = 0

    def record(self, path):
        from .prepare import DataError

        name = "data/" + path.relative_to(self.root).as_posix()
        if name in self.expected:
            return
        self.path_bytes += len(name.encode())
        if len(self.expected) >= MAX_FILES or self.path_bytes > MAX_MANIFEST:
            raise DataError(["Too many linked files for the sealed worker. Nothing was uploaded."])
        try:
            st = path.lstat()
            if stat.S_ISREG(st.st_mode) and st.st_size:
                # Reusing a hardlink in another split legitimately changes ctime.
                self.expected[name] = _stamp(st)[:-1]
                return
        except OSError:
            pass
        raise DataError(["Missing or empty linked file. Nothing was uploaded."])

    def check(self, inventory, tables):
        if any(inventory.stamps.get(name, ())[:-1] != stamp for name, stamp in self.expected.items()):
            raise ValueError("missing or changed linked file")
        if any(name.startswith("data/") and name not in tables and name not in self.expected
               for name in inventory.stamps):
            raise ValueError("undeclared file in prepared split")


def prepared_stamps(data_dir, tables):
    """Pin only the generated table headers/footers; never materialize rows here."""
    import pyarrow.parquet as pq

    stamps = {}
    for table, count, fields in tables:
        rel = table.relative_to(data_dir).as_posix()
        with _source_file(data_dir, rel) as src:
            before = _stamp(os.fstat(src.fileno()))
            if before[2] < 12 or src.read(4) != b"PAR1":
                raise ValueError("invalid prepared table header")
            src.seek(-8, os.SEEK_END)
            tail = src.read(8)
            length = int.from_bytes(tail[:4], "little")
            if tail[4:] != b"PAR1" or not 0 < length <= min(before[2] - 12, MAX_MANIFEST):
                raise ValueError("invalid prepared table footer")
            src.seek(0)
            pf = pq.ParquetFile(src)
            if (pf.metadata.num_rows != count or pf.schema_arrow.names != [f.name for f in fields]
                    or _stamp(os.fstat(src.fileno())) != before):
                raise ValueError("invalid prepared table")
            stamps["data/" + rel] = before
    return stamps


def upload_inventory(task_dir, data_dir, task_files):
    """Pin the reviewed package and detect data changes without a second full data read."""
    stamps, package = {}, {}

    def entries():
        for split, base, rel in _sources(task_dir, data_dir, task_files):
            path = _source_path(split, rel)
            with _source_file(base, rel) as src:
                st = os.fstat(src.fileno())
                stamps[path] = _stamp(st)
                if split == "meta" and isinstance(task_files, dict):
                    body = task_files[rel]
                    expected = (base64.b64decode(body["base64"], validate=True)
                                if isinstance(body, dict) else body.encode())
                    if st.st_size != len(expected) or src.read(len(expected) + 1) != expected:
                        raise ValueError("sealed inventory differs from task package")
                    package[path] = hashlib.sha256(expected).hexdigest()
            yield path, st.st_size
    return _UploadInventory(_inventory(entries()), stamps, package)


def _raw_shards(split, sources, files, inventory):
    raw = bytearray()
    for _, base, rel in sources:
        path = _source_path(split, rel)
        encoded = path.encode()
        header = PATH_LEN.pack(len(encoded)) + encoded
        overhead = len(header) + SLICE.size
        digest = hashlib.sha256()
        with _source_file(base, rel) as src:
            st = os.fstat(src.fileno())
            size = st.st_size
            if inventory.stamps.get(path) != _stamp(st):
                raise ValueError("sealed inventory changed before upload")
            min_record = overhead + min(size, 1)
            if min_record > SHARD_RAW_LIMIT:
                raise ValueError("record header exceeds shard limit")
            offset = 0
            while True:
                if len(raw) + min_record > SHARD_RAW_LIMIT:
                    yield raw
                    raw = bytearray()
                length = min(size - offset, SHARD_RAW_LIMIT - len(raw) - overhead)
                raw.extend(header)
                raw.extend(SLICE.pack(size, offset, length))
                chunk = src.read(length)
                if len(chunk) != length:
                    raise ValueError("sealed source shrank during upload")
                digest.update(chunk)
                raw.extend(chunk)
                offset += length
                if offset == size:
                    break
            if src.read(1):
                raise ValueError("sealed source grew during upload")
            if _stamp(os.fstat(src.fileno())) != _stamp(st):
                raise ValueError("sealed inventory changed during read")
            if path in inventory.package and digest.hexdigest() != inventory.package[path]:
                raise ValueError("sealed inventory differs from task package")
        files.append({"path": path, "size": size, "sha256": digest.hexdigest()})
    if raw:
        yield raw


def upload_shards(project, key, bucket, task_dir, data_dir, node, task_files, gcloud_fn,
                  prefix="bmb", workers=6, *, inventory=None, publication=None) -> tuple[int, str] | None:
    from .enable_shared import TASK
    task = node["task"]
    if task == TASK and node.get("package_version") == 7:
        if not publication or publication.project != project or publication.bucket != bucket:
            raise ValueError("Enable v7 requires conditional publication")
    _safe_path(task)
    if "/" in task:
        raise ValueError("invalid sealed task")
    if inventory is None:
        if not isinstance(task_files, dict):
            task_files = tuple(task_files)
        inventory = upload_inventory(task_dir, data_dir, task_files)
    dek = os.urandom(32)
    upload_id = uuid.uuid4().hex
    splits = {s: [] for s in SPLIT_PREFIXES}
    files = {s: [] for s in SPLIT_PREFIXES}
    with tempfile.TemporaryDirectory() as tmp:
        wrapped_path = Path(tmp) / "wrapped"
        gcloud_fn("kms", "encrypt", "--key", key, "--plaintext-file=-",
                  "--ciphertext-file", str(wrapped_path), project=project, input=dek)
        wrapped = wrapped_path.read_bytes()
        if not 0 < len(wrapped) <= MAX_WRAPPED:
            raise ValueError("invalid wrapped-key length")

        def upload(split, index, raw):
            comp = pa.Codec("zstd", compression_level=1).compress(raw, asbytes=True)
            cipher = _seal(comp, _aad(task, upload_id, split, index, len(raw)), dek)
            path = Path(tmp) / f"{split}-{index:04d}.shard"
            obj = f"{prefix}/{task}.v3/{upload_id}/{path.name}"
            path.write_bytes(cipher)
            gcloud_fn("storage", "cp", str(path), f"{bucket}/{obj}", project=project)
            path.unlink()
            return split, {"object": obj, "index": index, "raw_len": len(raw), "comp_len": len(comp),
                           "cipher_sha256": hashlib.sha256(cipher).hexdigest()}

        pending = set()

        def collect():
            done, _ = wait(pending, return_when=FIRST_COMPLETED)
            for future in done:
                split, entry = future.result()
                splits[split].append(entry)
            pending.difference_update(done)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            sources = _sources(task_dir, data_dir, task_files)
            for split, group in groupby(sources, key=lambda item: item[0]):
                for index, raw in enumerate(_raw_shards(split, group, files[split], inventory)):
                    pending.add(pool.submit(upload, split, index, raw))
                    # Even a caller with more upload threads cannot spool a whole cohort.
                    if len(pending) >= min(workers, 8):
                        collect()
            while pending:
                collect()
        # Only the manifest replaces the prior release. Never publish an incomplete
        # inventory or one the reader would refuse, even if sources changed mid-upload.
        if _manifest_inventory(files) != inventory.sizes:
            raise ValueError("sealed inventory changed during upload")
        for entries in splits.values():
            entries.sort(key=lambda e: e["index"])
        manifest = {"version": 3, "task": task, "upload_id": upload_id, "node": node,
                    "has_test_split": bool(files["test"]), "splits": splits, "files": files}
        plain = json.dumps(manifest, separators=(",", ":")).encode()
        if len(plain) > MAX_MANIFEST:
            raise ValueError("sealed manifest too large")
        path = Path(tmp) / "manifest.enc"
        path.write_bytes(MAGIC + struct.pack(">I", len(wrapped)) + wrapped
                         + _seal(plain, MAGIC + b"manifest:" + task.encode(), dek))
        uri = f"{bucket}/{prefix}/{task}{MANIFEST_SUFFIX}"
        if publication:
            return publication.publish(path, uri)
        else:
            gcloud_fn("storage", "cp", str(path), uri, project=project)


def read_manifest(blob, task, unwrap) -> tuple[dict, bytes]:
    if blob.generation is None:
        raise ValueError("cannot pin sealed manifest generation")
    cipher_limit = MAX_MANIFEST + NONCE_BYTES + TAG_BYTES
    wire_limit = len(MAGIC) + 4 + MAX_WRAPPED + cipher_limit
    wire = blob.download_as_bytes(if_generation_match=blob.generation, start=0, end=wire_limit,
                                  raw_download=True)
    if len(wire) > wire_limit:
        raise ValueError("sealed manifest too large")
    with io.BytesIO(wire) as src:
        if exact(src, len(MAGIC)) != MAGIC:
            raise ValueError("invalid sealed manifest header")
        size, = struct.unpack(">I", exact(src, 4))
        if not 0 < size <= MAX_WRAPPED:
            raise ValueError("invalid wrapped-key length")
        wrapped = exact(src, size)
        cipher = src.read()
        if not NONCE_BYTES + TAG_BYTES < len(cipher) <= cipher_limit:
            raise ValueError("invalid sealed manifest length")
    dek = unwrap(wrapped)
    manifest = json.loads(_open(cipher, MAGIC + b"manifest:" + task.encode(), dek))
    if manifest["version"] != 3 or manifest["task"] != task or manifest["node"].get("task") != task:
        raise ValueError("sealed manifest task or version mismatch")
    upload_id = manifest["upload_id"]
    _safe_path(upload_id)
    if ("/" in upload_id or ":" in upload_id or manifest["splits"].keys() != SPLIT_PREFIXES.keys()
            or manifest["files"].keys() != SPLIT_PREFIXES.keys()):
        raise ValueError("invalid sealed manifest splits")
    if manifest["has_test_split"] is not bool(manifest["files"]["test"]):
        raise ValueError("inconsistent sealed test split")
    base = blob.name.removesuffix(MANIFEST_SUFFIX) + f".v3/{upload_id}"
    for split, entries in manifest["splits"].items():
        files = manifest["files"][split]
        if not isinstance(entries, list) or not isinstance(files, list) or bool(entries) != bool(files):
            raise ValueError("inconsistent sealed file inventory")
        for index, entry in enumerate(entries):
            if entry["index"] != index or entry["object"] != f"{base}/{split}-{index:04d}.shard":
                raise ValueError("unexpected sealed shard object")
    return manifest, dek


def _read_shard(bucket, manifest, dek, split, entry):
    size, compressed = entry["raw_len"], entry["comp_len"]
    # zstd's worst-case overhead is under 1% plus a small frame header.
    if (type(size) is not int or not 0 < size <= SHARD_RAW_LIMIT or type(compressed) is not int
            or not 0 < compressed <= size + size // 100 + 128):
        raise ValueError("invalid sealed shard length")
    length = NONCE_BYTES + compressed + TAG_BYTES
    # Inclusive end: request one extra byte to detect trailing ciphertext.
    cipher = bucket.blob(entry["object"]).download_as_bytes(start=0, end=length, raw_download=True)
    if len(cipher) != length or hashlib.sha256(cipher).hexdigest() != entry["cipher_sha256"]:
        raise ValueError("sealed shard ciphertext mismatch")
    comp = _open(cipher, _aad(manifest["task"], manifest["upload_id"], split, entry["index"], size), dek)
    if len(comp) != compressed:
        raise ValueError("sealed shard compressed length mismatch")
    raw = pa.Codec("zstd").decompress(comp, decompressed_size=size, asbytes=True)
    if len(raw) != size:
        raise ValueError("sealed shard raw length mismatch")
    return memoryview(raw)


def extract_splits(bucket, manifest, dek, splits, task_dest, data_dest, workers=16) -> dict[Path, str]:
    """Extract into the caller's fresh staging directories. Return verified staging paths."""
    from .confidential import _is_tmpfs

    _manifest_inventory(manifest["files"])

    outputs = {}
    ranges = {}
    shards = []
    for base in (task_dest, data_dest):
        if not _is_tmpfs(base.resolve()):
            raise ValueError("sealed extraction requires tmpfs")
        if base.is_symlink() or (base.exists() and any(base.iterdir())):
            raise ValueError("sealed extraction requires fresh staging directories")
        base.mkdir(parents=True, exist_ok=True)
    for split in splits:
        for f in manifest["files"][split]:
            name = f["path"]
            _check_path(split, name)
            if name in outputs or not re.fullmatch("[0-9a-f]{64}", f["sha256"]):
                raise ValueError("invalid sealed file inventory")
            base = task_dest if split == "meta" else data_dest
            path = base / name.split("/", 1)[1]
            path.parent.mkdir(parents=True, exist_ok=True)
            # Exclusive creation rejects file/dir collisions and aliases on case-folding filesystems.
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            try:
                os.fchmod(fd, 0o600)
            finally:
                os.close(fd)
            outputs[name] = (path, f["size"], f["sha256"])
            ranges[name] = []
        shards.extend((split, e) for e in manifest["splits"][split])

    def extract(shard):
        split, entry = shard
        raw = _read_shard(bucket, manifest, dek, split, entry)
        pos = 0
        slices = []
        while pos < len(raw):
            if len(raw) - pos < PATH_LEN.size:
                raise ValueError("truncated sealed record")
            n, = PATH_LEN.unpack_from(raw, pos)
            pos += PATH_LEN.size
            if pos + n + SLICE.size > len(raw):
                raise ValueError("truncated sealed record header")
            name = bytes(raw[pos:pos + n]).decode()
            _check_path(split, name)
            pos += n
            size, offset, length = SLICE.unpack_from(raw, pos)
            pos += SLICE.size
            if name not in outputs or size != outputs[name][1]:
                raise ValueError("unexpected sealed file")
            if offset + length > size or pos + length > len(raw) or (size and not length):
                raise ValueError("invalid sealed file slice")
            with outputs[name][0].open("r+b", buffering=0) as out:
                written = 0
                while written < length:
                    n = os.pwrite(out.fileno(), raw[pos + written:pos + length], offset + written)
                    if n == 0:
                        raise OSError("sealed file write made no progress")
                    written += n
            slices.append((name, offset, offset + length))
            pos += length
        return slices

    def verify(name):
        path, size, digest = outputs[name]
        spans = sorted(ranges[name])
        end = 0
        for start, stop in spans:
            if start != end:
                raise ValueError("missing or overlapping sealed file slices")
            end = stop
        if not spans or (size == 0 and len(spans) != 1) or end != size or path.stat().st_size != size:
            raise ValueError("incomplete sealed file")
        with path.open("rb") as src:
            if hashlib.file_digest(src, "sha256").hexdigest() != digest:
                raise ValueError("sealed plaintext digest mismatch")
        return path, digest

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for slices in pool.map(extract, shards):
            for name, start, end in slices:
                ranges[name].append((start, end))
        expected = {path for path, _, _ in outputs.values()}
        for base in (task_dest, data_dest):
            for path in base.rglob("*"):
                if path.is_symlink() or (not path.is_dir() and path not in expected):
                    raise ValueError("unexpected file in sealed staging directory")
        return dict(pool.map(verify, outputs))
