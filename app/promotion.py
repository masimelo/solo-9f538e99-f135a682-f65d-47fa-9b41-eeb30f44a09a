"""Release promotion and crash recovery.

A promotion turns a *confirmed* ``passed`` artifact into an immutable release:

  1. Re-check the artifact is still ``passed`` with its confirmed digest and
     that the original file is present. Any failure aborts before touching the
     release directory — the current stable version never changes.
  2. Stream-copy the original into the independent release directory under a
     unique ``.tmp-*`` name. Copy failures (disk full, IO error) abort.
  3. Re-hash the copy and compare against the confirmed SHA-256, and re-hash
     the source as well, so a source that changed mid-copy is detected.
  4. Atomically ``rename`` the verified temp file to its content-addressed
     final name (the digest itself). Same digest == same bytes, so a
     concurrent/late copy can never overwrite a winner's bytes.
  5. Register the release and move the stable pointer in one
     ``BEGIN IMMEDIATE`` DB transaction. Until that commit, the new copy is
     unreachable: no URL, no page entry, no pointer points at it.

Crash recovery (:func:`sweep_unconfirmed`, run at web startup) deletes every
``.tmp-*`` fragment and every release-directory file without a committed
``releases`` row, so a restart only ever serves the last confirmed version.
"""
from __future__ import annotations

import logging
import os
import re
import sqlite3
import time
import uuid
from pathlib import Path

from . import checksums, config, db

log = logging.getLogger("promotion")

_TMP_PREFIX = ".tmp-"
_COPY_CHUNK = 256 * 1024
_VERSION_RE = re.compile(r"[A-Za-z0-9._+-]{1,64}")


class PromotionError(Exception):
    """User-facing promotion failure. Raising it never changes stable."""


def release_path_for(sha256_hex: str) -> Path:
    return config.RELEASE_DIR / sha256_hex


def _stream_copy(src: Path, dst: Path) -> None:
    """Chunked byte copy with an fsync before return, so write failures
    surface as OSError instead of being hidden in the page cache."""
    delay = config.PROMOTE_COPY_DELAY / 1000.0
    fd_src = os.open(src, os.O_RDONLY)
    fd_dst = os.open(dst, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        while True:
            chunk = os.read(fd_src, _COPY_CHUNK)
            if not chunk:
                break
            # os.write on a regular file may return a short count; loop until
            # the whole chunk is durable so a partial write can never masquerade
            # as a successful copy (the digest re-check would also catch it).
            view = memoryview(chunk)
            while view:
                written = os.write(fd_dst, view)
                view = view[written:]
            if delay:
                # Test hook: widen the window in which two promotions of the
                # same version run concurrently.
                time.sleep(delay)
            if config.PROMOTE_CRASH_STAGE == "copy":
                os.fsync(fd_dst)
                log.error("PROMOTE_CRASH_STAGE=copy: exiting mid-copy, "
                          "temp fragment %s left behind", dst.name)
                os._exit(137)
        os.fsync(fd_dst)
    finally:
        os.close(fd_src)
        os.close(fd_dst)


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    except OSError:
        # Best effort (some filesystems reject this); the startup sweep is the
        # durable backstop.
        log.debug("fsync(%s) skipped", path)
    finally:
        os.close(fd)


def promote(artifact_id: str, version: str) -> sqlite3.Row:
    """Promote one confirmed artifact to ``version`` and move stable to it.

    Raises :class:`PromotionError` on any precondition/copy/verify failure or
    on a lost concurrency race; in all those cases the previous stable
    release remains exactly what it was.
    """
    version = (version or "").strip()
    if not _VERSION_RE.fullmatch(version):
        raise PromotionError(
            "版号仅允许 1–64 个字母、数字或 . _ + - 字符")

    row = db.get_artifact(artifact_id)
    if row is None:
        raise PromotionError("制品不存在，晋级中止")
    if row["status"] != db.ST_PASSED:
        raise PromotionError("仅校验通过（passed）的制品可以晋级，"
                             "当前稳定版保持不变")
    confirmed = row["actual_sha256"]
    if not checksums.is_valid_sha256(confirmed or ""):
        raise PromotionError("制品缺少已确认的 SHA-256，晋级中止")

    src = Path(row["stored_path"])
    if not src.is_file():
        # Missing original: refuse immediately, nothing is created.
        raise PromotionError("原件缺失，晋级中止；当前稳定版保持不变")

    target = release_path_for(confirmed)
    tmp = config.RELEASE_DIR / f"{_TMP_PREFIX}{uuid.uuid4().hex}-{confirmed}"
    try:
        try:
            _stream_copy(src, tmp)
        except OSError as exc:
            raise PromotionError(
                f"复制/写盘失败：{exc}；晋级中止，当前稳定版保持不变")

        # Verify the independent copy against the *confirmed* digest. A source
        # file that changed during copying, or a partial/faulty write, makes
        # this comparison fail and the promotion aborts.
        copy_digest = checksums.sha256_file(str(tmp))
        if copy_digest != confirmed:
            raise PromotionError(
                "副本 SHA-256 与已确认摘要不符（原件在复制中变化或写盘不完整），"
                "晋级中止；当前稳定版保持不变")
        # Re-read the source too: a change that happened to be copied before
        # the hash still counts as "changed during promotion".
        try:
            source_digest = checksums.sha256_file(str(src))
        except OSError as exc:
            raise PromotionError(
                f"复制后原件不可读：{exc}；晋级中止，当前稳定版保持不变")
        if source_digest != confirmed:
            raise PromotionError(
                "原件在复制过程中发生变化，晋级中止；当前稳定版保持不变")

        if target.exists():
            # Content-addressed naming: the final name is the digest, so an
            # existing target can only hold identical bytes. Verify that and
            # reuse it — never overwrite.
            if checksums.sha256_file(str(target)) != confirmed:
                raise PromotionError(
                    "发布目录已存在同名但摘要不符的文件，拒绝覆盖；"
                    "当前稳定版保持不变")
            tmp.unlink(missing_ok=True)
            log.info("release file %s already present with identical bytes; "
                     "reusing it", target.name)
        else:
            os.rename(tmp, target)  # atomic publish inside one directory
            _fsync_dir(config.RELEASE_DIR)

        if config.PROMOTE_CRASH_STAGE == "commit":
            # File is published but the DB transaction has not run: the
            # startup sweep must treat it as an unconfirmed half-copy.
            log.error("PROMOTE_CRASH_STAGE=commit: exiting before DB commit, "
                      "unregistered file %s left behind", target.name)
            os._exit(137)

        try:
            release = db.register_release(
                release_id=uuid.uuid4().hex,
                artifact_id=artifact_id,
                version=version,
                original_name=row["original_name"],
                release_path=str(target),
                sha256=confirmed,
            )
        except db.PromotionConflict as exc:
            # Lost a same-version race (or the confirmed row changed). The
            # pointer still belongs to the winner; our (identical) file stays
            # on disk unreferenced and is harmless/reused next time. The
            # releases.version UNIQUE constraint also surfaces here as the
            # hard backstop for concurrent same-version promotions.
            raise PromotionError(str(exc)) from exc

        log.info("promoted artifact %s to version %s (release %s)",
                 artifact_id, version, release["id"])
        return release
    finally:
        # After a successful rename the temp name no longer exists; on any
        # failure path this removes the half-finished copy straight away.
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            log.exception("failed to remove temp fragment %s", tmp)


def sweep_unconfirmed() -> dict:
    """Restart recovery.

    Remove, before the app serves any traffic:
      * ``.tmp-*`` fragments left by a crash mid-copy or mid-commit;
      * any release-directory file not referenced by a committed ``releases``
        row (a copy whose registration transaction never committed).

    Committed release files and the stable pointer are left untouched, so the
    service resumes serving exactly the last confirmed version.
    """
    config.ensure_dirs()
    db.init_db()
    registered = db.registered_release_paths()
    removed_tmp = 0
    removed_orphan = 0
    for entry in config.RELEASE_DIR.iterdir():
        if not entry.is_file():
            continue
        if entry.name.startswith(_TMP_PREFIX):
            entry.unlink(missing_ok=True)
            removed_tmp += 1
            log.warning("startup sweep: removed unfinished temp fragment %s",
                        entry.name)
        elif str(entry) not in registered:
            entry.unlink(missing_ok=True)
            removed_orphan += 1
            log.warning("startup sweep: removed unregistered release file %s "
                        "(registration never committed)", entry.name)

    stable = db.get_stable()
    if stable is not None and not Path(stable["release_path"]).is_file():
        # The committed pointer's file vanished: an operational incident.
        # Keep the pointer (the DB record is still the confirmed truth) but
        # make the failure loud instead of silently serving another file.
        log.critical("stable release %s (%s) points at missing file %s",
                     stable["id"], stable["version"], stable["release_path"])
    return {"temp_fragments": removed_tmp, "unregistered_files": removed_orphan}
