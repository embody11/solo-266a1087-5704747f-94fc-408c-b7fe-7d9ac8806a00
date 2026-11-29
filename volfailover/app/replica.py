"""共享卷副本（演练文件系统修复用）。

创建语义
--------
* 副本名即目录名，最终落在 ``<data_dir>/replicas/<副本名>/``，目录里是一份
  完整、可独立挂载的数据卷（``blocks/`` + ``replica.json`` 清单），另一个
  实例把 ``VOL_DATA_DIR`` 指向它即可独立读写。
* 开始创建时只在源卷上做一次「快照枚举」：记录每个块当时最新的已确认版本号。
  之后逐块复制这些**不可变的版本文件**。复制期间源卷新提交的版本、新建的块
  都不会进入本副本。
* 快照枚举只短暂持有 BlockStore 的锁；复制数据阶段完全在锁外进行，因此复制
  期间源卷的「读块」与「提交写入」都能正常完成。
* 所有块先写进 ``replicas/.staging/`` 下的临时目录，逐文件 fsync，清单最后
  写入，再整体原子 rename 到最终目录。最终目录一旦出现就一定是完整副本。
* 复制失败（或进程中途退出）时不会产生最终目录；残留的 staging 目录在下次
  服务启动时清理，页面只列出带完整清单的最终目录，绝不把半成品标成可挂载。
  失败后（以及重启后）可以用同一个副本名重新创建。

清单 ``replica.json``::

    {
      "format": 1,
      "name": "repair-1",
      "complete": true,
      "created_at": 1700000000.0,
      "source_data_dir": "/data",
      "blocks": [{"block_id": "...", "version": 3, "size": 12, "sha256": "..."}],
      "block_count": 1,
      "total_bytes": 12
    }
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import threading
import time
import uuid
from collections import OrderedDict
from typing import Callable, Optional

from .storage import (
    BlockStore,
    BlockVersion,
    atomic_write_bytes,
    atomic_write_json,
    fsync_directory,
)

REPLICA_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,62}$")
MANIFEST_NAME = "replica.json"
STAGING_DIRNAME = ".staging"
JOB_HISTORY_SIZE = 50
MANIFEST_FORMAT = 1


class ReplicaError(Exception):
    """副本操作被拒绝（名称非法、同名已存在、正在创建等）。"""

    def __init__(self, status_code: int, message: str, details: Optional[dict] = None):
        super().__init__(message)
        self.status_code = status_code
        self.message = message
        self.details = details or {}


class ReplicaManager:
    def __init__(
        self,
        data_dir: str,
        source_store: BlockStore,
        clock: Callable[[], float],
        *,
        copy_delay: float = 0.0,
        log: Optional[Callable[..., None]] = None,
    ):
        self.data_dir = os.path.abspath(data_dir)
        self.replicas_dir = os.path.join(self.data_dir, "replicas")
        self.staging_dir = os.path.join(self.replicas_dir, STAGING_DIRNAME)
        self.source_store = source_store
        self._clock = clock
        self.copy_delay = max(0.0, float(copy_delay))
        self._log = log or (lambda *a, **k: None)

        os.makedirs(self.staging_dir, exist_ok=True)
        self._lock = threading.RLock()
        self._jobs: "OrderedDict[str, dict]" = OrderedDict()
        self._active_names: dict[str, str] = {}  # 副本名 -> 正在执行的 job_id

        # 上次进程如果在中途退出，会留下 .staging/*；它们永远不是可挂载副本，
        # 启动时直接清理，使同名创建可以在重启后重试。
        self._cleanup_staging()

    # ------------------------------------------------------------------ #
    # 目录 / 名称
    # ------------------------------------------------------------------ #
    def _final_dir(self, name: str) -> str:
        return os.path.join(self.replicas_dir, name)

    @staticmethod
    def normalize_name(raw: object) -> str:
        name = str(raw or "").strip()
        if not REPLICA_NAME_RE.match(name):
            raise ReplicaError(
                400,
                "副本名非法：仅允许字母、数字、点、下划线、连字符，"
                "长度 1-63，且必须以字母或数字开头",
                {"name": name},
            )
        return name

    def _cleanup_staging(self) -> None:
        try:
            entries = os.listdir(self.staging_dir)
        except FileNotFoundError:
            return
        for entry in entries:
            path = os.path.join(self.staging_dir, entry)
            try:
                if os.path.isdir(path) and not os.path.islink(path):
                    shutil.rmtree(path)
                else:
                    os.unlink(path)
            except OSError:
                # 清理尽力而为；无法删除也不会被当作可挂载副本。
                pass

    # ------------------------------------------------------------------ #
    # 已完成的副本（完全以磁盘为准，重启后仍可查到）
    # ------------------------------------------------------------------ #
    def _read_manifest(self, name: str) -> Optional[dict]:
        if not REPLICA_NAME_RE.match(name or ""):
            return None
        manifest_path = os.path.join(self._final_dir(name), MANIFEST_NAME)
        if not os.path.isfile(manifest_path):
            return None
        try:
            with open(manifest_path, "r", encoding="utf-8") as fh:
                manifest = json.load(fh)
        except (OSError, ValueError):
            return None
        if not isinstance(manifest, dict):
            return None
        if manifest.get("complete") is not True:
            return None
        if manifest.get("name") != name:
            return None
        if not os.path.isdir(os.path.join(self._final_dir(name), "blocks")):
            return None
        return manifest

    def _view(self, name: str, manifest: dict) -> dict:
        blocks = manifest.get("blocks") or []
        return {
            "name": name,
            "path": self._final_dir(name),
            "complete": True,
            "created_at": manifest.get("created_at"),
            "block_count": int(manifest.get("block_count", len(blocks))),
            "total_bytes": int(manifest.get("total_bytes", 0)),
            "source_data_dir": manifest.get("source_data_dir"),
            "blocks": blocks,
        }

    def get_completed(self, name: str) -> Optional[dict]:
        manifest = self._read_manifest(name)
        return self._view(name, manifest) if manifest is not None else None

    def list_completed(self) -> list[dict]:
        try:
            entries = sorted(os.listdir(self.replicas_dir))
        except FileNotFoundError:
            return []
        result: list[dict] = []
        for name in entries:
            if name.startswith("."):
                continue
            path = self._final_dir(name)
            if not os.path.isdir(path):
                continue
            manifest = self._read_manifest(name)
            if manifest is not None:
                result.append(self._view(name, manifest))
        return result

    # ------------------------------------------------------------------ #
    # 任务视图
    # ------------------------------------------------------------------ #
    def list_jobs(self) -> list[dict]:
        with self._lock:
            return [dict(job) for job in reversed(self._jobs.values())]

    def get_job(self, job_id: str) -> Optional[dict]:
        with self._lock:
            job = self._jobs.get(job_id)
            return dict(job) if job else None

    def _update_job(self, job_id: str, **fields) -> None:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is not None:
                job.update(fields)

    # ------------------------------------------------------------------ #
    # 创建
    # ------------------------------------------------------------------ #
    def create(self, raw_name: object) -> dict:
        """同步创建一份副本，返回任务结果（status=completed|failed）。

        名称冲突 / 名称非法会直接抛 ``ReplicaError``。复制失败不会抛异常，
        而是返回 ``status=failed`` 的任务，方便页面展示失败原因。
        """
        name = self.normalize_name(raw_name)
        now = self._clock()

        with self._lock:
            if self._read_manifest(name) is not None:
                raise ReplicaError(
                    409,
                    f"副本 {name} 已完成，同名创建不会覆盖它",
                    {"name": name, "path": self._final_dir(name)},
                )
            if name in self._active_names:
                raise ReplicaError(
                    409,
                    f"副本 {name} 正在创建中，请等待当前创建结束",
                    {"name": name},
                )
            if os.path.exists(self._final_dir(name)):
                raise ReplicaError(
                    409,
                    f"目录 {self._final_dir(name)} 已存在，不会覆盖",
                    {"name": name, "path": self._final_dir(name)},
                )

            job_id = f"rep-{uuid.uuid4().hex[:12]}"
            job = {
                "job_id": job_id,
                "name": name,
                "status": "running",
                "created_at": now,
                "started_at": now,
                "finished_at": None,
                "blocks_total": 0,
                "blocks_copied": 0,
                "bytes_copied": 0,
                "snapshot_versions": {},
                "path": None,
                "error": None,
                "replica": None,
            }
            self._jobs[job_id] = job
            self._active_names[name] = job_id
            while len(self._jobs) > JOB_HISTORY_SIZE:
                self._jobs.popitem(last=False)

        self._log(
            "replica-started",
            f"开始创建副本 {name}（快照原卷此时各块最新确认版）",
            replica=name,
            job_id=job_id,
        )
        self._execute(job_id, name)
        with self._lock:
            return dict(self._jobs[job_id])

    def _execute(self, job_id: str, name: str) -> None:
        final_dir = self._final_dir(name)
        stage_dir = os.path.join(
            self.staging_dir, f"{job_id}-{uuid.uuid4().hex[:8]}-{name}"
        )
        moved = False
        try:
            # 1) 快照枚举：只在极短时间内持有源卷存储锁，取得「开始创建时」
            #    每个块最新的已确认版本号。之后的复制全部基于这些不可变文件。
            snapshot: list[BlockVersion] = (
                self.source_store.snapshot_latest_versions()
            )
            self._update_job(
                job_id,
                blocks_total=len(snapshot),
                snapshot_versions={
                    meta.block_id: meta.version for meta in snapshot
                },
            )

            os.makedirs(os.path.join(stage_dir, "blocks"), exist_ok=False)
            copied_blocks: list[dict] = []
            total_bytes = 0

            # 2) 逐块复制快照版本；全程不持有源卷锁，读块/提交可并行完成。
            for meta in snapshot:
                if self.copy_delay > 0:
                    # 演示/测试用：放慢复制，便于观察复制期间源卷仍可读写。
                    time.sleep(self.copy_delay)
                raw = self.source_store.read_version(meta.block_id, meta.version)
                digest = hashlib.sha256(raw).hexdigest()

                block_dir = os.path.join(stage_dir, "blocks", meta.block_id)
                atomic_write_bytes(os.path.join(block_dir, "v000001"), raw)
                # 副本是一个独立的新卷，版本从 1 开始；保留源写入来源便于溯源。
                atomic_write_json(
                    os.path.join(block_dir, "meta.json"),
                    {
                        "block_id": meta.block_id,
                        "version": 1,
                        "size": len(raw),
                        "lease_token": meta.lease_token,
                        "host_id": meta.host_id,
                        "transaction_id": meta.transaction_id,
                        "committed_at": meta.committed_at,
                    },
                )
                fsync_directory(block_dir)

                copied_blocks.append(
                    {
                        "block_id": meta.block_id,
                        "version": meta.version,
                        "size": len(raw),
                        "sha256": digest,
                    }
                )
                total_bytes += len(raw)
                self._update_job(
                    job_id,
                    blocks_copied=len(copied_blocks),
                    bytes_copied=total_bytes,
                )

            copied_blocks.sort(key=lambda b: b["block_id"])
            manifest = {
                "format": MANIFEST_FORMAT,
                "name": name,
                "complete": True,
                "created_at": self._clock(),
                "source_data_dir": self.source_store.data_dir,
                "blocks": copied_blocks,
                "block_count": len(copied_blocks),
                "total_bytes": total_bytes,
            }
            # 清单最后写入 staging；随后整体原子 rename，最终目录必然完整。
            atomic_write_json(os.path.join(stage_dir, MANIFEST_NAME), manifest)
            fsync_directory(os.path.join(stage_dir, "blocks"))
            fsync_directory(stage_dir)

            with self._lock:
                if self._read_manifest(name) is not None or os.path.exists(final_dir):
                    raise ReplicaError(
                        409,
                        f"副本 {name} 已存在，同名创建不会覆盖它",
                        {"name": name, "path": final_dir},
                    )
                os.rename(stage_dir, final_dir)
                moved = True
            fsync_directory(self.replicas_dir)

            replica = self._view(name, manifest)
            self._update_job(
                job_id,
                status="completed",
                finished_at=self._clock(),
                path=final_dir,
                replica=replica,
            )
            self._log(
                "replica-created",
                f"副本 {name} 创建完成：{len(copied_blocks)} 个块、"
                f"{total_bytes} 字节，目录 {final_dir}",
                replica=name,
                job_id=job_id,
                path=final_dir,
            )
        except Exception as exc:  # noqa: BLE001 - 失败要把任务置为 failed
            if not moved:
                shutil.rmtree(stage_dir, ignore_errors=True)
            self._update_job(
                job_id,
                status="failed",
                finished_at=self._clock(),
                error=str(exc),
            )
            self._log(
                "replica-failed",
                f"副本 {name} 创建失败：{exc}（半成品未列为可挂载副本）",
                replica=name,
                job_id=job_id,
            )
        finally:
            with self._lock:
                if self._active_names.get(name) == job_id:
                    self._active_names.pop(name, None)
