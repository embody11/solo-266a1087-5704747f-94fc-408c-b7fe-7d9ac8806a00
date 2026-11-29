"""副本创建语义测试（Flask test client + 可注入时钟/复制延迟）。

覆盖需求：
* 输入副本名后只取「开始创建时」各块最新的确认版（复制期间新提交的版本、
  新建的块都不进副本）；
* 复制块数据期间，源卷的读块与提交写入都能完成；
* 创建成功后给出可直接挂到另一实例的目录，该目录作为独立卷可读写且两卷
  此后互不影响；
* 复制失败 / 服务中途退出：半成品不列为可挂载副本，重启后可用原名重试；
* 已完成的副本重启后仍可查到，同名创建也不会覆盖它。

运行：
    FLASK_DEPS=/tmp/flaskdeps python3 -I tests/test_replica.py
"""

import os
import shutil
import sys
import tempfile
import threading
import time
import unittest

_here = os.path.dirname(os.path.abspath(__file__))
_root = os.path.dirname(_here)
for p in (os.environ.get("FLASK_DEPS"), _root):
    if p and p not in sys.path:
        sys.path.insert(0, p)

from app import create_app  # noqa: E402
from app.replica import ReplicaError, ReplicaManager  # noqa: E402
from app.storage import BlockStore  # noqa: E402


class FakeClock:
    def __init__(self):
        self.now = 1_000_000.0

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class ReplicaTestBase(unittest.TestCase):
    ttl = 60.0

    def setUp(self):
        self.clock = FakeClock()
        self.tmp = tempfile.mkdtemp(prefix="vol-replica-")
        self.app = create_app(
            data_dir=self.tmp, ttl_seconds=self.ttl, clock=self.clock,
            replica_copy_delay=0,
        )
        self.client = self.app.test_client()
        self.lease = self._acquire("host-a")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    # -- 小工具 ------------------------------------------------------- #
    def _acquire(self, host="host-a"):
        rv = self.client.post("/api/lease/acquire", json={"host_id": host})
        self.assertEqual(rv.status_code, 201, rv.data)
        return rv.get_json()["lease"]

    def write_block(self, block, data, token=None):
        token = token or self.lease["token"]
        tx = self.client.post(
            "/api/writes/prepare",
            json={"host_id": "host-a", "lease_token": token,
                  "block_id": block, "data": data},
        ).get_json()["transaction"]
        rv = self.client.post(
            f"/api/writes/{tx['transaction_id']}/commit",
            json={"host_id": "host-a"},
        )
        self.assertEqual(rv.status_code, 201, rv.data)

    def create_replica(self, name):
        return self.client.post("/api/replicas", json={"name": name})

    def replica_dir(self, name):
        return os.path.join(self.tmp, "replicas", name)

    def restarted_client(self):
        """模拟服务重启：同一数据目录重新建 app（内存任务/租约全丢）。"""
        app = create_app(
            data_dir=self.tmp, ttl_seconds=self.ttl, clock=self.clock,
            replica_copy_delay=0,
        )
        return app.test_client()


class ReplicaCreateTests(ReplicaTestBase):
    def test_creates_mountable_independent_volume(self):
        self.write_block("blk1", "first")
        self.write_block("blk1", "second-latest")
        self.write_block("blk2", "other-block")

        rv = self.create_replica("repair-1")
        self.assertEqual(rv.status_code, 201, rv.data)
        body = rv.get_json()
        self.assertEqual(body["job"]["status"], "completed")
        replica = body["replica"]
        self.assertEqual(replica["block_count"], 2)
        self.assertEqual(replica["path"], self.replica_dir("repair-1"))

        # 只复制每块的最新确认版：blk1 = "second-latest"
        latest_files = {}
        for blk in replica["blocks"]:
            latest_files[blk["block_id"]] = blk
            d = os.path.join(self.replica_dir("repair-1"), "blocks", blk["block_id"])
            # 历史版本不复制，副本里该块只有一个 v000001
            self.assertEqual(sorted(os.listdir(d)), ["meta.json", "v000001"])
            with open(os.path.join(d, "v000001"), "rb") as fh:
                latest_files[blk["block_id"]]["content"] = fh.read()
        self.assertEqual(latest_files["blk1"]["version"], 2)
        self.assertEqual(latest_files["blk1"]["content"], b"second-latest")
        self.assertEqual(latest_files["blk2"]["content"], b"other-block")

        # 副本目录可作为另一个实例的独立数据卷直接挂载读写
        other_app = create_app(
            data_dir=replica["path"], ttl_seconds=self.ttl,
            clock=FakeClock(),
        )
        other = other_app.test_client()
        rv = other.get("/api/blocks/blk1/read")
        self.assertEqual(rv.status_code, 200)
        self.assertEqual(rv.get_json()["data"], "second-latest")

        lease2 = other.post(
            "/api/lease/acquire", json={"host_id": "host-b"}
        ).get_json()["lease"]
        tx = other.post(
            "/api/writes/prepare",
            json={"host_id": "host-b", "lease_token": lease2["token"],
                  "block_id": "blk1", "data": "written-on-replica"},
        ).get_json()["transaction"]
        rv = other.post(
            f"/api/writes/{tx['transaction_id']}/commit", json={"host_id": "host-b"}
        )
        self.assertEqual(rv.status_code, 201, rv.data)

        # 两卷此后独立：副本上的写入不影响源卷，源卷仍是原内容
        src = self.client.get("/api/blocks/blk1/read").get_json()
        self.assertEqual(src["data"], "second-latest")
        self.assertEqual(src["version"]["version"], 2)
        rep = other.get("/api/blocks/blk1/read").get_json()
        self.assertEqual(rep["data"], "written-on-replica")

        # 源卷继续写入也不会影响已完成的副本
        self.write_block("blk1", "after-replica")
        self.assertEqual(
            other.get("/api/blocks/blk1/read").get_json()["data"],
            "written-on-replica",
        )

    def test_snapshot_point_is_creation_start(self):
        """复制期间发生的新提交 / 新块不进入副本（只取开始时的确认版）。"""
        self.write_block("blk1", "v1-at-start")
        store = BlockStore(self.tmp)

        started = threading.Event()

        def snapshot_then_signal():
            result = original_snapshot()
            started.set()
            return result

        original_snapshot = store.snapshot_latest_versions
        store.snapshot_latest_versions = snapshot_then_signal

        manager = ReplicaManager(
            self.tmp, store, self.clock,
            copy_delay=0.15,
        )
        # 两个块放大复制窗口，确保中途提交来得及发生。
        self.write_block("blk1", "v2-at-start")
        self.write_block("blk2", "blk2-at-start")

        def concurrent_writer():
            # 快照枚举完成后才提交：新版本/新块一定发生在复制期间。
            self.assertTrue(started.wait(timeout=5), "快照枚举未开始")
            self.write_block("blk1", "v3-during-copy")
            self.write_block("blk3", "new-block-during-copy")

        t = threading.Thread(target=concurrent_writer)
        t.start()
        try:
            job = manager.create("snap")
        finally:
            store.snapshot_latest_versions = original_snapshot
        t.join()

        self.assertEqual(job["status"], "completed", job)
        self.assertEqual(job["snapshot_versions"], {"blk1": 2, "blk2": 1})

        rep_dir = os.path.join(self.tmp, "replicas", "snap")
        d = os.path.join(rep_dir, "blocks", "blk1")
        with open(os.path.join(d, "v000001"), "rb") as fh:
            self.assertEqual(fh.read(), b"v2-at-start")
        self.assertFalse(os.path.exists(os.path.join(rep_dir, "blocks", "blk3")))
        # 源卷上前提是这些新写入都已成功落盘
        self.assertEqual(
            self.client.get("/api/blocks/blk1/read").get_json()["data"],
            "v3-during-copy",
        )
        self.assertEqual(
            self.client.get("/api/blocks/blk3/read").get_json()["data"],
            "new-block-during-copy",
        )

    def test_source_reads_and_commits_work_during_copy(self):
        # 同一个 store + 管理器（与生产一致）：复制期间源卷的读块与提交都在
        # 另一个线程真实发生，且全部成功。
        app2 = create_app(
            data_dir=self.tmp, ttl_seconds=self.ttl, clock=self.clock,
            replica_copy_delay=0.25,
        )
        client = app2.test_client()
        manager = app2.config["_replica_manager"]
        lease = client.post(
            "/api/lease/acquire", json={"host_id": "host-a"}
        ).get_json()["lease"]

        def commit(block, data):
            tx = client.post(
                "/api/writes/prepare",
                json={"host_id": "host-a", "lease_token": lease["token"],
                      "block_id": block, "data": data},
            ).get_json()["transaction"]
            rv = client.post(
                f"/api/writes/{tx['transaction_id']}/commit",
                json={"host_id": "host-a"},
            )
            self.assertEqual(rv.status_code, 201, rv.data)

        commit("blk1", "seed")
        commit("blk2", "seed2")

        errors = []
        read_results = []
        commit_state = {}

        def reader():
            try:
                for _ in range(8):
                    rv = client.get("/api/blocks/blk1/read")
                    read_results.append(rv.status_code)
                    if rv.status_code != 200:
                        errors.append(("read", rv.status_code))
            except Exception as exc:  # noqa: BLE001
                errors.append(("read-exc", repr(exc)))

        def writer():
            try:
                commit("blk1", "during-copy")
                commit_state["done"] = True
            except Exception as exc:  # noqa: BLE001
                errors.append(("write-exc", repr(exc)))

        t1 = threading.Thread(target=reader)
        t2 = threading.Thread(target=writer)
        t1.start(); t2.start()
        job = manager.create("busy")
        t1.join(); t2.join()
        self.assertEqual(job["status"], "completed", job)
        self.assertEqual(errors, [])
        self.assertEqual(read_results, [200] * 8)
        self.assertTrue(commit_state.get("done"))
        self.assertEqual(
            client.get("/api/blocks/blk1/read").get_json()["data"],
            "during-copy",
        )
        # 副本内容严格等于快照枚举时记录的版本（与并发写入先后无关）
        snap_blk1 = job["snapshot_versions"]["blk1"]
        self.assertIn(snap_blk1, (1, 2))
        expected = "seed" if snap_blk1 == 1 else "during-copy"
        with open(
            os.path.join(self.tmp, "replicas", "busy", "blocks", "blk1", "v000001"),
            "rb",
        ) as fh:
            self.assertEqual(fh.read().decode(), expected)

    def test_empty_source_creates_empty_mountable_replica(self):
        rv = self.create_replica("empty-rep")
        self.assertEqual(rv.status_code, 201, rv.data)
        rep = rv.get_json()["replica"]
        self.assertEqual(rep["block_count"], 0)
        self.assertTrue(os.path.isdir(os.path.join(rep["path"], "blocks")))
        other = create_app(data_dir=rep["path"], clock=FakeClock())
        self.assertEqual(other.test_client().get("/api/state").status_code, 200)


class ReplicaFailureAndRestartTests(ReplicaTestBase):
    def _manager(self):
        return ReplicaManager(
            self.tmp, BlockStore(self.tmp), self.clock, copy_delay=0
        )

    def test_failed_copy_is_not_listed_and_retry_with_same_name(self):
        self.write_block("blk1", "seed")
        manager = self._manager()

        def boom(*args, **kwargs):
            raise OSError("模拟磁盘复制失败")

        original = manager.source_store.read_version
        manager.source_store.read_version = boom
        job = manager.create("repair-retry")
        self.assertEqual(job["status"], "failed")
        self.assertIn("模拟磁盘复制失败", job["error"])
        # 半成品不列为可挂载副本，也没有最终目录
        self.assertIsNone(manager.get_completed("repair-retry"))
        self.assertEqual(manager.list_completed(), [])
        self.assertFalse(os.path.exists(self.replica_dir("repair-retry")))
        # staging 清理干净
        self.assertEqual(os.listdir(manager.staging_dir), [])

        # 修复后同名重试成功
        manager.source_store.read_version = original
        job2 = manager.create("repair-retry")
        self.assertEqual(job2["status"], "completed", job2)
        self.assertEqual(
            manager.get_completed("repair-retry")["block_count"], 1
        )

    def test_failed_copy_via_api_returns_500_and_keeps_half_product_invisible(self):
        self.write_block("blk1", "seed")

        # 通过 HTTP 触发失败；把管理器包一层，失败注入只在复制阶段发生。
        manager = self.app.config["_replica_manager"]
        original = manager.source_store.read_version
        calls = {"n": 0}

        def failing_read(*args, **kwargs):
            calls["n"] += 1
            raise OSError("模拟复制中断")

        manager.source_store.read_version = failing_read
        try:
            rv = self.create_replica("api-fail")
        finally:
            manager.source_store.read_version = original
        self.assertEqual(rv.status_code, 500, rv.data)
        self.assertEqual(calls["n"], 1)
        body = rv.get_json()
        self.assertEqual(body["job"]["status"], "failed")
        self.assertIsNone(body["replica"])
        self.assertIn("模拟复制中断", body["error"])
        # 页面状态里不出现它
        state = self.client.get("/api/state").get_json()
        self.assertNotIn(
            "api-fail", [r["name"] for r in state["replicas"]]
        )
        self.assertFalse(os.path.exists(self.replica_dir("api-fail")))
        # 同名重试可用
        rv = self.create_replica("api-fail")
        self.assertEqual(rv.status_code, 201, rv.data)

    def test_simulated_crash_mid_copy_then_restart_retry_same_name(self):
        self.write_block("blk1", "seed")
        manager = self._manager()

        def crash(*args, **kwargs):
            raise KeyboardInterrupt("模拟进程中途退出")

        manager.source_store.read_version = crash
        with self.assertRaises(KeyboardInterrupt):
            manager.create("crash-rep")

        # 没有最终目录：半成品不可挂载
        self.assertFalse(os.path.exists(self.replica_dir("crash-rep")))
        self.assertTrue(any(os.listdir(manager.staging_dir)), "应残留 staging")

        # 重启：新 app 启动时清理 staging，页面不列出半成品
        client = self.restarted_client()
        state = client.get("/api/state").get_json()
        self.assertEqual(state["replicas"], [])
        self.assertEqual(state["replica_jobs"], [])
        self.assertEqual(os.listdir(manager.staging_dir), [])

        # 重启后可用原名重试
        rv = client.post("/api/replicas", json={"name": "crash-rep"})
        self.assertEqual(rv.status_code, 201, rv.data)
        self.assertEqual(rv.get_json()["replica"]["block_count"], 1)

    def test_stale_incomplete_final_dir_is_not_mountable(self):
        """即便目录存在但没有完整清单（如外部中断），也不列为副本。"""
        self.write_block("blk1", "seed")
        manager = self._manager()
        bad_dir = self.replica_dir("half-made")
        os.makedirs(os.path.join(bad_dir, "blocks", "blk1"))
        with open(os.path.join(bad_dir, "blocks", "blk1", "v000001"), "wb") as fh:
            fh.write(b"partial")
        self.assertIsNone(manager.get_completed("half-made"))
        self.assertEqual(manager.list_completed(), [])
        # 未完成目录不会被同名创建静默覆盖
        with self.assertRaises(ReplicaError) as cm:
            manager.create("half-made")
        self.assertEqual(cm.exception.status_code, 409)

    def test_completed_replica_survives_restart_and_name_not_overwritten(self):
        self.write_block("blk1", "stable")
        rv = self.create_replica("keep-me")
        self.assertEqual(rv.status_code, 201)
        path = rv.get_json()["replica"]["path"]
        with open(os.path.join(path, "blocks", "blk1", "v000001"), "rb") as fh:
            before = fh.read()

        client = self.restarted_client()
        state = client.get("/api/state").get_json()
        names = [r["name"] for r in state["replicas"]]
        self.assertIn("keep-me", names)
        got = client.get("/api/replicas").get_json()["replicas"]
        self.assertEqual([r["name"] for r in got], ["keep-me"])

        # 源卷内容变了，同名创建仍被拒，旧副本完整保留
        self.write_block("blk1", "changed-after")
        rv = client.post("/api/replicas", json={"name": "keep-me"})
        self.assertEqual(rv.status_code, 409, rv.data)
        self.assertIn("不会覆盖", rv.get_json()["error"])
        with open(os.path.join(path, "blocks", "blk1", "v000001"), "rb") as fh:
            self.assertEqual(fh.read(), before)
        self.assertEqual(before, b"stable")


class ReplicaValidationTests(ReplicaTestBase):
    def test_invalid_names(self):
        for name in ["", " ", "../escape", "a/b", ".hidden", "-dash", "x" * 64,
                     "中文名"]:
            rv = self.create_replica(name)
            self.assertEqual(rv.status_code, 400, (name, rv.data))

    def test_missing_name(self):
        rv = self.client.post("/api/replicas", json={})
        self.assertEqual(rv.status_code, 400)

    def test_concurrent_same_name_rejected(self):
        self.write_block("blk1", "seed")
        manager = ReplicaManager(
            self.tmp, BlockStore(self.tmp), self.clock, copy_delay=0.3
        )

        results = {}

        def first():
            results["first"] = manager.create("dup")

        t = threading.Thread(target=first)
        t.start()
        time.sleep(0.05)
        with self.assertRaises(ReplicaError) as cm:
            manager.create("dup")
        self.assertEqual(cm.exception.status_code, 409)
        t.join()
        self.assertEqual(results["first"]["status"], "completed")


if __name__ == "__main__":
    unittest.main(verbosity=2)
