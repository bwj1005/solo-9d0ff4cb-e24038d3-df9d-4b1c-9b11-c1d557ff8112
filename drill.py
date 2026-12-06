"""演练副本管理：从正式 SQLite 库在线构建可写副本，并管理副本换版。

核心保证
========

1. **同一已提交状态**：用 SQLite 在线 backup API 整库复制，商品、调价流水、
   撤销回执（``undo_results``）与审计记录来自同一个一致性快照；复制开始前已
   提交的改动一定在副本里。
2. **正式库照常读写**：backup 只在源库取读锁，不阻塞正式库的写事务；复制在
   临时文件中进行，失败只删临时文件，旧副本不受影响。
3. **建好才接替**：临时副本通过完整性校验后才原子写入 ``current.json`` 切换
   “当前代”，切换前的请求始终看到旧副本。
4. **旧页面写入被退回**：每次成功换版 ``generation`` 加一；演练写入必须携带
   与当前代一致的 epoch，否则 409 拒绝。
5. **换版时在途写入不串库**：写入受理时把具体副本文件路径“钉住”，在途请求
   即便遇到换版也只可能写旧副本（允许收尾）或被退回，永远碰不到新副本和正式
   库；旧副本在最后一个钉住释放后才删除文件。
"""
from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

import db

CURRENT_JSON = "current.json"
LOCK_NAME = ".refresh.lock"
TMP_PREFIX = ".tmp-drill-"
DB_PREFIX = "drill-"

# 单次复制的暂停上限（毫秒），仅用于演示/自测复制窗口。
MAX_COPY_PAUSE_MS = 10_000
# backup 每批页数：取 1 页，小库也能产生多次进度回调，复制窗口可被观测。
BACKUP_PAGES = 1


class DrillError(Exception):
    """演练流程内可展示给调用方的错误。"""

    def __init__(
        self,
        message: str,
        *,
        http_status: int = 500,
        details: dict[str, Any] | None = None,
    ):
        super().__init__(message)
        self.message = message
        self.http_status = http_status
        self.details = details or {}


@dataclass(frozen=True)
class DrillState:
    """当前演练副本的句柄：代际、文件路径与构建元数据。"""

    generation: int
    db_path: str
    meta: dict[str, Any]


# --------------------------------------------------------------------------
# 文件辅助
# --------------------------------------------------------------------------
def _sidecars(path: str | os.PathLike[str]) -> list[str]:
    text = str(path)
    return [text, text + "-wal", text + "-shm"]


def delete_db_files(path: str | os.PathLike[str]) -> None:
    for candidate in _sidecars(path):
        try:
            os.remove(candidate)
        except FileNotFoundError:
            pass


def _checksum(conn: sqlite3.Connection) -> dict[str, str]:
    """关键表的顺序指纹，用于确认副本与快照一致（不依赖行数巧合）。"""

    def scalar(sql: str) -> str:
        return conn.execute(sql).fetchone()[0] or ""

    return {
        "products": scalar(
            "SELECT COALESCE(GROUP_CONCAT(part, '|'), '') FROM ("
            " SELECT id || ':' || sku || ':' || base_price_cents AS part"
            " FROM products ORDER BY id)"
        ),
        "batches": scalar(
            "SELECT COALESCE(GROUP_CONCAT(part, '|'), '') FROM ("
            " SELECT id || ':' || status || ':' || COALESCE(revoked_at, '') AS part"
            " FROM batches ORDER BY id)"
        ),
        "adjustments": scalar(
            "SELECT COALESCE(GROUP_CONCAT(part, '|'), '') FROM ("
            " SELECT id || ':' || batch_id || ':' || product_id || ':' || op || ':'"
            " || value_cents AS part FROM adjustments ORDER BY id)"
        ),
        "undo_results": scalar(
            "SELECT COALESCE(GROUP_CONCAT(part, '|'), '') FROM ("
            " SELECT batch_id || ':' || created_at AS part"
            " FROM undo_results ORDER BY batch_id)"
        ),
    }


def _probe(conn: sqlite3.Connection) -> dict[str, Any]:
    counts = {
        table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        for table in ("products", "batches", "adjustments", "undo_results", "undo_attempts")
    }
    counts["max_batch_id"] = conn.execute(
        "SELECT COALESCE(MAX(id), 0) FROM batches"
    ).fetchone()[0]
    counts["checksum"] = _checksum(conn)
    return counts


class DrillManager:
    """演练副本的构建、切换、钉住与回收。"""

    def __init__(self, prod_db_path: str | os.PathLike[str], drill_dir: str | os.PathLike[str]):
        self.prod_db_path = str(prod_db_path)
        self.dir = Path(drill_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._current: DrillState | None = None
        # db_path -> 在途写入数；钉住中的旧副本不能删文件。
        self._pins: dict[str, int] = {}
        # 已换版但仍有在途写入的旧副本。
        self._retired: set[str] = set()
        self.refreshing = False
        self._lock_fd = open(self.dir / LOCK_NAME, "a+")
        self._adopt()

    # ---- 启动恢复 -------------------------------------------------------
    def _adopt(self) -> None:
        """进程启动时接管磁盘上的副本：清临时文件、读 current.json。"""
        with self._lock:
            for tmp in self.dir.glob(TMP_PREFIX + "*"):
                delete_db_files(tmp)
            meta = self._read_current_json()
            if meta is None:
                # 没有可信的当前代，遗留的副本文件都是孤儿。
                for orphan in self.dir.glob(DB_PREFIX + "*.db"):
                    delete_db_files(orphan)
                return
            db_file = self.dir / meta["db_file"]
            if not db_file.exists():
                # 指针损坏：搁置指针，孤儿文件下轮复制时清理。
                (self.dir / CURRENT_JSON).rename(
                    self.dir / f"current.bak-{db.utc_now().replace(':', '')}.json"
                )
                return
            self._current = DrillState(int(meta["generation"]), str(db_file), meta)

    def _read_current_json(self) -> dict[str, Any] | None:
        path = self.dir / CURRENT_JSON
        if not path.exists():
            return None
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return None

    def _write_current_json(self, meta: dict[str, Any]) -> None:
        target = self.dir / CURRENT_JSON
        tmp = self.dir / (CURRENT_JSON + ".tmp")
        tmp.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, target)

    # ---- 查询 -----------------------------------------------------------
    def current(self) -> DrillState | None:
        with self._lock:
            return self._current

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "available": self._current is not None,
                "refreshing": self.refreshing,
                "generation": self._current.generation if self._current else None,
                "meta": self._current.meta if self._current else None,
            }

    # ---- 写入钉住 -------------------------------------------------------
    @contextmanager
    def pin_for_write(self, epoch: Any):
        """校验 epoch 并钉住当前副本，返回 :class:`DrillState`。

        换版后旧页面携带旧 epoch 调用会得到 409；在换版前已进入上下文的
        请求继续持有旧副本路径，写事务只落在那个文件上。
        """
        with self._lock:
            state = self._current
            if state is None:
                raise DrillError(
                    "演练副本尚未创建，请先在演练页创建副本。", http_status=404
                )
            try:
                page_generation = int(epoch)
            except (TypeError, ValueError):
                raise DrillError(
                    "请求缺少有效的演练版本号（epoch），请重新打开演练页。",
                    http_status=400,
                )
            if page_generation != state.generation:
                raise DrillError(
                    f"演练库已换到第 {state.generation} 代，本页面还停留在第 "
                    f"{page_generation} 代；请重新打开演练页后再操作。",
                    http_status=409,
                    details={
                        "code": "stale_epoch",
                        "current_generation": state.generation,
                        "page_generation": page_generation,
                    },
                )
            self._pins[state.db_path] = self._pins.get(state.db_path, 0) + 1
        # 锁在上面的 with 结束时释放，pin 计数保留；调用方的写事务在锁外
        # 执行，避免长时间占用管理器锁。
        try:
            yield state
        finally:
            with self._lock:
                remaining = self._pins.get(state.db_path, 0) - 1
                if remaining <= 0:
                    self._pins.pop(state.db_path, None)
                    if state.db_path in self._retired:
                        # 最后一个在途写入收尾了，旧副本文件可以回收。
                        self._retired.discard(state.db_path)
                        delete_db_files(state.db_path)
                else:
                    self._pins[state.db_path] = remaining

    # ---- 复制 / 换版 -----------------------------------------------------
    def refresh(
        self,
        *,
        copy_pause_ms: int = 0,
        fault: str | None = None,
        progress: Callable[[int, int], None] | None = None,
    ) -> dict[str, Any]:
        """从正式库构建新一代副本并原子切换；失败时旧副本保持可用。"""
        if fault not in (None, "backup", "verify"):
            raise DrillError(f"未知故障注入类型：{fault!r}", http_status=400)
        copy_pause_ms = max(0, min(int(copy_pause_ms or 0), MAX_COPY_PAUSE_MS))

        # 进程间互斥（多 worker 时同样安全），进程内再用线程锁保护状态。
        fcntl.flock(self._lock_fd, fcntl.LOCK_EX)
        try:
            with self._lock:
                return self._refresh_locked(copy_pause_ms, fault, progress)
        finally:
            fcntl.flock(self._lock_fd, fcntl.LOCK_UN)

    def _refresh_locked(
        self,
        copy_pause_ms: int,
        fault: str | None,
        progress: Callable[[int, int], None] | None,
    ) -> dict[str, Any]:
        self.refreshing = True
        old = self._current
        generation = (old.generation + 1) if old else 1
        # 临时文件名带 uuid：绝不与任何历史/当前副本同名，避免 os.replace
        # 或防御性清理误删仍被在途写入钉住的旧副本。
        tmp_path = self.dir / f"{TMP_PREFIX}{generation}-{os.getpid()}-{uuid.uuid4().hex[:8]}.db"
        try:
            # 复制前的正式库基线：复制开始前已提交的内容必须全部进副本。
            baseline = self._probe_prod()
            self._online_backup(tmp_path, copy_pause_ms, fault, progress)
            if fault == "verify":
                # 模拟副本落盘后内容损坏：删掉流水行，行数/指纹校验必须拦下，
                # 且文件本身仍可正常打开（区别于复制阶段的 I/O 故障）。
                sabotaged = sqlite3.connect(str(tmp_path), timeout=15)
                try:
                    sabotaged.execute("PRAGMA foreign_keys = OFF")
                    sabotaged.execute("DELETE FROM adjustments")
                    sabotaged.commit()
                finally:
                    sabotaged.close()
            meta, prod_moved = self._warm_and_verify(tmp_path, baseline)

            final_path = self.dir / f"{DB_PREFIX}{generation}.db"
            delete_db_files(final_path)  # 同名理论上不存在，防御性清理。
            os.replace(tmp_path, final_path)

            meta.update(
                generation=generation,
                db_file=final_path.name,
                source_db=Path(self.prod_db_path).name,
            )
            self._write_current_json(meta)
            self._current = DrillState(generation, str(final_path), meta)
            if old is not None:
                self._retire(old.db_path)
            # 保留：新副本，以及仍被在途写入钉住的旧副本（含本次退休的）。
            keep = {str(final_path)} | set(self._pins.keys())
            self._gc_orphans(keep=keep)
            return {
                "old_generation": old.generation if old else None,
                "prod_moved_during_copy": prod_moved,
                **meta,
            }
        except DrillError:
            delete_db_files(tmp_path)
            raise
        except sqlite3.Error as exc:  # 复制阶段的 SQLite 故障统一包装。
            delete_db_files(tmp_path)
            raise DrillError(
                f"演练副本复制失败，已保留旧副本：{exc}",
                http_status=500,
                details={"code": "copy_failed", "old_generation": old.generation if old else None},
            ) from exc
        finally:
            self.refreshing = False

    def _probe_prod(self) -> dict[str, Any]:
        conn = sqlite3.connect(self.prod_db_path, timeout=15)
        try:
            return _probe(conn)
        finally:
            conn.close()

    def _online_backup(
        self,
        tmp_path: Path,
        copy_pause_ms: int,
        fault: str | None,
        progress: Callable[[int, int], None] | None,
    ) -> None:
        """SQLite 在线备份，冻结复制开始时的已提交状态。

        源连接先开一个读事务（WAL 下只取读标记，不阻塞正式库写事务），再
        执行 backup：备份内容严格等于该读事务看到的快照，复制期间正式库新
        提交的写入不会串入本副本。
        """
        source = sqlite3.connect(self.prod_db_path, timeout=15)
        target = sqlite3.connect(str(tmp_path), timeout=15)
        fired = {"n": 0}
        try:
            source.execute("BEGIN")  # WAL 下不阻塞其它连接读写。
            # WAL 的读事务在第一次读时才固定快照：这里显式读一次，保证随后
            # backup 复制的是“复制开始时”的已提交状态，而不是备份过程中漂移
            # 的最新状态（读标记不阻塞正式库的写事务）。
            source.execute("SELECT COUNT(*) FROM sqlite_schema").fetchone()

            def on_progress(status: int, remaining: int, total: int) -> None:
                fired["n"] += 1
                if progress is not None:
                    # 对外回调只暴露剩余/总页数，隐藏 sqlite 的 status 位。
                    progress(remaining, total)
                if copy_pause_ms:
                    # 每步最多睡 1 秒，整体不超过调用方申请的时长。
                    time.sleep(min(copy_pause_ms, 1000) / 1000)
                if fault == "backup":
                    raise sqlite3.OperationalError("injected backup I/O fault")

            # 关键字参数，兼容 Python 3.11/3.12 的 backup 签名。
            source.backup(target, pages=BACKUP_PAGES, progress=on_progress, sleep=0.0)
            if fault == "backup" and fired["n"] <= 1:
                # 极小库可能一步复制完，保证故障注入仍然生效。
                raise sqlite3.OperationalError("injected backup I/O fault")
        finally:
            # 先关 target 再结束源事务：异常路径下两者都会被回滚/关闭。
            target.close()
            source.rollback()
            source.close()

    def _warm_and_verify(
        self, tmp_path: Path, baseline: dict[str, Any]
    ) -> tuple[dict[str, Any], bool]:
        conn = sqlite3.connect(str(tmp_path), timeout=15)
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
            if integrity != "ok":
                raise DrillError(
                    f"演练副本完整性校验失败（integrity_check={integrity}），已保留旧副本。",
                    details={"code": "verify_failed"},
                )
            fk_violations = conn.execute("PRAGMA foreign_key_check").fetchall()
            if fk_violations:
                raise DrillError(
                    "演练副本外键校验失败，已保留旧副本。",
                    details={"code": "verify_failed", "violations": len(fk_violations)},
                )

            copied = _probe(conn)
            for table in ("products", "batches", "adjustments", "undo_results", "undo_attempts"):
                if copied[table] < baseline[table]:
                    raise DrillError(
                        f"演练副本缺少 {table} 数据（{copied[table]} < {baseline[table]}），已保留旧副本。",
                        details={"code": "verify_failed"},
                    )
            if copied["max_batch_id"] < baseline["max_batch_id"]:
                raise DrillError(
                    "演练副本未覆盖复制开始前已提交的批次，已保留旧副本。",
                    details={"code": "verify_failed"},
                )

            # 复制期间正式库若照常发生了写入，只做下限校验；否则要求指纹完全一致。
            prod_now = self._probe_prod()
            prod_moved = any(
                prod_now[table] != baseline[table]
                for table in ("products", "batches", "adjustments", "undo_results", "undo_attempts")
            ) or prod_now["max_batch_id"] != baseline["max_batch_id"]
            if not prod_moved and copied["checksum"] != baseline["checksum"]:
                raise DrillError(
                    "演练副本与正式库快照指纹不一致，已保留旧副本。",
                    details={"code": "verify_failed"},
                )

            undo_row = conn.execute(
                "SELECT batch_id FROM undo_results LIMIT 1"
            ).fetchone()
            meta = {
                "created_at": db.utc_now(),
                "product_count": copied["products"],
                "batch_count": copied["batches"],
                "max_batch_id": copied["max_batch_id"],
                "undo_success_batch_id": undo_row[0] if undo_row else None,
                "checksum": copied["checksum"],
            }
            return meta, prod_moved
        finally:
            conn.close()

    def _retire(self, path: str) -> None:
        if self._pins.get(path, 0):
            self._retired.add(path)  # 等最后一个在途写入释放后回收。
        else:
            delete_db_files(path)
        # 若文件此前已被回收（例如再次换版），重复删除是空操作，不报错。

    def _gc_orphans(self, *, keep: set[str]) -> None:
        keep_names = {Path(p).name for p in keep}
        for orphan in self.dir.glob(DB_PREFIX + "*.db"):
            if orphan.name not in keep_names:
                delete_db_files(orphan)
