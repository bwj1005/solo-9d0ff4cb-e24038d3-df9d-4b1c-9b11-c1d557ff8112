"""Tests for the drill (writable-copy) workflow.

Run with:  PYTHONPATH=. python3 -m pytest tests/test_drill.py -q

Covers:
- copy contains one committed snapshot (prices, ledger, undo receipts together);
- production stays readable and writable while the copy is running;
- a failed refresh leaves the previous copy usable;
- after a switch, writes carrying the old epoch are rejected (409);
- a write already admitted at switch time finishes on the old copy and can
  never land on the new copy or the production database;
- drill writes never touch production.
"""
from __future__ import annotations

import threading
import time

import pytest

import db
import drill
import recovery
from app import create_app


@pytest.fixture()
def paths(tmp_path):
    prod = tmp_path / "prices.db"
    drill_dir = tmp_path / "drill"
    db.init_db(prod)
    return str(prod), str(drill_dir)


@pytest.fixture()
def manager(paths):
    prod, drill_dir = paths
    return drill.DrillManager(prod, drill_dir)


@pytest.fixture()
def client(paths):
    prod, drill_dir = paths
    app = create_app(
        {
            "TESTING": True,
            "DATABASE": prod,
            "DRILL_DIR": drill_dir,
            "DRILL_ENABLE_FAULTS": True,
        }
    )
    return app.test_client(), prod, drill_dir, app.extensions["drill_manager"]


def prices(path):
    return {row["id"]: row["current_price_cents"] for row in db.state_snapshot(path)["products"]}


def checksum(path):
    import sqlite3

    conn = sqlite3.connect(path)
    try:
        return drill._checksum(conn)
    finally:
        conn.close()


# --------------------------------------------------------------------------
# 复制内容与一致性
# --------------------------------------------------------------------------
def test_first_copy_matches_committed_snapshot(manager, paths):
    prod, _ = paths
    info = manager.refresh()
    assert info["generation"] == 1
    state = manager.current()
    assert state is not None and state.generation == 1
    # 商品现价、流水、撤销回执来自同一状态。
    assert prices(state.db_path) == prices(prod)
    assert checksum(state.db_path) == checksum(prod)
    snapshot = db.state_snapshot(state.db_path)
    assert [b["id"] for b in snapshot["batches"]] == [1, 2, 3]
    assert snapshot["undo_success_batch_id"] is None


def test_copy_includes_everything_committed_before_copy_started(manager, paths):
    prod, _ = paths
    # 正式库先发生一批调价 + 一次成功撤销，撤销回执也要进副本。
    db.create_batch(prod, title="正式调价", mode="increase", product_ids=[1], amount_cents=200)
    recovery.undo_batch(prod, 3)
    assert db.state_snapshot(prod)["undo_success_batch_id"] == 3

    info = manager.refresh()
    state = manager.current()
    assert info["undo_success_batch_id"] == 3
    assert checksum(state.db_path) == checksum(prod)
    assert prices(state.db_path) == prices(prod)
    copied = db.state_snapshot(state.db_path)
    assert any(b["title"] == "正式调价" for b in copied["batches"])
    assert copied["undo_success_batch_id"] == 3


def test_production_stays_writable_during_copy(manager, paths):
    prod, _ = paths
    manager.refresh()  # 第一代

    observed = {}

    def write_prod_during_window():
        # 由独立连接/线程在复制窗口内写正式库，模拟真实并发（不能用备份
        # 线程自己的连接，同一连接持备份读锁时写自己会自锁）。
        result = db.create_batch(
            prod, title="复制期间正式调价", mode="increase",
            product_ids=[4], amount_cents=333,
        )
        observed["done"] = result["batch_id"]

    writer = threading.Thread(target=write_prod_during_window)

    def during(remaining, total):
        if not writer.is_alive() and "done" not in observed:
            writer.start()

    info = manager.refresh(copy_pause_ms=300, progress=during)
    writer.join(timeout=5)
    assert observed["done"] > 3
    # 正式库的写真实落库。
    prod_snapshot = db.state_snapshot(prod)
    assert any(b["title"] == "复制期间正式调价" for b in prod_snapshot["batches"])
    # 副本快照冻结于复制开始时，不含窗口内提交的批次。
    state = manager.current()
    assert state.generation == 2
    copied = db.state_snapshot(state.db_path)
    assert info["prod_moved_during_copy"] is True
    assert copied["batches"][-1]["id"] < observed["done"]
    assert all(b["title"] != "复制期间正式调价" for b in copied["batches"])
    # 再刷新一次，新副本必须把已提交的正式调价带进来。
    manager.refresh()
    newest = db.state_snapshot(manager.current().db_path)
    assert any(b["title"] == "复制期间正式调价" for b in newest["batches"])


# --------------------------------------------------------------------------
# 复制失败：旧副本仍可用
# --------------------------------------------------------------------------
def test_failed_backup_keeps_previous_copy(manager, paths):
    info1 = manager.refresh()
    old_path = manager.current().db_path
    with pytest.raises(drill.DrillError) as exc:
        manager.refresh(fault="backup")
    assert exc.value.http_status == 500
    state = manager.current()
    assert state.generation == info1["generation"]
    assert state.db_path == old_path
    # 旧副本仍然可读可写。
    db.create_batch(old_path, title="旧副本补录", mode="set", product_ids=[1], amount_cents=3000)
    assert prices(old_path)[1] == 3000


def test_failed_verify_keeps_previous_copy(manager):
    info1 = manager.refresh()
    old_path = manager.current().db_path
    with pytest.raises(drill.DrillError) as exc:
        manager.refresh(fault="verify")
    assert exc.value.details["code"] == "verify_failed"
    state = manager.current()
    assert state.generation == info1["generation"]
    assert state.db_path == old_path
    # 临时文件已清理。
    leftovers = list(manager.dir.glob(drill.TMP_PREFIX + "*"))
    assert not leftovers


def test_first_copy_failure_leaves_no_current(manager):
    assert manager.current() is None
    with pytest.raises(drill.DrillError):
        manager.refresh(fault="backup")
    assert manager.current() is None


# --------------------------------------------------------------------------
# 换版：旧 epoch 退回、在途写入不串库
# --------------------------------------------------------------------------
def test_successful_switch_replaces_generation_and_retires_old_file(manager):
    manager.refresh()
    gen1 = manager.current()
    manager.refresh()
    gen2 = manager.current()
    assert gen2.generation == 2 and gen2.db_path != gen1.db_path
    # 没有在途写入时，旧副本文件立即回收。
    import os
    assert not os.path.exists(gen1.db_path)
    assert os.path.exists(gen2.db_path)


def test_stale_epoch_write_is_rejected(manager):
    manager.refresh()
    manager.refresh()
    current = manager.current()
    with pytest.raises(drill.DrillError) as exc:
        with manager.pin_for_write(current.generation - 1):
            pass
    assert exc.value.http_status == 409
    assert exc.value.details["code"] == "stale_epoch"
    # 缺 epoch / 坏 epoch
    for bad in (None, "", "abc"):
        with pytest.raises(drill.DrillError) as exc:
            with manager.pin_for_write(bad):
                pass
        assert exc.value.http_status == 400


def test_inflight_write_at_switch_finishes_on_old_copy_or_is_rejected(manager):
    """换版前已受理的写入：可在旧副本收尾或被退回，绝不落新副本/正式库。"""
    manager.refresh()
    gen1 = manager.current()
    entered = threading.Event()
    release = threading.Event()
    outcome = {}

    def inflight():
        try:
            with manager.pin_for_write(gen1.generation) as state:
                entered.set()
                release.wait(timeout=5)
                # 在旧副本上收尾一笔演练调价。
                result = db.create_batch(
                    state.db_path, title="换版在途演练单", mode="increase",
                    product_ids=[2], amount_cents=111,
                )
                outcome["batch_id"] = result["batch_id"]
                outcome["path"] = state.db_path
                # 必须在 pin 释放（旧副本随后可能被回收）前留存校验信息。
                outcome["old_titles"] = [
                    b["title"] for b in db.state_snapshot(state.db_path)["batches"]
                ]
        except Exception as exc:  # 退回也是允许的收尾方式。
            outcome["error"] = str(exc)

    worker = threading.Thread(target=inflight)
    worker.start()
    assert entered.wait(timeout=5)

    # 在途期间换版：旧文件必须保留（有 pin）。
    manager.refresh()
    gen2 = manager.current()
    import os
    assert os.path.exists(gen1.db_path)
    assert gen2.generation == 2

    release.set()
    worker.join(timeout=5)

    new_titles = [b["title"] for b in db.state_snapshot(gen2.db_path)["batches"]]
    assert "换版在途演练单" not in new_titles
    prod_titles = [b["title"] for b in db.state_snapshot(manager.prod_db_path)["batches"]]
    assert "换版在途演练单" not in prod_titles

    if "path" in outcome:
        # 受理于换版之前：在旧副本收尾成功，且只写在旧副本上。
        assert outcome["path"] == gen1.db_path
        assert "换版在途演练单" in outcome["old_titles"]
    else:
        # 或在旧副本写入时被 SQLite 退回（同样不允许落到新副本/正式库）。
        assert "error" in outcome

    # pin 释放后旧副本文件被回收；新副本与正式库都没有这笔单。
    assert not os.path.exists(gen1.db_path)


def test_write_admitted_after_switch_but_before_page_reload_is_rejected(manager):
    """换版完成后才受理的旧页面写入，一律按 stale epoch 退回。"""
    manager.refresh()
    gen1 = manager.current()
    manager.refresh()
    gen2 = manager.current()
    with pytest.raises(drill.DrillError) as exc:
        with manager.pin_for_write(gen1.generation):
            pass
    assert exc.value.http_status == 409
    assert exc.value.details["current_generation"] == gen2.generation
    prod_titles = [b["title"] for b in db.state_snapshot(manager.prod_db_path)["batches"]]
    assert len(prod_titles) == 3  # 正式库从未被演练写入触碰


def test_drill_writes_never_reach_production(manager, paths):
    prod, _ = paths
    manager.refresh()
    gen = manager.current()
    with manager.pin_for_write(gen.generation) as state:
        db.create_batch(
            state.db_path, title="演练单A", mode="set",
            product_ids=[1], amount_cents=1234,
        )
        recovery.undo_batch(state.db_path, 1)  # 演练库内撤销，产生回执
    assert prices(state.db_path)[1] == 1234
    # 正式库纹丝不动。
    assert prices(prod) == {1: 2700, 2: 9200, 3: 16900, 4: 12900, 5: 3500}
    assert db.state_snapshot(prod)["undo_success_batch_id"] is None


def test_manager_reopens_from_disk_state(paths):
    prod, drill_dir = paths
    m1 = drill.DrillManager(prod, drill_dir)
    m1.refresh()
    m1.refresh()
    path_g2 = m1.current().db_path

    m2 = drill.DrillManager(prod, drill_dir)
    assert m2.current().generation == 2
    assert m2.current().db_path == path_g2
    # 重启后旧 epoch 规则仍然生效。
    with pytest.raises(drill.DrillError) as exc:
        with m2.pin_for_write(1):
            pass
    assert exc.value.http_status == 409


# --------------------------------------------------------------------------
# HTTP 路由
# --------------------------------------------------------------------------
def test_http_full_drill_flow_and_stale_epoch(client):
    c, prod, _, manager = client

    # 无副本时演练页可打开，写入被 404 提示。
    page = c.get("/drill")
    assert page.status_code == 200 and "还没有演练副本" in page.data.decode()
    stale = c.post("/api/drill/batches", json={"epoch": 1, "mode": "set",
                                               "product_ids": [1], "amount_cents": 100})
    assert stale.status_code == 404

    # 创建副本。
    resp = c.post("/api/drill/refresh")
    assert resp.status_code == 201 and resp.get_json()["generation"] == 1
    state = c.get("/api/drill/state").get_json()
    assert state["available"] and state["generation"] == 1

    # 演练调价只写副本。
    resp = c.post("/api/drill/batches", json={
        "epoch": 1, "title": "页面演练单", "mode": "increase",
        "product_ids": [1], "amount_cents": 250,
    })
    assert resp.status_code == 201
    drill_state = c.get("/api/drill/state").get_json()
    assert drill_state["products"][0]["current_price_cents"] == 2700 + 250
    prod_state = c.get("/api/state").get_json()
    assert prod_state["products"][0]["current_price_cents"] == 2700

    # 演练撤销也只写副本（撤销 #2 可成功；#1 会因负价整批退回）。
    undo = c.post("/api/drill/undo/2", json={"epoch": 1})
    assert undo.status_code == 200
    assert c.get("/api/drill/state").get_json()["undo_success_batch_id"] == 2
    assert c.get("/api/state").get_json()["undo_success_batch_id"] is None

    # 换版。
    resp = c.post("/api/drill/refresh")
    assert resp.get_json()["generation"] == 2

    # 旧页面（epoch=1）的演练写入被退回，且没有任何写入发生。
    old = c.post("/api/drill/batches", json={
        "epoch": 1, "mode": "set", "product_ids": [1], "amount_cents": 1,
    })
    assert old.status_code == 409
    assert old.get_json()["details"]["code"] == "stale_epoch"
    old_undo = c.post("/api/drill/undo/2", json={"epoch": 1})
    assert old_undo.status_code == 409
    # 新副本是从正式库复制的，不含演练单、也没有演练撤销回执。
    fresh = c.get("/api/drill/state").get_json()
    assert fresh["generation"] == 2
    assert fresh["undo_success_batch_id"] is None
    assert all(b["title"] != "页面演练单" for b in fresh["batches"])

    # 新页面用新 epoch 可正常写。
    ok = c.post("/api/drill/batches", json={
        "epoch": 2, "mode": "set", "product_ids": [1], "amount_cents": 5000,
    })
    assert ok.status_code == 201


def test_http_refresh_failure_keeps_old_copy(client):
    c, _, _, manager = client
    c.post("/api/drill/refresh")
    before = c.get("/api/drill/state").get_json()
    resp = c.post("/api/drill/refresh", json={"fault": "backup"})
    assert resp.status_code == 500
    after = c.get("/api/drill/state").get_json()
    assert after["generation"] == before["generation"] == 1
    # 表单入口同样给出错误提示并保留旧副本。
    form = c.post("/drill/refresh", data={"fault": "verify"})
    assert form.status_code == 302
    follow = c.get("/drill")
    assert "刷新失败" in follow.data.decode()
    assert manager.current().generation == 1


def test_http_drill_page_forms_carry_epoch(client):
    c, _, _, _ = client
    c.post("/api/drill/refresh")
    html = c.get("/drill").data.decode()
    assert 'name="epoch" value="1"' in html
    # HTML 表单演练调价。
    resp = c.post("/drill/pricing", data={
        "epoch": "1", "mode": "increase", "product_ids": ["1"],
        "amount_cents": "100", "title": "HTML演练",
    })
    assert resp.status_code == 302
    assert c.get("/api/drill/state").get_json()["products"][0]["current_price_cents"] == 2800
    # 旧表单提交被退回并渲染提示。
    c.post("/api/drill/refresh")
    rejected = c.post("/drill/pricing", data={
        "epoch": "1", "mode": "increase", "product_ids": ["1"], "amount_cents": "100",
    })
    assert rejected.status_code == 200
    assert "已换到第 2 代" in rejected.data.decode()


def test_http_copy_running_production_route_still_serves(client):
    c, prod, _, manager = client
    c.post("/api/drill/refresh")
    hits = []

    def write_prod_in_window():
        resp = c.post("/api/batches", json={
            "title": "窗口内正式单", "mode": "increase",
            "product_ids": [5], "amount_cents": 70,
        })
        hits.append(resp.status_code)

    writer = threading.Thread(target=write_prod_in_window)

    def during(remaining, total):
        if not writer.is_alive() and not hits:
            writer.start()

    info = manager.refresh(copy_pause_ms=300, progress=during)
    writer.join(timeout=5)
    assert hits == [201]
    assert info["prod_moved_during_copy"] is True
    prod_state = c.get("/api/state").get_json()
    assert any(b["title"] == "窗口内正式单" for b in prod_state["batches"])


def test_concurrent_refresh_is_serialized(client):
    c, _, _, manager = client
    results = []

    def worker(pause):
        try:
            results.append(manager.refresh(copy_pause_ms=pause))
        except drill.DrillError as exc:  # pragma: no cover
            results.append(exc)

    t1 = threading.Thread(target=worker, args=(200,))
    t2 = threading.Thread(target=worker, args=(50,))
    t1.start()
    time.sleep(0.02)
    t2.start()
    t1.join(timeout=10)
    t2.join(timeout=10)
    assert len(results) == 2
    assert sorted(r["generation"] for r in results) == [1, 2]
    assert manager.current().generation == 2
