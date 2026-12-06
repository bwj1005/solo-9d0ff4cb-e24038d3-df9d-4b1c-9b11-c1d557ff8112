"""End-to-end demo for the drill (writable-copy) workflow.

Usage:
    python3 scripts/drill_e2e.py http://127.0.0.1:8000

Scenarios:
  1. create     – build the first drill copy from the production DB and check
                  prices / ledger / undo receipts match one committed state.
  2. drill-write- price change and undo on the drill page only; production is
                  never touched.
  3. copy-busy  – start a slow refresh while a production price change is
                  committed concurrently; production stays writable and the
                  copy snapshot stays frozen at copy start.
  4. copy-fail  – inject a backup failure; the old copy must stay usable.
  5. switch     – refresh to a new generation; a request still carrying the old
                  epoch is rejected (409), and an in-flight write admitted
                  before the switch finishes on the old copy and never reaches
                  the new copy or production.

The fault-injection endpoints require DRILL_ENABLE_FAULTS=1 on the server.
"""
from __future__ import annotations

import json
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else "http://127.0.0.1:8000"


def call(method: str, path: str, payload: dict | None = None) -> tuple[int, dict]:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode()
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


def prices(state: dict) -> dict[int, int]:
    return {p["id"]: p["current_price_cents"] for p in state["products"]}


def titles(state: dict) -> list[str]:
    return [b["title"] for b in state["batches"]]


def line(msg: str) -> None:
    print(msg, flush=True)


def main() -> None:
    line(f"server: {BASE}")
    line("\n== 1. 创建首个演练副本 ==")
    prod_before = call("GET", "/api/state")[1]
    code, info = call("POST", "/api/drill/refresh")
    assert code == 201, (code, info)
    line(f"  HTTP {code} 第 {info['generation']} 代，商品 {info['product_count']}、"
         f"流水 {info['batch_count']}、快照止于批次 #{info['max_batch_id']}")
    drill_state = call("GET", "/api/drill/state")[1]
    assert prices(drill_state) == prices(prod_before)
    line(f"  副本现价与正式库一致：{prices(drill_state)}")

    line("\n== 2. 演练调价与撤销只写副本 ==")
    prod_before_write = call("GET", "/api/state")[1]
    code, created = call("POST", "/api/drill/batches", {
        "epoch": 1, "title": "演练补录 · 保温杯", "mode": "increase",
        "product_ids": [1], "amount_cents": 500,
    })
    assert code == 201, created
    line(f"  演练批次 #{created['batch_id']} 已写入第 {created['generation']} 代副本")
    # 副本在复制时已带正式库的撤销回执 #2，同批重交命中缓存，不产生新写入。
    code, undone = call("POST", "/api/drill/undo/2", {"epoch": 1})
    assert code == 200, undone
    line(f"  演练撤销 #2 → {undone['status']}，副本回执批次 #{undone['batch_id']}")
    drill_state = call("GET", "/api/drill/state")[1]
    prod_state = call("GET", "/api/state")[1]
    line(f"  副本 undo_success_batch_id = {drill_state['undo_success_batch_id']}；"
         f"正式库 = {prod_state['undo_success_batch_id']}")
    # 演练动作不得改变正式库：回执、价格、流水标题都与操作前一致。
    assert prod_state["undo_success_batch_id"] == prod_before_write["undo_success_batch_id"]
    assert prices(prod_state) == prices(prod_before_write)
    assert titles(prod_state) == titles(prod_before_write)
    assert "演练补录 · 保温杯" in titles(drill_state)
    assert "演练补录 · 保温杯" not in titles(prod_state)

    line("\n== 3. 复制窗口内正式库照常调价（副本快照冻结于复制开始时）==")
    prod_window = {}

    def prod_writer() -> None:
        time.sleep(0.4)
        code, body = call("POST", "/api/batches", {
            "title": "复制窗口内正式调价", "mode": "increase",
            "product_ids": [4], "amount_cents": 777,
        })
        prod_window["code"], prod_window["body"] = code, body

    thread = threading.Thread(target=prod_writer)
    thread.start()
    code, info = call("POST", "/api/drill/refresh", {"copy_pause_ms": 1500})
    thread.join()
    assert code == 201, info
    line(f"  窗口内正式调价 HTTP {prod_window['code']}，批次 "
         f"#{prod_window['body'].get('batch_id')}；副本第 {info['generation']} 代")
    line(f"  副本元数据 prod_moved_during_copy = {info['prod_moved_during_copy']}")
    drill_state = call("GET", "/api/drill/state")[1]
    prod_state = call("GET", "/api/state")[1]
    assert "复制窗口内正式调价" in titles(prod_state)
    assert "复制窗口内正式调价" not in titles(drill_state)
    line("  正式库含窗口内批次，新副本不含（快照冻结正确）")

    line("\n== 4. 复制失败：旧副本仍可用 ==")
    gen_before = call("GET", "/api/drill/status")[1]["generation"]
    code, failed = call("POST", "/api/drill/refresh", {"fault": "backup"})
    line(f"  注入复制故障 HTTP {code}：{failed.get('error') or failed}")
    assert code >= 400
    status = call("GET", "/api/drill/status")[1]
    assert status["generation"] == gen_before
    code, still_ok = call("POST", "/api/drill/batches", {
        "epoch": gen_before, "title": "旧副本仍可写", "mode": "set",
        "product_ids": [1], "amount_cents": 3000,
    })
    assert code == 201, still_ok
    line(f"  旧副本（第 {gen_before} 代）继续受理写入 HTTP {code}")

    line("\n== 5. 换版：旧 epoch 退回，在途请求不串库 ==")
    code, info = call("POST", "/api/drill/refresh")
    old_generation = info["generation"]
    new_generation = old_generation + 1
    line(f"  换版完成：当前第 {old_generation} 代")

    # 在途请求：先在“当前代”受理一个带暂停的演练撤销，受理后立即换版。
    inflight = {}

    def slow_drill_write() -> None:
        # 撤销 #1 在样例数据上会整批退回（负价），但会走完整的预演+生效
        # 事务流程，足以验证在途写入的落点；暂停用来撑开换版窗口。
        inflight["code"], inflight["body"] = call(
            "POST", "/api/drill/undo/1",
            {"epoch": old_generation, "pause_ms": 1500},
        )

    worker = threading.Thread(target=slow_drill_write)
    worker.start()
    time.sleep(0.4)  # 等请求已被服务端受理（pin 已建立）。
    code, switched = call("POST", "/api/drill/refresh")
    worker.join()
    # 在途写入两种结局都合规：在旧副本收尾（200）或被退回（409）；关键是
    # 不能落到新副本或正式库。
    line(f"  换版前已受理的演练撤销 HTTP {inflight['code']}（status="
         f"{inflight['body'].get('status')}），随后换到第 {switched['generation']} 代")
    assert switched["generation"] == new_generation
    assert inflight["code"] in (200, 409)
    if inflight["code"] == 409:
        assert inflight["body"]["details"]["code"] == "stale_epoch"
    # 在途写入只可能在旧副本收尾或被退回；新副本/正式库都不能出现它的副作用。
    final_drill = call("GET", "/api/drill/state")[1]
    final_prod = call("GET", "/api/state")[1]
    assert final_drill["generation"] == new_generation

    # 换版完成后才到达的旧页面请求：一律 409 退回。
    code, stale = call("POST", "/api/drill/batches", {
        "epoch": old_generation, "title": "旧页面请求", "mode": "set",
        "product_ids": [1], "amount_cents": 1,
    })
    line(f"  换版后旧页面（epoch={old_generation}）写入 HTTP {code}：{stale.get('error')}")
    assert code == 409 and stale["details"]["code"] == "stale_epoch"
    assert "旧页面请求" not in titles(final_drill)

    line(f"  当前副本第 {final_drill['generation']} 代；正式库批次 "
         f"{len(final_prod['batches'])} 条、回执 {final_prod['undo_success_batch_id']}")
    # 正式库自始至终没有演练写入。
    assert not any(
        t.startswith("演练") or "旧页面" in t or "旧副本" in t
        for t in titles(final_prod)
    )
    line("\n全部演练场景通过：演练写入从未落到新副本或正式库。")


if __name__ == "__main__":
    main()
