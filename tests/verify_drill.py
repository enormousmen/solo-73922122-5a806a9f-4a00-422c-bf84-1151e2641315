"""交付前试跑脚本：通过 Flask 测试客户端走完整 HTTP/JSON 链路。

复现题目要求的关键演练：
  场景一 解环：经典 T1↔T2 互锁 -> 诊断 -> 按建议确认回滚 T2（同数选后开）
              -> T1 的排队请求按 FIFO 接手 -> T1 提交，公共库存更新。
  场景二 建议过期：诊断快照之后环内关系变化（手动回滚 T1）-> 旧指纹确认被
              服务端拒绝（409 cycle_changed），库存与锁保留；再演示环外变动不影响确认。
  场景三 FIFO 排队接手顺序 + 4 笔事务上限。
  场景四 单次修改的最长等锁秒数：到期撤下本次修改、事务继续；无刷新也会到期；
              放锁时跳过到期请求、按原顺序授予未到期请求；环内超时确认提示重新诊断；
              环外超时不影响确认。
另含：页面与静态资源可达、等待中禁止修改/提交。

运行：python3 tests/verify_drill.py
"""

import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.web import create_app  # noqa: E402

app = create_app(preload_classic=False)
client = app.test_client()

FAILURES = []
CHECKS = 0


def check(cond, label):
    global CHECKS
    CHECKS += 1
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {label}")
    if not cond:
        FAILURES.append(label)


def call(method, path, body=None):
    if method == "GET":
        resp = client.get(path)
    elif method == "POST":
        resp = client.post(path, data=json.dumps(body or {}),
                            content_type="application/json")
    else:
        raise ValueError(method)
    try:
        data = resp.get_json()
    except Exception:
        data = None
    return resp.status_code, data


def step(title, method, path, body=None, show=None):
    print(f"\n>>> {title}")
    print(f"    {method} {path}" + (f"  body={json.dumps(body, ensure_ascii=False)}" if body else ""))
    status, data = call(method, path, body)
    print(f"    <- HTTP {status}")
    if show:
        try:
            print("    " + show(data).replace("\n", "\n    "))
        except Exception:
            print("    " + json.dumps(data, ensure_ascii=False)[:800])
    return status, data


def state_of(data):
    return data["state"]


def build_classic():
    """重置并构造经典互锁，返回最新状态。"""
    call("POST", "/api/reset")
    call("POST", "/api/transactions", {})          # T1
    call("POST", "/api/transactions", {})          # T2
    call("POST", "/api/transactions/T1/modify", {"row_id": "R1", "delta": 10})
    call("POST", "/api/transactions/T2/modify", {"row_id": "R2", "delta": 5})
    call("POST", "/api/transactions/T1/modify", {"row_id": "R2", "delta": -2})
    call("POST", "/api/transactions/T2/modify", {"row_id": "R1", "delta": -3})
    return call("GET", "/api/state")[1]["state"]


def tx(st, tid):
    return next(t for t in st["transactions"] if t["id"] == tid)


def row(st, rid):
    return next(r for r in st["rows"] if r["row_id"] == rid)


# ---------------------------------------------------------------- 0. 页面

print("=" * 78)
print("0. 页面与静态资源")
print("=" * 78)
resp = client.get("/")
html_text = resp.get_data(as_text=True)
check(resp.status_code == 200, "GET / 返回 200")
check("库存行锁演练台" in html_text, "首页包含标题「库存行锁演练台」")
check("/static/app.js" in html_text and "/static/styles.css" in html_text, "首页引用 app.js / styles.css")
for asset in ("/static/app.js", "/static/styles.css"):
    r = client.get(asset)
    check(r.status_code == 200 and len(r.data) > 500, f"静态资源 {asset} 可访问（{len(r.data)} 字节）")
status, data = call("GET", "/api/health")
check(status == 200 and data["ok"] is True, "GET /api/health 正常")

# ------------------------------------------------- 场景一：解环（完整链路）

print("\n" + "=" * 78)
print("场景一：经典互锁 -> 诊断 -> 确认建议 -> 解环 -> 接手 -> 提交")
print("=" * 78)

st = build_classic()
print("构造完成后状态：")
for t in st["transactions"]:
    print(f"  {t['id']} {t['status']:9s} holds={t['holds']} changed_rows={t['changed_rows']} pending={t['pending']}")
print("  等待边：", [(e["waiter"], e["row"], e["holder"]) for e in st["edges"]])

check(len(st["cycles"]) == 1, "诊断到恰好 1 个等待环")
cycle = st["cycles"][0]
fp = cycle["fingerprint"]
check({tuple(x) for x in fp} == {("T1", "R2", "T2"), ("T2", "R1", "T1")}, "环内等待关系指纹正确")
check(cycle["recommended"] == "T2", "同数（各改 1 行）选后开的 T2 作为建议")
print(f"  诊断建议：{cycle['recommended']} —— {cycle['recommend_reason']}")

# 等待中的事务禁止再修改 / 提交
status, data = call("POST", "/api/transactions/T1/modify", {"row_id": "R3", "delta": 1})
check(status == 409 and data["error"]["code"] == "tx_waiting", "等待中的 T1 再修改被 409 拒绝（只能回滚）")
status, data = call("POST", "/api/transactions/T1/commit", {})
check(status == 409 and data["error"]["code"] == "tx_waiting", "等待中的 T1 提交被 409 拒绝")

# 确认建议（使用诊断快照指纹）
status, data = step(
    "确认按建议回滚 T2", "POST", "/api/diagnose/confirm",
    {"fingerprint": fp, "recommended": "T2"},
    show=lambda d: json.dumps({k: d.get(k) for k in ("ok", "code", "rolled_back", "cycle_id", "grants")}, ensure_ascii=False),
)
check(status == 200 and data["ok"] is True, "确认接口返回成功")
check(data["rolled_back"] == "T2", "实际回滚的是建议事务 T2")
grants = data.get("grants", [])
check(any(g["tx_id"] == "T1" and g["row_id"] == "R2" for g in grants),
      "T2 放锁后，T1 在 R2 的排队请求按原顺序接手（grant 记录存在）")

st = call("GET", "/api/state")[1]["state"]
t1, t2 = tx(st, "T1"), tx(st, "T2")
check(t2["status"] == "rolled_back", "T2 状态为已回滚")
check(t1["status"] == "active" and set(t1["holds"]) == {"R1", "R2"}, "T1 接手后为 active 且持有 R1、R2")
r1, r2 = row(st, "R1"), row(st, "R2")
check(r1["committed"] == 100 and r2["committed"] == 80, "回滚后公共库存仍为已提交旧值 R1=100 R2=80")
priv = {c["row_id"]: c["private_value"] for c in t1["changes"]}
check(priv == {"R1": 110, "R2": 78}, f"T1 私有视图正确（R1=110, R2=78），实际 {priv}")
check(r2["lock_owner"] == "T1" and r1["lock_owner"] == "T1", "R1/R2 写锁现均由 T1 持有")
check(st["cycles"] == [], "等待环已解除")

# T1 提交 -> 公共库存更新、锁释放
status, data = step("T1 提交", "POST", "/api/transactions/T1/commit", {})
check(status == 200 and data["ok"], "T1 提交成功")
st = call("GET", "/api/state")[1]["state"]
check(row(st, "R1")["committed"] == 110 and row(st, "R2")["committed"] == 78,
      "提交后公共库存 R1=110、R2=78")
check(row(st, "R1")["lock_owner"] is None and row(st, "R2")["lock_owner"] is None, "提交后 R1/R2 锁全部释放")
check(tx(st, "T1")["status"] == "committed", "T1 状态为已提交")

# ------------------------------------------------- 场景二：建议过期 / 环外变动

print("\n" + "=" * 78)
print("场景二 A：查看建议期间环外事务照常处理，环外变动不影响确认")
print("=" * 78)
st = build_classic()
fp = st["cycles"][0]["fingerprint"]
call("POST", "/api/transactions", {})  # T3（环外）
status, data = call("POST", "/api/transactions/T3/modify", {"row_id": "R3", "delta": 7})
check(status == 200 and data["result"]["outcome"] == "granted", "环外 T3 修改 R3 立即获锁（其他事务照常处理）")
st = call("GET", "/api/state")[1]["state"]
check(len(st["cycles"]) == 1, "环外操作后原环仍在")
status, data = call("POST", "/api/diagnose/confirm", {"fingerprint": fp, "recommended": "T2"})
check(status == 200 and data.get("ok") is True, "指纹（仅含环内边）复核一致，环外变动不影响确认")
st = call("GET", "/api/state")[1]["state"]
check(tx(st, "T3")["status"] == "active" and row(st, "R3")["lock_owner"] == "T3",
      "确认回滚 T2 后环外 T3 及其 R3 锁不受影响")
check(tx(st, "T2")["status"] == "rolled_back", "环内建议 T2 被回滚")

print("\n" + "=" * 78)
print("场景二 B：建议过期 —— 诊断后环内关系变化，旧确认必须被拒绝且保留状态")
print("=" * 78)
st = build_classic()
fp = st["cycles"][0]["fingerprint"]
print(f"  诊断快照指纹：{json.dumps(fp, ensure_ascii=False)}  建议：{st['cycles'][0]['recommended']}")

# 用户在查看建议期间手动回滚环内的 T1（环内等待关系发生变化）
status, data = step("用户手动回滚环内 T1（模拟建议展示期间的操作）",
                    "POST", "/api/transactions/T1/rollback", {})
check(status == 200 and data["ok"], "手动回滚 T1 成功")
st = call("GET", "/api/state")[1]["state"]
t2 = tx(st, "T2")
check(t2["status"] == "active", "T1 放锁后，T2 在 R1 的排队请求获授予，T2 变为进行中")
check(row(st, "R1")["lock_owner"] == "T2" and row(st, "R2")["lock_owner"] == "T2",
      "R1、R2 现均由 T2 持有，原环已不存在")
check(st["cycles"] == [], "当前等待图已无环")
t2_deltas = {c["row_id"]: c["delta"] for c in t2["changes"]}
check(t2_deltas == {"R2": 5, "R1": -3}, f"T2 的全部改动仍在其私有视图（{t2_deltas}）")
inv_before = {r["row_id"]: r["committed"] for r in st["rows"]}

# 此时用旧快照指纹确认 -> 必须 409 cycle_changed，且不得回滚 T2
status, data = step(
    "用过期指纹确认旧建议", "POST", "/api/diagnose/confirm",
    {"fingerprint": fp, "recommended": "T2"},
    show=lambda d: json.dumps({k: d.get(k) for k in ("ok", "code", "message")}, ensure_ascii=False),
)
check(status == 409 and data["code"] == "cycle_changed", "过期确认返回 409 cycle_changed，提示重新诊断")
check("重新诊断" in data["message"], "错误信息明确提示「重新诊断」")

st = call("GET", "/api/state")[1]["state"]
t2 = tx(st, "T2")
check(t2["status"] == "active", "过期确认被拒后 T2 仍为进行中（未被误回滚）")
check({c["row_id"]: c["delta"] for c in t2["changes"]} == {"R2": 5, "R1": -3},
      "T2 的库存改动完整保留")
inv_after = {r["row_id"]: r["committed"] for r in st["rows"]}
check(inv_after == inv_before, "公共库存原样保留")
check(row(st, "R1")["lock_owner"] == "T2" and row(st, "R2")["lock_owner"] == "T2", "锁归属原样保留")

# 重新诊断 -> 无环
status, data = call("POST", "/api/diagnose", {})
check(status == 200 and data["cycles"] == [], "重新诊断结果为无等待环（页面应展示「当前没有等待环」）")

# 篡改指纹同样拒绝（安全复核）
status, data = call("POST", "/api/diagnose/confirm",
                    {"fingerprint": [["T1", "R9", "T2"], ["T2", "R1", "T1"]], "recommended": "T2"})
check(status == 409 and data["code"] == "cycle_changed", "伪造/篡改指纹的确认被拒绝")

# ------------------------------------------------- 场景三：FIFO 与上限

print("\n" + "=" * 78)
print("场景三：FIFO 排队接手顺序 + 4 笔事务上限")
print("=" * 78)
status, data = step("一键载入 FIFO 排队场景", "POST", "/api/scenario/fifo", {})
st = state_of(data)
r3 = row(st, "R3")
check(r3["lock_owner"] == "T1", "FIFO 场景：R3 由 T1 持有")
check([q["tx_id"] for q in r3["queue"]] == ["T2", "T3", "T4"], "R3 队列顺序为 T2→T3→T4（请求顺序）")
check(st["open_count"] == 4, "恰好开启 4 笔事务")

# 满 4 笔时第 5 笔必须被拒（在任何回滚之前检查）
status, data = call("POST", "/api/transactions", {})
check(status == 409 and data["error"]["code"] == "max_transactions", "满 4 笔时再开事务返回 409 max_transactions")

status, data = call("POST", "/api/transactions/T1/rollback", {})
grants = data["result"]["grants"]
check([g["tx_id"] for g in grants] == ["T2"], "T1 回滚后队首 T2 第一个接手（不是 T3/T4）")
st = call("GET", "/api/state")[1]["state"]
r3 = row(st, "R3")
check(r3["lock_owner"] == "T2" and [q["tx_id"] for q in r3["queue"]] == ["T3", "T4"],
      "授锁后 R3 归属 T2，队列剩余 T3→T4 原序")

# T2 接手后仍是开放事务（T2/T3/T4 共 3 笔），此时可以再开一笔补齐 4 个槽位
status, data = call("POST", "/api/transactions", {})
check(status == 200 and data["ok"], "有事务结束后可再开启新事务（槽位释放）")

# 非法参数
status, data = call("POST", "/api/reset", {})
call("POST", "/api/transactions", {})
status, data = call("POST", "/api/transactions/T1/modify", {"row_id": "R1", "delta": "abc"})
check(status == 400 and data["error"]["code"] == "bad_delta", "非整数调整量返回 400")
status, data = call("POST", "/api/transactions/T1/modify", {"row_id": "R1", "delta": 0})
check(status == 400 and data["error"]["code"] == "bad_delta", "0 调整量返回 400")
status, data = call("POST", "/api/transactions/T99/rollback", {})
check(status == 404 and data["error"]["code"] == "tx_not_found", "不存在的事务返回 404")

# ------------------------------------------------- 场景四：等锁超时

print("\n" + "=" * 78)
print("场景四：单次修改可填最长等锁秒数，到期撤下本次修改、事务继续")
print("=" * 78)


def setup_holder():
    """T1 持 R1(+10)、R3(+4)；T2 空手。"""
    call("POST", "/api/reset")
    call("POST", "/api/transactions", {})  # T1
    call("POST", "/api/transactions", {})  # T2
    call("POST", "/api/transactions/T1/modify", {"row_id": "R1", "delta": 10})
    call("POST", "/api/transactions/T1/modify", {"row_id": "R3", "delta": 4})
    return call("GET", "/api/state")[1]["state"]


# 4.1 填了超时：入队 -> 到期 -> 撤下 -> 事务继续
st = setup_holder()
status, data = step("T2 修改 T1 持有的 R1，填最长等锁 0.3 秒", "POST",
                    "/api/transactions/T2/modify",
                    {"row_id": "R1", "delta": -2, "wait_seconds": 0.3},
                    show=lambda d: json.dumps(d.get("result"), ensure_ascii=False))
check(status == 200 and data["result"]["outcome"] == "queued", "请求进入 R1 等待队列")
check(data["result"]["deadline_wall"] is not None, "响应带等锁截止时间")
check(data["result"]["wait_seconds"] == 0.3, "响应回显最长等锁秒数")
st = state_of(data)
t2 = tx(st, "T2")
check(t2["status"] == "waiting" and t2["pending"]["deadline_wall"], "T2 转入等待且页面可取到截止时间")

time.sleep(0.05)  # 在截止前，事务仍是等待状态
st = call("GET", "/api/state")[1]["state"]
check(tx(st, "T2")["status"] == "waiting", "截止前 T2 仍在等锁")

time.sleep(0.45)  # 超过截止时间；只靠 HTTP 访问（无人工刷新/操作）
st = call("GET", "/api/state")[1]["state"]
t2 = tx(st, "T2")
check(t2["status"] == "active" and t2["pending"] is None, "到期后 T2 恢复为进行中（本次修改已撤下）")
check(row(st, "R1")["queue"] == [], "R1 队列中的到期请求已移除")
check(row(st, "R1")["lock_owner"] == "T1", "R1 锁仍归 T1")
check(t2["changed_rows"] == 0 and t2["holds"] == [], "被撤下的修改没有进入 T2 私有视图")
timeout_events = [e for e in st["events"] if e["kind"] == "timeout"]
check(len(timeout_events) >= 1, "事件日志写入超时事件")
check(any("截止" in e["text"] and "T2" in e["text"] and "R1" in e["text"] for e in timeout_events),
      "超时日志包含事务、行与截止时间")
check(any(x["tx_id"] == "T2" and x["row_id"] == "R1" and x.get("deadline_wall")
          for x in st.get("recent_timeouts", [])), "快照 recent_timeouts 可追溯超时请求及截止时间")

# 超时后原事务继续操作：改别的行、提交；先前改动与持锁保留
status, data = step("T2 超时后继续改 R2 并提交", "POST", "/api/transactions/T2/modify",
                    {"row_id": "R2", "delta": 3})
check(status == 200 and data["result"]["outcome"] == "granted", "T2 超时后仍可修改其他行")
status, data = call("POST", "/api/transactions/T2/commit", {})
check(status == 200 and data["ok"], "T2 可正常提交（事务未被中止）")
st = call("GET", "/api/state")[1]["state"]
check(row(st, "R2")["committed"] == 83, "T2 的 R2+3 生效")
check(row(st, "R1")["committed"] == 100, "超时撤下的 R1-2 从未生效")
t1 = tx(st, "T1")
check(t1["status"] == "active" and set(t1["holds"]) == {"R1", "R3"},
      "T1 的先前私有改动与行锁都保留（仍持 R1、R3）")
check({c["row_id"]: c["private_value"] for c in t1["changes"]} == {"R1": 110, "R3": 204},
      "T1 私有视图保持 R1=110、R3=204")

# 4.2 留空：照常排队，不会到期
st = setup_holder()
status, data = step("T2 修改 R1，留空等锁秒数（不设超时）", "POST",
                    "/api/transactions/T2/modify",
                    {"row_id": "R1", "delta": -2, "wait_seconds": None})
check(status == 200 and data["result"]["outcome"] == "queued", "留空时照常进入队列")
check(data["result"]["wait_seconds"] is None and data["result"]["deadline_wall"] is None,
      "留空时没有截止时间")
time.sleep(0.4)
st = call("GET", "/api/state")[1]["state"]
check(tx(st, "T2")["status"] == "waiting", "未设超时的请求过了很久仍在排队")
check(len(row(st, "R1")["queue"]) == 1, "队列未被清理")

# 4.3 放锁时跳过到期请求，按原顺序把锁授予未到期的下一个
call("POST", "/api/reset")
call("POST", "/api/transactions", {})  # T1
call("POST", "/api/transactions", {})  # T2
call("POST", "/api/transactions", {})  # T3
call("POST", "/api/transactions/T1/modify", {"row_id": "R1", "delta": 10})
call("POST", "/api/transactions/T2/modify", {"row_id": "R1", "delta": -2, "wait_seconds": 0.2})
call("POST", "/api/transactions/T3/modify", {"row_id": "R1", "delta": -3})
st = call("GET", "/api/state")[1]["state"]
check([q["tx_id"] for q in row(st, "R1")["queue"]] == ["T2", "T3"], "队列顺序 T2（短超时）→ T3（不超时）")
time.sleep(0.3)
# 不访问 /api/state（避免“刷新”顺带清理）：直接让 T1 提交放锁
status, data = step("截止后 T1 提交放锁（未刷新页面）", "POST", "/api/transactions/T1/commit", {})
grants = data["result"]["grants"]
check([g["tx_id"] for g in grants] == ["T3"], "放锁时跳过已到期的 T2，按原顺序把锁授予 T3")
st = call("GET", "/api/state")[1]["state"]
check(row(st, "R1")["lock_owner"] == "T3", "R1 锁现归 T3")
check(tx(st, "T2")["status"] == "active" and tx(st, "T2")["pending"] is None,
      "T2 已因超时恢复进行中，未获得锁")
check(tx(st, "T3")["status"] == "active" and {c["row_id"]: c["delta"] for c in tx(st, "T3")["changes"]} == {"R1": -3},
      "T3 的改动生效")

# 4.4 赶在截止前放锁：修改照常生效
call("POST", "/api/reset")
call("POST", "/api/transactions", {})  # T1
call("POST", "/api/transactions", {})  # T2
call("POST", "/api/transactions/T1/modify", {"row_id": "R1", "delta": 10})
call("POST", "/api/transactions/T2/modify", {"row_id": "R1", "delta": -2, "wait_seconds": 30})
status, data = step("截止前 T1 回滚放锁", "POST", "/api/transactions/T1/rollback", {})
check([g["tx_id"] for g in data["result"]["grants"]] == ["T2"], "截止前获锁，T2 的修改照常生效")
st = call("GET", "/api/state")[1]["state"]
check(tx(st, "T2")["status"] == "active" and tx(st, "T2")["changes"][0]["private_value"] == 98,
      "T2 获得 R1 写锁，私有视图 98")

# 4.5 非法等锁秒数
status, data = call("POST", "/api/transactions/T2/modify",
                    {"row_id": "R1", "delta": 1, "wait_seconds": -1})
check(status == 400 and data["error"]["code"] == "bad_wait_seconds", "负数等锁秒数返回 400")
status, data = call("POST", "/api/transactions/T2/modify",
                    {"row_id": "R1", "delta": 1, "wait_seconds": "abc"})
check(status == 400 and data["error"]["code"] == "bad_wait_seconds", "非数字等锁秒数返回 400")

# 4.6 环内等待超时 -> 确认建议提示重新诊断；环外超时不影响确认
call("POST", "/api/reset")
call("POST", "/api/transactions", {})  # T1
call("POST", "/api/transactions", {})  # T2
call("POST", "/api/transactions/T1/modify", {"row_id": "R1", "delta": 10})
call("POST", "/api/transactions/T2/modify", {"row_id": "R2", "delta": 5})
call("POST", "/api/transactions/T1/modify", {"row_id": "R2", "delta": -2, "wait_seconds": 0.2})
call("POST", "/api/transactions/T2/modify", {"row_id": "R1", "delta": -3})
st = call("GET", "/api/state")[1]["state"]
check(len(st["cycles"]) == 1, "构造出环，且环内 T1 的等待有 0.2 秒截止")
fp = st["cycles"][0]["fingerprint"]
time.sleep(0.35)  # 环内 T1 等待到期
status, data = step("环内等待已超时后确认旧建议", "POST", "/api/diagnose/confirm",
                    {"fingerprint": fp, "recommended": st["cycles"][0]["recommended"]},
                    show=lambda d: json.dumps({k: d.get(k) for k in ("ok", "code", "message", "timeout")},
                                              ensure_ascii=False))
check(status == 409 and data.get("code") == "wait_timeout", "环内等待超时 -> 409 wait_timeout")
check("重新诊断" in data.get("message", ""), "提示重新诊断")
check(data.get("timeout", {}).get("tx_id") == "T1" and data["timeout"].get("row_id") == "R2"
      and data["timeout"].get("deadline_wall"), "返回超时的请求与截止时间")
st = call("GET", "/api/state")[1]["state"]
check(tx(st, "T2")["status"] == "waiting" and tx(st, "T2")["changed_rows"] == 1,
      "确认被拒未回滚任何事务：T2 仍等待、改动保留")
check(row(st, "R1")["committed"] == 100 and row(st, "R2")["committed"] == 80, "公共库存原样")

# 环外请求超时不影响确认
call("POST", "/api/reset")
call("POST", "/api/transactions", {})  # T1
call("POST", "/api/transactions", {})  # T2
call("POST", "/api/transactions", {})  # T3
call("POST", "/api/transactions/T1/modify", {"row_id": "R1", "delta": 10})
call("POST", "/api/transactions/T3/modify", {"row_id": "R2", "delta": 1})
call("POST", "/api/transactions/T2/modify", {"row_id": "R1", "delta": -2, "wait_seconds": 0.2})  # 环外
call("POST", "/api/transactions/T1/modify", {"row_id": "R2", "delta": -5})
call("POST", "/api/transactions/T3/modify", {"row_id": "R1", "delta": -6})
st = call("GET", "/api/state")[1]["state"]
check(len(st["cycles"]) == 1 and set(st["cycles"][0]["nodes"]) == {"T1", "T3"}, "环为 T1↔T3，T2 在环外等待")
fp = st["cycles"][0]["fingerprint"]
time.sleep(0.35)
status, data = step("环外 T2 的等待超时后，确认环内建议", "POST", "/api/diagnose/confirm",
                    {"fingerprint": fp, "recommended": st["cycles"][0]["recommended"]})
check(status == 200 and data.get("ok") is True, "环外超时不影响确认，建议照常执行")
st = call("GET", "/api/state")[1]["state"]
check(tx(st, "T2")["status"] == "active" and tx(st, "T2")["changed_rows"] == 0,
      "环外 T2 因超时恢复进行中且无改动")

# ---------------------------------------------------------------- 汇总

print("\n" + "=" * 78)
print(f"试跑完成：{CHECKS} 项检查，失败 {len(FAILURES)} 项")
if FAILURES:
    print("失败项：")
    for f in FAILURES:
        print("  - " + f)
    print("RESULT: FAILED")
    sys.exit(1)
print("RESULT: ALL CHECKS PASSED ✅")
