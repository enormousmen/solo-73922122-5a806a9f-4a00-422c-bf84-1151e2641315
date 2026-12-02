"""库存行锁演练引擎。

这是一个线程安全的内存数据库行锁模型，用于在 Flask 页面上演练
“两笔事务各锁一行、互相等待”的经典死锁场景。它精确实现题目约定的语义：

1. 每行库存一把排他写锁（X lock），同一行同一时刻只有一个持锁事务；
2. 写锁持有到事务结束（提交 / 回滚）才释放；
3. 同一行的锁请求按请求顺序（FIFO）授锁；
4. 等待锁的事务只能回滚（它的修改请求挂在该行的等待队列里）；
5. 每个事务能看到自己的未提交改动；公共库存只展示已提交值；
6. 按“等待者 -> 持锁者”的关系构造等待图（wait-for graph）并找环；
7. 建议回滚环内“改动行数”最少的事务，行数相同选开启更晚（序号更大）的；
8. 确认建议时重新核对环内等待关系指纹；变化则拒绝执行并保留库存与锁；
9. 回滚撤销该事务全部改动、释放全部锁，再让等待者按原顺序接手；
10. 单次修改可指定“最长等锁秒数”：从入队起计时，到期仍未获锁则撤下该次
    修改，事务恢复进行中（先前私有改动与持锁保留），并写入带截止时间的事件日志；
11. 放锁推动队列时先剔除已到期请求，再按原顺序把锁授予第一个未到期请求；
    后台计时线程保证即使没人刷新页面，到期请求也会被撤下。

引擎不依赖任何第三方库，Flask 路由与测试脚本都通过 :class:`LockDrill`
的方法操作它。
"""

from __future__ import annotations

import itertools
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, List, Optional, Tuple

# ---------------------------------------------------------------------------
# 常量与初始数据
# ---------------------------------------------------------------------------

MAX_OPEN_TRANSACTIONS = 4
MAX_WAIT_SECONDS = 3600.0     # 单次修改可填的最长等锁秒数上限（防止误填过大）

# 初始公共库存（已提交值）。行号稳定，便于页面与脚本引用。
SEED_ROWS: List[Dict[str, str]] = [
    {"row_id": "R1", "sku": "SKU-1001", "name": "无线鼠标", "stock": "100"},
    {"row_id": "R2", "sku": "SKU-1002", "name": "机械键盘", "stock": "80"},
    {"row_id": "R3", "sku": "SKU-1003", "name": "USB-C 数据线", "stock": "200"},
    {"row_id": "R4", "sku": "SKU-1004", "name": "笔记本支架", "stock": "50"},
    {"row_id": "R5", "sku": "SKU-1005", "name": "降噪耳机", "stock": "30"},
    {"row_id": "R6", "sku": "SKU-1006", "name": "4K 显示器", "stock": "20"},
]

STATUS_ACTIVE = "active"        # 进行中，未在等锁，可继续改 / 提交 / 回滚
STATUS_WAITING = "waiting"      # 修改请求在某行队列中等待，只能回滚
STATUS_COMMITTED = "committed"
STATUS_ROLLED_BACK = "rolled_back"

OPEN_STATUSES = (STATUS_ACTIVE, STATUS_WAITING)
CLOSED_STATUSES = (STATUS_COMMITTED, STATUS_ROLLED_BACK)


class EngineError(Exception):
    """业务规则错误；``code`` 会映射为 API 错误码。"""

    def __init__(self, code: str, message: str, http_status: int = 400):
        super().__init__(message)
        self.code = code
        self.message = message
        self.http_status = http_status


# ---------------------------------------------------------------------------
# 数据结构
# ---------------------------------------------------------------------------

@dataclass
class PendingRequest:
    """一行锁队列中的一个等待请求（对应一条被阻塞的 UPDATE）。"""

    req_id: int
    tx_id: str
    row_id: str
    delta: int
    enqueue_seq: int          # 全局入队序号，决定 FIFO 顺序
    enqueued_at: float
    enqueued_wall: str = ""
    wait_seconds: Optional[float] = None   # 单次修改允许的最长等锁秒数；None = 一直等
    deadline_mono: Optional[float] = None  # 到期时刻（单调时钟，用于判定）
    deadline_wall: Optional[str] = None    # 到期时刻（墙上时间，用于日志/页面展示）


@dataclass
class RowLock:
    row_id: str
    owner: Optional[str] = None          # 持锁事务 id（排他写锁）
    queue: Deque[PendingRequest] = field(default_factory=deque)


@dataclass
class Transaction:
    tx_id: str
    seq: int                              # 开启序号，单调递增；同数比较“后开的”
    opened_wall: str                      # 展示用墙上时间
    opened_mono: float                    # 排序用单调时钟
    status: str = STATUS_ACTIVE
    holds: set = field(default_factory=set)          # 持有的行锁 row_id 集合
    delta_by_row: Dict[str, int] = field(default_factory=dict)  # 本行累计改动量
    touched_rows: set = field(default_factory=set)  # 已成功改动过的行（改动行数）
    change_steps: int = 0                           # 成功的修改步数
    pending: Optional[Dict[str, Any]] = None        # 当前等待请求摘要
    closed_wall: Optional[str] = None
    close_reason: Optional[str] = None


@dataclass
class Event:
    seq: int
    wall: str
    kind: str           # info / open / lock / wait / grant / commit / rollback / cycle / warn / ok
    text: str


# ---------------------------------------------------------------------------
# 引擎
# ---------------------------------------------------------------------------

class LockDrill:
    def __init__(self) -> None:
        self._rl = threading.RLock()
        self._tx_seq = itertools.count(1)
        self._req_seq = itertools.count(1)
        self._event_seq = itertools.count(1)
        # 等锁超时：后台计时线程在无人访问页面时也会定期清理到期请求。
        self._reaper_stop = threading.Event()
        self._reaper_thread: Optional[threading.Thread] = None
        self._reaper_interval = 0.1
        self.reset(initial=True)

    # -- 基础工具 -----------------------------------------------------------

    @staticmethod
    def _now_wall() -> str:
        return time.strftime("%H:%M:%S")

    def _log(self, kind: str, text: str) -> Event:
        ev = Event(seq=next(self._event_seq), wall=self._now_wall(), kind=kind, text=text)
        self.events.append(ev)
        if len(self.events) > 300:
            del self.events[: len(self.events) - 300]
        return ev

    def start_reaper(self, interval: float = 0.1) -> None:
        """启动后台计时线程：即使没有请求/页面轮询，也会按截止时间撤下到期请求。

        引擎本身不依赖该线程的正确性（每次放锁推动队列、每次快照都会先清理），
        它只是保证“没人刷新网页”时状态也会到期推进。可重复调用，幂等。
        """
        with self._rl:
            if self._reaper_thread is not None and self._reaper_thread.is_alive():
                return
            self._reaper_interval = interval
            self._reaper_stop = threading.Event()
            th = threading.Thread(target=self._reaper_loop, name="lock-wait-timeout-reaper",
                                  daemon=True)
            self._reaper_thread = th
            th.start()

    def stop_reaper(self) -> None:
        with self._rl:
            self._reaper_stop.set()
            th = self._reaper_thread
            self._reaper_thread = None
        if th is not None and th.is_alive() and th is not threading.current_thread():
            th.join(timeout=2.0)

    def _reaper_loop(self) -> None:
        while not self._reaper_stop.wait(self._reaper_interval):
            try:
                with self._rl:
                    self._expire_due_locked()
            except Exception:  # pragma: no cover - 后台线程不能因异常退出
                pass

    def _expire_due_locked(self, now: Optional[float] = None) -> List[Dict[str, Any]]:
        """撤下所有已到期仍在排队的请求，并推动受影响的行。

        返回被撤下的请求摘要列表。调用方必须持有引擎锁。
        """
        now = time.monotonic() if now is None else now
        expired: List[Dict[str, Any]] = []
        affected_rows: List[str] = []
        for row_id, lock in self.locks.items():
            keep: Deque[PendingRequest] = deque()
            row_hit = False
            for req in lock.queue:
                if req.deadline_mono is None or req.deadline_mono > now:
                    keep.append(req)
                    continue
                row_hit = True
                expired.append(self._drop_expired_locked(lock, req, now))
            if row_hit:
                lock.queue = keep
                affected_rows.append(row_id)
        for row_id in affected_rows:
            expired.extend(self._pump_expiry_grants_locked(row_id))
        return expired

    def _drop_expired_locked(self, lock: RowLock, req: PendingRequest,
                             now: float) -> Dict[str, Any]:
        """把单个到期请求从队列撤下，把事务恢复为可继续操作的进行中状态。"""
        tx = self.txs.get(req.tx_id)
        meta = self.row_meta[req.row_id]
        waited = max(0.0, now - req.enqueued_at)
        info = {
            "req_id": req.req_id,
            "tx_id": req.tx_id,
            "row_id": req.row_id,
            "delta": req.delta,
            "holder": lock.owner,
            "queued_at": time.strftime("%H:%M:%S", time.localtime(req.enqueued_wall)),
            "deadline_wall": req.deadline_wall,
            "wait_seconds": req.wait_seconds,
            "waited_seconds": round(waited, 3),
            "outcome": "expired",
        }
        if tx is None:
            return info
        # 记录最近的超时明细（供诊断确认判断“环内等待已超时”），保留最近 20 条。
        self._expired_waits.append({
            "tx_id": req.tx_id,
            "row_id": req.row_id,
            "req_id": req.req_id,
            "deadline_wall": req.deadline_wall,
            "wait_seconds": req.wait_seconds,
            "created_seq": next(self._expired_seq),
        })
        if len(self._expired_waits) > 20:
            del self._expired_waits[: len(self._expired_waits) - 20]
        if tx.pending is not None and tx.pending.get("req_id") == req.req_id:
            tx.pending = None
            tx.status = STATUS_ACTIVE
        self._log(
            "timeout",
            f"{req.tx_id} 对 {req.row_id}（{meta['name']}）{req.delta:+d} 的修改等待超时："
            f"入队 {info['queued_at']}，截止 {req.deadline_wall}（最长等 {req.wait_seconds:g} 秒），"
            f"已等待 {waited:.1f} 秒仍未获锁，本次修改已撤下；"
            f"{req.tx_id} 恢复进行中，先前私有改动与持锁保留，可继续操作或手动重试。",
        )
        return info

    def _pump_expiry_grants_locked(self, row_id: str) -> List[Dict[str, Any]]:
        """清理到期请求后推动队列；对因“等锁事务恢复进行中”而获锁的情况补充日志。"""
        lock = self.locks[row_id]
        owner_before = lock.owner
        grants = self._pump_locked(row_id)
        for g in grants:
            if owner_before is None:
                self._log(
                    "grant",
                    f"等锁超时清理后：{g['tx_id']} 在 {row_id} 上的排队请求（未到期）按原顺序获得写锁，"
                    f"改动 {g['delta']:+d} 生效，现持有 {row_id}。",
                )
        return grants

    def reset(self, initial: bool = False) -> None:
        """恢复初始库存并清空所有事务 / 锁 / 队列 / 日志。"""
        with self._rl:
            self.rows: List[Dict[str, str]] = [dict(r) for r in SEED_ROWS]
            self.row_meta: Dict[str, Dict[str, str]] = {r["row_id"]: r for r in self.rows}
            self.inventory: Dict[str, int] = {r["row_id"]: int(r["stock"]) for r in self.rows}
            self.locks: Dict[str, RowLock] = {r["row_id"]: RowLock(row_id=r["row_id"]) for r in self.rows}
            self.txs: Dict[str, Transaction] = {}
            self.events: List[Event] = []
            self._expired_waits: List[Dict[str, Any]] = []
            self._expired_seq = itertools.count(1)
            self._tx_seq = itertools.count(1)
            self._req_seq = itertools.count(1)
            self._event_seq = itertools.count(1)
            self._log("info", "演练环境已重置：6 行库存恢复初始已提交值，所有事务与锁已清空。")
            if not initial:
                self._log("info", "可以开启新事务（最多 4 笔），或一键载入经典互锁场景。")

    # -- 事务生命周期 -------------------------------------------------------

    def open_transaction(self) -> Transaction:
        with self._rl:
            open_count = sum(1 for t in self.txs.values() if t.status in OPEN_STATUSES)
            if open_count >= MAX_OPEN_TRANSACTIONS:
                raise EngineError(
                    "max_transactions",
                    f"网页最多同时开启 {MAX_OPEN_TRANSACTIONS} 笔事务，请先提交或回滚已有事务。",
                    http_status=409,
                )
            seq = next(self._tx_seq)
            tx_id = f"T{seq}"
            tx = Transaction(
                tx_id=tx_id,
                seq=seq,
                opened_wall=self._now_wall(),
                opened_mono=time.monotonic(),
            )
            self.txs[tx_id] = tx
            self._log("open", f"事务 {tx_id} 已开启（第 {seq} 笔，当前进行中 {open_count + 1}/{MAX_OPEN_TRANSACTIONS}）。")
            return tx

    def _get_open_tx(self, tx_id: str) -> Transaction:
        tx = self.txs.get(tx_id)
        if tx is None:
            raise EngineError("tx_not_found", f"事务 {tx_id} 不存在（可能已随重置清空）。", 404)
        if tx.status in CLOSED_STATUSES:
            raise EngineError(
                "tx_closed",
                f"事务 {tx_id} 已{('提交' if tx.status == STATUS_COMMITTED else '回滚')}，不能再操作。",
                409,
            )
        return tx

    def modify(self, tx_id: str, row_id: str, delta: int,
               wait_seconds: Optional[float] = None) -> Dict[str, Any]:
        """对某行库存发起一步修改。

        行空闲或本事务已持该行锁 -> 立即授锁并把改动记入事务私有视图；
        行被他事务持有 -> 请求进入 FIFO 队列，事务转为 waiting。
        ``wait_seconds`` 为本次修改允许的最长等锁秒数（从入队起算）：
        留空（None）则一直排队；到期仍未获锁则撤下本次修改，事务恢复可操作。
        """
        with self._rl:
            if not isinstance(delta, int) or isinstance(delta, bool):
                raise EngineError("bad_delta", "调整量必须是整数（正数入库 / 负数出库）。", 400)
            if delta == 0:
                raise EngineError("bad_delta", "调整量不能为 0。", 400)
            if row_id not in self.locks:
                raise EngineError("row_not_found", f"库存行 {row_id} 不存在。", 404)
            wait_seconds = self._normalize_wait_seconds(wait_seconds)
            tx = self._get_open_tx(tx_id)
            if tx.status == STATUS_WAITING:
                raise EngineError(
                    "tx_waiting",
                    f"事务 {tx_id} 正在等待 {tx.pending['row_id']} 的行锁，等锁期间只能回滚该事务。",
                    409,
                )

            lock = self.locks[row_id]
            meta = self.row_meta[row_id]
            before_private = self._private_value_locked(tx, row_id)

            if lock.owner == tx_id:
                # 同一事务重复改同一行：锁可重入，直接累加私有改动。
                self._apply_change_locked(tx, row_id, delta)
                after_private = self._private_value_locked(tx, row_id)
                self._log(
                    "lock",
                    f"{tx_id} 再次修改 {row_id}（{meta['name']}）：{delta:+d}，"
                    f"本事务视图 {before_private} → {after_private}（仍持有该行写锁）。",
                )
                return {"outcome": "granted", "reentrant": True, "tx_id": tx_id,
                        "row_id": row_id, "private_value": after_private}

            if lock.owner is None:
                lock.owner = tx_id
                tx.holds.add(row_id)
                self._apply_change_locked(tx, row_id, delta)
                after_private = self._private_value_locked(tx, row_id)
                self._log(
                    "lock",
                    f"{tx_id} 修改 {row_id}（{meta['name']}）{delta:+d}：立即获得排他写锁，"
                    f"本事务视图 {before_private} → {after_private}；公共已提交值仍为 {self.inventory[row_id]}。",
                )
                return {"outcome": "granted", "reentrant": False, "tx_id": tx_id,
                        "row_id": row_id, "private_value": after_private}

            # 行被其他事务持有：入队等待，严格 FIFO。请求号即入队顺序号。
            now = time.monotonic()
            deadline_mono = None
            deadline_wall = None
            if wait_seconds is not None:
                deadline_mono = now + float(wait_seconds)
                deadline_wall = time.strftime(
                    "%H:%M:%S", time.localtime(time.time() + float(wait_seconds))
                )
            req_seq = next(self._req_seq)
            req = PendingRequest(
                req_id=req_seq,
                tx_id=tx_id,
                row_id=row_id,
                delta=delta,
                enqueue_seq=req_seq,
                enqueued_at=now,
                enqueued_wall=time.time(),
                wait_seconds=wait_seconds,
                deadline_mono=deadline_mono,
                deadline_wall=deadline_wall,
            )
            lock.queue.append(req)
            position = len(lock.queue)
            tx.status = STATUS_WAITING
            tx.pending = {
                "req_id": req.req_id,
                "row_id": row_id,
                "delta": delta,
                "enqueue_seq": req.enqueue_seq,
                "position": position,
                "holder": lock.owner,
                "wait_seconds": wait_seconds,
                "queued_wall": self._now_wall(),
                "deadline_wall": deadline_wall,
            }
            holder = lock.owner
            timeout_text = (
                f"最长等锁 {wait_seconds:g} 秒（截止 {deadline_wall}），到期未获锁将撤下本次修改。"
                if wait_seconds is not None
                else "未设置等锁超时，将一直排队。"
            )
            self._log(
                "wait",
                f"{tx_id} 请求修改 {row_id}（{meta['name']}）{delta:+d}：该行写锁由 {holder} 持有，"
                f"请求进入等待队列（第 {position} 位，FIFO）；{timeout_text}"
                f"{tx_id} 转为等待，等锁期间仅可回滚。",
            )
            return {"outcome": "queued", "tx_id": tx_id, "row_id": row_id,
                    "holder": holder, "position": position, "req_id": req.req_id,
                    "wait_seconds": wait_seconds, "deadline_wall": deadline_wall}

    @staticmethod
    def _normalize_wait_seconds(raw: Any) -> Optional[float]:
        """校验并归一化单次修改的最长等锁秒数；None/空 = 不限。"""
        if raw is None or (isinstance(raw, str) and raw.strip() == ""):
            return None
        if isinstance(raw, bool):
            raise EngineError("bad_wait_seconds", "最长等锁秒数必须是数字（留空表示一直排队）。", 400)
        try:
            value = float(raw)
        except (TypeError, ValueError):
            raise EngineError("bad_wait_seconds", "最长等锁秒数必须是数字（留空表示一直排队）。", 400)
        if value != value or value in (float("inf"), float("-inf")):
            raise EngineError("bad_wait_seconds", "最长等锁秒数必须是有限数字。", 400)
        if value <= 0:
            raise EngineError("bad_wait_seconds", "最长等锁秒数必须大于 0（留空表示一直排队）。", 400)
        if value > MAX_WAIT_SECONDS:
            raise EngineError(
                "bad_wait_seconds",
                f"最长等锁秒数不能超过 {MAX_WAIT_SECONDS:g} 秒。",
                400,
            )
        return round(value, 3)

    def commit(self, tx_id: str) -> Dict[str, Any]:
        """提交：把私有改动写入公共库存，释放全部行锁并推动队列。"""
        with self._rl:
            tx = self._get_open_tx(tx_id)
            if tx.status == STATUS_WAITING:
                raise EngineError(
                    "tx_waiting",
                    f"事务 {tx_id} 仍在等锁，不能提交；请等待锁授予或回滚该事务。",
                    409,
                )
            summary = [
                {"row_id": r, "delta": d, "from": self.inventory[r], "to": self.inventory[r] + d}
                for r, d in sorted(tx.delta_by_row.items())
            ]
            for row_id, delta in tx.delta_by_row.items():
                self.inventory[row_id] += delta
            released = sorted(tx.holds)
            tx.status = STATUS_COMMITTED
            tx.closed_wall = self._now_wall()
            tx.close_reason = "commit"
            tx.holds.clear()
            tx.pending = None
            self._log(
                "commit",
                f"事务 {tx_id} 提交：{len(summary)} 行改动写入公共库存 "
                + "；".join(f"{s['row_id']} {s['from']}→{s['to']}({s['delta']:+d})" for s in summary)
                + f"；释放 {len(released)} 把行锁（{', '.join(released) if released else '无'}）。",
            )
            grants = self._release_and_pump_locked(tx_id, released)
            return {"outcome": "committed", "tx_id": tx_id, "changes": summary, "grants": grants}

    def rollback(self, tx_id: str, reason: str = "user") -> Dict[str, Any]:
        """回滚：撤销该事务全部改动、取消排队请求、释放全部锁并按原序推动队列。"""
        with self._rl:
            tx = self._get_open_tx(tx_id)
            was_waiting = tx.status == STATUS_WAITING
            discarded = sorted(tx.delta_by_row.items())
            released = sorted(tx.holds)
            cancelled_wait: Optional[Dict[str, Any]] = None

            if was_waiting and tx.pending is not None:
                p = tx.pending
                lock = self.locks[p["row_id"]]
                before = len(lock.queue)
                lock.queue = deque(q for q in lock.queue if q.req_id != p["req_id"])
                removed = before - len(lock.queue)
                cancelled_wait = {"row_id": p["row_id"], "req_id": p["req_id"], "removed": removed}
                self._log(
                    "rollback",
                    f"事务 {tx_id} 回滚：取消其在 {p['row_id']} 队列中的等待请求（req #{p['req_id']}）。",
                )

            # 丢弃全部私有改动（这些行的锁一直由本事务持有，公共库存从未被其改动）。
            tx.delta_by_row.clear()
            tx.touched_rows.clear()
            tx.change_steps = 0
            tx.status = STATUS_ROLLED_BACK
            tx.closed_wall = self._now_wall()
            tx.close_reason = reason
            tx.holds.clear()
            tx.pending = None

            reason_text = "诊断建议确认" if reason == "cycle_confirm" else "用户手动"
            self._log(
                "rollback",
                f"事务 {tx_id} 已{reason_text}回滚：撤销全部 {len(discarded)} 行改动 "
                + ("（" + "，".join(f"{r} {d:+d}" for r, d in discarded) + "）" if discarded else "（无已落地改动）")
                + f"，释放 {len(released)} 把行锁（{', '.join(released) if released else '无'}）。",
            )

            grants = self._release_and_pump_locked(tx_id, released)
            if grants:
                for g in grants:
                    self._log(
                        "grant",
                        f"FIFO 接手：{g['tx_id']} 在 {g['row_id']} 上的排队请求按原顺序获得写锁，"
                        f"改动 {g['delta']:+d} 生效，现持有 {g['row_id']}。",
                    )
            return {
                "outcome": "rolled_back",
                "tx_id": tx_id,
                "reason": reason,
                "discarded_changes": [{"row_id": r, "delta": d} for r, d in discarded],
                "released_rows": released,
                "cancelled_wait": cancelled_wait,
                "grants": grants,
            }

    # -- 锁队列内部逻辑 -----------------------------------------------------

    def _apply_change_locked(self, tx: Transaction, row_id: str, delta: int) -> None:
        tx.delta_by_row[row_id] = tx.delta_by_row.get(row_id, 0) + delta
        tx.touched_rows.add(row_id)
        tx.change_steps += 1

    def _private_value_locked(self, tx: Transaction, row_id: str) -> int:
        return self.inventory[row_id] + tx.delta_by_row.get(row_id, 0)

    def _release_and_pump_locked(self, tx_id: str, row_ids: List[str]) -> List[Dict[str, Any]]:
        """释放指定行上属于 tx_id 的锁，然后逐行按 FIFO 授予队首请求。"""
        grants: List[Dict[str, Any]] = []
        for row_id in row_ids:
            lock = self.locks[row_id]
            if lock.owner == tx_id:
                lock.owner = None
            grants.extend(self._pump_locked(row_id))
        return grants

    def _pump_locked(self, row_id: str) -> List[Dict[str, Any]]:
        """把某行队列队首的有效请求授予锁；一次只授予一个（排他锁）。

        放锁时若队首请求已过等锁截止时间，则跳过它（撤下本次修改、事务恢复进行中），
        继续按原顺序检查下一个未到期请求。
        """
        lock = self.locks[row_id]
        granted: List[Dict[str, Any]] = []
        now = time.monotonic()
        while lock.owner is None and lock.queue:
            req = lock.queue[0]
            tx = self.txs.get(req.tx_id)
            # 防御性清理：请求所属事务已关闭或其等待状态已失效则丢弃。
            if (
                tx is None
                or tx.status in CLOSED_STATUSES
                or tx.pending is None
                or tx.pending.get("req_id") != req.req_id
            ):
                lock.queue.popleft()
                continue
            if req.deadline_mono is not None and req.deadline_mono <= now:
                # 到期：即使没有任何页面刷新/后台计时，放锁时也必须跳过它。
                lock.queue.popleft()
                self._drop_expired_locked(lock, req, now)
                continue
            lock.queue.popleft()
            lock.owner = req.tx_id
            tx.holds.add(row_id)
            self._apply_change_locked(tx, row_id, req.delta)
            tx.pending = None
            tx.status = STATUS_ACTIVE
            granted.append({
                "row_id": row_id,
                "tx_id": req.tx_id,
                "req_id": req.req_id,
                "delta": req.delta,
                "private_value": self._private_value_locked(tx, row_id),
            })
            # 排他写锁已再次被持有，队列后续请求继续等待。
            break
        return granted

    # -- 等待图与环诊断 -----------------------------------------------------

    def wait_edges(self) -> List[Dict[str, Any]]:
        """返回当前所有等待边：等待者 -> 持锁者（含所争用的行）。"""
        with self._rl:
            self._expire_due_locked()
            return self._wait_edges_locked()

    def _wait_edges_locked(self) -> List[Dict[str, Any]]:
        edges: List[Dict[str, Any]] = []
        for tx in self.txs.values():
            if tx.status != STATUS_WAITING or tx.pending is None:
                continue
            row_id = tx.pending["row_id"]
            holder = self.locks[row_id].owner
            if holder is None:
                # 理论上不会发生（释放必 pump），防御性跳过。
                continue
            edges.append({
                "waiter": tx.tx_id,
                "row": row_id,
                "holder": holder,
                "req_id": tx.pending["req_id"],
                "enqueue_seq": tx.pending["enqueue_seq"],
                "wait_seconds": tx.pending.get("wait_seconds"),
                "deadline_wall": tx.pending.get("deadline_wall"),
            })
        return edges

    def find_cycles(self) -> List[Dict[str, Any]]:
        with self._rl:
            self._expire_due_locked()
            return self._build_cycles_locked()

    def _build_cycles_locked(self) -> List[Dict[str, Any]]:
        edges = self._wait_edges_locked()
        # 每个等待事务至多一条出边（等待期间不能发起别的修改），故等待图是
        # 一张“每个节点出度 <= 1”的函数图，环两两不相交。
        adj: Dict[str, Tuple[str, Dict[str, Any]]] = {}
        for e in edges:
            adj[e["waiter"]] = (e["holder"], e)

        cycles: List[Dict[str, Any]] = []
        seen_cycle_keys: set = set()
        for start in adj:
            path: List[str] = []
            edge_path: List[Dict[str, Any]] = []
            cur: Optional[str] = start
            local_index: Dict[str, int] = {}
            while cur is not None and cur in adj and cur not in local_index:
                local_index[cur] = len(path)
                path.append(cur)
                holder, edge = adj[cur]
                edge_path.append(edge)
                cur = holder
            if cur is not None and cur in local_index:
                cyc_nodes = path[local_index[cur]:]
                cyc_edges = edge_path[local_index[cur]:]
                # 以环内开启序号最小（最早开启）的事务为遍历起点，保证指纹稳定。
                start_node = min(cyc_nodes, key=lambda tid: self.txs[tid].seq)
                k = cyc_nodes.index(start_node)
                ordered_nodes = cyc_nodes[k:] + cyc_nodes[:k]
                ordered_edges = cyc_edges[k:] + cyc_edges[:k]
                fp = [(e["waiter"], e["row"], e["holder"]) for e in ordered_edges]
                key = tuple(sorted(fp))
                if key in seen_cycle_keys:
                    continue
                seen_cycle_keys.add(key)
                recommendation, reason = self._recommend_locked(ordered_nodes)
                cycles.append({
                    "id": "cycle-" + "-".join(ordered_nodes),
                    "nodes": ordered_nodes,
                    "edges": [dict(e) for e in ordered_edges],
                    "fingerprint": fp,
                    "members": [self._tx_public_locked(self.txs[t]) for t in ordered_nodes],
                    "recommended": recommendation,
                    "recommend_reason": reason,
                })
        # 多个环时按最早开启序号排序，稳定展示。
        cycles.sort(key=lambda c: min(self.txs[t].seq for t in c["nodes"]))
        return cycles

    def _recommend_locked(self, cycle_nodes: List[str]) -> Tuple[str, str]:
        scored = []
        for tid in cycle_nodes:
            tx = self.txs[tid]
            scored.append({
                "tx_id": tid,
                "changed_rows": len(tx.touched_rows),
                "change_steps": tx.change_steps,
                "seq": tx.seq,
                "opened_wall": tx.opened_wall,
            })
        # 最少改动行数；并列时序号最大（后开）者胜出。
        victim = min(scored, key=lambda m: (m["changed_rows"], -m["seq"]))
        min_rows = victim["changed_rows"]
        tied = [m for m in scored if m["changed_rows"] == min_rows]
        if len(tied) > 1:
            tied_desc = "、".join(f"{m['tx_id']}({m['changed_rows']} 行, 第 {m['seq']} 笔)" for m in sorted(tied, key=lambda m: m["seq"]))
            reason = (
                f"环内 {len(scored)} 笔事务中，{tied_desc} 均改动 {min_rows} 行（并列最少）；"
                f"按规则同数选后开的，建议回滚 {victim['tx_id']}（第 {victim['seq']} 笔开启）。"
            )
        else:
            others = "、".join(f"{m['tx_id']}({m['changed_rows']} 行)" for m in scored if m["tx_id"] != victim["tx_id"])
            reason = (
                f"环内 {len(scored)} 笔事务中，{victim['tx_id']} 仅改动 {min_rows} 行"
                f"（最少；其余：{others}），建议回滚 {victim['tx_id']}。"
            )
        return victim["tx_id"], reason

    def _cycle_wait_timeout_locked(self, fp_set: set) -> Optional[Dict[str, Any]]:
        """若指纹某条环内等待边对应的请求已超时被撤下，返回该次超时的明细。

        只有在恰好满足“该边诊断时存在、现在因超时消失”时返回，用于把标准
        的 ``cycle_changed`` 细化为 ``wait_timeout``（内容为环内请求超时）。
        环外请求的超时不进入指纹，因此这里永远只看指纹里的边。
        """
        if not fp_set:
            return None
        for item in self._expired_waits:
            waiter = item["tx_id"]
            row_id = item["row_id"]
            edge = (waiter, row_id, None)
            if not any(e[0] == edge[0] and e[1] == edge[1] for e in fp_set):
                continue
            # 该环内请求确实已不在当前队列中，且事务已从等待恢复为进行中
            # （不是被手动回滚，也不是重新排了新的等待请求）。
            tx = self.txs.get(waiter)
            in_queue = any(q.req_id == item["req_id"] for q in self.locks[row_id].queue)
            # 排除“请求其实是被正常授予锁”：那样事务会持有该行并已有该行改动。
            got_lock = tx is not None and (row_id in tx.holds or row_id in tx.delta_by_row)
            if (not in_queue and tx is not None and tx.status == STATUS_ACTIVE
                    and not got_lock):
                return {
                    "tx_id": waiter,
                    "row_id": row_id,
                    "req_id": item["req_id"],
                    "deadline_wall": item["deadline_wall"],
                    "wait_seconds": item["wait_seconds"],
                }
        return None

    # -- 确认建议（带过期复核） ---------------------------------------------

    def confirm_recommendation(
        self,
        fingerprint: List[List[str]],
        recommended: Optional[str] = None,
        *,
        actor: str = "page",
    ) -> Dict[str, Any]:
        """确认某条诊断建议。

        用诊断时的环内等待关系指纹与当前图比对：
        - 完全一致：环内关系未变，回滚建议事务（以服务端重新计算的建议为准）；
        - 不一致：环内等待关系已变化，拒绝执行，库存与锁原样保留，要求重新诊断。
        环外事务 / 环外行的变动不出现在指纹中，因此不影响确认。

        等锁超时的处理：确认前先运行到期清理（即使无人刷新页面也会推进）。
        若指纹不匹配，且**环内**某个等待请求已因超时被撤下，则返回 409
        ``wait_timeout``，明确指出是哪次请求、截止时间，并提示重新诊断；
        **环外**请求超时不进入指纹比对，不影响确认。
        """
        with self._rl:
            fp_set = {tuple(item) for item in fingerprint}  # type: ignore[arg-type]
            self._expire_due_locked()
            cycles = self._build_cycles_locked()
            match = None
            for c in cycles:
                if {tuple(e) for e in c["fingerprint"]} == fp_set:
                    match = c
                    break

            if match is None:
                timeout_note = self._cycle_wait_timeout_locked(fp_set)
                if timeout_note is not None:
                    self._log(
                        "warn",
                        f"确认被拒绝（来源 {actor}）：环内 {timeout_note['tx_id']} 对 "
                        f"{timeout_note['row_id']} 的行锁等待已于 {timeout_note['deadline_wall']} 到期并被撤下，"
                        "诊断时的环已不成立；未回滚任何事务，请重新诊断。",
                    )
                    return {
                        "ok": False,
                        "code": "wait_timeout",
                        "message": (
                            f"环内 {timeout_note['tx_id']} 等待 {timeout_note['row_id']} 已超时"
                            f"（截止 {timeout_note['deadline_wall']}），等待环已变化，请重新诊断；"
                            "本次确认未改动库存与锁。"
                        ),
                        "timeout": timeout_note,
                        "cycles": cycles,
                    }
                self._log(
                    "warn",
                    f"确认被拒绝（来源 {actor}）：诊断时的环内等待关系已不存在或发生变化，"
                    "未执行任何回滚，库存与锁保持原样，请重新诊断。",
                )
                return {
                    "ok": False,
                    "code": "cycle_changed",
                    "message": "环内等待关系已变化（环已解除或边已改变），请重新诊断；本次确认未改动库存与锁。",
                    "cycles": cycles,
                }

            victim = match["recommended"]
            if recommended and recommended in match["nodes"] and recommended != victim:
                # 指纹一致时统计必然不变，服务端建议与诊断一致；若客户端指定了
                # 环内另一成员，仍以服务端规则计算结果为准（规则不可被前端篡改）。
                self._log("warn", f"确认请求指定 {recommended}，与服务端按规则计算的建议 {victim} 不一致，采用服务端建议。")
            result = self.rollback(victim, reason="cycle_confirm")
            self._log(
                "ok",
                f"已按诊断建议确认回滚 {victim}：环内等待关系指纹复核一致，死锁环解除，等待者按 FIFO 接手。",
            )
            result.update({"ok": True, "code": "resolved", "cycle_id": match["id"],
                           "rolled_back": victim, "cycles_after": self._build_cycles_locked()})
            return result

    # -- 预置演练场景 -------------------------------------------------------

    def load_classic_scenario(self) -> Dict[str, Any]:
        """经典两事务互锁：T1 锁 R1 等 R2，T2 锁 R2 等 R1。"""
        with self._rl:
            self.reset()
            t1 = self.open_transaction()
            t2 = self.open_transaction()
            self.modify(t1.tx_id, "R1", 10)    # T1 持有 R1，私有 110
            self.modify(t2.tx_id, "R2", 5)     # T2 持有 R2，私有 85
            self.modify(t1.tx_id, "R2", -2)    # T1 排队等 R2（T2 持有）
            self.modify(t2.tx_id, "R1", -3)    # T2 排队等 R1（T1 持有）
            self._log("cycle", "经典互锁场景已就位：T1→(R2)→T2→(R1)→T1，形成等待环。")
            return self.snapshot()

    def load_fifo_scenario(self) -> Dict[str, Any]:
        """FIFO 排队场景：T1 持 R3，T2/T3/T4 依次排队（恰好 4 笔事务）。"""
        with self._rl:
            self.reset()
            t1 = self.open_transaction()
            t2 = self.open_transaction()
            t3 = self.open_transaction()
            t4 = self.open_transaction()
            self.modify(t1.tx_id, "R3", 1)
            self.modify(t2.tx_id, "R3", 1)
            self.modify(t3.tx_id, "R3", 1)
            self.modify(t4.tx_id, "R3", 1)
            self._log("info", "FIFO 排队场景已就位：T1 持有 R3，T2→T3→T4 按请求顺序排队。")
            return self.snapshot()

    # -- 快照序列化 ---------------------------------------------------------

    def _tx_public_locked(self, tx: Transaction) -> Dict[str, Any]:
        changes = []
        for row_id, delta in sorted(tx.delta_by_row.items()):
            changes.append({
                "row_id": row_id,
                "name": self.row_meta[row_id]["name"],
                "sku": self.row_meta[row_id]["sku"],
                "delta": delta,
                "committed_value": self.inventory[row_id],
                "private_value": self._private_value_locked(tx, row_id),
            })
        pending = None
        if tx.pending is not None:
            p = tx.pending
            lock = self.locks[p["row_id"]]
            position = next(
                (i + 1 for i, q in enumerate(lock.queue) if q.req_id == p["req_id"]),
                p.get("position", 0),
            )
            pending = {
                "req_id": p["req_id"],
                "row_id": p["row_id"],
                "name": self.row_meta[p["row_id"]]["name"],
                "delta": p["delta"],
                "holder": p["holder"],
                "position": position,
                "queue_length": len(lock.queue),
                "wait_seconds": p.get("wait_seconds"),
                "queued_wall": p.get("queued_wall"),
                "deadline_wall": p.get("deadline_wall"),
            }
        return {
            "id": tx.tx_id,
            "seq": tx.seq,
            "opened_wall": tx.opened_wall,
            "status": tx.status,
            "holds": sorted(tx.holds),
            "changes": changes,
            "changed_rows": len(tx.touched_rows),
            "change_steps": tx.change_steps,
            "pending": pending,
            "closed_wall": tx.closed_wall,
            "close_reason": tx.close_reason,
        }

    def snapshot(self) -> Dict[str, Any]:
        with self._rl:
            self._expire_due_locked()
            rows = []
            for r in self.rows:
                lock = self.locks[r["row_id"]]
                rows.append({
                    "row_id": r["row_id"],
                    "sku": r["sku"],
                    "name": r["name"],
                    "committed": self.inventory[r["row_id"]],
                    "lock_owner": lock.owner,
                    "queue": [
                        {"req_id": q.req_id, "tx_id": q.tx_id, "delta": q.delta,
                         "enqueue_seq": q.enqueue_seq,
                         "wait_seconds": q.wait_seconds,
                         "deadline_wall": q.deadline_wall}
                        for q in lock.queue
                    ],
                })
            txs = [self._tx_public_locked(t) for t in sorted(self.txs.values(), key=lambda t: t.seq)]
            recent_timeouts = []
            for item in self._expired_waits[-8:]:
                meta = self.row_meta.get(item["row_id"], {})
                recent_timeouts.append({
                    "tx_id": item["tx_id"],
                    "row_id": item["row_id"],
                    "name": meta.get("name", ""),
                    "req_id": item["req_id"],
                    "deadline_wall": item["deadline_wall"],
                    "wait_seconds": item["wait_seconds"],
                })
            return {
                "server_time": time.time(),
                "max_transactions": MAX_OPEN_TRANSACTIONS,
                "max_wait_seconds": MAX_WAIT_SECONDS,
                "open_count": sum(1 for t in self.txs.values() if t.status in OPEN_STATUSES),
                "rows": rows,
                "inventory": dict(self.inventory),
                "recent_timeouts": recent_timeouts,
                "transactions": txs,
                "edges": self._wait_edges_locked(),
                "cycles": self._build_cycles_locked(),
                "events": [{"seq": e.seq, "wall": e.wall, "kind": e.kind, "text": e.text}
                           for e in self.events[-120:]],
            }
