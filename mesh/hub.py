"""控制面：把作业派给合适的节点，把结果收回来，再推给别的节点。

调度循环（:meth:`Hub.tick`）一轮做四件事：

1. **回收**：租约过期的作业回队列（节点掉线不会卡死整个项目）
2. **心跳**：向每个节点要一份能力快照；连不上的立刻从调度池里摘掉
3. **派发**：按优先级遍历就绪作业，用 :func:`capability.score` 挑节点
4. **收尾**：成功 → ``complete``（解锁下游）；失败 → ``fail``（按 attempts 决定重试）

成功收尾时还做两件数据面的事，结果跟着作业一起落库：

* :meth:`Hub.collect` —— 把改过的文件收回镜像目录（只传增量）
* :meth:`Hub.push` —— 按作业的 ``sync`` 把同一批文件推给别的节点（也是增量）

分发失败**不**改作业状态：改动已经在源节点上落地了，判失败只会让人工重跑一遍、
把同一份改动做两次。失败记在结果里，``mesh sync <作业>`` 可以原地重推。

为什么是"先挑节点、再领作业"
----------------------------
反过来的话，队列会先把作业标成 running，然后发现没有节点能跑它 —— 这条作业
就占着租约空等，直到超时被回收。节点一多，整个队列会被这类作业堵死。
所以 :meth:`Hub.tick` 对每条就绪作业先问注册表"谁能跑"，能跑才 :meth:`Queue.lease`。

派发失败（节点连不上）走 :meth:`Queue.unlease`：退回队列，**不消耗重试次数**。
"""

from __future__ import annotations

import html
import json
import os
import re
import threading
import time
import uuid

from . import auth as auth_mod
from . import capability, delta, queue as queue_mod, task, wire

__all__ = ["HubError", "Hub", "NodeRef"]

DEFAULT_POLL = 1.0
DEFAULT_DISPATCH_TIMEOUT = 1800.0
MAX_READY_SCAN = 200
LEASE_MARGIN = 60.0          # 租约在派发超时之外额外留的余量（秒）
DEFAULT_LEADER_TTL = 15.0    # 调度权租约：一个 tick 之内必须能续上
MIRROR_CHUNK = 1 << 20
MAX_SIG_BLOCKS_PULL = 96     # 拉产物时签名表最多这么多块（每块 ≈88 字节）
MAX_PUSH_BYTES = 32 << 20    # 单个文件分发上限：JSON 里装 base64，再大就该用 exec 搬

# 补送（作业已 done，但产物没送到目标）。和作业重试分开，是因为重跑作业会把
# 同一份改动做两遍 —— 那正是租约机制在防的事。
SYNC_RETRY_BASE = 30.0       # 第一次补送等 30 秒
SYNC_RETRY_MAX = 600.0       # 之后最多 10 分钟一次
SYNC_MAX_ATTEMPTS = 10       # 十次都送不到就置为 failed，等 mesh sync 人工介入
SYNC_BATCH = 8               # 一轮最多补几个目标
SYNC_BUDGET = 60.0           # 一轮补送最多花这么久（别让一个卡住的目标拖住调度）

DEFAULT_RATE_LIMIT = 30      # 每个令牌每窗口最多提交这么多次
DEFAULT_RATE_WINDOW = 60.0   # 窗口长度（秒）
DEFAULT_MAX_INFLIGHT = 200   # 每个项目在途（blocked/queued/running）作业上限

# 每个 RPC 方法需要什么权限。没列出来的方法一律按 admin 处理 —— 加了新方法
# 忘了写在这里，是"默认更严"，不是"默认放行"。
RPC_ACTION = {
    "ping": "read",
    "status": "read",
    "jobs": "read",
    "submit": "submit",
    "cancel": "cancel",
    "retry": "cancel",
}
GET_ACTION = {"/": "read", "/status": "read"}


def _block_for(size):
    """挑差分块大小。

    ``delta.choose_block_size`` 用的是 rsync 的 sqrt 经验值，但那是按 16 字节
    二进制强校验算的；这里每块要带 64 个字符的 sha256 hex（JSON 里 ≈88 字节），
    同样的块数下签名表重 5 倍 —— 小文件上签名表比文件本身还大，差分反而更贵。
    所以再按"签名表最多 MAX_SIG_BLOCKS_PULL 块"兜一次底。
    """
    guess = delta.choose_block_size(size)
    if size > 0:
        need = max(1, size // MAX_SIG_BLOCKS_PULL)
        block = delta.MIN_BLOCK_SIZE
        while block < need and block < delta.MAX_BLOCK_SIZE:
            block <<= 1
        guess = max(guess, block)
    return max(delta.MIN_BLOCK_SIZE, min(delta.MAX_BLOCK_SIZE, guess))


def _rel_safe(rel):
    """校验节点报上来的相对路径，返回规范化后的形式（``a/b/c``）。

    ``changed`` 是节点算出来的，正常情况下不会带 ``..``；但节点是不可信的一方，
    一个改过的节点随手回一句 ``../../.ssh/authorized_keys`` 就能往控制面上写文件、
    或者把文件推到别的机器上的任意位置。所以逐段核对。
    """
    raw = str(rel or "").replace("\\", "/")
    if raw.startswith("/") or ":" in raw:
        # 绝对路径/带冒号：节点报这种路径本身就是异常信号，直接拒
        raise HubError("产物路径必须是相对路径：%r" % (raw,))
    parts = [p for p in raw.strip("/").split("/") if p not in ("", ".")]
    if not parts:
        raise HubError("产物路径不合法：%r" % (raw,))
    if any(p == ".." for p in parts):
        raise HubError("产物路径不合法（含 ..）：%r" % (raw,))
    return "/".join(parts)


def _mirror_path(base, rel):
    """把节点报上来的相对路径落到镜像目录里，**不许逃出去**。

    路径本身由 :func:`_rel_safe` 校验，这里再核对最终路径仍在 base 之内
    （``..`` 被挡住之后，剩下的风险是符号链接，abspath + 前缀比对能挡住）。
    """
    rel = _rel_safe(rel)
    target = os.path.abspath(os.path.join(base, *rel.split("/")))
    root = os.path.abspath(base) + os.sep
    if not (target + os.sep).startswith(root):
        raise HubError("产物路径越界：%r" % (rel,))
    return target


def _safe_name(name):
    """把节点名 / root 名变成能当目录名用的东西。

    保留汉字：中文节点名是最常见的用法，剥掉就成了 ``unnamed``，
    两个中文名字还会撞到同一个目录里去。
    """
    cleaned = re.sub(r"[^\w.-]", "_", str(name or ""), flags=re.UNICODE)
    return cleaned.strip("._")[:64] or "unnamed"


def _retryable(exc):
    """这个错误值不值得再试一次。

    判据直接用传输层的 ``WireError.kind``：网络不通、响应不成形、5xx 是"等会儿再说"；
    节点明确拒绝（只读 root、路径越界、要删的是目录）和 4xx（令牌不对、路径不认）
    再试一百次也是同一个结果，直接进 failed 让人看。
    """
    if isinstance(exc, wire.WireError):
        if exc.kind in ("network", "protocol"):
            return True
        if exc.kind == "http":
            status = int(exc.status or 0)
            return status >= 500 or status == 429
        return False                      # remote：节点自己拒绝了
    if isinstance(exc, delta.DeltaError):
        return True                       # 签名/基线对不上多半是两端抢着改，重来一次就好
    if isinstance(exc, OSError):
        return True                       # 本地读镜像失败
    return False                          # HubError：文件太大、源文件没了，重试没意义


def _delivery_id(job_id, to_addr):
    """一条"作业 → 目标"的补送行。同一个目标反复重推只会更新这一行。"""
    return "%s|%s" % (job_id, to_addr)


def _backoff(attempts):
    """失败 ``attempts`` 次之后等多久再试：30s、60s、120s…，封顶 10 分钟。

    指数退避而不是固定间隔：手机放在兜里睡着，第一次可能 30 秒就醒了，
    也可能整晚不醒 —— 前者要快，后者要省（不要每 30 秒扇一次网卡）。
    """
    return min(SYNC_RETRY_MAX, SYNC_RETRY_BASE * (2 ** (max(1, attempts) - 1)))


class RateLimiter(object):
    """按 key 的滑动窗口计数（key 是令牌哈希）。

    不用令牌桶：这里限的是"提交计划"这种低频重操作，要的是"每分钟最多 N 次"
    这种能写进文档的硬规则，不是流量整形。窗口内的旧时间戳惰性清理，
    key 的数量受令牌数约束，不会无限涨。
    """

    __slots__ = ("limit", "window", "_hits", "_lock")

    def __init__(self, limit, window):
        self.limit = int(limit)
        self.window = float(window)
        self._hits = {}
        self._lock = threading.Lock()

    def check(self, key, now=None):
        """没超限记一次并返回 ``(True, 0)``；超限返回 ``(False, 还要等几秒)``。

        ``limit <= 0`` 表示不限流。
        """
        if self.limit <= 0:
            return True, 0
        now = now or time.time()
        with self._lock:
            hits = [t for t in self._hits.get(key, ()) if now - t < self.window]
            if len(hits) >= self.limit:
                return False, max(1, int(self.window - (now - hits[0])) + 1)
            hits.append(now)
            self._hits[key] = hits
        return True, 0


class HubError(Exception):
    """控制面拒绝：计划有冲突、节点未注册等。"""


class _PushSource(object):
    """分发时的"源头"：优先用镜像里刚收回来那份，没有就回源节点要。

    开了 ``--mirror`` 的时候，文件收回来就已经在本地了 —— 再推给别的节点
    不用问源节点第二遍，"收回来"这一步顺手成了分发的中转缓存。
    没开镜像也能分发，代价是每个文件多一趟源节点往返。
    """

    __slots__ = ("hub", "node_id", "root", "rel", "_data", "_loaded")

    def __init__(self, hub, node_id, root, rel):
        self.hub = hub
        self.node_id = node_id
        self.root = root
        self.rel = rel
        self._data = None
        self._loaded = False

    def addr(self):
        return "mesh://%s/%s/%s" % (self.node_id, self.root, self.rel)

    def cached_path(self):
        if not self.hub.mirror:
            return ""
        base = os.path.join(self.hub.mirror, _safe_name(self.node_id),
                            _safe_name(self.root))
        try:
            return _mirror_path(base, self.rel)
        except HubError:
            return ""

    def cached_bytes(self):
        """镜像里那份的内容；没有就 None。读一次记住 —— 分一次文件要问它三回。"""
        if not self._loaded:
            path = self.cached_path()
            self._data = None
            if path and os.path.isfile(path):
                with open(path, "rb") as f:
                    self._data = f.read()
            self._loaded = True
        return self._data

    def sha_size(self):
        """源的 (sha256, 大小)。镜像里有就不用问节点。"""
        data = self.cached_bytes()
        if data is not None:
            return delta.sha256_hex(data), len(data)
        st = self.hub.client_for(self.node_id).stat(self.addr(), sha=True)
        if not st.get("exists"):
            raise HubError("源文件不存在：%s" % self.addr())
        return str(st.get("sha") or ""), int(st.get("size") or 0)

    def read(self):
        data = self.cached_bytes()
        if data is not None:
            return data
        return self.hub.client_for(self.node_id).read_all(self.addr())

    def delta(self, sig, block, old_sha):
        """拿**目标节点**给的签名表出差分。

        有本地缓存就自己算（省一趟源节点往返），没有就让源节点算 ——
        两种方式下签名表都由接收方出，这是 rsync 的方向，反了永远退化成整取。
        """
        data = self.cached_bytes()
        if data is not None:
            return delta.diff_with_sig(sig, data, block, old_sha=old_sha).to_dict()
        packed = self.hub.client_for(self.node_id).mkdelta(
            self.addr(), old_sha, block, sig)
        return (packed or {}).get("delta") or {}


class NodeRef(object):
    """一个已注册节点的接入信息。"""

    __slots__ = ("node_id", "url", "token", "tags", "weight", "failures", "last_error")

    def __init__(self, node_id, url, token="", tags=None, weight=1.0):
        self.node_id = node_id
        self.url = url.rstrip("/")
        self.token = token
        self.tags = list(tags or [])
        self.weight = float(weight)
        self.failures = 0
        self.last_error = ""

    def to_dict(self):
        return {"node_id": self.node_id, "url": self.url, "tags": self.tags,
                "weight": self.weight, "failures": self.failures,
                "last_error": self.last_error}

    def __repr__(self):
        return "NodeRef(%s, %s)" % (self.node_id, self.url)


class Hub(object):
    """控制面。线程安全（内部一把可重入锁）。"""

    def __init__(self, db_path, token="", ttl=capability.STALE_TTL,
                 poll=DEFAULT_POLL, dispatch_timeout=DEFAULT_DISPATCH_TIMEOUT,
                 lease=None, mirror=None, auth=None, leader_ttl=DEFAULT_LEADER_TTL,
                 ca=None, tls_insecure=False, load_nodes=True,
                 rate_limit=DEFAULT_RATE_LIMIT, rate_window=DEFAULT_RATE_WINDOW,
                 max_inflight=DEFAULT_MAX_INFLIGHT):
        # 租约必须比派发超时更长。否则一个还在节点上正常跑的长作业会被
        # `reap` 判定成掉线作业、退回队列、再由别的节点重跑一遍 —— 同一份
        # 改动被执行两次，正是租约机制本该防住的事。默认按派发超时再加余量。
        if lease is None:
            lease = float(dispatch_timeout) + LEASE_MARGIN
        self.queue = queue_mod.Queue(db_path, lease=lease)
        self.registry = capability.Registry(ttl=ttl)
        self.token = token
        self.poll = float(poll)
        self.dispatch_timeout = float(dispatch_timeout)
        # 产物回收的落地目录；None 表示不收（只看 stdout 和变更清单）
        self.mirror = os.path.abspath(mirror) if mirror else None
        self.ca = ca
        self.tls_insecure = bool(tls_insecure)
        # 令牌：给了 --token 就是一把管理员口令；多租户由 auth 决定
        self.auth = auth if auth is not None else auth_mod.Auth(
            admin_tokens=[token] if token else [])
        self.holder = "hub-%d-%s" % (os.getpid(), uuid.uuid4().hex[:8])
        self.leader_ttl = float(leader_ttl)
        self._leader = False
        self._refs = {}
        # 限流：每令牌提交频次（远程 RPC）+ 每项目在途作业上限（远程和本地都算）
        self._limiter = RateLimiter(rate_limit, rate_window)
        self.max_inflight = int(max_inflight)
        # 热加载状态：库里的节点 id 集合 + 上一次看到的变更签名。
        # add_node(persist=False) 的节点不在库里，热加载不能把它冲掉。
        self._persisted = set()
        self._nodes_rev = None
        self._lock = threading.RLock()
        if load_nodes:
            self._load_nodes()

    # ------------------------------------------------------------------
    # 节点管理
    # ------------------------------------------------------------------
    def add_node(self, node_id, url, token="", tags=None, weight=1.0, persist=True):
        """接入一个节点。默认写进库里，控制面重启后自动恢复。"""
        if not node_id or not url:
            raise HubError("节点需要 node_id 和 url")
        with self._lock:
            ref = NodeRef(node_id, url, token, tags, weight)
            self._refs[node_id] = ref
        if persist:
            self.queue.save_node(node_id, ref.url, token, ref.tags, ref.weight)
            self._persisted.add(node_id)
            # 自己写的，签名跟上 —— 不然下一轮热加载把这次写误判成"别人改的"
            self._nodes_rev = self.queue.nodes_rev()
        return ref

    def remove_node(self, node_id, persist=True):
        with self._lock:
            ref = self._refs.pop(node_id, None)
        self.registry.remove(node_id)
        if persist:
            self.queue.delete_node(node_id)
            self._persisted.discard(node_id)
            self._nodes_rev = self.queue.nodes_rev()
        return ref is not None

    def _load_nodes(self):
        """从库里恢复节点清单（不重复回写）。"""
        for row in self.queue.load_nodes():
            ref = NodeRef(row["node_id"], row["url"], row["token"],
                          row["tags"], row["weight"])
            self._refs[row["node_id"]] = ref
            self._persisted.add(row["node_id"])
        self._nodes_rev = self.queue.nodes_rev()
        return len(self._refs)

    def reload_nodes_if_changed(self):
        """节点表热加载：别的进程 `mesh nodes add/rm` 之后不用重启控制面。

        每轮 tick 先看一眼变更签名（一条轻查询），没变就到此为止。变了才重读
        整表合并：库里有的按库里为准（地址/口令换了就当新接入，失败计数清零），
        库里没了的只删"本来就来自库里"的 —— `persist=False` 的临时节点不在
        库里，不能被顺手冲掉。
        """
        rev = self.queue.nodes_rev()
        if rev == self._nodes_rev:
            return False
        self._nodes_rev = rev
        rows = self.queue.load_nodes()
        seen = set()
        with self._lock:
            for row in rows:
                seen.add(row["node_id"])
                ref = self._refs.get(row["node_id"])
                same = (ref is not None and ref.url == row["url"].rstrip("/")
                        and ref.token == row["token"]
                        and ref.tags == list(row["tags"])
                        and ref.weight == float(row["weight"]))
                if not same:
                    self._refs[row["node_id"]] = NodeRef(
                        row["node_id"], row["url"], row["token"],
                        row["tags"], row["weight"])
            for node_id in sorted(self._persisted - seen):
                self._refs.pop(node_id, None)
                self.registry.remove(node_id)
            self._persisted = seen
        return True

    def nodes(self):
        with self._lock:
            return [r.to_dict() for r in sorted(self._refs.values(),
                                                key=lambda r: r.node_id)]

    def client_for(self, node_id):
        with self._lock:
            ref = self._refs.get(node_id)
        if ref is None:
            raise HubError("节点未注册：%s" % node_id)
        return wire.Client(ref.url, ref.token, timeout=self.dispatch_timeout,
                           ca=self.ca, insecure=self.tls_insecure)

    def refresh(self, now=None):
        """拉一遍所有节点的心跳。连不上的立刻移出调度池。"""
        now = now or time.time()
        live, dead = [], []
        for ref in self.nodes_refs():
            try:
                raw = self.client_for(ref.node_id).cap()
                cap = capability.Capability.from_dict(raw)
                if ref.tags:
                    cap.tags = sorted(set(cap.tags) | set(ref.tags))
                cap.last_seen = now
                self.registry.register(cap)
                ref.failures = 0
                ref.last_error = ""
                live.append(ref.node_id)
            except Exception as exc:
                ref.failures += 1
                ref.last_error = str(exc)
                self.registry.remove(ref.node_id)
                dead.append(ref.node_id)
        return {"live": live, "dead": dead}

    def nodes_refs(self):
        with self._lock:
            return [self._refs[k] for k in sorted(self._refs)]

    # ------------------------------------------------------------------
    # 提交
    # ------------------------------------------------------------------
    def submit(self, plan, allow_conflicts=False):
        """把一份计划推进队列。返回作业 id 列表。

        默认**拒绝有写冲突的计划** —— 两个没排序的作业写同一片区域，
        并行跑就是静默的数据损坏，宁可在提交时挡下来。
        """
        if isinstance(plan, dict):
            plan = task.Plan.from_dict(plan)
        plan.validate()

        conflicts = plan.conflicts()
        if conflicts and not allow_conflicts:
            detail = "; ".join("%s 与 %s 都写 %s" % (a, b, ga)
                               for a, b, ga, _gb in conflicts[:5])
            raise HubError("计划里有未排序的写冲突（%d 处）：%s" % (len(conflicts), detail))

        jobs = plan.to_jobs()
        # 在途上限：队列被灌爆比单次提交慢更致命 —— 调度器每轮只扫 MAX_READY_SCAN
        if self.max_inflight > 0:
            live = self.queue.inflight(plan.project)
            if live + len(jobs) > self.max_inflight:
                raise HubError("项目 %s 在途作业 %d 条，超过上限 %d（跑完再交，或调 --max-inflight）"
                               % (plan.project, live, self.max_inflight))
        self.queue.add_many(jobs)
        return [j.id for j in jobs]

    # ------------------------------------------------------------------
    # 调度
    # ------------------------------------------------------------------
    def tick(self, now=None):
        """跑一轮调度。返回这一轮发生了什么。"""
        now = now or time.time()
        # 节点表热加载：别的进程 mesh nodes add/rm 之后不用重启控制面。
        # 变更签名没动就是一条轻查询的开销。
        self.reload_nodes_if_changed()
        report = {"reaped": [], "dispatched": [], "completed": [],
                  "failed": [], "unleased": [], "blocked": [], "nodes": {},
                  "standby": None}

        # 同一份队列可以被多个控制面盯着，但只有一个在派发。抢不到调度权就
        # 什么都不做 —— 两个调度器同时决策会互相把作业从对方手里抢走。
        if not self.ensure_leadership(now=now):
            report["standby"] = self.queue.lock_holder(queue_mod.LEADER_LOCK)
            return report

        report["reaped"] = self.queue.reap(now=now)
        report["nodes"] = self.refresh(now=now)

        # 本轮已经派给各节点的条数。能力快照是上一轮心跳拍的，一个节点明明
        # 只有 1 个槽位，光看快照会一轮里塞给它 10 条 —— 后面 9 条在节点那边
        # 撞上"槽位已满"，又多绕一圈队列。这里按轮记账，快照过期也不会超发。
        busy = {}

        for job in self.queue.ready(now=now)[:MAX_READY_SCAN]:
            cap, why = self._pick_node(job.req, now, busy)
            if cap is None:
                report["blocked"].append({"job": job.id, "why": why})
                continue

            leased = self.queue.lease(job.id, cap.node_id, now=now)
            if leased is None:
                continue                      # 被别的调度者抢走了

            busy[cap.node_id] = busy.get(cap.node_id, 0) + 1
            outcome = self._dispatch(leased, cap)
            if outcome is None:
                # 节点连不上：退回队列，不消耗重试次数
                busy[cap.node_id] -= 1
                self.queue.unlease(leased.id, reason="节点 %s 不可达" % cap.node_id, now=now)
                report["unleased"].append(leased.id)
                continue

            report["dispatched"].append({"job": leased.id, "node": cap.node_id})
            if outcome.get("ok"):
                root = self._root_for(leased, cap)
                # 记下产物是从哪来的：之后重推（mesh sync）靠它找回源头
                outcome["node"] = cap.node_id
                outcome["root"] = root
                if self.mirror:
                    # 产物在 complete 之前收：收的结果要跟着作业一起落库
                    outcome["artifacts"] = self.collect(leased, cap, outcome)
                if leased.sync:
                    # 分发失败不改作业状态 —— 改动已经在源节点上落地了，
                    # 把作业判失败只会让人工重跑一遍、把同一份改动做两次。
                    try:
                        outcome["sync"] = self.push(leased, cap.node_id, root, outcome)
                    except Exception as exc:        # noqa: BLE001 - 见上面这段
                        outcome["sync"] = {"ok": False, "targets": [],
                                           "errors": ["分发异常：%s" % exc]}
                    if not outcome["sync"].get("ok"):
                        report.setdefault("sync_errors", []).append(
                            {"job": leased.id,
                             "errors": (outcome["sync"].get("errors") or [])[:5]})
                self.queue.complete(
                    leased.id, result=outcome,
                    feedback=(outcome.get("stdout") or "")[:1000])
                report["completed"].append(leased.id)
            else:
                error = outcome.get("error") or outcome.get("stderr") or "节点返回失败"
                state = self.queue.fail(leased.id, error=error[:2000], retryable=True)
                report["failed"].append({"job": leased.id, "state": state,
                                         "error": error[:200]})

        # 最后补送：前面派发失败的、上一次没收到的，到点的都再试一遍。
        # 放在派发之后 —— 先把新作业发出去，别让一个暂时联系不上的目标
        # 挡住这一轮的调度。
        retried = self.retry_deliveries(now=now)
        if retried:
            report["retried"] = retried
        return report

    # ------------------------------------------------------------------
    # 调度权
    # ------------------------------------------------------------------
    def ensure_leadership(self, now=None):
        """续上（或抢下）调度权。返回自己是否在派发。"""
        if self._leader and self.queue.renew_lock(
                queue_mod.LEADER_LOCK, self.holder, self.leader_ttl, now=now):
            return True
        self._leader = self.queue.acquire_lock(
            queue_mod.LEADER_LOCK, self.holder, self.leader_ttl, now=now)
        return self._leader

    def release_leadership(self):
        if self._leader:
            self.queue.release_lock(queue_mod.LEADER_LOCK, self.holder)
            self._leader = False

    @property
    def is_leader(self):
        return self._leader

    # ------------------------------------------------------------------
    # 产物回收（只取增量）
    # ------------------------------------------------------------------
    def _root_for(self, job, cap):
        """作业落在这个节点的哪个 root 上。"""
        want = (job.req or {}).get("root")
        if want:
            return want
        names = cap.root_names() if cap is not None else []
        return names[0] if len(names) == 1 else ""

    def collect(self, job, cap, outcome):
        """把作业改过的文件收回来：本地已有旧版就只传差分。

        这是 ``delta`` 真正的用处：改一个 10MB 文件里的 200 字节，
        传的是 200 字节加几条块引用，不是 10MB。
        """
        root = self._root_for(job, cap)
        node_id = cap.node_id
        report = {"node": node_id, "root": root, "files": [], "errors": [],
                  "sent": 0, "size": 0}
        if not root:
            report["errors"].append("作业没指定 root，无法判断产物落在哪")
            return report

        base = os.path.join(self.mirror, _safe_name(node_id), _safe_name(root))
        try:
            os.makedirs(base, exist_ok=True)
        except OSError as exc:
            report["errors"].append("建不了目录 %s：%s" % (base, exc))
            return report

        try:
            client = self.client_for(node_id)
        except HubError as exc:
            report["errors"].append(str(exc))
            return report

        for rel in outcome.get("changed") or []:
            addr = "mesh://%s/%s/%s" % (node_id, root, rel)
            try:
                local = _mirror_path(base, rel)
                item = self._pull_file(client, addr, local, rel)
            except (wire.WireError, delta.DeltaError, OSError, HubError) as exc:
                report["errors"].append("%s：%s" % (rel, exc))
                continue
            report["files"].append(item)
            report["sent"] += item["sent"]
            report["size"] += item["size"]

        for rel in outcome.get("deleted") or []:
            try:
                local = _mirror_path(base, rel)
                if os.path.isfile(local):
                    os.remove(local)
                report["files"].append({"path": rel, "mode": "delete",
                                        "sent": 0, "size": 0})
            except (OSError, HubError) as exc:
                report["errors"].append("%s：%s" % (rel, exc))

        report["saved"] = max(0, report["size"] - report["sent"])
        report["ratio"] = (round(1.0 - report["sent"] / float(report["size"]), 4)
                           if report["size"] else 0.0)
        return report

    def _pull_file(self, client, addr, local, rel):
        """一个文件：把**本地旧文件的签名表**发过去，换回一份差分。

        rsync 的方向是这么定的：签名表由接收方（这里）从自己手上的旧版本算，
        发送方（节点）拿它在自己的新版本上滑窗比对。反过来问节点要签名表是错的 ——
        节点只有新版本，算出来的签名跟本地旧文件对不上，永远退化成整取。
        """
        old = b""
        if os.path.isfile(local):
            with open(local, "rb") as f:
                old = f.read()

        mode, sent_up, sent_down = "full", 0, 0
        if old:
            block = _block_for(len(old))
            sig = [list(item) for item in delta.block_signature(old, block)]
            up = len(json.dumps(sig).encode("utf-8"))
            packed = client.mkdelta(addr, delta.sha256_hex(old), block, sig)
            down = len(json.dumps(packed["delta"]).encode("utf-8"))
            new_size = int((packed.get("delta") or {}).get("new_size") or 0)
            if up + down < new_size:
                new = delta.patch(old, packed["delta"])
                sent_up, sent_down, mode = up, down, "delta"
            else:
                # 小文件/大改：差分的额外开销比整取还贵，直接整取
                new = client.read_all(addr)
                sent_down = len(new)
        else:
            # 注意用 read_all 而不是 read：单次 read 被节点截在 8MB，
            # 直接读会悄悄拿到半个文件，之后这份镜像就成了错的差分基线。
            new = client.read_all(addr)
            sent_down = len(new)
        sent = sent_up + sent_down

        parent = os.path.dirname(local)
        if parent:
            os.makedirs(parent, exist_ok=True)
        # 先写临时文件再改名：中途断了不会留下半个文件
        tmp = local + ".part"
        with open(tmp, "wb") as f:
            f.write(new)
        os.replace(tmp, local)
        return {"path": rel, "mode": mode, "sent": sent, "size": len(new),
                "sent_up": sent_up, "sent_down": sent_down}

    # ------------------------------------------------------------------
    # 产物分发（收回来之后再推给别的节点）
    # ------------------------------------------------------------------
    def push(self, job, src_node, src_root, outcome):
        """把这条作业改过的文件同步到 ``job.sync`` 指定的节点/root。

        回收是"从节点到控制面"，分发是"从控制面到节点"。两边的传输层是同一套：
        目标节点出签名表（它是接收方），控制面出差分，目标节点 ``patch``。
        所以"改一个 10MB 文件里的 200 字节"，推给第二台机器传的也是那 200 字节。

        **分发失败不影响作业成败。** 改动已经在源节点上落地了，把作业判失败
        只会让人工重跑一遍、把同一份改动做两次 —— 那正是租约机制拼命在防的事。
        失败写进结果里，用 ``mesh sync <作业>`` 重推。
        """
        report = {"node": src_node, "root": src_root, "targets": [],
                  "files": 0, "sent": 0, "size": 0, "saved": 0, "ratio": 0.0,
                  "errors": [], "ok": True}
        targets = []
        for spec in (job.sync or []):
            try:
                targets.append(task.SyncTarget.from_any(spec))
            except task.PlanError as exc:
                report["errors"].append("分发目标不合法：%s" % exc)
        if not targets:
            report["ok"] = not report["errors"]
            return report
        if not src_root:
            report["errors"].append("作业没指定 root，无法判断产物落在哪")
            report["ok"] = False
            return report

        changed = sorted({str(p) for p in (outcome.get("changed") or [])})
        deleted = sorted({str(p) for p in (outcome.get("deleted") or [])})
        for target in targets:
            entry = self._push_to(src_node, src_root, target, changed, deleted)
            report["targets"].append(entry)
            self._note_delivery(job, entry)
            report["files"] += len(entry["files"])
            report["sent"] += entry["sent"]
            report["size"] += entry["size"]
            report["errors"].extend("%s：%s" % (entry["to"], err)
                                    for err in entry["errors"])

        report["saved"] = max(0, report["size"] - report["sent"])
        report["ratio"] = (round(1.0 - report["sent"] / float(report["size"]), 4)
                           if report["size"] else 0.0)
        report["ok"] = not report["errors"]
        # 冲突文件（目标上被人改过的）单独列出来 —— overwrite 策略下也得看得见
        report["conflicts"] = sorted({
            f["path"] for t in report["targets"] for f in t["files"]
            if f.get("conflict")})
        # 和补送表保持同一个形状：`mesh jobs --show` 一眼能看出"送到没有、还欠谁"
        report["pending"] = [t["to"] for t in report["targets"]
                             if not t["ok"] and t.get("retryable")]
        report["failed"] = [t["to"] for t in report["targets"]
                            if not t["ok"] and not t.get("retryable")]
        report["delivered"] = [t["to"] for t in report["targets"] if t["ok"]]
        return report

    def _push_to(self, src_node, src_root, target, changed, deleted):
        """推给一个目标 root。返回这个目标的明细（失败也只记在自己头上）。

        ``retryable`` 是这个目标值不值得再试一次：网络问题值得，
        只读 root / 根不存在 / 文件太大不值得。补送表按它决定下一步。
        """
        entry = {"to": str(target), "node": target.node, "root": target.root,
                 "paths": list(target.paths), "files": [], "sent": 0, "size": 0,
                 "errors": [], "ok": True, "skipped": "", "retryable": True,
                 "on_conflict": target.on_conflict}

        if target.node == src_node and target.root == src_root:
            # 自己推给自己没有意义，但也别报错 —— 计划里写全量的时候很常见
            entry["skipped"] = "源和目标同一个 root"
            return entry

        try:
            client = self.client_for(target.node)
        except HubError as exc:
            # 节点没登记：补送再多次也不会变成"已登记"，得先 mesh nodes add
            entry["errors"].append(str(exc))
            entry["ok"] = False
            entry["retryable"] = False
            return entry

        for raw in changed:
            try:
                rel = _rel_safe(raw)
            except HubError as exc:
                entry["errors"].append(str(exc))
                entry["retryable"] = False
                continue
            if not target.accepts(rel):
                continue
            source = _PushSource(self, src_node, src_root, rel)
            try:
                item = self._push_file(source, target, client)
            except (wire.WireError, delta.DeltaError, OSError, HubError) as exc:
                entry["errors"].append("%s：%s" % (rel, exc))
                if not _retryable(exc):
                    entry["retryable"] = False
                continue
            entry["files"].append(item)
            entry["sent"] += item["sent"]
            entry["size"] += item["size"]

        for raw in deleted:
            try:
                rel = _rel_safe(raw)
                if not target.accepts(rel):
                    continue
                # 删之前也查基线：目标上这份要是被人改过，skip/fail 策略下
                # 就不能删 —— 覆盖能毁掉别人的改动，删除更能。
                st = client.stat("mesh://%s/%s/%s" % (target.node, target.root, rel),
                                 sha=True)
                conflict = self._conflict_reason(target, rel, st)
                if conflict and target.on_conflict == "skip":
                    entry["files"].append({"path": rel, "mode": "kept",
                                           "sent": 0, "size": 0,
                                           "conflict": conflict})
                    continue
                if conflict and target.on_conflict == "fail":
                    raise HubError("%s：%s（on_conflict=fail，不删除）"
                                   % (rel, conflict))
                res = client.rm("mesh://%s/%s/%s" % (target.node, target.root, rel))
                self.queue.del_baseline(target.node, target.root, rel)
                entry["files"].append({"path": rel, "mode":
                                       "delete" if (res or {}).get("removed") else "absent",
                                       "sent": 0, "size": 0,
                                       **({"conflict": conflict} if conflict else {})})
            except (wire.WireError, OSError, HubError) as exc:
                entry["errors"].append("%s：%s" % (raw, exc))
                if not _retryable(exc):
                    entry["retryable"] = False
                continue

        entry["ok"] = not entry["errors"]
        if entry["ok"]:
            entry["retryable"] = False        # 成了就不用再试了
        return entry

    def _push_file(self, source, target, client):
        """一个文件推到目标节点：目标上有旧版就走差分，没有就整取。

        目标节点"已经是这一版"时直接跳过 —— 重推、多目标、幂等重放都会撞上
        这种情况，每次真的走一遍差分纯属浪费。

        推之前先查基线：目标上那份要是**不是我们上次分发的那份**（被人改过、
        或者压根不是我们放的），就按 ``on_conflict`` 策略走 —— 默认照推但把
        冲突报出来，``skip`` 不碰它，``fail`` 报错等人处理。
        """
        tgt_addr = "mesh://%s/%s/%s" % (target.node, target.root, source.rel)
        src_sha, src_size = source.sha_size()
        if src_size > MAX_PUSH_BYTES:
            raise HubError("文件 %d 字节超过单文件分发上限 %d 字节"
                           % (src_size, MAX_PUSH_BYTES))

        st = client.stat(tgt_addr, sha=True)
        if st.get("exists") and src_sha and str(st.get("sha") or "") == src_sha:
            # 目标上已经是这一版了；顺手把基线补上（升级后第一次重推会走这里）
            self.queue.set_baseline(target.node, target.root, source.rel, src_sha)
            return {"path": source.rel, "mode": "same", "sent": 0, "size": src_size}

        conflict = self._conflict_reason(target, source.rel, st)
        if conflict and target.on_conflict == "skip":
            return {"path": source.rel, "mode": "kept", "sent": 0,
                    "size": src_size, "conflict": conflict}
        if conflict and target.on_conflict == "fail":
            raise HubError("%s：%s（on_conflict=fail，不覆盖）" % (source.rel, conflict))

        old_size = int(st.get("size") or 0) if st.get("exists") else 0
        if old_size > 0 and src_size:
            # 签名表由接收方（目标节点）出 —— 它手上才有旧版本
            block = _block_for(old_size)
            sigr = client.sig(tgt_addr, block) or {}
            sig = sigr.get("sig") or []
            old_sha = str(sigr.get("old_sha") or "")
            if sig:
                up = len(json.dumps(sig).encode("utf-8"))
                packed = source.delta(sig, block, old_sha)
                down = len(json.dumps(packed).encode("utf-8"))
                new_size = int((packed or {}).get("new_size") or 0) or src_size
                if up + down < new_size:
                    client.apply_delta(tgt_addr, old_sha, block, packed)
                    self.queue.set_baseline(target.node, target.root,
                                            source.rel, src_sha)
                    return {"path": source.rel, "mode": "delta",
                            "sent": up + down, "size": new_size,
                            "sent_up": up, "sent_down": down,
                            **({"conflict": conflict} if conflict else {})}

        data = source.read()
        if src_size and len(data) != src_size:
            raise HubError("源文件在读的过程中变了（%d → %d 字节）"
                           % (src_size, len(data)))
        res = client.write(tgt_addr, data)
        self.queue.set_baseline(target.node, target.root, source.rel, src_sha)
        return {"path": source.rel, "mode": "full", "sent": len(data),
                "size": len(data), "sent_up": 0, "sent_down": len(data),
                "sha": (res or {}).get("sha", ""),
                **({"conflict": conflict} if conflict else {})}

    def _conflict_reason(self, target, rel, st):
        """目标上这份内容不是我们上次分发的那份 → 返回原因；是我们的/目标没有 → 空串。

        判据是基线表（每次成功推送记下的 sha）：目标现存内容 ≠ 基线 = 分发之后
        有人动过；目标有内容但没基线 = 这文件不是我们放的。两种都不该在
        ``skip``/``fail`` 策略下被无条件覆盖。
        """
        if not st.get("exists"):
            return ""
        tgt_sha = str(st.get("sha") or "")
        if not tgt_sha:
            return ""          # 拿不到内容哈希就没法判断，按旧行为走
        base = self.queue.get_baseline(target.node, target.root, rel)
        if not base:
            return "目标上有我们从没分发过的同名文件"
        if base != tgt_sha:
            return "目标上的文件在上次分发之后被人改过"
        return ""

    def sync_job(self, job_id, targets=None, on_conflict=None):
        """重推一条**已完成**作业的产物（当时目标离线、或者想再发一遍）。

        源就是上次收产物时记下的节点/root；镜像在就直接用镜像，不在就回源节点要。
        ``on_conflict`` 给了就临时覆盖所有目标的冲突策略（``mesh sync --on-conflict``）。
        """
        job = self.queue.get(job_id)
        if job is None:
            raise HubError("队列里没有作业 %s" % job_id)
        if job.state != queue_mod.DONE:
            raise HubError("作业 %s 是 %s 状态，只有 done 的作业才有产物可分"
                           % (job_id, job.state))
        result = dict(job.result or {})
        src_node, src_root = result.get("node") or "", result.get("root") or ""
        if not src_node or not src_root:
            raise HubError("作业 %s 的结果里没记下源节点/root"
                           "（0.3 之前跑的作业没有，重新跑一次才有）" % job_id)
        if targets:
            job.sync = [task.SyncTarget.from_any(t).to_dict() for t in targets]
        if not job.sync:
            raise HubError("作业 %s 没有分发目标（计划里加 sync）" % job_id)
        if on_conflict:
            job.sync = [dict(t, on_conflict=on_conflict) for t in job.sync]

        report = self.push(job, src_node, src_root,
                           {"changed": result.get("changed") or [],
                            "deleted": result.get("deleted") or []})
        result["sync"] = report
        self.queue.update_result(job_id, result)
        return report

    # ------------------------------------------------------------------
    # 补送：作业 done 了，但产物没送到
    # ------------------------------------------------------------------
    def _note_delivery(self, job, entry):
        """把一次推送的结果记进补送表（"自己推自己"那种跳过的不记）。"""
        if entry.get("skipped"):
            return
        state, attempts, next_at = queue_mod.DELIVERY_DONE, 1, 0.0
        if not entry["ok"]:
            if entry.get("retryable"):
                # 立刻排一次 "base 秒后" 的重试；之后按 attempts 指数退避
                state, next_at = queue_mod.DELIVERY_PENDING, time.time() + SYNC_RETRY_BASE
            else:
                state = queue_mod.DELIVERY_FAILED
        self.queue.record_delivery(
            _delivery_id(job.id, entry["to"]), job.id, job.project, entry["to"],
            entry["node"], entry["root"], entry["paths"], state,
            error="；".join(entry["errors"][:3]), attempts=attempts, next_at=next_at,
            on_conflict=entry.get("on_conflict") or "overwrite")

    def rescue_failed_deliveries(self, now=None):
        """隔夜兜底：把 failed 的补送行翻回 pending，再试一轮。

        场景：目标节点整晚没开机，补送试够次数进了 failed；早上节点回来了，
        不该还要人敲一次命令。hub 启动时调一次，``mesh sync --all-pending``
        随时可以手动调。返回翻回来的行数。
        """
        return self.queue.requeue_failed_deliveries(now=now)

    def retry_deliveries(self, now=None):
        """补送到点的目标。返回这一轮试了哪些、结果如何。

        只在持有调度权的那一轮跑（``tick`` 开头已经拦过），所以不会有两个控制面
        同时往同一个目标上推。也**绝不**把作业拉回队列重跑 —— 那样同一份改动
        会被做两遍，而这正是整条租约机制在防的事。
        """
        now = now or time.time()
        budget_end = time.time() + SYNC_BUDGET
        done = []
        for row in self.queue.due_deliveries(now=now, limit=SYNC_BATCH):
            if time.time() > budget_end:
                break                     # 目标卡住时别把整轮调度拖死
            item = self._retry_one(row, now)
            if item:
                done.append(item)
        return done

    def _retry_one(self, row, now):
        job = self.queue.get(row["job_id"])
        result = dict(job.result or {}) if job else {}
        src_node, src_root = result.get("node") or "", result.get("root") or ""

        def give_up(reason):
            self.queue.update_delivery(row["id"], state=queue_mod.DELIVERY_FAILED,
                                       error=reason, attempts=row["attempts"] + 1,
                                       next_at=0.0)
            self._refresh_sync_result(row["job_id"])
            return {"job": row["job_id"], "to": row["to"], "state": "failed",
                    "error": reason}

        if job is None:
            return give_up("作业已经不在了")
        if not src_node or not src_root:
            return give_up("作业结果里没记下源节点/root")

        target = task.SyncTarget.from_any({"to": row["to"], "paths": row["paths"],
                                          "on_conflict": row.get("on_conflict")
                                          or "overwrite"})
        entry = self._push_to(src_node, src_root, target,
                              sorted(result.get("changed") or []),
                              sorted(result.get("deleted") or []))
        attempts = row["attempts"] + 1
        if entry["ok"]:
            self.queue.update_delivery(row["id"], state=queue_mod.DELIVERY_DONE,
                                       error="", attempts=attempts, next_at=0.0)
            self._refresh_sync_result(row["job_id"])
            return {"job": row["job_id"], "to": row["to"], "state": "done",
                    "attempts": attempts, "sent": entry["sent"]}
        if not entry["retryable"]:
            return give_up("；".join(entry["errors"][:3]))
        if attempts >= SYNC_MAX_ATTEMPTS:
            return give_up("补送 %d 次都没送到：%s"
                           % (attempts, "；".join(entry["errors"][:3])))

        delay = _backoff(attempts)
        self.queue.update_delivery(
            row["id"], state=queue_mod.DELIVERY_PENDING,
            error="；".join(entry["errors"][:3]), attempts=attempts,
            next_at=now + delay)
        self._refresh_sync_result(row["job_id"])
        return {"job": row["job_id"], "to": row["to"], "state": "pending",
                "attempts": attempts, "retry_in": delay}

    def _refresh_sync_result(self, job_id):
        """把补送表的现状写回作业结果的 ``sync``。

        作业结果里的 ``sync`` 是"第一次推送发生了什么"，补送会改变结论 ——
        `mesh jobs --show` 看到的那一份必须能回答"到底送到没有"，
        所以这里把 pending/failed/delivered 三份名单明确写进去。
        """
        rows = self.queue.deliveries(job_id=job_id)
        if not rows:
            return False
        job = self.queue.get(job_id)
        if job is None or not isinstance(job.result, dict):
            return False
        result = dict(job.result)
        sync = dict(result.get("sync") or {})
        sync["pending"] = [r["to"] for r in rows if r["state"] == queue_mod.DELIVERY_PENDING]
        sync["failed"] = [r["to"] for r in rows if r["state"] == queue_mod.DELIVERY_FAILED]
        sync["delivered"] = [r["to"] for r in rows if r["state"] == queue_mod.DELIVERY_DONE]
        if sync["pending"] or sync["failed"]:
            sync["ok"] = False
            detail = []
            for r in rows:
                if r["state"] != queue_mod.DELIVERY_DONE and r["error"]:
                    detail.append("%s：%s" % (r["to"], r["error"]))
            if detail:
                sync["errors"] = detail
        else:
            # 补送到了：结论要改口，但**第一次为什么没送到**得留着 ——
            # 不然出了事只剩一句"成功了"，排查的人没有线索。
            if sync.get("errors"):
                sync["first_error"] = sync["errors"][0]
            sync["ok"] = True
            sync["errors"] = []
        result["sync"] = sync
        self.queue.update_result(job_id, result)
        return True


    def _pick_node(self, req, now, busy):
        """挑一个本轮还有余量的节点。返回 ``(cap, None)`` 或 ``(None, 原因列表)``。"""
        for cand, _score in self.registry.candidates(req, now=now):
            if cand.slots_free - busy.get(cand.node_id, 0) > 0:
                return cand, None

        why = self.registry.explain(req, now=now)
        for node_id in sorted(busy):
            cap = self.registry.get(node_id)
            if cap is None or busy[node_id] < cap.slots_free:
                continue
            why.append("%s: 本轮已派 %d 条，槽位用满（%d/%d）"
                       % (node_id, busy[node_id], cap.slots_used, cap.slots_total))
        return None, why

    def _dispatch(self, job, cap):
        """把作业发给节点。传输失败返回 None（区别于节点报告的业务失败）。"""
        try:
            client = self.client_for(cap.node_id)
        except HubError:
            return None
        try:
            return client.run_job(job.to_dict(), lease=self.queue.lease_secs)
        except wire.WireError as exc:
            with self._lock:
                ref = self._refs.get(cap.node_id)
                if ref is not None:
                    ref.failures += 1
                    ref.last_error = str(exc)
            return None

    def run_until_idle(self, timeout=600.0, poll=None):
        """反复 tick 直到没有 queued/running 作业，或超时。"""
        poll = self.poll if poll is None else float(poll)
        deadline = time.time() + float(timeout)
        rounds = 0
        while True:
            report = self.tick()
            rounds += 1
            stats = self.queue.stats()
            pending = stats.get(queue_mod.QUEUED, 0) + stats.get(queue_mod.RUNNING, 0)
            if report.get("standby") is not None:
                # 别人在派发，干等没意义
                return {"rounds": rounds, "stats": stats, "last": report,
                        "standby": report["standby"]}
            if pending == 0:
                return {"rounds": rounds, "stats": stats, "last": report}
            if time.time() >= deadline:
                return {"rounds": rounds, "stats": stats, "last": report,
                        "timeout": True}
            time.sleep(poll)

    # ------------------------------------------------------------------
    # 查询
    # ------------------------------------------------------------------
    def status(self):
        caps = {c.node_id: c for c in self.registry.list(include_stale=True)}
        nodes = []
        for ref in self.nodes_refs():
            cap = caps.get(ref.node_id)
            entry = ref.to_dict()
            entry["online"] = cap is not None and not cap.is_stale()
            if cap is not None:
                entry.update({
                    "slots_total": cap.slots_total, "slots_used": cap.slots_used,
                    "cpu_count": cap.cpu_count, "load1": round(cap.load1, 2),
                    "tags": sorted(set(cap.tags) | set(ref.tags)),
                    "roots": cap.root_names(),
                })
            nodes.append(entry)
        return {
            "nodes": nodes,
            "jobs": self.queue.stats(),
            "projects": sorted({j.project for j in self.queue.list()}),
            "leader": self._leader,
            "mirror": self.mirror or "",
            "deliveries": self.queue.delivery_stats(),
            "auth": {"enabled": self.auth.enabled,
                     "grants": len(self.auth.grants),
                     "admin_tokens": len(self.auth.admin_hashes)},
        }

    def jobs(self, project=None, state=None, limit=None):
        return self.queue.list(project=project, state=state, limit=limit)

    # ------------------------------------------------------------------
    # 对外接口：手机浏览器 / curl 看全程
    # ------------------------------------------------------------------
    def _auth_hook(self, token, name, payload):
        """每个请求的权限判定。异常一律当拒绝（见 wire._hook_denied）。"""
        if name in GET_ACTION:
            return self.auth.allow(token, GET_ACTION[name], payload.get("project"))
        action = RPC_ACTION.get(name, "admin")
        project = None
        if name == "submit":
            plan = (payload or {}).get("plan") or payload or {}
            project = plan.get("project") if isinstance(plan, dict) else None
        elif isinstance(payload, dict):
            project = payload.get("project")
        allowed, why = self.auth.allow(token, action, project)
        if not allowed:
            return allowed, why
        # 提交限流按令牌算：谁的令牌谁的额度，一个租户刷提交不能堵死别人。
        # 只挡远程 RPC —— 本地 CLI 直接写队列，是机器主人自己，不设限。
        if name == "submit":
            key = auth_mod.hash_token(token) if token else "-"
            ok, retry_in = self._limiter.check(key)
            if not ok:
                return False, "提交太频繁（每 %d 秒最多 %d 次），%d 秒后再试" % (
                    int(self._limiter.window), self._limiter.limit, retry_in)
        return True, ""

    def build_server(self, host="127.0.0.1", port=0, tls=None):
        """把控制面挂成一个 HTTP 服务：``POST /rpc/<方法>`` 给脚本，
        ``GET /`` 给人看。"""
        srv = wire.Server(host=host, port=port, token=self.token, node_id="hub",
                          auth_hook=self._auth_hook, tls=tls)
        srv.add("ping", lambda payload: {"pong": time.time()})
        srv.add("status", lambda payload: self.status())
        srv.add("jobs", lambda payload: [
            j.to_dict() for j in self.jobs(
                project=payload.get("project"), state=payload.get("state"),
                limit=payload.get("limit"))])
        srv.add("submit", lambda payload: {
            "ids": self.submit(payload.get("plan") or payload,
                               allow_conflicts=bool(payload.get("allow_conflicts")))})
        srv.add_get("/status", lambda query: self.status())
        srv.add_get("/", self.dashboard)
        return srv

    @staticmethod
    def _delivery_note(stats):
        """面板上那一小段"未送达"提示，没有就不占地方。"""
        pending = int(stats.get(queue_mod.DELIVERY_PENDING, 0))
        failed = int(stats.get(queue_mod.DELIVERY_FAILED, 0))
        if not pending and not failed:
            return ""
        bits = []
        if pending:
            bits.append("待补送 %d" % pending)
        if failed:
            bits.append("补送失败 %d" % failed)
        return " · 分发 " + "，".join(bits)

    def dashboard(self, query=None):
        """自包含状态页：没有外部资源，手机浏览器打开就能看。"""
        query = query or {}
        try:
            refresh = max(1, min(60, int(query.get("refresh") or 5)))
        except (TypeError, ValueError):
            refresh = 5

        st = self.status()
        out = [
            "<!doctype html><html lang=\"zh\"><head><meta charset=\"utf-8\">",
            "<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">",
            "<meta http-equiv=\"refresh\" content=\"%d\">" % refresh,
            "<title>mesh</title><style>",
            "body{font:14px/1.5 -apple-system,system-ui,sans-serif;margin:0;padding:16px;",
            "background:#0f1115;color:#e6e6e6}h1{font-size:18px;margin:0 0 4px}",
            "h2{font-size:14px;margin:24px 0 8px;color:#8b93a1;font-weight:600}",
            "table{width:100%;border-collapse:collapse;font-size:13px}",
            "th,td{text-align:left;padding:6px 8px;border-bottom:1px solid #23262d}",
            "th{color:#8b93a1;font-weight:500}code{color:#7ec699}",
            ".on{color:#7ec699}.off{color:#e06c75}.muted{color:#8b93a1}",
            "</style></head><body>",
            "<h1>mesh <span class=\"muted\">%s</span></h1>" % html.escape(str(self.queue.path)),
            "<div class=\"muted\">每 %d 秒刷新 · 作业 %s%s</div>" % (
                refresh, html.escape(json.dumps(st["jobs"], ensure_ascii=False, sort_keys=True)),
                self._delivery_note(st.get("deliveries") or {})),
            "<h2>节点</h2>",
        ]
        if st["nodes"]:
            out.append("<table><tr><th>节点</th><th>状态</th><th>槽位</th>"
                       "<th>负载</th><th>标签</th></tr>")
            for n in st["nodes"]:
                out.append(
                    "<tr><td>%s</td><td class=\"%s\">%s</td><td>%s/%s</td>"
                    "<td>%s</td><td>%s</td></tr>" % (
                        html.escape(str(n["node_id"])),
                        "on" if n["online"] else "off",
                        "在线" if n["online"] else "离线",
                        n.get("slots_used", 0), n.get("slots_total", 0),
                        n.get("load1", "-"), html.escape(",".join(n.get("tags") or []))))
            out.append("</table>")
        else:
            out.append("<div class=\"muted\">还没有节点接入</div>")

        out.append("<h2>作业</h2>")
        rows = self.jobs(limit=50)
        if rows:
            out.append("<table><tr><th>id</th><th>项目</th><th>状态</th>"
                       "<th>尝试</th><th>标题</th></tr>")
            for j in rows:
                out.append("<tr><td><code>%s</code></td><td>%s</td><td>%s</td>"
                           "<td>%d/%d</td><td>%s</td></tr>" % (
                               html.escape(j.id), html.escape(j.project),
                               html.escape(j.state), j.attempts, j.max_attempts,
                               html.escape(j.title or j.cmd or "")))
            out.append("</table>")
        else:
            out.append("<div class=\"muted\">队列是空的</div>")
        out.append("</body></html>")
        return "\n".join(out)

    def close(self):
        self.release_leadership()
        self.queue.close()
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    def __repr__(self):
        return "Hub(%d nodes, %s)" % (len(self._refs), self.queue.stats())
