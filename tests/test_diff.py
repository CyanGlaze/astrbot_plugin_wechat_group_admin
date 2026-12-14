"""成员差比测试：小群少1人播报、两轮确认、来源切换不吞变动、快照持久化。"""
import asyncio
import sys
import time
from collections import deque
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _mock_astrbot  # noqa: F401
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import main
from main import WechatGroupAdmin


class NativeClient:
    """模拟 wechat_native client：lookup 实时 + members 滞后。"""
    prefix = "/accounts/acc-test"

    def __init__(self, lookup_members, members_members=None):
        self.lookup_members = lookup_members
        self.members_members = members_members

    async def _request(self, method, path, **kw):
        if path.endswith("/lookup"):
            return {"items": [
                {"id": k, "nickname": v} for k, v in self.lookup_members.items()
            ]}
        return {"items": []}

    async def group_members(self, thread, *, limit, cursor="", search=""):
        items = self.members_members if self.members_members is not None else self.lookup_members
        return {"items": [{"id": k, "nickname": v} for k, v in items.items()],
                "nextCursor": None}


SHARED_KV = {}  # 模拟跨重载持久化的 KV


def make_obj(client, prev=None, source="group_lookup"):
    obj = object.__new__(WechatGroupAdmin)
    obj.config = {"options": {"leave_template": "{nickname} 退群了", "join_template": "{nickname} 入群"}}
    obj.client = client
    obj.adapter = None
    obj.groups = {}
    obj.snapshots = {}
    obj.snapshots_wx = {}
    obj.snapshot_source = {}
    obj._pending_diff = {}
    obj._events = deque(maxlen=500)
    obj._last_poll = time.time()
    obj.monitored = ["g@chatroom"]
    obj._warned_no_client = False
    obj._poll_interval = lambda: 1
    obj._normalize_gid = lambda x: x
    obj._kv = SHARED_KV
    obj.get_kv_data = lambda k, d: asyncio.sleep(0, result=SHARED_KV.get(k, d))
    async def put(k, v): SHARED_KV[k] = v
    obj.put_kv_data = put
    if prev is not None:
        obj.snapshots["g@chatroom"] = dict(prev)
        obj.snapshots_wx["g@chatroom"] = dict(prev)
        obj.snapshot_source["g@chatroom"] = source
    obj.sent = []
    async def send(gid, chain): obj.sent.append(str(chain))
    obj._send_to_group = send
    return obj


async def test_small_group_one_leave():
    """小群 3→2 少1人：第1轮记候选不播，第2轮播报。"""
    client = NativeClient({"w1": "甲", "w2": "乙"})  # lookup 实时 2 人
    obj = make_obj(client, prev={"w1": "甲", "w2": "乙", "w3": "丙"},
                   source="group_members")  # 旧基线 3 人
    await obj._poll_once()
    assert not obj.sent, "第1轮应只记候选"
    await obj._poll_once()
    assert len(obj.sent) == 1, f"第2轮应播报退群, got {obj.sent}"
    assert "退群" in obj.sent[0]
    # 快照已持久化
    assert main.KV_SNAPSHOTS in obj._kv, "快照应写入 KV"
    print("OK test_small_group_one_leave")


async def test_snapshot_persisted_and_reloaded():
    """重载：从 KV 加载快照，不清基线。"""
    obj = make_obj(NativeClient({"w1": "甲"}), prev={"w1": "甲"})
    await obj._save_snapshots()
    assert obj._kv[main.KV_SNAPSHOTS]["g@chatroom"]["members"] == {"w1": "甲"}

    obj2 = make_obj(NativeClient({}), prev=None)  # 无内存快照
    saved = await obj2.get_kv_data(main.KV_SNAPSHOTS, {})
    snap = saved["g@chatroom"]
    assert snap["members"] == {"w1": "甲"}
    assert snap["source"] == "group_lookup"
    print("OK test_snapshot_persisted_and_reloaded")


async def test_members_stale_lookup_fresh():
    """members 滞后3人、lookup 实时2人 → 以 lookup 为准检测退群。"""
    client = NativeClient(
        lookup_members={"w1": "甲", "w2": "乙"},
        members_members={"w1": "甲", "w2": "乙", "w3": "丙"},
    )
    obj = make_obj(client, prev={"w1": "甲", "w2": "乙", "w3": "丙"},
                   source="group_members")
    members, wxnames, source = await obj._fetch_members("g@chatroom")
    assert set(members) == {"w1", "w2"} and source == "group_lookup"
    await obj._poll_once()
    await obj._poll_once()
    assert len(obj.sent) == 1 and "退群" in obj.sent[0]
    print("OK test_members_stale_lookup_fresh")


async def main_async():
    await test_small_group_one_leave()
    await test_snapshot_persisted_and_reloaded()
    await test_members_stale_lookup_fresh()


if __name__ == "__main__":
    asyncio.run(main_async())
