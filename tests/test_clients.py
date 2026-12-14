"""成员拉取兼容测试：wechat_agent / wechat_native 两种 client。"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _mock_astrbot  # noqa: F401
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import main
from main import WechatGroupAdmin


class AgentClient:
    """wechat_agent: group_lookup(gid) -> list; group_members 无 limit。"""
    async def group_lookup(self, gid):
        return [{"id": "wxid_a", "nickname": "小A", "roomDisplayName": "群A"},
                {"id": "wxid_b", "nickname": "小B"}]

    async def group_members(self, gid):
        return [{"id": "wxid_c", "nickname": "小C"}]


class NativeClient:
    """wechat_native: 无 group_lookup；group_members(thread, limit, cursor) -> dict。"""
    prefix = "/accounts/acc"

    def __init__(self):
        self.calls = 0

    async def group_members(self, thread, *, limit, cursor="", search=""):
        self.calls += 1
        if not cursor:
            return {"items": [
                {"id": "wxid_a", "nickname": "小A", "roomDisplayName": "群A"},
                {"id": "wxid_b", "nickname": "小B", "deleted": True},
            ], "nextCursor": "p2"}
        return {"items": [{"id": "wxid_c", "nickname": "小C"}], "nextCursor": None}

    async def _request(self, method, path, **kw):
        return {"items": []}


async def test_agent_client():
    obj = object.__new__(WechatGroupAdmin)
    obj.client = AgentClient()
    members, wxnames, source = await obj._fetch_members("g@chatroom")
    assert set(members) == {"wxid_a", "wxid_b"} and source == "group_lookup"
    assert members["wxid_a"] == "群A" and wxnames["wxid_a"] == "小A"
    print("OK test_agent_client")


async def test_native_client_pagination():
    obj = object.__new__(WechatGroupAdmin)
    obj.client = NativeClient()
    members, wxnames, source = await obj._fetch_members("g@chatroom")
    assert set(members) == {"wxid_a", "wxid_c"}, members
    assert "wxid_b" not in members, "deleted 应过滤"
    assert source == "group_members" and obj.client.calls == 2, "应翻2页"
    print("OK test_native_client_pagination")


async def test_no_client():
    obj = object.__new__(WechatGroupAdmin)
    obj.client = None
    assert await obj._fetch_members("g@chatroom") == ({}, {}, "")
    print("OK test_no_client")


async def main_async():
    await test_agent_client()
    await test_native_client_pagination()
    await test_no_client()


if __name__ == "__main__":
    asyncio.run(main_async())
