"""测试用：mock astrbot.api 依赖，使 main.py 可在无 AstrBot 环境下导入。

用法：在每个测试文件最顶部 `import _mock_astrbot`（需在 import main 之前）。
"""
import sys
import types


def _mod(name):
    m = types.ModuleType(name)
    sys.modules[name] = m
    return m


def _deco(*a, **k):
    return lambda fn: fn


api = _mod("astrbot.api")
api.AstrBotConfig = dict
api.logger = types.SimpleNamespace(
    **{k: (lambda *a, **k: None) for k in ("info", "debug", "warning", "error")}
)

e = _mod("astrbot.api.event")
e.AstrMessageEvent = object
e.MessageChain = lambda chain=None: types.SimpleNamespace(chain=chain or [])
e.filter = types.SimpleNamespace(
    event_message_type=_deco, command=_deco, permission_type=_deco,
)

f = _mod("astrbot.api.event.filter")
f.EventMessageType = types.SimpleNamespace(
    GROUP_MESSAGE=1, PRIVATE_MESSAGE=2, FRIEND_MESSAGE=3,
)
f.PermissionType = types.SimpleNamespace(ADMIN=1)

mc = _mod("astrbot.api.message_components")
mc.At = lambda qq=None: types.SimpleNamespace(qq=qq)
mc.AtAll = lambda: object()
mc.Plain = lambda text=None: types.SimpleNamespace(text=text)

s = _mod("astrbot.api.star")
s.Context = object
s.Star = object
s.register = lambda *a, **k: (lambda cls: cls)

w = _mod("astrbot.api.web")
w.json_response = lambda data=None, **k: types.SimpleNamespace(data=data)
w.request = types.SimpleNamespace(
    query=types.SimpleNamespace(get=lambda *a, **k: None),
)

__all__ = ["api", "e", "f", "mc", "s", "w"]
