"""pytest 配置：在导入 main.py 前注入最小的 fake astrbot 模块。

本仓库依赖 AstrBot 运行时，但轮询与错误通知逻辑可以在不启动
AstrBot 的情况下独立测试。这里用轻量桩模块替身模拟 astrbot.api
中 main.py 实际用到的接口（register/filter/Star/MessageChain 等）。
"""

import importlib.util
import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def _identity_decorator_factory(*_args, **_kwargs):
    """支持 register(...)、filter.command(...)、llm_tool(name=...) 的调用形式。"""

    def decorator(fn):
        return fn

    return decorator


def _install_fake_astrbot():
    if "astrbot" in sys.modules:
        return

    astrbot = types.ModuleType("astrbot")
    api = types.ModuleType("astrbot.api")
    event = types.ModuleType("astrbot.api.event")
    star = types.ModuleType("astrbot.api.star")
    all_mod = types.ModuleType("astrbot.api.all")
    components = types.ModuleType("astrbot.api.message_components")

    class _Filter:
        command = staticmethod(_identity_decorator_factory)
        llm_tool = staticmethod(_identity_decorator_factory)

    class MessageChain:
        def message(self, text):
            self.text = text
            return self

    class Star:
        def __init__(self, context=None):
            self.context = context

    event.filter = _Filter
    event.AstrMessageEvent = type("AstrMessageEvent", (), {})
    event.MessageEventResult = type("MessageEventResult", (), {})
    event.MessageChain = MessageChain
    star.Context = type("Context", (), {})
    star.Star = Star
    star.register = staticmethod(_identity_decorator_factory)
    all_mod.llm_tool = staticmethod(_identity_decorator_factory)
    components.Plain = type("Plain", (), {})

    api.event = event
    api.star = star
    api.message_components = components
    api.all = all_mod
    astrbot.api = api

    sys.modules["astrbot"] = astrbot
    sys.modules["astrbot.api"] = api
    sys.modules["astrbot.api.event"] = event
    sys.modules["astrbot.api.star"] = star
    sys.modules["astrbot.api.all"] = all_mod
    sys.modules["astrbot.api.message_components"] = components


_install_fake_astrbot()


def load_plugin_module():
    """显式加载插件 main.py，避免与其它名为 main 的模块冲突。"""
    name = "astrbot_plugin_github_tracker_main"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, ROOT / "main.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


plugin_module = load_plugin_module()
