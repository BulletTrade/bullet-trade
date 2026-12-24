"""
数据API包装
作者 BruceLee。

包装多数据源的函数，避免未来函数，确保回测准确性
"""

import importlib
import inspect
import json
import math
import os
import re
import threading
import time
from contextlib import contextmanager
from datetime import date as Date
from datetime import datetime
from datetime import time as Time
from datetime import timedelta
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

import pandas as pd

from ..core.exceptions import BacktestDataError, FutureDataError, UserError
from ..core.globals import log
from ..core.models import SecurityUnitData
from ..core.settings import get_settings
from ..utils.env_loader import get_data_provider_config
from .backtest_session import get_current_backtest_data_session

# 全局上下文，用于获取当前回测时间
_current_context = None

# 引入可插拔数据提供者，并设置默认Provider
from .providers.base import DataProvider

# 记录是否已在实盘强制关缓存并提醒过
_cache_forced_off_warned = False

# 按名称缓存 provider 实例与认证状态，避免重复初始化/认证
_provider_cache: Dict[str, DataProvider] = {}
_provider_auth_attempted: Dict[str, bool] = {}
_provider_init_lock = threading.RLock()
_pending_default_provider_name: Optional[str] = None
_security_tplus_resolver: Optional[Callable] = None


def set_security_tplus_resolver(resolver: Optional[Callable]) -> None:
    """设置当前进程的回转规则解释器，不返回值。

    输入 callable 或 None；解释器接收证券、日期、合并信息和原始数据源 T+ 值，
    返回 0、1 或 None（沿用原行为）。仅修改 T+，清除证券缓存；非 callable 抛 TypeError。
    调用方负责运行结束后清除，不改变其他元数据合并规则。
    """
    global _security_tplus_resolver
    if resolver is not None and not callable(resolver):
        raise TypeError("回转规则解释器须为 callable 或 None")
    _security_tplus_resolver = resolver
    _security_info_cache.clear()
    _security_info_cache_refreshed_at.clear()


def _normalize_provider_name(name: Optional[str]) -> str:
    """
    规范化 provider 名称（用于缓存键与回退映射）。
    """
    if not name:
        return ""
    lowered = name.lower()
    if lowered in ("jqdata", "jqdatasdk"):
        return "jqdata"
    if lowered in ("qmt", "miniqmt"):
        return "miniqmt"
    if lowered in ("qmt-remote", "remote-qmt", "remote_qmt"):
        return "remote_qmt"
    if lowered in ("rqdata", "rqdatac", "ricequant"):
        return "rqdata"
    if lowered in ("tdx", "easytdx", "easy_tdx", "easy-tdx"):
        return "easy_tdx"
    if lowered in ("gm", "goldminer", "掘金"):
        return "gm"
    if lowered in ("bullet_data", "bullet-data", "local"):
        return "bullet_data"
    return lowered


def _create_provider(
    provider_name: Optional[str] = None, overrides: Optional[Dict[str, Any]] = None
) -> DataProvider:
    """
    根据名称创建数据提供者实例，支持读取环境配置并按需覆盖参数。
    """
    config = get_data_provider_config()
    target = _normalize_provider_name(provider_name or config.get("default") or "jqdata")
    overrides = overrides or {}

    if target == "bullet_data":
        from .providers.local import LocalBulletDataProvider

        # 本地目录必须显式传入，不从外部连接或默认环境补参数。
        return LocalBulletDataProvider(dict(overrides))
    if target == "gm":
        from .providers.gm import GmDataProvider

        provider_cfg = dict(config.get("gm", {}) or {})
        provider_cfg.update(overrides)
        return GmDataProvider(provider_cfg)
    if target == "jqdata_rpc":
        from .providers.jqdata_rpc import JQDataRpcProvider

        provider_cfg = dict(config.get("jqdata_rpc", {}) or {})
        provider_cfg.update(overrides)
        return JQDataRpcProvider(provider_cfg)
    if target == "jqdata":
        from .providers.jqdata import JQDataProvider

        provider_cfg = dict(config.get("jqdata", {}) or {})
        provider_cfg.update(overrides)
        return JQDataProvider(provider_cfg)
    if target in ("tushare",):
        from .providers.tushare import TushareProvider

        provider_cfg = dict(config.get("tushare", {}) or {})
        provider_cfg.update(overrides)
        return TushareProvider(provider_cfg)
    if target in ("qmt", "miniqmt"):
        from .providers.miniqmt import MiniQMTProvider

        provider_cfg = dict(config.get("qmt", {}) or {})
        provider_cfg.update(overrides)
        return MiniQMTProvider(provider_cfg)
    if target in ("qmt-remote", "remote-qmt", "remote_qmt"):
        from .providers.remote_qmt import RemoteQmtProvider

        provider_cfg = dict(config.get("remote_qmt", {}) or {})
        provider_cfg.update(overrides)
        return RemoteQmtProvider(provider_cfg)
    if target == "rqdata":
        from .providers.rqdata import RQDataProvider

        provider_cfg = dict(config.get("rqdata", {}) or {})
        provider_cfg.update(overrides)
        return RQDataProvider(provider_cfg)
    if target == "easy_tdx":
        from .providers.easy_tdx import EasyTdxProvider

        provider_cfg = dict(config.get("easy_tdx", {}) or {})
        provider_cfg.update(overrides)
        return EasyTdxProvider(provider_cfg)
    raise ValueError(f"未知的数据提供者: {provider_name}")


def _get_default_provider() -> DataProvider:
    """按需创建并返回默认数据提供者。

    Returns:
        DataProvider: 当前默认数据提供者实例。

    Side Effects:
        首次调用时读取当前环境配置、创建 provider、绑定 SDK 回退并写入 provider 缓存。
        该函数只负责构造，不执行认证或业务请求；初始化锁用于避免并发首次调用创建多个连接实例。
    """
    global _provider, _auth_attempted, _pending_default_provider_name
    provider = _provider
    if provider is not None:
        return provider

    with _provider_init_lock:
        if _provider is None:
            config = get_data_provider_config()
            normalized = _normalize_provider_name(
                _pending_default_provider_name or config.get("default") or "jqdata"
            )
            provider = _provider_cache.get(normalized)
            if provider is None:
                provider = _create_provider(provider_name=normalized)
                _provider_cache[normalized] = provider
                _provider_auth_attempted[normalized] = False
            _bind_sdk_fallback(provider, normalized)
            _provider = provider
            _auth_attempted = _provider_auth_attempted.get(normalized, False)
            _pending_default_provider_name = None
            _maybe_disable_cache_for_live(provider)
        provider = _provider
        if provider is None:  # pragma: no cover - 初始化锁内的防御性保护
            raise RuntimeError("默认数据提供者初始化失败")
        return provider


def _ensure_auth() -> DataProvider:
    """确保默认数据提供者已经创建并完成一次认证。

    Returns:
        DataProvider: 当前默认数据提供者实例。

    Side Effects:
        默认 provider 尚未创建时会惰性创建；认证成功后更新全局认证状态。
        认证失败时沿用既有行为打印错误并保留重试机会。
    """
    global _auth_attempted
    with _provider_init_lock:
        provider = _get_default_provider()
        if not _auth_attempted:
            try:
                provider.auth()
                _auth_attempted = True
                _provider_auth_attempted[
                    _normalize_provider_name(getattr(provider, "name", None))
                ] = True
            except Exception as e:
                # 认证失败，但不设置 _auth_attempted = True
                # 这样下次调用时还会重试
                print(f"数据源认证失败: {e}")
                # 不设置 _auth_attempted，允许重试
        return provider


def _ensure_auth_for(
    provider: DataProvider, provider_name: str, *, raise_on_fail: bool = False
) -> None:
    """
    确保指定 provider 已认证，按名称跟踪认证状态。
    """
    name = _normalize_provider_name(provider_name or getattr(provider, "name", ""))
    with _provider_init_lock:
        attempted = _provider_auth_attempted.get(name, False)
        if attempted:
            return
        try:
            provider.auth()
            _provider_auth_attempted[name] = True
            if provider is _provider:
                # 同步全局默认数据源的认证标记
                globals()["_auth_attempted"] = True
        except Exception as exc:
            message = f"{name} 数据源认证失败: {exc}"
            if raise_on_fail:
                raise RuntimeError(message) from exc
            print(message)


def _sdk_fallback_targets(
    provider_name: str, provider: DataProvider, method_name: str
) -> Callable[..., Any]:
    """
    返回一个可调用对象，用于在 provider 缺少某方法时回退到对应 SDK/客户端。
    不存在可用回退时抛出 AttributeError。
    """
    normalized = _normalize_provider_name(provider_name or getattr(provider, "name", ""))
    attempts: List[str] = []
    errors: List[str] = []

    def _lazy_import(module_path: str) -> Optional[Any]:
        try:
            module = importlib.import_module(module_path)
            attempts.append(module_path)
            return module
        except Exception as exc:
            errors.append(f"{module_path} 导入失败: {exc}")
            return None

    def _get_from(obj: Any, label: str) -> Optional[Callable[..., Any]]:
        if obj is None:
            return None
        attempts.append(label)
        return getattr(obj, method_name, None)

    if normalized == "jqdata":
        mod = _lazy_import("jqdatasdk")
        if mod:
            target = getattr(mod, method_name, None)
            if target:
                return target
    elif normalized == "tushare":
        client = None
        ensure_client = getattr(provider, "_ensure_client", None)
        if callable(ensure_client):
            try:
                client = ensure_client()
            except Exception as exc:
                errors.append(f"tushare.pro_api() 初始化失败: {exc}")
        candidate = _get_from(client, "tushare.pro_api()")
        if candidate:
            return candidate
        mod = _lazy_import("tushare")
        if mod:
            target = getattr(mod, method_name, None)
            if target:
                return target
    elif normalized in ("miniqmt",):
        mod = _lazy_import("xtquant.xtdata")
        if mod:
            target = getattr(mod, method_name, None)
            if target:
                return target
    elif normalized in ("remote_qmt", "gm"):
        raise AttributeError(f"{normalized} 未实现 {method_name}，且无可用的 SDK 回退路径")
    elif normalized == "rqdata":
        mod = _lazy_import("rqdatac")
        if mod:
            target = getattr(mod, method_name, None)
            if target:
                return target
    elif normalized == "easy_tdx":
        client = None
        ensure_client = getattr(provider, "_ensure_client", None)
        if callable(ensure_client):
            try:
                client = ensure_client()
            except Exception as exc:
                errors.append(f"easy_tdx MacClient 初始化失败: {exc}")
        candidate = _get_from(client, "easy_tdx.MacClient")
        if candidate:
            return candidate

    detail = "; ".join(attempts + errors) if (attempts or errors) else "无可用回退"
    raise AttributeError(f"{normalized} 未实现 {method_name}，已尝试回退到同名 provider 的 SDK/客户端: {detail}")


def _bind_sdk_fallback(provider: DataProvider, provider_name: str) -> None:
    """
    为 provider 绑定 SDK 回退解析器（仅同一 provider，不跨数据源）。
    """
    if getattr(provider, "_sdk_fallback", None):
        return

    def _resolver(method_name: str) -> Callable[..., Any]:
        return _sdk_fallback_targets(provider_name, provider, method_name)

    setattr(provider, "_sdk_fallback", _resolver)


_provider: Optional[DataProvider] = None
_auth_attempted = False
_security_info_cache: Dict[Any, "SecurityInfo"] = {}
_security_info_cache_refreshed_at: Dict[Any, float] = {}
_VERSIONED_SECURITY_INFO_TTL_SECONDS = 60.0
_security_overrides_loaded = False
_security_overrides: Dict[str, Any] = {}


class SecurityInfo(dict):
    """兼容聚宽风格的证券信息对象，既支持属性访问也保留字典语义。"""

    __slots__ = ("code",)

    def __init__(self, code: str, data: Optional[Dict[str, Any]] = None):
        super().__init__()
        object.__setattr__(self, "code", code)
        if data:
            for key, value in data.items():
                if value is not None:
                    super().__setitem__(key, value)

        # 为常用字段设置默认值，避免属性访问时抛异常
        for key in ("display_name", "name", "start_date", "end_date", "type", "subtype", "parent"):
            self.setdefault(key, None)

    def __getattr__(self, item: str) -> Any:
        # 未提供的字段返回 None，贴近聚宽 SDK 的容错行为
        return self.get(item, None)

    def __setattr__(self, key: str, value: Any) -> None:
        if key == "code":
            object.__setattr__(self, key, value)
        else:
            self[key] = value

    def __delattr__(self, item: str) -> None:
        if item == "code":
            raise AttributeError("code 字段不可删除")
        try:
            del self[item]
        except KeyError as exc:
            raise AttributeError(item) from exc

    def to_dict(self) -> Dict[str, Any]:
        return dict(self)


def set_data_provider(provider: Union[DataProvider, str], **provider_kwargs) -> None:
    """
    设置当前数据提供者。
    支持直接传入 DataProvider 实例，或传入 provider 名称（如 'jqdata'、'tushare'、'miniqmt'）。
    """
    global _provider, _auth_attempted, _security_info_cache, _security_info_cache_refreshed_at
    global _cache_forced_off_warned
    global _pending_default_provider_name
    if isinstance(provider, DataProvider):
        selected_provider = provider
    else:
        selected_provider = _create_provider(provider_name=provider, overrides=provider_kwargs)

    normalized = _normalize_provider_name(getattr(selected_provider, "name", None))
    _bind_sdk_fallback(selected_provider, normalized)
    with _provider_init_lock:
        _provider = selected_provider
        _provider_cache[normalized] = selected_provider
        _provider_auth_attempted[normalized] = False
        _auth_attempted = False
        _pending_default_provider_name = None
        _security_info_cache = {}
        _security_info_cache_refreshed_at = {}
        _cache_forced_off_warned = False
        _maybe_disable_cache_for_live(selected_provider)
        try:
            selected_provider.auth()
            _provider_auth_attempted[normalized] = True
            _auth_attempted = True
        except Exception:
            # 保留显式设置 provider 的既有容错语义：认证错误由后续业务调用处理。
            _auth_attempted = True


def reload_data_provider_from_env(provider_name: Optional[str] = None) -> None:
    """
    使当前数据提供者失效，并在下一次真实数据调用时根据最新环境变量重建。

    仅刷新配置不会创建 provider 或建立远程连接；显式 provider_name 会作为下一次
    默认 provider 初始化的覆盖值使用。
    """
    global _provider, _auth_attempted, _security_info_cache, _security_info_cache_refreshed_at
    global _cache_forced_off_warned
    global _pending_default_provider_name
    with _provider_init_lock:
        _provider = None
        _provider_cache.clear()
        _provider_auth_attempted.clear()
        _auth_attempted = False
        _pending_default_provider_name = (
            _normalize_provider_name(provider_name) if provider_name else None
        )
        _security_info_cache = {}
        _security_info_cache_refreshed_at = {}
        _cache_forced_off_warned = False


def get_data_provider(provider_name: Optional[str] = None) -> DataProvider:
    """
    获取指定数据提供者实例（若未认证则触发一次认证）。
    - 不传 provider_name：返回全局默认数据源。
    - 传入 provider_name：按名称缓存并返回对应实例，不修改全局默认。
    """
    if provider_name is None:
        with _provider_init_lock:
            provider = _ensure_auth()
            _maybe_disable_cache_for_live(provider)
            _bind_sdk_fallback(provider, _normalize_provider_name(getattr(provider, "name", None)))
            return provider

    normalized = _normalize_provider_name(provider_name)
    with _provider_init_lock:
        cached_provider = _provider_cache.get(normalized)
        if cached_provider is None:
            cached_provider = _create_provider(provider_name=normalized, overrides=None)
            _provider_cache[normalized] = cached_provider
            _provider_auth_attempted[normalized] = False
        provider = cached_provider
        _bind_sdk_fallback(provider, normalized)
        _maybe_disable_cache_for_live(provider)
        _ensure_auth_for(provider, normalized, raise_on_fail=True)
        return provider


def set_current_context(context):
    """设置当前回测上下文"""
    global _current_context
    _current_context = context


def _is_live_mode() -> bool:
    try:
        return bool(_current_context and getattr(_current_context, "run_params", {}).get("is_live"))
    except Exception:
        return False


def _raise_strict_backtest_data_error(
    error: Exception, security: Any, end_date: Any
) -> None:
    """严格回放保留读取故障，策略自行捕获异常也不能清除运行失效状态。"""
    if (
        _current_context is None
        or _is_live_mode()
        or not getattr(_current_context, "_strict_backtest_data", False)
    ):
        return
    failure = getattr(_current_context, "_backtest_data_error", None)
    if failure is None:
        failure = BacktestDataError(
            f"Historical price read failed: security={security}, time={end_date}"
        )
        _current_context._backtest_data_error = failure
    raise failure from error


def _disable_cache_for_provider(provider: Optional[DataProvider]) -> None:
    global _cache_forced_off_warned
    if provider is None:
        return
    cache_obj = getattr(provider, "_cache", None)
    if cache_obj is None or not getattr(cache_obj, "enabled", False):
        return
    cache_dir = getattr(cache_obj, "cache_dir", "") or "未配置"
    cache_obj.enabled = False
    if not _cache_forced_off_warned:
        log.warning("实盘模式已强制关闭数据源缓存，原缓存目录: %s", cache_dir)
        _cache_forced_off_warned = True


def _maybe_disable_cache_for_live(provider: Optional[DataProvider] = None) -> None:
    """
    实盘模式下强制关闭数据提供者的磁盘缓存，避免延迟/IO风险。
    """
    if not _is_live_mode():
        return
    if provider is not None:
        _disable_cache_for_provider(provider)
        return
    _disable_cache_for_provider(_provider)
    for cached in _provider_cache.values():
        _disable_cache_for_provider(cached)


def _config_base_dir() -> str:
    # bullet_trade/data -> base at bullet_trade
    return os.path.dirname(os.path.dirname(__file__))


def _security_overrides_path() -> str:
    return os.path.join(_config_base_dir(), "config", "security_overrides.json")


def _load_security_overrides_if_needed() -> None:
    global _security_overrides_loaded, _security_overrides
    if _security_overrides_loaded:
        return
    path = _security_overrides_path()
    try:
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    _security_overrides = data
    except Exception as exc:
        log.debug(f"读取security_overrides失败: {exc}")
        _security_overrides = {}
    finally:
        _security_overrides_loaded = True


def set_security_overrides(overrides: Dict[str, Any]) -> None:
    """以编程方式设置/覆盖标的元数据（category/tplus/slippage）。"""
    global _security_overrides_loaded, _security_overrides
    _security_overrides = overrides or {}
    _security_overrides_loaded = True
    _security_info_cache.clear()
    _security_info_cache_refreshed_at.clear()


def reset_security_overrides() -> None:
    """清除覆盖并恢复到默认配置文件内容。"""
    global _security_overrides_loaded, _security_overrides
    _security_overrides = {}
    _security_overrides_loaded = False
    _security_info_cache.clear()
    _security_info_cache_refreshed_at.clear()


def _merge_overrides(security: str, base_info: Dict[str, Any]) -> Dict[str, Any]:
    """将配置覆盖项合并到基础元信息中。支持分类默认与按代码覆盖。"""
    remote_rule_fields: Dict[str, Any] = {}
    if base_info.get("rule_version"):
        protected_fields = {
            "category",
            "tplus",
            "cash_tool",
            "fee_policy",
            "slippage",
            "tick_decimals",
            "price_decimals",
            "tick_size",
            "price_tick",
        }
        remote_rule_fields = {
            key: value
            for key, value in base_info.items()
            if key in protected_fields and value is not None
        }
    _load_security_overrides_if_needed()
    if not _security_overrides:
        return base_info

    by_code = _security_overrides.get("by_code") or {}
    by_category = _security_overrides.get("by_category") or {}
    by_prefix = _security_overrides.get("by_prefix") or {}

    out = dict(base_info)

    # 推断分类
    category = out.get("category")
    subtype = str(out.get("subtype") or "").lower()
    primary = str(out.get("type") or "").lower()
    if not category:
        if subtype in ("mmf", "money_market_fund"):
            category = "money_market_fund"
        elif primary in ("fund", "etf"):
            # jqdatasdk 返回 type='etf'，统一归类为 fund
            category = "fund"
        elif primary == "stock":
            category = "stock"
        else:
            category = "stock"
        out["category"] = category

    # 前缀归类（仅在未显式设置 category 或仍为 stock 的情况下尝试）
    try:
        if isinstance(by_prefix, dict):
            code = security.split(".", 1)[0]
            for prefix, cat in by_prefix.items():
                if code.startswith(prefix):
                    # 仅在未显式分类或默认为stock时采用前缀分类
                    if out.get("category") in (None, "", "stock"):
                        out["category"] = cat
                    break
    except Exception:
        pass

    # 分类默认
    category = out.get("category")
    cat_defaults = by_category.get(category, {}) if isinstance(by_category, dict) else {}
    if isinstance(cat_defaults, dict):
        for k, v in cat_defaults.items():
            out.setdefault(k, v)

    # 代码覆盖
    code_over = {}
    if isinstance(by_code, dict):
        for key in _candidate_security_keys(security):
            if key in by_code:
                code_over = by_code.get(key, {}) or {}
                break
    if isinstance(code_over, dict):
        out.update({k: v for k, v in code_over.items() if v is not None})

    # 带版本的远端元数据代表服务端已经解析出的生效规则；JSON 仅补足其他默认字段。
    out.update(remote_rule_fields)

    return out


def _candidate_security_keys(security: str) -> List[str]:
    """生成兼容后缀的候选键，用于规则匹配。"""
    if not security or "." not in security:
        return [security]
    code, suffix = security.split(".", 1)
    suffix = suffix.upper()
    if suffix in ("XSHG", "SH"):
        return [security, f"{code}.XSHG", f"{code}.SH"]
    if suffix in ("XSHE", "SZ"):
        return [security, f"{code}.XSHE", f"{code}.SZ"]
    if suffix in ("BJ", "BSE"):
        return [security, f"{code}.BJ", f"{code}.BSE"]
    return [security]


def _resolve_limit_rule(security: str, info: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """解析涨跌停比例规则（优先级：by_code > by_prefix > by_category > default）。"""
    _load_security_overrides_if_needed()
    if not isinstance(_security_overrides, dict):
        return {}

    rules = _security_overrides.get("limit_rules") or {}
    if not isinstance(rules, dict):
        return {}

    result: Dict[str, Any] = {}
    default_rule = rules.get("default")
    if isinstance(default_rule, dict):
        result.update(default_rule)

    if info is None:
        info = get_security_info(security)
    category = str((info or {}).get("category") or "").lower()
    by_category = rules.get("by_category") or {}
    if isinstance(by_category, dict) and category:
        cat_rule = by_category.get(category)
        if isinstance(cat_rule, dict):
            result.update(cat_rule)

    by_prefix = rules.get("by_prefix") or {}
    if isinstance(by_prefix, dict):
        code = security.split(".", 1)[0]
        candidates = sorted(by_prefix.items(), key=lambda item: len(str(item[0])), reverse=True)
        for prefix, rule in candidates:
            if code.startswith(str(prefix)):
                if isinstance(rule, dict):
                    result.update(rule)
                break

    by_code = rules.get("by_code") or {}
    if isinstance(by_code, dict):
        for key in _candidate_security_keys(security):
            code_rule = by_code.get(key)
            if isinstance(code_rule, dict):
                result.update(code_rule)
                break

    return result


def _resolve_limit_ratio(security: str, info: Optional[Dict[str, Any]] = None) -> Optional[float]:
    rule = _resolve_limit_rule(security, info)
    ratio = rule.get("ratio")
    try:
        ratio_value = float(ratio)
    except Exception:
        return None
    if ratio_value <= 0:
        return None
    return ratio_value


def _extract_close_series(df: Any, security: str) -> Optional[pd.Series]:
    if df is None or not isinstance(df, pd.DataFrame) or df.empty:
        return None

    if "time" in df.columns and "code" in df.columns and "close" in df.columns:
        sub = df[df["code"] == security]
        if sub.empty:
            sub = df
        series = sub.set_index("time")["close"]
        return series

    if isinstance(df.columns, pd.MultiIndex):
        if ("close", security) in df.columns:
            return df[("close", security)]
        try:
            block = df.xs("close", axis=1, level=0)
        except Exception:
            block = None
        if block is not None and not block.empty:
            if security in block.columns:
                return block[security]
            return block.iloc[:, 0]

    if "close" in df.columns:
        return df["close"]

    return None


def _resolve_fq_ref_date(
    current_dt: Union[datetime, Date, Any], use_real_price: bool
) -> Optional[Date]:
    """按聚宽语义返回前复权参考日期。"""
    if use_real_price:
        try:
            if isinstance(current_dt, datetime):
                return current_dt.date()
            if isinstance(current_dt, Date):
                return current_dt
            return pd.to_datetime(current_dt).date()
        except Exception:
            return None
    raw = _get_setting("fq_ref_date")
    if raw is None:
        return Date.today()
    if isinstance(raw, datetime):
        return raw.date()
    if isinstance(raw, Date):
        return raw
    try:
        return pd.to_datetime(raw).date()
    except Exception:
        return Date.today()


def _call_provider_get_price(**kwargs) -> pd.DataFrame:
    """兼容旧 provider：只透传其支持的参数。"""
    provider = _get_default_provider()
    get_price = provider.get_price
    try:
        sig = inspect.signature(get_price)
    except (TypeError, ValueError):
        return get_price(**kwargs)

    for param in sig.parameters.values():
        if param.kind == inspect.Parameter.VAR_KEYWORD:
            return get_price(**kwargs)

    allowed = set(sig.parameters.keys())
    allowed.discard("self")
    filtered = {k: v for k, v in kwargs.items() if k in allowed}
    return get_price(**filtered)


def _is_security_lookup_error(exc: Exception) -> bool:
    text = str(exc or "").strip().lower()
    if not text:
        return False
    zh_markers = ("找不到标的", "标的不存在", "证券不存在", "代码不存在")
    if any(marker in str(exc) for marker in zh_markers):
        return True
    en_markers = ("security", "symbol", "ticker", "code")
    not_found_markers = ("not found", "unknown", "invalid", "does not exist")
    return any(marker in text for marker in en_markers) and any(
        marker in text for marker in not_found_markers
    )


def _call_provider_get_price_with_security_fallback(**kwargs) -> pd.DataFrame:
    """对单证券价格查询做代码后缀兼容重试。"""
    security = kwargs.get("security")
    if not isinstance(security, str):
        return _call_provider_get_price(**kwargs)

    last_exc: Optional[Exception] = None
    candidates = _candidate_security_keys(security)
    for idx, candidate in enumerate(candidates):
        try:
            result = _call_provider_get_price(**{**kwargs, "security": candidate})
            if idx > 0:
                log.debug(f"行情代码兼容成功: {security} -> {candidate}")
            return result
        except Exception as exc:
            last_exc = exc
            if idx >= len(candidates) - 1 or not _is_security_lookup_error(exc):
                raise
    if last_exc is not None:
        raise last_exc
    return _call_provider_get_price(**kwargs)


def _normalize_split_dividend_events(
    events: List[Dict[str, Any]], requested_security: str
) -> List[Dict[str, Any]]:
    """
    将 provider 返回的分红/拆分事件代码规范为调用方请求代码。

    Args:
        events: provider 返回的事件列表。
        requested_security: 调用方原始请求的证券代码。

    Returns:
        List[Dict[str, Any]]: 事件副本列表，security 字段与请求代码保持一致。
    """
    normalized: List[Dict[str, Any]] = []
    for event in events or []:
        if not isinstance(event, dict):
            continue
        item = dict(event)
        item["security"] = requested_security
        normalized.append(item)
    return normalized


def _call_provider_get_split_dividend_with_security_fallback(
    security: str,
    *,
    start_date: Optional[Date],
    end_date: Optional[Date],
) -> List[Dict[str, Any]]:
    """
    对分红/拆分查询做代码后缀兼容重试。

    Args:
        security: 调用方请求的证券代码。
        start_date: 查询起始日期。
        end_date: 查询结束日期。

    Returns:
        List[Dict[str, Any]]: 标准化后的分红/拆分事件列表。
    """
    provider = _get_default_provider()
    if not isinstance(security, str):
        return provider.get_split_dividend(security, start_date=start_date, end_date=end_date)

    last_exc: Optional[Exception] = None
    had_successful_call = False
    candidates = list(dict.fromkeys(_candidate_security_keys(security)))
    for idx, candidate in enumerate(candidates):
        try:
            result = provider.get_split_dividend(
                candidate,
                start_date=start_date,
                end_date=end_date,
            )
            had_successful_call = True
        except Exception as exc:
            last_exc = exc
            if had_successful_call:
                log.debug(f"分红拆分代码兼容候选失败[{candidate}]: {exc}")
                continue
            if idx >= len(candidates) - 1 or not _is_security_lookup_error(exc):
                raise
            continue

        events = _normalize_split_dividend_events(result or [], security)
        if events:
            if idx > 0:
                log.debug(f"分红拆分代码兼容成功: {security} -> {candidate}")
            return events

    if last_exc is not None and not had_successful_call:
        raise last_exc
    return []


def _price_block_frequency_key(frequency: str) -> str:
    """
    归一化行情块缓存使用的频率键。

    Args:
        frequency: 用户传入的频率文本。

    Returns:
        str: 归一化后的频率键。
    """
    frequency_map = {
        "daily": "1d",
        "day": "1d",
        "minute": "1m",
        "min": "1m",
        "5min": "5m",
        "5minute": "5m",
    }
    value = str(frequency or "daily").lower()
    return frequency_map.get(value, value)


def _price_block_start_from_count(end_dt: datetime, frequency: str, count: int) -> datetime:
    """
    根据 count 估算行情块预取起点。

    Args:
        end_dt: 回测结束时间。
        frequency: 行情频率。
        count: 请求条数。

    Returns:
        datetime: 预取起点。
    """
    freq = _price_block_frequency_key(frequency)
    if freq == "5m":
        days = max(int(count / 48) + 3, 3)
    elif "m" in freq:
        days = max(int(count / 240) + 3, 3)
    else:
        days = max(int(count) * 2, 30)
    return end_dt - timedelta(days=days)


def _price_block_start_for_backtest_session(
    *,
    session_start: Optional[datetime],
    request_end: datetime,
    block_end: datetime,
    frequency: str,
    count: int,
) -> datetime:
    """
    计算回测行情块预取起点，保留回测开始日前的 count warm-up 数据。

    Args:
        session_start: 回测配置开始时间。
        request_end: 当前请求结束时间。
        block_end: 会话行情块结束时间。
        frequency: 行情频率。
        count: 请求条数。

    Returns:
        datetime: 用于 provider 大块拉取的开始时间。
    """
    anchor = session_start or request_end or block_end
    estimated_start = _price_block_start_from_count(anchor, frequency, count)
    if session_start is None:
        return estimated_start
    return min(session_start, estimated_start)


def _price_block_end_for_backtest_session(
    *,
    session_end: datetime,
    frequency: str,
) -> datetime:
    """
    计算回测行情块结束时间，分钟线日期型结束日按收盘时间覆盖。

    Args:
        session_end: 回测配置结束时间。
        frequency: 行情频率。

    Returns:
        datetime: 用于 provider 大块拉取的结束时间。
    """
    freq = _price_block_frequency_key(frequency)
    if "m" in freq and session_end.time() == Time(0, 0):
        return datetime.combine(session_end.date(), Time(15, 0))
    return session_end


def _slice_session_price_block(
    block: pd.DataFrame,
    *,
    end_date: datetime,
    frequency: str,
    count: int,
    fields: Optional[List[str]],
) -> pd.DataFrame:
    """
    从会话行情块中切出与 count 请求等价的窗口。

    Args:
        block: 会话缓存的大区间行情块。
        end_date: 当前请求结束时间。
        frequency: 行情频率。
        count: 请求条数。
        fields: 请求字段。

    Returns:
        pd.DataFrame: 切片后的行情数据。
    """
    if block is None or block.empty:
        return pd.DataFrame()
    df = block.copy()
    if not isinstance(df.index, pd.DatetimeIndex):
        try:
            df.index = pd.to_datetime(df.index)
        except Exception:
            return pd.DataFrame()
    freq = _price_block_frequency_key(frequency)
    end_ts = pd.Timestamp(end_date)
    if "d" in freq:
        end_ts = end_ts.normalize()
        sliced = df[df.index <= end_ts]
    else:
        sliced = df[df.index <= end_ts]
    if count:
        sliced = sliced.tail(count)
    if fields:
        missing = [field for field in fields if field not in sliced.columns]
        if missing:
            sliced = sliced.copy()
            for field in missing:
                sliced[field] = 0.0
        sliced = sliced[fields]
    return sliced


_DYNAMIC_PRE_FACTOR_PRICE_FIELDS = {
    "open",
    "close",
    "high",
    "low",
    "avg",
    "price",
    "high_limit",
    "low_limit",
    "pre_close",
}


def _ensure_factor_field(fields: Optional[List[str]]) -> tuple[List[str], bool]:
    """
    为动态前复权缓存请求补充 factor 字段。

    Args:
        fields: 用户请求字段。

    Returns:
        tuple[List[str], bool]: 补充后的字段列表，以及是否由本函数新增 factor。
    """
    normalized = list(fields or ["open", "close", "high", "low", "volume", "money"])
    if "factor" in normalized:
        return normalized, False
    normalized.append("factor")
    return normalized, True


def _has_factor_field(df: pd.DataFrame) -> bool:
    """
    判断行情表是否包含 factor 字段。

    Args:
        df: 行情 DataFrame。

    Returns:
        bool: 包含 factor 时返回 True。
    """
    if df is None or not isinstance(df, pd.DataFrame) or df.empty:
        return False
    if isinstance(df.columns, pd.MultiIndex):
        return "factor" in set(map(str, df.columns.get_level_values(0)))
    return "factor" in set(map(str, df.columns))


def _merge_dynamic_pre_factor_block(
    price_block: pd.DataFrame,
    factor_block: pd.DataFrame,
    *,
    security: str,
) -> pd.DataFrame:
    """
    合并真实价格块与前复权 factor 块，生成动态前复权基础块。

    Args:
        price_block: `fq="none"` 返回的真实价格块。
        factor_block: `fq="pre"` 返回的 factor 块。
        security: 标的代码。

    Returns:
        pd.DataFrame: 带 factor 字段的基础行情块。
    """
    if price_block is None or price_block.empty:
        return pd.DataFrame()
    if factor_block is None or factor_block.empty:
        return pd.DataFrame()

    result = price_block.copy()
    factors = factor_block.copy()
    if not isinstance(result.index, pd.DatetimeIndex):
        result.index = pd.to_datetime(result.index, errors="coerce")
    if not isinstance(factors.index, pd.DatetimeIndex):
        factors.index = pd.to_datetime(factors.index, errors="coerce")

    if isinstance(result.columns, pd.MultiIndex):
        if isinstance(factors.columns, pd.MultiIndex):
            try:
                factor_values = factors.xs("factor", axis=1, level=0)
            except Exception:
                return pd.DataFrame()
        elif "factor" in factors.columns:
            factor_values = pd.DataFrame({security: factors["factor"]}, index=factors.index)
        else:
            return pd.DataFrame()
        for code in set(result.columns.get_level_values(1)):
            source = code if code in factor_values.columns else factor_values.columns[0]
            aligned = factor_values[source].reindex(result.index).ffill().bfill()
            result[("factor", code)] = aligned
        return result

    if "factor" not in factors.columns:
        return pd.DataFrame()
    result["factor"] = factors["factor"].reindex(result.index).ffill().bfill()
    return result


def _deflate_dynamic_pre_factor_block(df: pd.DataFrame) -> pd.DataFrame:
    """
    将带 factor 的默认前复权行情块还原为未锚定基础块。

    Args:
        df: provider 返回的带 factor 前复权行情。

    Returns:
        pd.DataFrame: 价格字段除以 factor 后的基础块。
    """
    result = df.copy()
    if result.empty:
        return result

    if isinstance(result.columns, pd.MultiIndex):
        top_levels = set(map(str, result.columns.get_level_values(0)))
        if "factor" not in top_levels:
            return result
        try:
            factor_block = result.xs("factor", axis=1, level=0)
        except Exception:
            return result
        factor_block = factor_block.apply(pd.to_numeric, errors="coerce")
        factor_block.replace(0.0, float("nan"), inplace=True)
        ratio = 1.0 / factor_block
        ratio.replace([float("inf"), float("-inf")], float("nan"), inplace=True)
        ratio = ratio.ffill().bfill()
        ratio.fillna(1.0, inplace=True)
        for field in _DYNAMIC_PRE_FACTOR_PRICE_FIELDS & top_levels:
            try:
                value_block = result.xs(field, axis=1, level=0)
            except Exception:
                continue
            scaled = value_block.multiply(ratio)
            for code in scaled.columns:
                result[(field, code)] = scaled[code]
        return result

    if "factor" not in result.columns:
        return result
    factor_series = pd.to_numeric(result["factor"], errors="coerce")
    factor_series.replace(0.0, float("nan"), inplace=True)
    ratio_series = 1.0 / factor_series
    ratio_series.replace([float("inf"), float("-inf")], float("nan"), inplace=True)
    ratio_series = ratio_series.ffill().bfill()
    ratio_series.fillna(1.0, inplace=True)
    for field in _DYNAMIC_PRE_FACTOR_PRICE_FIELDS:
        if field in result.columns:
            result[field] = result[field].multiply(ratio_series)
    return result


def _factor_ref_timestamp(ref_date: Optional[Date]) -> Optional[pd.Timestamp]:
    """
    将动态前复权参考日转换成可匹配分钟线同日 factor 的时间戳。

    Args:
        ref_date: 前复权参考日期或时间。

    Returns:
        Optional[pd.Timestamp]: 参考时间戳；无法转换时返回 None。
    """
    if ref_date is None:
        return None
    try:
        ref_ts = pd.Timestamp(ref_date)
    except Exception:
        return None
    if not isinstance(ref_date, datetime):
        return ref_ts.normalize() + pd.Timedelta(days=1) - pd.Timedelta(nanoseconds=1)
    return ref_ts


def _extract_factor_ref_from_block(
    block: pd.DataFrame,
    *,
    security: str,
    ref_date: Optional[Date],
) -> Optional[float]:
    """
    从缓存块中提取参考日 factor。

    Args:
        block: 带 factor 的缓存行情块。
        security: 证券代码。
        ref_date: 前复权参考日期。

    Returns:
        Optional[float]: 找到有效 factor 时返回，否则返回 None。
    """
    if block is None or block.empty or ref_date is None:
        return None
    ref_ts = _factor_ref_timestamp(ref_date)
    if ref_ts is None:
        return None

    try:
        if "time" in block.columns and "code" in block.columns and "factor" in block.columns:
            working = block.copy()
            working["time"] = pd.to_datetime(working["time"], errors="coerce")
            sub = working[working["code"].astype(str) == str(security)]
            if sub.empty:
                sub = working
            sub = sub[sub["time"] <= ref_ts]
            if sub.empty:
                return None
            return float(pd.to_numeric(sub.iloc[-1]["factor"], errors="coerce"))

        if isinstance(block.columns, pd.MultiIndex):
            factor_block = block.xs("factor", axis=1, level=0)
            if not isinstance(factor_block.index, pd.DatetimeIndex):
                factor_block = factor_block.copy()
                factor_block.index = pd.to_datetime(factor_block.index, errors="coerce")
            sub = factor_block[factor_block.index <= ref_ts]
            if sub.empty:
                return None
            column = security if security in sub.columns else sub.columns[0]
            return float(pd.to_numeric(sub.iloc[-1][column], errors="coerce"))

        if "factor" in block.columns:
            factor_series = block["factor"]
            if not isinstance(factor_series.index, pd.DatetimeIndex):
                factor_series = factor_series.copy()
                factor_series.index = pd.to_datetime(factor_series.index, errors="coerce")
            sub = factor_series[factor_series.index <= ref_ts]
            if sub.empty:
                return None
            return float(pd.to_numeric(sub.iloc[-1], errors="coerce"))
    except Exception:
        return None
    return None


def _apply_dynamic_pre_factor(
    df: pd.DataFrame,
    *,
    factor_ref: float,
    drop_factor: bool,
) -> pd.DataFrame:
    """
    按指定参考 factor 对基础块执行动态前复权。

    Args:
        df: 已切片的基础行情块。
        factor_ref: 当前回测参考日 factor。
        drop_factor: 是否移除 factor 字段。

    Returns:
        pd.DataFrame: 动态前复权后的行情表。
    """
    if df is None or df.empty or not factor_ref:
        return df
    result = df.copy()

    if isinstance(result.columns, pd.MultiIndex):
        top_levels = set(map(str, result.columns.get_level_values(0)))
        if "factor" not in top_levels:
            return result
        try:
            factor_block = result.xs("factor", axis=1, level=0)
        except Exception:
            return result
        ratio = factor_block.apply(pd.to_numeric, errors="coerce") / float(factor_ref)
        ratio.replace([float("inf"), float("-inf")], float("nan"), inplace=True)
        ratio = ratio.ffill().bfill()
        ratio.fillna(1.0, inplace=True)
        for field in _DYNAMIC_PRE_FACTOR_PRICE_FIELDS & top_levels:
            try:
                value_block = result.xs(field, axis=1, level=0)
            except Exception:
                continue
            scaled = value_block.multiply(ratio)
            for code in scaled.columns:
                result[(field, code)] = scaled[code]
        if drop_factor and "factor" in result.columns.get_level_values(0):
            result = result.drop(columns="factor", level=0)
        return result

    if "factor" not in result.columns:
        return result
    ratio_series = pd.to_numeric(result["factor"], errors="coerce") / float(factor_ref)
    ratio_series.replace([float("inf"), float("-inf")], float("nan"), inplace=True)
    ratio_series = ratio_series.ffill().bfill()
    ratio_series.fillna(1.0, inplace=True)
    for field in _DYNAMIC_PRE_FACTOR_PRICE_FIELDS:
        if field in result.columns:
            result[field] = result[field].multiply(ratio_series)
    if drop_factor and "factor" in result.columns:
        result = result.drop(columns=["factor"])
    return result


def _round_dynamic_pre_result(df: pd.DataFrame, security: str) -> pd.DataFrame:
    """
    复用 provider 的价格精度规则处理动态前复权结果。

    Args:
        df: 动态前复权后的行情表。
        security: 证券代码。

    Returns:
        pd.DataFrame: 四舍五入后的行情表；provider 不支持时原样返回。
    """
    round_fn = getattr(_get_default_provider(), "_round_price_result", None)
    if not callable(round_fn):
        return df
    try:
        rounded = round_fn(df, security)
        return rounded if isinstance(rounded, pd.DataFrame) else df
    except Exception:
        return df


def _try_get_price_from_backtest_session(
    *,
    security: Union[str, List[str]],
    start_date: Optional[Union[str, datetime]],
    end_date: datetime,
    frequency: str,
    fields: Optional[List[str]],
    skip_paused: bool,
    fq: str,
    count: Optional[int],
    panel: bool,
    fill_paused: bool,
    use_real_price: bool,
    force_no_engine: bool,
) -> Optional[pd.DataFrame]:
    """
    尝试从回测数据会话读取单标的 count 行情窗口。

    Args:
        security: 标的代码。
        start_date: 请求起始时间。
        end_date: 请求结束时间。
        frequency: 行情频率。
        fields: 请求字段。
        skip_paused: 是否跳过停牌。
        fq: 复权方式。
        count: 请求条数。
        panel: 是否返回 panel 格式。
        fill_paused: 是否填充停牌。
        use_real_price: 是否启用动态真实价格。
        force_no_engine: 是否强制不使用 provider engine。

    Returns:
        Optional[pd.DataFrame]: 命中或成功构建时返回切片；不适用时返回 None。
    """
    session = get_current_backtest_data_session()
    if session is None or not session.config.price_block_cache_enabled:
        return None
    if _is_live_mode():
        return None
    if not isinstance(security, str) or start_date is not None or count is None or not panel:
        session.record_degradation("price_block_unsupported_params")
        return None
    if use_real_price and fq == "pre":
        return _try_get_dynamic_pre_price_from_backtest_session(
            security=security,
            end_date=end_date,
            frequency=frequency,
            fields=fields,
            skip_paused=skip_paused,
            count=count,
            fill_paused=fill_paused,
            force_no_engine=force_no_engine,
        )

    provider_name = _normalize_provider_name(getattr(_get_default_provider(), "name", None))
    if provider_name in ("miniqmt", "remote_qmt"):
        return None
    freq_key = _price_block_frequency_key(frequency)
    field_key = tuple(fields or [])
    session_end = session.config.end_date
    if session_end is None:
        return None
    block_end = _price_block_end_for_backtest_session(
        session_end=session_end,
        frequency=freq_key,
    )
    fq_ref = None if use_real_price else _get_setting("fq_ref_date")
    block_start = _price_block_start_for_backtest_session(
        session_start=session.config.start_date,
        request_end=end_date,
        block_end=block_end,
        frequency=freq_key,
        count=count,
    )
    key = (
        "price_block",
        provider_name,
        security,
        freq_key,
        field_key,
        bool(skip_paused),
        fq,
        bool(fill_paused),
        str(fq_ref),
        _format_manifest_safe_date(block_start),
        _format_manifest_safe_date(block_end),
    )
    cached = session.get_price_block(key)
    if cached is None:
        try:
            block = _call_provider_get_price_with_security_fallback(
                security=security,
                start_date=block_start,
                end_date=block_end,
                frequency=frequency,
                fields=fields,
                skip_paused=skip_paused,
                fq=fq,
                count=None,
                panel=True,
                fill_paused=fill_paused,
                force_no_engine=force_no_engine,
            )
        except Exception:
            session.stats.errors += 1
            return None
        cached = _coerce_price_result_to_dataframe(block)
        if cached.empty:
            return None
        session.set_price_block(key, cached)
    sliced = _slice_session_price_block(
        cached,
        end_date=end_date,
        frequency=frequency,
        count=count,
        fields=fields,
    )
    if sliced.empty:
        return None
    return _make_compatible_dataframe(sliced, fields)


def _try_get_dynamic_pre_price_from_backtest_session(
    *,
    security: str,
    end_date: datetime,
    frequency: str,
    fields: Optional[List[str]],
    skip_paused: bool,
    count: int,
    fill_paused: bool,
    force_no_engine: bool,
) -> Optional[pd.DataFrame]:
    """
    尝试从回测数据会话读取动态前复权行情窗口。

    Args:
        security: 标的代码。
        end_date: 请求结束时间。
        frequency: 行情频率。
        fields: 请求字段。
        skip_paused: 是否跳过停牌。
        count: 请求条数。
        fill_paused: 是否填充停牌。
        force_no_engine: 是否强制不使用 provider engine。

    Returns:
        Optional[pd.DataFrame]: 命中或成功构建时返回动态前复权切片；不适用时返回 None。
    """
    session = get_current_backtest_data_session()
    if session is None or not session.config.price_block_cache_enabled:
        return None
    if _current_context is None:
        session.record_degradation("price_block_dynamic_pre_no_context")
        return None

    provider_name = _normalize_provider_name(getattr(_get_default_provider(), "name", None))
    # GM 同时调整价格和成交量，不能使用仅调整价格的通用动态复权缓存。
    if provider_name in ("miniqmt", "remote_qmt", "gm"):
        return None
    freq_key = _price_block_frequency_key(frequency)
    if isinstance(fields, str):
        requested_fields = [fields]
    elif fields is None:
        requested_fields = None
    else:
        requested_fields = list(fields)
    if requested_fields and "factor" in set(map(str, requested_fields)):
        session.record_degradation("price_block_dynamic_pre_factor_requested")
        return None
    field_key = tuple(requested_fields or [])
    block_fields = list(requested_fields or [])
    block_fields.append("factor")
    session_end = session.config.end_date
    if session_end is None:
        return None
    block_end = _price_block_end_for_backtest_session(
        session_end=session_end,
        frequency=freq_key,
    )
    block_start = _price_block_start_for_backtest_session(
        session_start=session.config.start_date,
        request_end=end_date,
        block_end=block_end,
        frequency=freq_key,
        count=count,
    )

    key = (
        "price_block_dynamic_pre",
        provider_name,
        security,
        freq_key,
        field_key,
        bool(skip_paused),
        bool(fill_paused),
        _format_manifest_safe_date(block_start),
        _format_manifest_safe_date(block_end),
    )
    cached = session.get_price_block(key)
    if cached is None:
        try:
            price_block = _call_provider_get_price_with_security_fallback(
                security=security,
                start_date=block_start,
                end_date=block_end,
                frequency=frequency,
                fields=requested_fields,
                skip_paused=skip_paused,
                fq="none",
                count=None,
                panel=True,
                fill_paused=fill_paused,
                force_no_engine=force_no_engine,
            )
            factor_block = _call_provider_get_price_with_security_fallback(
                security=security,
                start_date=block_start,
                end_date=block_end,
                frequency=frequency,
                fields=["factor"],
                skip_paused=skip_paused,
                fq="pre",
                count=None,
                panel=True,
                fill_paused=fill_paused,
                force_no_engine=force_no_engine,
            )
        except Exception:
            session.stats.errors += 1
            return None
        price_df = _coerce_price_result_to_dataframe(price_block)
        factor_df = _coerce_price_result_to_dataframe(factor_block)
        cached = _merge_dynamic_pre_factor_block(
            price_df,
            factor_df,
            security=security,
        )
        if cached.empty or not _has_factor_field(cached):
            session.record_degradation("price_block_dynamic_pre_factor_missing")
            return None
        if not session.set_price_block(key, cached, rows=len(cached)):
            return None

    ref_date = _resolve_fq_ref_date(_current_context.current_dt, True)
    factor_ref = _extract_factor_ref_from_block(cached, security=security, ref_date=ref_date)
    if factor_ref is None or pd.isna(factor_ref) or float(factor_ref) == 0.0:
        session.record_degradation("price_block_dynamic_pre_ref_missing")
        return None

    sliced = _slice_session_price_block(
        cached,
        end_date=end_date,
        frequency=frequency,
        count=count,
        fields=block_fields,
    )
    if sliced.empty:
        return None
    adjusted = _apply_dynamic_pre_factor(
        sliced,
        factor_ref=float(factor_ref),
        drop_factor=True,
    )
    adjusted = _round_dynamic_pre_result(adjusted, security)
    return _make_compatible_dataframe(adjusted, fields)


def _format_manifest_safe_date(value: Optional[datetime]) -> Optional[str]:
    """
    将行情块 key 中的时间转换为稳定字符串。

    Args:
        value: 待格式化时间。

    Returns:
        Optional[str]: ISO 字符串或 None。
    """
    if value is None:
        return None
    try:
        return pd.Timestamp(value).isoformat()
    except Exception:
        return str(value)


def _build_empty_price_frame(security: Any, fields: Optional[List[str]]) -> pd.DataFrame:
    """构造带字段列的空价格表，避免策略因属性访问出现二次误导错误。"""
    normalized_fields = list(fields or [])
    if not normalized_fields:
        return pd.DataFrame()

    if isinstance(security, (list, tuple, set)):
        securities = [str(item) for item in security]
        if len(securities) > 1:
            columns = pd.MultiIndex.from_product(
                [normalized_fields, securities], names=["field", "code"]
            )
            return pd.DataFrame(columns=columns)

    return pd.DataFrame(columns=normalized_fields)


def _fetch_pre_close(
    security: str,
    current_dt: datetime,
    use_real_price: bool,
    force_no_engine: bool,
) -> Optional[float]:
    kwargs: Dict[str, Any] = {
        "security": security,
        "end_date": current_dt,
        "frequency": "daily",
        "fields": ["close"],
        "count": 2,
        "fq": "pre",
    }
    pre_ref = _resolve_fq_ref_date(current_dt, use_real_price)
    if pre_ref is not None:
        kwargs.update(
            prefer_engine=not force_no_engine,
            pre_factor_ref_date=pre_ref,
            force_no_engine=force_no_engine,
        )

    try:
        df = _call_provider_get_price_with_security_fallback(**kwargs)
    except Exception:
        return None

    series = _extract_close_series(df, security)
    if series is None or series.empty:
        return None

    try:
        series = series.dropna()
    except Exception:
        pass
    if series.empty:
        return None

    idx = series.index
    if not isinstance(idx, pd.DatetimeIndex):
        try:
            series.index = pd.to_datetime(idx)
        except Exception:
            pass

    try:
        last_ts = series.index[-1]
        last_date = last_ts.date() if hasattr(last_ts, "date") else None
    except Exception:
        last_date = None

    current_date = current_dt.date() if isinstance(current_dt, datetime) else None
    if last_date is not None and current_date is not None:
        if last_date == current_date and len(series) >= 2:
            value = series.iloc[-2]
        else:
            value = series.iloc[-1]
    else:
        value = series.iloc[-1]

    try:
        return float(value)
    except Exception:
        return None


def _apply_limit_fallback(
    security: str,
    current_dt: datetime,
    last_price: float,
    high_limit: float,
    low_limit: float,
    use_real_price: bool,
    force_no_engine: bool,
) -> Tuple[float, float]:
    if high_limit > 0 and low_limit > 0:
        return high_limit, low_limit

    ratio = _resolve_limit_ratio(security)
    if ratio is None:
        return high_limit, low_limit

    pre_close = _fetch_pre_close(security, current_dt, use_real_price, force_no_engine)
    base_price = (
        pre_close if pre_close and pre_close > 0 else (last_price if last_price > 0 else None)
    )
    if base_price is None:
        return high_limit, low_limit

    decimals = get_tick_decimals(security)
    if high_limit <= 0:
        high_limit = round(base_price * (1 + ratio), decimals)
    if low_limit <= 0:
        low_limit = round(base_price * (1 - ratio), decimals)

    return high_limit, low_limit


class BacktestCurrentData:
    """当前行情（回测/非 tick 路径）。延迟加载，按 (security, time) 缓存。"""

    def __init__(self, context):
        self._context = context
        self._cache: Dict[Any, SecurityUnitData] = {}

    def __getitem__(self, security: str) -> SecurityUnitData:
        current_dt = self._context.current_dt
        before_close_exec = bool(getattr(self._context, "_before_close_execution", False))
        cache_key = (security, current_dt, before_close_exec)
        data_session = None
        if not _is_live_mode():
            data_session = get_current_backtest_data_session()
        if data_session is not None:
            data_session.advance_bar(current_dt)
            session_value = data_session.get_current_bar_value(
                ("current_data", security, current_dt, before_close_exec)
            )
            if session_value is not None:
                return session_value
        if cache_key in self._cache:
            return self._cache[cache_key]

        try:

            def _decide_window(ts: Union[datetime, Date]) -> Dict[str, Any]:
                ct: Optional[Time] = None
                cd: Optional[Date] = None
                if isinstance(ts, datetime):
                    ct = ts.time()
                    cd = ts.date()
                elif isinstance(ts, Date):
                    cd = ts
                m_start = Time(9, 31)
                m_end = Time(15, 0)
                pre_open = Time(9, 25)
                use_min = bool(ct is not None and m_start <= ct < m_end)
                use_open = bool(ct is not None and pre_open <= ct < m_start)
                is_pre_open = bool(ct is not None and ct < pre_open)
                return {
                    "use_minute": use_min,
                    "use_open_window": use_open,
                    "is_pre_open": is_pre_open,
                    "current_date": cd,
                }

            from ..core.futures_account import is_futures_security

            win = _decide_window(current_dt)
            use_minute = win["use_minute"]
            use_open_price_window = win["use_open_window"]
            is_equity_pre_open = bool(win["is_pre_open"] and not is_futures_security(security))
            current_date = win["current_date"]
            bt_freq = str(_get_setting("backtest_frequency") or "").strip().lower()
            is_intraday_bt = bt_freq in ("minute", "1m", "5m", "5min", "5minute")
            close_pre_exec_equity = bool(before_close_exec and not is_futures_security(security))
            minute_end_override: Any = None
            if close_pre_exec_equity:
                # 15:00 收盘撮合前回调严禁暴露今日收盘价或 15:00 最后一根 bar 的收盘价：
                # 分钟/5m 回测仅可见 14:59 / 14:55 已完成 bar，日频回测仅可见当日开盘价。
                if is_intraday_bt and isinstance(current_dt, datetime):
                    step_min = 5 if bt_freq in ("5m", "5min", "5minute") else 1
                    use_minute = True
                    use_open_price_window = False
                    minute_end_override = current_dt - timedelta(minutes=step_min)
                else:
                    use_minute = False
                    use_open_price_window = True

            use_real_price = _get_setting("use_real_price")
            force_no_engine = _get_setting("force_no_engine")
            fields = ["open", "close", "high_limit", "low_limit", "paused"]

            def _build_fetch_kwargs(
                freq_text: str,
                req_fields: Optional[List[str]] = None,
                end_override: Any = None,
            ) -> Dict[str, Any]:
                kw = dict(
                    security=security,
                    end_date=end_override if end_override is not None else current_dt,
                    frequency=freq_text,
                    fields=req_fields if req_fields is not None else fields,
                    count=1,
                    fq="pre",
                )
                pre_ref = _resolve_fq_ref_date(current_date or current_dt, use_real_price)
                if pre_ref is not None:
                    kw.update(
                        prefer_engine=not force_no_engine,
                        pre_factor_ref_date=pre_ref,
                        force_no_engine=force_no_engine,
                    )
                return kw

            if use_minute:
                intraday_freq = "5m" if bt_freq in ("5m", "5min", "5minute") else "minute"
                try:
                    df = _call_provider_get_price_with_security_fallback(
                        **_build_fetch_kwargs(intraday_freq, end_override=minute_end_override)
                    )
                except Exception as intraday_exc:
                    # 本地分钟/5m 表不含 high_limit/low_limit/paused，回退只取价量并从日线补涨跌停与停牌状态
                    if (
                        "MISSING_FIELD" in str(intraday_exc)
                        or "UNKNOWN_PAUSED_STATE" in str(intraday_exc)
                        or getattr(_get_default_provider(), "name", "") == "bullet_data"
                    ):
                        df = _call_provider_get_price_with_security_fallback(
                            **_build_fetch_kwargs(
                                intraday_freq,
                                ["open", "close"],
                                end_override=minute_end_override,
                            )
                        )
                        if isinstance(df, pd.DataFrame) and not df.empty:
                            try:
                                lim_df = _call_provider_get_price_with_security_fallback(
                                    **_build_fetch_kwargs(
                                        "daily", ["high_limit", "low_limit", "paused"]
                                    )
                                )
                                if isinstance(lim_df, pd.DataFrame) and not lim_df.empty:
                                    df = df.copy()
                                    if "high_limit" in lim_df.columns:
                                        df["high_limit"] = float(lim_df.iloc[-1]["high_limit"])
                                    if "low_limit" in lim_df.columns:
                                        df["low_limit"] = float(lim_df.iloc[-1]["low_limit"])
                                    if "paused" in lim_df.columns and pd.notna(
                                        lim_df.iloc[-1]["paused"]
                                    ):
                                        df["paused"] = bool(lim_df.iloc[-1]["paused"])
                            except Exception:
                                pass
                    else:
                        raise
            elif is_equity_pre_open:
                prev_day = getattr(self._context, "previous_date", None)
                if prev_day is None and current_date is not None:
                    prev_day = current_date - timedelta(days=1)
                df = _call_provider_get_price_with_security_fallback(
                    **_build_fetch_kwargs("daily", end_override=prev_day)
                )
            elif close_pre_exec_equity:
                # 15:00 撮合前日频仅读取开盘/涨跌停/停牌，绝不读取当日 close
                df = _call_provider_get_price_with_security_fallback(
                    **_build_fetch_kwargs("daily", ["open", "high_limit", "low_limit", "paused"])
                )
            else:
                df = _call_provider_get_price_with_security_fallback(**_build_fetch_kwargs("daily"))

            if not df.empty:
                if "time" in df.columns and "code" in df.columns:
                    row = df.iloc[-1]
                    close_val = row.get("close")
                    close_price = float(close_val) if pd.notna(close_val) else 0.0
                    high_limit = (
                        float(row.get("high_limit", 0.0))
                        if pd.notna(row.get("high_limit", 0.0))
                        else 0.0
                    )
                    low_limit = (
                        float(row.get("low_limit", 0.0))
                        if pd.notna(row.get("low_limit", 0.0))
                        else 0.0
                    )
                    paused = bool(row.get("paused", False))
                else:
                    row = df.iloc[-1]
                    close_val = row.get("close")
                    close_price = float(close_val) if pd.notna(close_val) else 0.0
                    if "high_limit" in row:
                        high_limit = (
                            float(row.get("high_limit", 0.0))
                            if pd.notna(row.get("high_limit", 0.0))
                            else 0.0
                        )
                        low_limit = (
                            float(row.get("low_limit", 0.0))
                            if pd.notna(row.get("low_limit", 0.0))
                            else 0.0
                        )
                        paused = bool(row.get("paused", False))
                    else:
                        high_limit = 0.0
                        low_limit = 0.0
                        paused = False

                open_price = float(row["open"]) if "open" in row and pd.notna(row["open"]) else None
                row_timestamp: Optional[datetime] = None
                if "time" in row and pd.notna(row["time"]):
                    try:
                        row_timestamp = pd.to_datetime(row["time"])
                    except Exception:
                        row_timestamp = None
                elif isinstance(df.index, pd.DatetimeIndex):
                    row_timestamp = df.index[-1].to_pydatetime()
                elif hasattr(df.index[-1], "to_timestamp"):
                    row_timestamp = df.index[-1].to_timestamp()

                row_date = row_timestamp.date() if row_timestamp else None
                if is_equity_pre_open and current_date is not None and row_date is not None and row_date >= current_date:
                    # 盘前严禁泄露当日尚未形成的开盘价或收盘价
                    data = SecurityUnitData(security=security, last_price=0.0, day_open=0.0)
                elif use_minute and row_timestamp is not None and isinstance(current_dt, datetime) and pd.Timestamp(row_timestamp) > pd.Timestamp(current_dt):
                    # 盘中分钟行情不得使用未来时间戳补缺
                    data = SecurityUnitData(security=security, last_price=0.0, day_open=0.0)
                elif not use_minute and current_date is not None and row_date is not None and row_date > current_date:
                    # 日线窗口不得使用未来交易日补缺
                    data = SecurityUnitData(security=security, last_price=0.0, day_open=0.0)
                else:
                    if (
                        use_open_price_window
                        and current_date is not None
                        and row_date == current_date
                    ):
                        # 开盘窗当日缺失 open 时绝不回退到当日 close
                        last_price = (
                            open_price
                            if open_price is not None and math.isfinite(open_price) and open_price > 0
                            else 0.0
                        )
                    else:
                        last_price = close_price

                    high_limit, low_limit = _apply_limit_fallback(
                        security,
                        current_dt,
                        last_price,
                        high_limit,
                        low_limit,
                        use_real_price,
                        force_no_engine,
                    )

                    data = SecurityUnitData(
                        security=security,
                        last_price=last_price,
                        high_limit=high_limit,
                        low_limit=low_limit,
                        paused=paused,
                        # 分钟 bar 的 open 是当分钟开盘价，不能当作当日开盘价；盘前不暴露当日开盘价
                        day_open=0.0 if (use_minute or is_equity_pre_open) else float(open_price or 0.0),
                    )
            else:
                data = SecurityUnitData(security=security, last_price=0.0)
                log.debug(f"{security}无数据")

        except Exception as e:
            _raise_strict_backtest_data_error(e, security, current_dt)
            log.debug(f"获取{security}数据失败: {e}")
            data = SecurityUnitData(security=security, last_price=0.0)

        self._cache[cache_key] = data
        if data_session is not None:
            data_session.set_current_bar_value(
                ("current_data", security, current_dt, before_close_exec), data
            )
        return data

    def __contains__(self, security: str) -> bool:
        try:
            data = self.__getitem__(security)
            return data.last_price > 0
        except Exception:
            return False

    def keys(self):
        return self._cache.keys()

    def items(self):
        return self._cache.items()

    def values(self):
        return self._cache.values()


def _optional_float(value: Any) -> Optional[float]:
    """把可选行情字段规范为有限浮点数。

    Args:
        value: 行情提供者返回的原始字段。

    Returns:
        Optional[float]: 有限数值返回 float；缺失、非法或非有限值返回 None。
    """

    if value in (None, ""):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


class _TickReplaySecurityUnitData(SecurityUnitData):
    """日开盘元数据不可用时，只在读取该字段时报告缺口。"""

    def __getattribute__(self, name: str) -> Any:
        value = super().__getattribute__(name)
        if name == "day_open" and value is None:
            from .tick_replay import TickDataMissingError

            raise TickDataMissingError(f"{self.security} 缺少已预取的当日开盘价 day_open")
        return value


class TickReplayCurrentData:
    """当前行情只读已发布的当日快照，不访问日线、分钟线或实时数据。"""

    def __init__(self, context: Any, engine: Any) -> None:
        self._context = context
        self._engine = engine
        self._requested: Dict[str, None] = {}

    def __getitem__(self, security: str) -> SecurityUnitData:
        self._requested[security] = None
        snapshot = self._engine.get_current_tick_snapshot(security)
        current_dt = self._context.current_dt
        limits_getter = getattr(self._engine, "get_tick_day_limits", None)
        paused_getter = getattr(self._engine, "get_tick_day_paused", None)
        day_hi, day_lo = limits_getter(security) if callable(limits_getter) else (0.0, 0.0)
        day_paused = bool(paused_getter(security)) if callable(paused_getter) else False

        if (
            snapshot is None
            or snapshot.datetime.date() != current_dt.date()
            or snapshot.datetime > current_dt
        ):
            pre_open_hidden = bool(
                get_settings().options.get("tick_call_auction_queue")
                and current_dt.time() < Time(9, 25, 0)
            )
            return _TickReplaySecurityUnitData(
                security=security,
                high_limit=float(day_hi or 0.0),
                low_limit=float(day_lo or 0.0),
                paused=day_paused,
                source="tick_replay",
                day_open=0.0 if pre_open_hidden else None,
            )

        # 同一时刻可能发布多笔行情；每次取当前快照，不能按 datetime 缓存。
        price = _optional_float(snapshot.current)
        snap_hi = _optional_float(getattr(snapshot, "high_limit", None))
        snap_lo = _optional_float(getattr(snapshot, "low_limit", None))
        high_limit = snap_hi if snap_hi is not None and snap_hi > 0 else float(day_hi or 0.0)
        low_limit = snap_lo if snap_lo is not None and snap_lo > 0 else float(day_lo or 0.0)
        paused = bool(getattr(snapshot, "paused", False)) or day_paused
        return _TickReplaySecurityUnitData(
            security=security,
            last_price=price if price is not None and price > 0 else 0.0,
            high_limit=high_limit,
            low_limit=low_limit,
            paused=paused,
            source="tick_replay",
            source_time=snapshot.datetime,
            bid_price1=_optional_float(snapshot.b1_p) or None,
            ask_price1=_optional_float(snapshot.a1_p) or None,
            bid_volume1=_optional_float(snapshot.b1_v),
            ask_volume1=_optional_float(snapshot.a1_v),
            day_open=self._engine.get_tick_day_open(security),
        )

    def __contains__(self, security: str) -> bool:
        return self[security].last_price > 0

    def keys(self):
        return self._requested.keys()

    def items(self):
        return {security: self[security] for security in list(self._requested)}.items()

    def values(self):
        return {security: self[security] for security in list(self._requested)}.values()


class LiveCurrentData:
    """当前行情（实盘/tick 优先）。若 tick 不可用则回退到 BacktestCurrentData 逻辑。"""

    def __init__(self, context):
        self._context = context
        self._cache: Dict[Any, SecurityUnitData] = {}
        self._fallback = BacktestCurrentData(context)

    @staticmethod
    def _to_qmt_code(code: str) -> str:
        if code.endswith(".XSHE"):
            return code.replace(".XSHE", ".SZ")
        if code.endswith(".XSHG"):
            return code.replace(".XSHG", ".SH")
        return code

    def __getitem__(self, security: str) -> SecurityUnitData:
        current_dt = self._context.current_dt
        cache_key = (security, current_dt)
        if cache_key in self._cache:
            return self._cache[cache_key]

        provider = _get_default_provider()
        requires_live = bool(getattr(provider, "requires_live_data", False))
        snap = None
        try:
            get_fn = getattr(provider, "get_live_current", None) or getattr(
                provider, "get_current_tick", None
            )
            if callable(get_fn):
                snap = get_fn(security)
        except Exception:
            if requires_live:
                raise

        if isinstance(snap, dict) and snap.get("last_price") is not None:
            last_price = float(snap.get("last_price") or 0.0)
            high_limit = float(snap.get("high_limit") or 0.0)
            low_limit = float(snap.get("low_limit") or 0.0)
            paused = bool(snap.get("paused") or False)
            use_real_price = _get_setting("use_real_price")
            force_no_engine = _get_setting("force_no_engine")
            high_limit, low_limit = _apply_limit_fallback(
                security,
                current_dt,
                last_price,
                high_limit,
                low_limit,
                use_real_price,
                force_no_engine,
            )
            data = SecurityUnitData(
                security=security,
                last_price=last_price,
                high_limit=high_limit,
                low_limit=low_limit,
                paused=paused,
                source_time=snap.get("source_time"),
                received_time=snap.get("received_time"),
                query_completed_time=snap.get("query_completed_time"),
                age_seconds=snap.get("age_seconds"),
                feed_health=snap.get("feed_health"),
                source=snap.get("source"),
                bid_price1=_optional_float(snap.get("bid_price1")),
                ask_price1=_optional_float(snap.get("ask_price1")),
                bid_volume1=_optional_float(snap.get("bid_volume1")),
                ask_volume1=_optional_float(snap.get("ask_volume1")),
                name=str(snap.get("name") or snap.get("security_name") or ""),
                display_name=str(snap.get("display_name") or snap.get("short_name") or ""),
                price_tick=float(snap.get("price_tick") or 0.01),
                day_trading=bool(snap.get("day_trading", False)),
                day_open=_optional_float(snap.get("day_open", snap.get("open"))) or 0.0,
            )
        else:
            if requires_live:
                provider_name = getattr(provider, "name", "unknown")
                raise RuntimeError(f"数据源 {provider_name} 未返回 {security} 的实时行情，请检查行情订阅/连接")
            data = self._fallback[security]

        self._cache[cache_key] = data
        return data

    def __contains__(self, security: str) -> bool:
        try:
            data = self.__getitem__(security)
            return data.last_price > 0
        except Exception:
            return False

    def keys(self):
        return self._cache.keys()

    def items(self):
        return self._cache.items()

    def values(self):
        return self._cache.values()


def _get_setting(key: str, default: Any = False) -> Any:
    """统一获取设置项"""
    return get_settings().options.get(key, default)


# 回放缓冲预取的嵌套深度；非零期间暂停未来数据守卫
_replay_prefetch_depth = 0


def _should_avoid_future() -> bool:
    # 仅回测上下文（非 live）需要限制未来数据，研究环境无上下文时不处理
    if _replay_prefetch_depth:
        return False
    return bool(_current_context and not _is_live_mode() and _get_setting("avoid_future_data"))


@contextmanager
def internal_replay_prefetch():
    """在回放缓冲预取期间暂停未来数据守卫。

    tick 回测按日整段拉取行情再逐笔投递，拉取窗口必然覆盖回放时钟之后的时刻；
    这不构成数据泄露，因为策略只能看到已推进到的 tick。守卫只针对策略侧查询，
    因此预取期间临时关闭，退出后恢复。可重入。

    Yields:
        None: 作用域内 `_should_avoid_future()` 恒为 False。
    """

    global _replay_prefetch_depth
    _replay_prefetch_depth += 1
    try:
        yield
    finally:
        _replay_prefetch_depth -= 1


def _coerce_datetime(value: Any) -> Optional[datetime]:
    if value in (None, "", "NaT"):
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, Date) and not isinstance(value, datetime):
        return datetime.combine(value, Time(0, 0))
    try:
        parsed = pd.to_datetime(value)
    except Exception:
        return None
    if pd.isna(parsed):
        return None
    if isinstance(parsed, pd.Timestamp):
        return parsed.to_pydatetime()
    return None


def _resolve_context_dt(value: Any, default_to_context: bool = True) -> Optional[datetime]:
    dt = _coerce_datetime(value)
    if dt is None and default_to_context and _current_context:
        return _current_context.current_dt
    return dt


def _resolve_context_date(value: Any, default_to_context: bool = True) -> Optional[Date]:
    if value is None and default_to_context and _current_context:
        return _current_context.current_dt.date()
    return _coerce_date(value) if value is not None else None


def _ensure_not_future_dt(value: Optional[datetime], label: str) -> Optional[datetime]:
    if not _should_avoid_future() or value is None:
        return value
    current_dt = _current_context.current_dt
    if value > current_dt:
        raise FutureDataError(f"avoid_future_data=True时，{label}({value})不能大于当前时间({current_dt})")
    return value


def _ensure_not_future_date(value: Optional[Date], label: str) -> Optional[Date]:
    if not _should_avoid_future() or value is None:
        return value
    current_date = _current_context.current_dt.date()
    if value > current_date:
        raise FutureDataError(f"avoid_future_data=True时，{label}({value})不能大于当前日期({current_date})")
    return value


_HISTORY_VIEW_UNSUPPORTED: Dict[str, set] = {
    "miniqmt": {"get_all_securities"},
    "qmt-remote": {"get_all_securities"},
}


def _ensure_history_view(api_name: str, date_value: Optional[Date]) -> None:
    if not _current_context or _is_live_mode():
        return
    if date_value is None:
        return
    provider_name = getattr(_get_default_provider(), "name", "")
    unsupported = _HISTORY_VIEW_UNSUPPORTED.get(provider_name, set())
    if api_name in unsupported:
        raise UserError(f"{provider_name} 数据源不支持 {api_name} 的历史视角，回测中不可用")


def _has_strict_query_errors() -> bool:
    """无输入，返回当前已装配的默认数据源是否要求传播查询异常；不触发初始化。"""
    return getattr(_provider, "strict_query_errors", False) is True


def _raise_if_not_implemented(error: Exception) -> None:
    """输入查询异常，无返回。遇到 NotImplementedError 或默认数据源启用严格查询时原样抛出。"""
    if isinstance(error, NotImplementedError) or _has_strict_query_errors():
        raise error


def _query_mentions_valuation(query_object: Any) -> bool:
    """
    粗略判断查询是否涉及估值表，用于回测时间防护。
    """
    if query_object is None:
        return False
    try:
        text = str(query_object).lower()
    except Exception:
        return False
    return "valuation" in text or "stock_valuation" in text


def _is_permission_error(error: Exception) -> bool:
    message = str(error)
    if not message:
        return False
    lowered = message.lower()
    return "method not allowed" in lowered or "permission" in lowered or "权限" in message


def _raise_permission_error(error: Exception, api_name: str) -> None:
    if _is_permission_error(error):
        raise UserError(f"{api_name} 权限不足: {error}") from error


def _is_sql_unsupported(error: Exception) -> bool:
    message = str(error)
    lowered = message.lower()
    if "sql" not in lowered and "sql" not in message:
        return False
    if "unexpected keyword argument" in lowered:
        return True
    if "unsupported" in lowered or "not allowed" in lowered:
        return True
    if "不接受" in message or "不支持" in message or "只支持" in message:
        return True
    return False


def _coerce_date(value: Any) -> Optional[Date]:
    if value in (None, "", "NaT"):
        return None
    if isinstance(value, Date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    try:
        parsed = pd.to_datetime(value)
    except Exception:
        return None
    if pd.isna(parsed):
        return None
    return parsed.date()


def _normalize_security_info(security: str, raw_info: Any) -> Dict[str, Any]:
    """规范证券元数据，并兼容远端 ``dtype/value`` 字典封装。

    Args:
        security: 调用方请求的证券代码。
        raw_info: 数据源返回的字典、封装字典或属性对象。

    Returns:
        Dict[str, Any]: 字段清洗和日期转换后的证券元数据。
    """
    normalized: Dict[str, Any] = {}
    if isinstance(raw_info, dict):
        value = raw_info.get("value")
        if "dtype" in raw_info and isinstance(value, dict):
            normalized.update({k: v for k, v in value.items() if v is not None})
            normalized.update(
                {k: v for k, v in raw_info.items() if k not in {"dtype", "value"} and v is not None}
            )
        else:
            normalized.update({k: v for k, v in raw_info.items() if v is not None})
    else:
        for attr in (
            "type",
            "subtype",
            "display_name",
            "name",
            "start_date",
            "end_date",
            "parent",
        ):
            if hasattr(raw_info, attr):
                value = getattr(raw_info, attr)
                if value is not None:
                    normalized[attr] = value

    normalized.setdefault("code", security)

    for field in ("start_date", "end_date"):
        normalized[field] = _coerce_date(normalized.get(field))

    if normalized.get("end_date") is None:
        normalized["end_date"] = Date(2200, 1, 1)

    return normalized


def _get_security_info_from_provider(
    provider: DataProvider,
    security: str,
    resolved_date: Optional[Date],
) -> Tuple[Any, bool]:
    """调用当前 provider 获取证券元数据，并执行证券后缀兼容重试。

    Args:
        provider: 当前已认证的数据提供者。
        security: 调用方请求的证券代码。
        resolved_date: 经过未来数据检查的查询日期。

    Returns:
        Tuple[Any, bool]: 原始元数据与是否成功取得非空结果。

    Side Effects:
        可能发起 provider 查询；失败时记录调试日志，不向兼容层抛出异常。
    """
    info_fn = getattr(provider, "get_security_info", None)
    if not callable(info_fn):
        return {}, False

    try:
        raw_info = None
        candidates = _candidate_security_keys(security)
        for idx, candidate in enumerate(candidates):
            try:
                try:
                    raw_info = info_fn(candidate, date=resolved_date)
                except TypeError:
                    raw_info = info_fn(candidate)
                if idx > 0:
                    log.debug(f"证券信息代码兼容成功: {security} -> {candidate}")
                break
            except Exception as inner_exc:
                if idx >= len(candidates) - 1 or not _is_security_lookup_error(inner_exc):
                    raise
        return raw_info, bool(raw_info)
    except Exception as exc:
        if getattr(type(provider), "strict_query_errors", False):
            raise
        log.debug(f"获取{security}基本信息失败: {exc}")
        return {}, False


def get_security_info(security: str, date: Optional[Union[str, datetime]] = None) -> SecurityInfo:
    """
    获取标的的基础信息（如类型、子类型），结果会缓存。
    若当前数据源不支持，返回空对象。
    """
    if not security:
        return SecurityInfo("", {})

    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_security_info.date")
    cache_key = (security, resolved_date)

    cached = _security_info_cache.get(cache_key)
    if cached is not None:
        refreshed_at = _security_info_cache_refreshed_at.get(cache_key)
        is_current_versioned_rule = bool(cached.get("rule_version")) and date is None
        if not is_current_versioned_rule:
            return cached
        if (
            refreshed_at is not None
            and time.monotonic() - refreshed_at < _VERSIONED_SECURITY_INFO_TTL_SECONDS
        ):
            return cached

    provider = _ensure_auth()
    if not callable(getattr(provider, "get_security_info", None)) and _security_tplus_resolver is None:
        empty = SecurityInfo(security, {})
        _security_info_cache[cache_key] = empty
        _security_info_cache_refreshed_at.pop(cache_key, None)
        return empty
    raw_info, fetched = _get_security_info_from_provider(provider, security, resolved_date)
    if cached is not None and not fetched:
        # 刷新失败时保留最近一次服务端生效规则，避免静默切回本地 JSON 版本。
        _security_info_cache_refreshed_at[cache_key] = time.monotonic()
        return cached

    normalized = _normalize_security_info(security, raw_info)
    provider_tplus = normalized.get("tplus")
    # 应用配置覆盖（分类/tplus/slippage等）
    normalized = _merge_overrides(security, normalized)
    if _security_tplus_resolver is not None:
        tplus = _security_tplus_resolver(security, resolved_date, dict(normalized), provider_tplus)
        if tplus is not None:
            if type(tplus) is not int or tplus not in (0, 1):
                raise ValueError("回转规则解释器须返回 0、1 或 None")
            normalized["tplus"] = tplus
    info_obj = SecurityInfo(security, normalized)
    _security_info_cache[cache_key] = info_obj
    if info_obj.get("rule_version") and date is None:
        _security_info_cache_refreshed_at[cache_key] = time.monotonic()
    else:
        _security_info_cache_refreshed_at.pop(cache_key, None)
    return info_obj


def _coerce_price_result_to_dataframe(result: Any) -> pd.DataFrame:
    """将 provider.get_price 的返回结果统一为 DataFrame，容忍 Panel/长表/宽表/字典等形式。
    不负责最终的字段 MultiIndex 兼容变换，仅做基础整形。
    """
    # Panel-like
    if hasattr(result, "to_frame"):
        try:
            return result.to_frame()
        except Exception as e:
            log.debug(f"to_frame 失败: {e}")
            try:
                return pd.DataFrame(result)
            except Exception:
                return pd.DataFrame()
    # DataFrame
    if isinstance(result, pd.DataFrame):
        # 长表 (time, code, value...)
        if "time" in result.columns and "code" in result.columns:
            try:
                value_columns = [c for c in result.columns if c not in ["time", "code"]]
                if len(value_columns) == 1:
                    pivot_df = result.pivot(index="time", columns="code", values=value_columns[0])
                    pivot_df.columns = pd.MultiIndex.from_product(
                        [value_columns, pivot_df.columns.tolist()], names=["field", "code"]
                    )
                    if not isinstance(pivot_df.index, pd.DatetimeIndex):
                        pivot_df.index = pd.to_datetime(pivot_df.index)
                    return pivot_df
                # 多字段长表
                parts = [
                    result.pivot(index="time", columns="code", values=col) for col in value_columns
                ]
                df_wide = pd.concat(parts, axis=1, keys=value_columns)
                df_wide.columns.names = ["field", "code"]
                if not isinstance(df_wide.index, pd.DatetimeIndex):
                    df_wide.index = pd.to_datetime(df_wide.index)
                return df_wide
            except Exception as e:
                log.debug(f"长表转换失败: {e}")
                return result
        # 宽表直接返回
        return result
    # 字典或其他
    try:
        df = pd.DataFrame(result)
        if "time" in df.columns:
            try:
                df["time"] = pd.to_datetime(df["time"])
                df.set_index("time", inplace=True)
            except Exception:
                pass
        return df
    except Exception as e:
        log.debug(f"无法将结果转换为 DataFrame: {e}")
        return pd.DataFrame()


def _is_equity_strategy_backtest_context(security: Any) -> bool:
    """判断当前是否处于非实盘、非内部预取且针对非期货权益标的的回测策略上下文。

    Args:
        security: 单个证券代码或证券代码序列。

    Returns:
        bool: 仅在回测策略侧查询权益标的时返回 True；实盘、研究环境（无上下文）、
            内部预取或包含期货标的时均返回 False。
    """
    if _current_context is None or _is_live_mode() or _replay_prefetch_depth:
        return False
    from ..core.futures_account import is_futures_security

    sec_list = [security] if isinstance(security, str) else list(security or [])
    return bool(sec_list) and not any(is_futures_security(str(item)) for item in sec_list)


def _resolve_equity_backtest_bar_end_dt(
    security: Any,
    end_dt: datetime,
    freq: str,
    fields: Optional[List[str]],
    avoid_future: bool,
    *,
    start_date: Any = None,
) -> Tuple[datetime, bool]:
    """统一校验或截断权益回测策略侧 K 线查询的可见截止时刻（供 get_price 与 get_bars 共用）。

    Args:
        security: 证券代码或代码列表。
        end_dt: 解析后的截止时刻。
        freq: 标准化频率字符串（含 'd' 为日频，含 'm' 为分钟/5m）。
        fields: 请求字段列表；为 None 时按默认 OHLCV+money 字段检查。
        avoid_future: 当前是否启用 avoid_future_data=True。
        start_date: 可选开始日期，用于判断截断后区间是否变为空。

    Returns:
        Tuple[datetime, bool]: (安全截止时刻, 是否应直接返回空结果)。

    Raises:
        FutureDataError: avoid_future=True 且请求了当前尚未完结的当日字段或 15:00 收盘前最后一根 bar。
    """
    if not _is_equity_strategy_backtest_context(security):
        return end_dt, False

    current_dt = _current_context.current_dt
    before_close_exec = bool(getattr(_current_context, "_before_close_execution", False))
    freq_lower = str(freq or "").strip().lower()
    effective_fields = (
        [f for f in fields if f != "date"]
        if fields is not None
        else ["open", "close", "high", "low", "volume", "money"]
    )

    if before_close_exec and "m" in freq_lower and isinstance(end_dt, datetime) and end_dt >= current_dt:
        if avoid_future:
            raise FutureDataError(
                f"avoid_future_data=True时，收盘撮合前不能读取当日收盘最后一根bar({end_dt})"
            )
        step_min = 5 if freq_lower in ("5m", "5min", "5minute") else 1
        clamped = current_dt - timedelta(minutes=step_min)
        if start_date is not None:
            try:
                if pd.to_datetime(start_date) > clamped:
                    return clamped, True
            except Exception:
                pass
        return clamped, False

    if "d" in freq_lower and end_dt.date() >= current_dt.date():
        cur_time = current_dt.time()
        if cur_time < Time(9, 30):
            blocked_daily_fields = {
                "open",
                "close",
                "high",
                "low",
                "volume",
                "money",
                "avg",
                "price",
            }
        elif cur_time < Time(15, 0) or (cur_time == Time(15, 0) and before_close_exec):
            blocked_daily_fields = {
                "close",
                "high",
                "low",
                "volume",
                "money",
                "avg",
                "price",
            }
        else:
            blocked_daily_fields = set()

        if blocked_daily_fields and (set(effective_fields) & blocked_daily_fields):
            if avoid_future:
                if end_dt.date() > current_dt.date():
                    raise FutureDataError(
                        f"avoid_future_data=True时，get_price的end_date({end_dt.date()})"
                        f"不能大于当前日期({current_dt.date()})"
                    )
                _check_intraday_future_data(current_dt, effective_fields, end_dt)
            prev_day = getattr(_current_context, "previous_date", None)
            if prev_day is None:
                prev_day = current_dt.date() - timedelta(days=1)
            clamped = datetime.combine(prev_day, Time(15, 0))
            if start_date is not None:
                try:
                    if pd.to_datetime(start_date).date() > prev_day:
                        return clamped, True
                except Exception:
                    pass
            return clamped, False

        if end_dt.date() > current_dt.date():
            if avoid_future:
                raise FutureDataError(
                    f"avoid_future_data=True时，end_date({end_dt.date()})不能大于当前日期({current_dt.date()})"
                )
            clamped = current_dt
            if start_date is not None:
                try:
                    if pd.to_datetime(start_date).date() > current_dt.date():
                        return clamped, True
                except Exception:
                    pass
            return clamped, False

        return end_dt, False

    # 非日频（1m/5m 等）显式未来截止：宽松截到当前回测时刻，严格抛 FutureDataError，起点晚于可见终点返空
    if isinstance(end_dt, datetime) and end_dt > current_dt:
        if avoid_future:
            raise FutureDataError(
                f"avoid_future_data=True时，end_dt({end_dt})不能大于当前时间({current_dt})"
            )
        clamped = current_dt
        if start_date is not None:
            try:
                if pd.to_datetime(start_date) > clamped:
                    return clamped, True
            except Exception:
                pass
        return clamped, False

    return end_dt, False


def _filter_backtest_call_auction_frame(
    frame: pd.DataFrame,
    current_dt: datetime,
    *,
    before_close_exec: bool = False,
) -> pd.DataFrame:
    """按回测当前可见时刻过滤集合竞价表，拒绝尚未发生的当日竞价记录。

    Args:
        frame: provider 返回的集合竞价原始 DataFrame（含日期/时间列）。
        current_dt: 当前回测时刻。
        before_close_exec: 是否处于 15:00 收盘撮合前策略回调阶段。

    Returns:
        pd.DataFrame: 仅包含当前时刻已可见行的 DataFrame。
    """
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        return frame

    cur_date = current_dt.date()
    cur_time = current_dt.time()
    cur_ts = pd.Timestamp(current_dt)
    open_auction_ready = Time(9, 25)

    time_col = None
    for candidate in ("trade_time", "time", "datetime"):
        if candidate in frame.columns:
            time_col = candidate
            break
    has_trade_date = "trade_date" in frame.columns

    keep_mask = []
    for idx, row in frame.iterrows():
        row_date = None
        if has_trade_date and pd.notna(row["trade_date"]):
            try:
                row_date = pd.Timestamp(str(row["trade_date"])[:10]).date()
            except Exception:
                row_date = None

        raw_ts = (
            row[time_col]
            if time_col is not None
            else (idx if isinstance(frame.index, pd.DatetimeIndex) else None)
        )
        ts = None
        is_date_only = False
        if raw_ts is not None and not (isinstance(raw_ts, float) and math.isnan(raw_ts)) and not pd.isna(raw_ts):
            raw_str = str(raw_ts).strip()
            try:
                parsed = pd.Timestamp(raw_ts)
                if not pd.isna(parsed):
                    ts = parsed
                    if row_date is None:
                        row_date = parsed.date()
                    is_date_only = len(raw_str) <= 10 or (
                        parsed.hour == 0
                        and parsed.minute == 0
                        and parsed.second == 0
                        and parsed.microsecond == 0
                        and "00:00" not in raw_str
                    )
            except Exception:
                ts = None

        if row_date is None:
            # 无法判断日期时不放行当日盘前未确认行，仅在 09:25 后放行
            keep_mask.append(cur_time >= open_auction_ready)
            continue
        if row_date < cur_date:
            keep_mask.append(True)
            continue
        if row_date > cur_date:
            keep_mask.append(False)
            continue

        # row_date == cur_date
        if ts is not None and not is_date_only:
            if before_close_exec and cur_time == Time(15, 0):
                keep_mask.append(ts < cur_ts)
            else:
                keep_mask.append(ts <= cur_ts)
        else:
            # 纯日期标记代表当日早盘集合竞价，仅在 09:25 及之后可见
            keep_mask.append(cur_time >= open_auction_ready)

    return frame.loc[keep_mask].reset_index(drop=True)


def get_price(
    security: Union[str, List[str]],
    start_date: Optional[Union[str, datetime]] = None,
    end_date: Optional[Union[str, datetime]] = None,
    frequency: str = "daily",
    fields: Optional[List[str]] = None,
    skip_paused: bool = False,
    fq: str = "pre",
    count: Optional[int] = None,
    panel: bool = True,
    fill_paused: bool = True,
) -> pd.DataFrame:
    """
    获取历史数据（避免未来函数，支持真实价格）

    Args:
        security: 标的代码或代码列表
        start_date: 开始日期
        end_date: 结束日期（会自动限制在当前回测时间之前）
        frequency: 频率 ('daily', '1d', 'minute', '1m')
        fields: 字段列表 ['open', 'close', 'high', 'low', 'volume', 'money']
        skip_paused: 是否跳过停牌
        fq: 复权方式 ('pre'-前复权, 'post'-后复权, None-不复权)
        count: 获取数量
        panel: 是否返回panel格式
        fill_paused: 是否填充停牌数据

    Returns:
        DataFrame。重试时保留同一复权参考日；宽松模式取数失败仍返回空表。

    Raises:
        FutureDataError: 当 avoid_future_data=True 时访问未来数据
        BacktestDataError: 严格回放中的历史行情读取失败
    """
    # 确保数据提供者已认证
    try:
        _ensure_auth()
    except Exception as exc:
        _raise_strict_backtest_data_error(exc, security, end_date)
        raise

    # 警告：panel=True 已废弃，与聚宽官方保持一致
    # 聚宽官方提示：不建议继续使用panel（panel将在pandas未来版本不再支持，将来升级pandas后，您的策略会失败）
    if panel and isinstance(security, (list, tuple, set)):
        import warnings

        warnings.warn(
            "不建议继续使用panel（panel将在pandas未来版本不再支持，将来升级pandas后，您的策略会失败），"
            "建议 get_price 传入 panel=False 参数",
            UserWarning,
        )

    force_no_engine = _get_setting("force_no_engine")

    if not _current_context:
        # 没有回测上下文，直接调用原始API
        try:
            return _call_provider_get_price_with_security_fallback(
                security=security,
                start_date=start_date,
                end_date=end_date,
                frequency=frequency,
                fields=fields,
                skip_paused=skip_paused,
                fq=fq,
                count=count,
                panel=panel,
                fill_paused=fill_paused,
                force_no_engine=force_no_engine,
            )
        except Exception as e:
            _raise_if_not_implemented(e)
            log.error(f"获取价格数据失败: {e}")
            return _build_empty_price_frame(security, fields)

    avoid_future = _should_avoid_future()
    use_real_price = _get_setting("use_real_price")

    current_dt = _current_context.current_dt

    # 检查参数冲突：start_date 和 count 不能同时使用（与聚宽保持一致）
    if count is not None and start_date is not None:
        raise UserError("get_price 不能同时指定 start_date 和 count 两个参数")

    # 处理 end_date 的默认值（与聚宽保持一致）
    # 聚宽官方：如果没有提供 end_date，默认是 datetime.datetime(2015, 12, 31)
    # 但如果提供了 count，end_date 应该默认为 current_dt（从当前时间往前推）
    if end_date is None:
        if count is not None:
            # 使用 count 时，end_date 默认为当前时间（从当前时间往前推 count 条数据）
            end_date = current_dt
        else:
            # 没有 count 时，使用聚宽的默认值（过去的日期）
            end_date = datetime(2015, 12, 31)
    elif isinstance(end_date, str):
        end_date = pd.to_datetime(end_date)
    elif isinstance(end_date, Date) and not isinstance(end_date, datetime):
        end_date = datetime.combine(end_date, Time(15, 0))

    # 标准化频率
    frequency_map = {"daily": "1d", "minute": "1m"}
    freq = frequency_map.get(frequency, frequency)

    # 权益回测策略侧防当日未完结日线与收盘前最后一根 bar 穿透（复用统一可见时点逻辑）
    end_date, empty_after_clamp = _resolve_equity_backtest_bar_end_dt(
        security,
        end_date,
        freq,
        fields,
        avoid_future,
        start_date=start_date,
    )
    if empty_after_clamp:
        return _build_empty_price_frame(security, fields)

    # 避免未来数据检查
    if avoid_future:
        if fields is None:
            fields = ["open", "close", "high", "low", "volume", "money"]

        # 检查 end_date 是否超过当前时间
        if "m" in freq:
            # 分钟数据
            if end_date > current_dt:
                raise FutureDataError(
                    f"avoid_future_data=True时，get_price的end_date({end_date})"
                    f"不能大于当前时间({current_dt})"
                )
        elif "d" in freq:
            # 日数据
            if end_date.date() > current_dt.date():
                raise FutureDataError(
                    f"avoid_future_data=True时，get_price的end_date({end_date.date()})"
                    f"不能大于当前日期({current_dt.date()})"
                )
            elif end_date.date() == current_dt.date():
                # 同一天，需要检查时间和字段
                _check_intraday_future_data(current_dt, fields, end_date)

    # 限制 end_date 不超过当前时间
    end_date = min(end_date, current_dt)

    try:
        session_price = _try_get_price_from_backtest_session(
            security=security,
            start_date=start_date,
            end_date=end_date,
            frequency=frequency,
            fields=fields,
            skip_paused=skip_paused,
            fq=fq,
            count=count,
            panel=panel,
            fill_paused=fill_paused,
            use_real_price=use_real_price,
            force_no_engine=force_no_engine,
        )
    except Exception as exc:
        _raise_strict_backtest_data_error(exc, security, end_date)
        raise
    if session_price is not None:
        return session_price

    # 真实价格模式：使用当前回测时间作为复权参考日期
    # 既有 get_price_engine 不支持 panel=False；GM 自身支持长表和固定参考日，
    # 因此 GM 长表也传递回测参考日，避免使用今天的因子。
    reference_kwargs = {}
    gm_long_reference = (
        not panel and _normalize_provider_name(getattr(_get_default_provider(), "name", None)) == "gm"
    )
    if use_real_price and fq == "pre" and (panel or gm_long_reference):
        # 使用当前回测日期作为复权参考日期，以获得当时的真实价格

        # 确保 pre_factor_ref_date 是 datetime.date 类型
        if isinstance(current_dt, Date) and not isinstance(current_dt, datetime):
            pre_factor_ref_date = current_dt
        elif isinstance(current_dt, datetime):
            pre_factor_ref_date = current_dt.date()
        else:
            try:
                pre_factor_ref_date = pd.to_datetime(current_dt).date()
            except:
                log.warning(f"无法转换 current_dt 为 date 类型: {current_dt}, 使用今天日期")
                pre_factor_ref_date = Date.today()

        reference_kwargs["pre_factor_ref_date"] = pre_factor_ref_date
        raw_df = None
        final = None
        try:
            # 真实价格模式优先使用提供者内部引擎支持
            # log.debug(f"调用 provider.get_price(prefer_engine=True): security={security}, fields={fields}")
            result = _call_provider_get_price_with_security_fallback(
                security=security,
                start_date=start_date,
                end_date=end_date,
                frequency=frequency,
                fields=fields,
                skip_paused=skip_paused,
                fq=fq,
                count=count,
                panel=panel,
                fill_paused=fill_paused,
                prefer_engine=not force_no_engine,
                pre_factor_ref_date=pre_factor_ref_date,
                force_no_engine=force_no_engine,
            )
            # log.debug(f"provider.get_price 返回: {type(result)}, {result.shape if hasattr(result, 'shape') else 'No shape'}")
            # 如果 panel=False 且返回的是长表格式（包含 time 和 code 列），直接返回，不进行转换
            # 这样可以保持与聚宽官方一致的行为，支持 df.groupby('code') 等操作
            # 注意：必须在 _coerce_price_result_to_dataframe 之前检查，否则会被转换成宽表
            if (
                not panel
                and isinstance(result, pd.DataFrame)
                and "time" in result.columns
                and "code" in result.columns
            ):
                raw_df = result
                final = result
            else:
                raw_df = _coerce_price_result_to_dataframe(result)
                final = _make_compatible_dataframe(raw_df, fields)
        except Exception as e:
            if isinstance(e, NotImplementedError) or _has_strict_query_errors():
                _raise_strict_backtest_data_error(e, security, end_date)
            _raise_if_not_implemented(e)
            log.warning(f"真实价格模式调用失败: {e}，保留复权基准日重试")
            final = None
        if final is not None:
            _raise_if_empty_minute_data(avoid_future, freq, raw_df, security, end_date)
            return final

    # 标准模式或真实价格模式失败后的同基准重试。
    raw_df = None
    final = None
    try:
        df = _call_provider_get_price_with_security_fallback(
            security=security,
            start_date=start_date,
            end_date=end_date,
            frequency=frequency,
            fields=fields,
            skip_paused=skip_paused,
            fq=fq,
            count=count,
            panel=panel,
            fill_paused=fill_paused,
            force_no_engine=force_no_engine,
            **reference_kwargs,
        )
        raw_df = df if isinstance(df, pd.DataFrame) else None

        # 调试日志：查看返回的数据格式
        log.debug(
            f"get_price 返回: panel={panel}, type={type(df)}, "
            f"columns={list(df.columns) if isinstance(df, pd.DataFrame) else 'N/A'}, "
            f"shape={df.shape if hasattr(df, 'shape') else 'N/A'}"
        )

        # 如果 panel=False 且返回的是长表格式（包含 time 和 code 列），直接返回，不进行转换
        # 这样可以保持与聚宽官方一致的行为，支持 df.groupby('code') 等操作
        if (
            not panel
            and isinstance(df, pd.DataFrame)
            and "time" in df.columns
            and "code" in df.columns
        ):
            final = df
        else:
            # 兼容性处理：让多证券情况下也能通过 df['close'] 访问
            final = _make_compatible_dataframe(df, fields)

    except Exception as e:
        _raise_strict_backtest_data_error(e, security, end_date)
        _raise_if_not_implemented(e)
        log.error(f"获取价格数据失败: {e}")
        return _build_empty_price_frame(security, fields)
    _raise_if_empty_minute_data(avoid_future, freq, raw_df, security, end_date)
    return final if final is not None else pd.DataFrame()


def _make_compatible_dataframe(df: pd.DataFrame, fields: Optional[List[str]]) -> pd.DataFrame:
    """
    让 DataFrame 兼容策略代码的访问方式

    目标：让多证券情况下也能通过 df['close'] 访问到数据

    Args:
        df: 原始 DataFrame
        fields: 请求的字段列表

    Returns:
        兼容的 DataFrame（列为 MultiIndex(field, code)），保证 df['close'] 返回二维矩阵
    """
    if df.empty:
        return df

    known_fields = {
        "open",
        "close",
        "high",
        "low",
        "volume",
        "money",
        "avg",
        "price",
        "high_limit",
        "low_limit",
        "paused",
    }

    # 情况1：索引是 (code, time) 的 MultiIndex（panel=False 常见返回）
    if isinstance(df.index, pd.MultiIndex) and set(df.index.names or []) >= {"code", "time"}:
        try:
            df_reset = df.reset_index()
            # 确定值字段列表
            if fields and len(fields) > 0:
                value_columns = [col for col in fields if col in df_reset.columns]
            else:
                value_columns = [c for c in df_reset.columns if c not in ["code", "time"]]
            if not value_columns:
                return df

            wide_list = []
            for col in value_columns:
                wide_col = df_reset.pivot(index="time", columns="code", values=col)
                wide_list.append(wide_col)

            if len(wide_list) == 1:
                wide = wide_list[0]
                wide.columns = pd.MultiIndex.from_product(
                    [value_columns, wide.columns.tolist()], names=["field", "code"]
                )
            else:
                wide = pd.concat(wide_list, axis=1, keys=value_columns)
                wide.columns.names = ["field", "code"]

            if not isinstance(wide.index, pd.DatetimeIndex):
                wide.index = pd.to_datetime(wide.index)
            return wide
        except Exception:
            return df

    # 情况2：列是 MultiIndex（但层级顺序可能是 (code, field)）
    if isinstance(df.columns, pd.MultiIndex):
        try:
            level0 = set(map(str, df.columns.get_level_values(0)))
            level1 = set(map(str, df.columns.get_level_values(1)))
            # 期望：field 在外层。如果 field 出现在第2层而非第1层，则交换层级。
            if (level1 & known_fields) and not (level0 & known_fields):
                df = df.swaplevel(0, 1, axis=1)
            df.columns.names = ["field", "code"]
            return df
        except Exception:
            return df

    # 情况3：普通列，但为多证券+单字段（列是证券代码集合）
    # 注意：需要排除列名是已知字段名的情况，避免把字段名误当成证券代码
    cols_set = set(map(str, df.columns))
    if fields and len(fields) == 1 and df.shape[1] > 1 and not (cols_set & known_fields):
        try:
            df.columns = pd.MultiIndex.from_product(
                [fields, list(map(str, df.columns))], names=["field", "code"]
            )
            return df
        except Exception:
            return df

    # 其他情况（单证券或已是期望结构）直接返回
    return df


def _check_intraday_future_data(current_dt: datetime, fields: List[str], end_date: datetime):
    """
    检查盘中是否访问未来数据

    Args:
        current_dt: 当前回测时间
        fields: 请求的字段
        end_date: 结束日期

    Raises:
        FutureDataError: 如果访问了未来数据
    """
    # 交易时间段
    market_open = Time(9, 30)
    market_close = Time(15, 0)

    current_time = current_dt.time()

    # 盘前（开盘前）
    if current_time < market_open:
        future_fields = set(fields) & {
            "open",
            "close",
            "high",
            "low",
            "volume",
            "money",
            "avg",
            "price",
        }
        if future_fields:
            raise FutureDataError(
                f"avoid_future_data=True时，当天开盘前不能获取当日的{future_fields}字段数据，"
                f"current_dt={current_dt}, end_date={end_date}"
            )

    # 盘中（开盘后、收盘撮合前；含 15:00 收盘定时回调下单前）
    elif market_open <= current_time < market_close or (
        current_time == market_close
        and getattr(_current_context, "_before_close_execution", False)
    ):
        future_fields = set(fields) & {"close", "high", "low", "volume", "money", "avg", "price"}
        if future_fields:
            raise FutureDataError(
                f"avoid_future_data=True时，盘中不能取当日的{future_fields}字段数据，"
                f"current_dt={current_dt}, end_date={end_date}"
            )

    # 盘后（收盘后）- 可以获取所有数据
    else:
        pass


def _raise_if_empty_minute_data(
    avoid_future: bool,
    frequency: str,
    result: Any,
    security: Union[str, List[str]],
    end_date: Optional[datetime],
) -> None:
    if not avoid_future or not frequency or "m" not in frequency:
        return
    if _is_live_mode() or not _current_context:
        return
    if end_date is None:
        return
    if end_date.time() < Time(9, 30):
        return
    if not isinstance(result, pd.DataFrame) or not result.empty:
        return
    try:
        trade_days = _get_default_provider().get_trade_days(end_date=end_date.date(), count=1)
    except Exception:
        trade_days = []
    if not trade_days:
        return
    try:
        last_day = pd.to_datetime(trade_days[-1]).date()
    except Exception:
        return
    if last_day != end_date.date():
        return
    provider_name = getattr(_get_default_provider(), "name", "") or "unknown"
    provider_note = ""
    if "qmt" in provider_name.lower():
        provider_note = "，miniQMT 免费版可能仅有近一年数据"
    message = (
        "分钟数据为空，数据源未返回数据，可能未下载或超出可用范围"
        f"{provider_note}，provider={provider_name}, security={security}, end_date={end_date}"
    )
    log.error(message)
    raise UserError(message)


def attribute_history(
    security: str,
    count: int,
    unit: str = "1d",
    fields: Optional[List[str]] = None,
    skip_paused: bool = True,
    df: bool = True,
    fq: str = "pre",
) -> Union[pd.DataFrame, Dict]:
    """
    获取单个标的历史数据（避免未来函数，支持真实价格）。

    Args:
        security: 标的代码
        count: 获取数量
        unit: 时间单位 ('1d', '1m')
        fields: 字段列表
        skip_paused: 是否跳过停牌
        df: 是否返回DataFrame
        fq: 复权方式

    Returns:
        DataFrame或Dict
    """
    if not _current_context:
        end_date = datetime.now()
    else:
        end_date = _current_context.current_dt

    # 对齐聚宽语义：日线不含当天，分钟线包含当前分钟
    if "m" in unit:
        end_date = end_date + timedelta(minutes=1)
    elif "d" in unit:
        end_date = end_date - timedelta(days=1)

    frequency = "daily" if "d" in unit else "minute"

    try:
        return get_price(
            security=security,
            end_date=end_date,
            frequency=frequency,
            fields=fields,
            skip_paused=skip_paused,
            fq=fq,
            count=count,
        )
    except BacktestDataError:
        raise
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取历史数据失败: {e}")
        return pd.DataFrame() if df else {}


def history(
    count: int,
    unit: str = "1d",
    field: Union[str, List[str]] = "avg",
    security_list: Optional[Union[str, List[str]]] = None,
    df: bool = True,
    skip_paused: bool = False,
    fq: str = "pre",
) -> Any:
    """
    获取多个标的历史数据（聚宽风格）。
    """
    if security_list is None:
        universe = _get_setting("universe", None)
        if universe:
            security_list = list(universe)
        else:
            raise UserError("history 需要提供 security_list 或先设置 universe")

    fields = [field] if isinstance(field, str) else list(field)

    end_dt = _resolve_context_dt(None, default_to_context=True)
    if end_dt is None:
        end_dt = datetime.now()
    if "m" in unit:
        end_dt = end_dt + timedelta(minutes=1)
    elif "d" in unit:
        end_dt = end_dt - timedelta(days=1)

    frequency = "daily" if "d" in unit else "minute"
    result = get_price(
        security=security_list,
        end_date=end_dt,
        frequency=frequency,
        fields=fields,
        skip_paused=skip_paused,
        fq=fq,
        count=count,
        panel=df,
    )
    if df or not isinstance(result, pd.DataFrame):
        return result
    return result.to_dict()


def get_bars(
    security: Union[str, List[str]],
    count: int,
    unit: str = "1d",
    fields: Union[List[str], tuple] = ("date", "open", "high", "low", "close"),
    include_now: bool = False,
    end_dt: Optional[Union[str, datetime]] = None,
    fq_ref_date: Union[int, datetime, Date, None] = 1,
    df: bool = False,
) -> Any:
    """
    获取 K 线数据（聚宽风格）。
    """
    _ensure_auth()
    resolved_end = _resolve_context_dt(end_dt, default_to_context=True)
    if resolved_end is None:
        resolved_end = datetime.now()
    resolved_end = _ensure_not_future_dt(resolved_end, "get_bars.end_dt")

    # 权益回测策略侧复用与 get_price 等效的可见时点规则（含 include_now=False/True）：
    # 已完结历史 bar 与开盘后仅取已知 open 照常可读，盘后完整可读，不碰实盘/研究/期货。
    unit_lower = str(unit or "").strip().lower()
    bar_freq = "1d" if "d" in unit_lower else unit_lower
    resolved_end, empty_after_clamp = _resolve_equity_backtest_bar_end_dt(
        security,
        resolved_end,
        bar_freq,
        list(fields) if isinstance(fields, tuple) else fields,
        _should_avoid_future(),
    )
    if empty_after_clamp:
        return pd.DataFrame() if df else []

    if fq_ref_date == 1:
        fq_ref_date = _current_context.current_dt.date() if _current_context else Date.today()
    elif isinstance(fq_ref_date, datetime):
        fq_ref_date = fq_ref_date.date()
    elif fq_ref_date is not None and not isinstance(fq_ref_date, Date):
        raise UserError("fq_ref_date 必须为 None 或 datetime.date 类型")

    try:
        return _get_default_provider().get_bars(
            security=security,
            count=count,
            unit=unit,
            fields=list(fields) if isinstance(fields, tuple) else fields,
            include_now=include_now,
            end_dt=resolved_end,
            fq_ref_date=fq_ref_date,
            df=df,
        )
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取 K 线数据失败: {e}")
        try:
            freq = "daily" if "d" in unit else "minute"
            fallback_fields = None
            if fields is not None:
                fallback_fields = [f for f in fields if f != "date"]
            fallback = get_price(
                security=security,
                end_date=resolved_end,
                frequency=freq,
                fields=fallback_fields,
                count=count,
                panel=True,
            )
            if df or not isinstance(fallback, pd.DataFrame):
                return fallback
            return fallback.to_records(index=False)
        except Exception:
            return pd.DataFrame() if df else []


def get_ticks(
    security: str,
    end_dt: Optional[Union[str, datetime]] = None,
    start_dt: Optional[Union[str, datetime]] = None,
    count: Optional[int] = None,
    fields: Optional[List[str]] = None,
    skip: bool = True,
    df: bool = False,
) -> Any:
    """
    获取 tick 数据（聚宽风格）。
    """
    _ensure_auth()
    resolved_end = _resolve_context_dt(end_dt, default_to_context=True)
    if resolved_end is None:
        raise UserError("get_ticks 需要提供 end_dt 或在回测上下文中调用")
    resolved_end = _ensure_not_future_dt(resolved_end, "get_ticks.end_dt")
    resolved_start = _resolve_context_dt(start_dt, default_to_context=False)
    if resolved_start is None and count is None:
        count = 1

    # 权益回测策略侧（含 tick 回放与非 tick 回放；_is_equity_strategy_backtest_context 已排除内部预取/研究/实盘/期货）：
    # 非 tick 回放保留 15:00 收盘撮合前更早边界；宽松模式将显式未来 end_dt 截断到当前回测时钟，
    # 起点晚于可见终点直接返空（严格模式已由 _ensure_not_future_dt 抛 FutureDataError）。
    if _is_equity_strategy_backtest_context(security):
        current_dt = _current_context.current_dt
        if (
            not _is_tick_replay_backtest()
            and getattr(_current_context, "_before_close_execution", False)
            and resolved_end >= current_dt
        ):
            if _should_avoid_future():
                raise FutureDataError(
                    f"avoid_future_data=True时，收盘撮合前不能读取当日收盘时刻tick({resolved_end})"
                )
            resolved_end = current_dt - timedelta(microseconds=1)
        elif resolved_end > current_dt:
            resolved_end = current_dt
        if resolved_start is not None and resolved_start > resolved_end:
            return pd.DataFrame() if df else []

    try:
        return _get_default_provider().get_ticks(
            security=security,
            end_dt=resolved_end,
            start_dt=resolved_start,
            count=count,
            fields=fields,
            skip=skip,
            df=df,
        )
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取 tick 数据失败: {e}")
        return pd.DataFrame() if df else []


def _is_tick_replay_backtest() -> bool:
    """判断当前是否处于 tick 回放回测。

    Returns:
        bool: 运行时引擎为回测引擎且以 tick 频率运行时为 True；其余情况为 False。
    """

    try:
        from ..core.runtime import get_current_engine

        engine = get_current_engine()
    except Exception:
        return False
    if engine is None or getattr(engine, "is_live", False):
        return False
    checker = getattr(engine, "is_tick_backtest", None)
    if not callable(checker):
        return False
    try:
        return bool(checker())
    except Exception:
        return False


def get_current_tick(
    security: str,
    dt: Optional[Union[str, datetime]] = None,
    df: bool = False,
) -> Any:
    """
    获取最新 tick 快照（聚宽风格）。
    """
    _ensure_auth()
    target_dt = _resolve_context_dt(dt, default_to_context=True)
    if target_dt is None:
        target_dt = datetime.now()
    target_dt = _ensure_not_future_dt(target_dt, "get_current_tick.dt")

    if _is_tick_replay_backtest():
        # tick 回放中快照只能来自回放缓冲，禁止用分钟线合成
        return pd.DataFrame() if df else None

    # 权益回测策略侧（非 tick 回放）：保留 15:00 收盘撮合前更早边界；
    # 一般时刻宽松模式也将显式未来 dt 截断到当前回测时刻（严格模式已在上方抛 FutureDataError）。
    if _is_equity_strategy_backtest_context(security):
        current_dt = _current_context.current_dt
        if getattr(_current_context, "_before_close_execution", False) and target_dt >= current_dt:
            if _should_avoid_future():
                raise FutureDataError(
                    f"avoid_future_data=True时，收盘撮合前不能读取当日收盘时刻tick({target_dt})"
                )
            target_dt = current_dt - timedelta(microseconds=1)
        elif target_dt > current_dt:
            target_dt = current_dt

    use_price_proxy = bool(
        _current_context
        and not _is_live_mode()
        and getattr(_get_default_provider(), "name", "") == "jqdatasdk"
    )

    if use_price_proxy:
        try:
            price_df = get_price(
                security=security,
                end_date=target_dt,
                frequency="minute",
                fields=["close"],
                count=1,
                panel=False,
            )
            close_value = None
            tick_time = target_dt
            series = None
            if isinstance(price_df, pd.DataFrame) and not price_df.empty:
                if isinstance(price_df.columns, pd.MultiIndex):
                    if ("close", security) in price_df.columns:
                        series = price_df[("close", security)]
                    elif (security, "close") in price_df.columns:
                        series = price_df[(security, "close")]
                    else:
                        for col in price_df.columns:
                            if isinstance(col, tuple) and "close" in col:
                                series = price_df[col]
                                break
                elif "close" in price_df.columns:
                    series = price_df["close"]
            if series is not None and len(series) > 0:
                close_value = series.iloc[-1]
                if isinstance(series.index, pd.DatetimeIndex) and len(series.index) > 0:
                    tick_time = series.index[-1]

            if close_value is None or (isinstance(close_value, float) and pd.isna(close_value)):
                return pd.DataFrame() if df else None

            tick = {
                "security": security,
                "datetime": tick_time,
                "current": float(close_value),
                "last_price": float(close_value),
                "source": "minute_proxy",
                "is_proxy": True,
            }
            return pd.DataFrame([tick]) if df else tick
        except Exception as e:
            log.error(f"回测 get_current_tick 使用分钟线失败: {e}")
            return pd.DataFrame() if df else None

    try:
        result = _get_default_provider().get_current_tick(security, dt=target_dt, df=df)
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取 tick 快照失败: {e}")
        result = None

    provider = _get_default_provider()
    if _is_live_mode() and getattr(provider, "requires_live_data", False) and not result:
        provider_name = getattr(provider, "name", "unknown")
        raise RuntimeError(f"数据源 {provider_name} 未返回实时 tick，请检查行情订阅/连接")
    return result


def get_extras(
    info: str,
    security_list: List[str],
    start_date: Optional[Union[str, datetime]] = None,
    end_date: Optional[Union[str, datetime]] = None,
    df: bool = True,
    count: Optional[int] = None,
) -> Any:
    """
    获取扩展数据（聚宽风格）。
    """
    _ensure_auth()
    resolved_start = _resolve_context_date(start_date, default_to_context=False)
    resolved_end = _resolve_context_date(end_date, default_to_context=True)
    resolved_end = _ensure_not_future_date(resolved_end, "get_extras.end_date")

    if _should_avoid_future() and resolved_end and _current_context:
        current_date = _current_context.current_dt.date()
        if resolved_end == current_date and info not in ("is_st", "display_name", "is_suspended"):
            if _current_context.current_dt.time() < Time(15, 0):
                raise FutureDataError(
                    f"avoid_future_data=True时，回测中get_extras只能在收盘后才能取{info}数据，"
                    f"current_dt={_current_context.current_dt}"
                )

    if resolved_start is None and count is None:
        resolved_start = Date(2015, 1, 1)

    if isinstance(security_list, str):
        security_list = [security_list]
    try:
        return _get_default_provider().get_extras(
            info,
            security_list,
            start_date=resolved_start,
            end_date=resolved_end,
            df=df,
            count=count,
        )
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取扩展数据失败: {e}")
        return pd.DataFrame() if df else {}


def get_fundamentals(
    query_object: Any,
    date: Optional[Union[str, datetime]] = None,
    statDate: Optional[str] = None,
) -> Any:
    """
    获取财务数据（聚宽风格）。
    """
    _ensure_auth()
    if date is not None and statDate is not None:
        raise UserError("get_fundamentals 只允许传入 date 或 statDate 中的一个")

    if _should_avoid_future() and statDate is not None:
        raise FutureDataError("avoid_future_data=True时，get_fundamentals 不支持 statDate 参数")

    if date is None and statDate is None:
        if _current_context:
            resolved_date = _current_context.current_dt.date() - timedelta(days=1)
        else:
            resolved_date = Date.today() - timedelta(days=1)
    else:
        resolved_date = _resolve_context_date(date, default_to_context=False)

    if resolved_date is not None:
        yesterday = Date.today() - timedelta(days=1)
        if resolved_date > yesterday:
            resolved_date = yesterday

    resolved_date = _ensure_not_future_date(resolved_date, "get_fundamentals.date")
    if _should_avoid_future() and resolved_date and _current_context:
        if resolved_date == _current_context.current_dt.date() and _query_mentions_valuation(
            query_object
        ):
            if _current_context.current_dt.time() < Time(15, 0):
                raise FutureDataError("avoid_future_data=True时，回测中get_fundamentals取估值表数据需在15:00之后")
    try:
        return _get_default_provider().get_fundamentals(
            query_object, date=resolved_date, statDate=statDate
        )
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取财务数据失败: {e}")
        return pd.DataFrame()


def get_fundamentals_continuously(
    query_object: Any,
    end_date: Optional[Union[str, datetime]] = None,
    count: int = 1,
    panel: bool = True,
) -> Any:
    """
    获取连续财务数据（聚宽风格）。
    """
    _ensure_auth()
    if end_date is None:
        if _current_context:
            end_date = _current_context.current_dt.date() - timedelta(days=1)
        else:
            end_date = Date.today() - timedelta(days=1)
    resolved_end = _resolve_context_date(end_date, default_to_context=False)
    resolved_end = _ensure_not_future_date(resolved_end, "get_fundamentals_continuously.end_date")
    if _should_avoid_future() and resolved_end and _current_context:
        if resolved_end == _current_context.current_dt.date() and _query_mentions_valuation(
            query_object
        ):
            if _current_context.current_dt.time() < Time(15, 0):
                raise FutureDataError(
                    "avoid_future_data=True时，回测中get_fundamentals_continuously取估值表数据需在15:00之后"
                )
    try:
        return _get_default_provider().get_fundamentals_continuously(
            query_object, end_date=resolved_end, count=count, panel=panel
        )
    except Exception as e:
        _raise_if_not_implemented(e)
        if _is_sql_unsupported(e):
            return _fallback_fundamentals_continuously(query_object, resolved_end, count, panel)
        _raise_permission_error(e, "get_fundamentals_continuously")
        log.error(f"获取连续财务数据失败: {e}")
        return pd.DataFrame()


def _fallback_fundamentals_continuously(
    query_object: Any,
    end_date: Optional[Date],
    count: int,
    panel: bool,
) -> pd.DataFrame:
    trade_days = get_trade_days(end_date=end_date, count=count)
    if not trade_days:
        return pd.DataFrame()

    frames: List[pd.DataFrame] = []
    for day in trade_days:
        day_date = pd.to_datetime(day).date()
        try:
            df = _get_default_provider().get_fundamentals(
                query_object, date=day_date, statDate=None
            )
        except Exception as exc:
            _raise_if_not_implemented(exc)
            _raise_permission_error(exc, "get_fundamentals")
            log.error(f"获取财务数据失败: {exc}")
            continue
        if df is None or getattr(df, "empty", False):
            continue
        df = df.copy()
        if "day" not in df.columns:
            df["day"] = day_date
        frames.append(df)

    if not frames:
        return pd.DataFrame()
    merged = pd.concat(frames, ignore_index=True)
    if panel:
        return merged
    return merged


def get_trade_day(security: Union[str, List[str]], query_dt: Union[str, datetime]) -> Any:
    """
    获取指定时间的交易日（聚宽风格）。
    """
    _ensure_auth()
    resolved_dt = _resolve_context_dt(query_dt, default_to_context=False)
    resolved_dt = _ensure_not_future_dt(resolved_dt, "get_trade_day.query_dt")
    try:
        return _get_default_provider().get_trade_day(security, resolved_dt or query_dt)
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取交易日失败: {e}")
        return None


def get_index_weights(index_id: str, date: Optional[Union[str, datetime]] = None) -> Any:
    """
    获取指数权重（聚宽风格）。
    """
    _ensure_auth()
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_index_weights.date")
    _ensure_history_view("get_index_weights", resolved_date)
    try:
        return _get_default_provider().get_index_weights(index_id, date=resolved_date)
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取指数权重失败: {e}")
        return pd.DataFrame()


def get_industry_stocks(
    industry_code: str, date: Optional[Union[str, datetime]] = None
) -> List[str]:
    """
    获取行业成分股（聚宽风格）。
    """
    _ensure_auth()
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_industry_stocks.date")
    _ensure_history_view("get_industry_stocks", resolved_date)
    try:
        return _get_default_provider().get_industry_stocks(industry_code, date=resolved_date)
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取行业成分股失败: {e}")
        return []


def get_industry(
    security: Union[str, List[str]], date: Optional[Union[str, datetime]] = None
) -> Any:
    """
    获取标的行业信息（聚宽风格）。
    """
    _ensure_auth()
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_industry.date")
    _ensure_history_view("get_industry", resolved_date)
    try:
        return _get_default_provider().get_industry(security, date=resolved_date)
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取行业信息失败: {e}")
        return {}


def get_concept_stocks(concept_code: str, date: Optional[Union[str, datetime]] = None) -> List[str]:
    """
    获取概念成分股（聚宽风格）。
    """
    _ensure_auth()
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_concept_stocks.date")
    _ensure_history_view("get_concept_stocks", resolved_date)
    try:
        return _get_default_provider().get_concept_stocks(concept_code, date=resolved_date)
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取概念成分股失败: {e}")
        return []


def get_concept(
    security: Union[str, List[str]], date: Optional[Union[str, datetime]] = None
) -> Any:
    """
    获取标的概念信息（聚宽风格）。
    """
    _ensure_auth()
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_concept.date")
    _ensure_history_view("get_concept", resolved_date)
    try:
        return _get_default_provider().get_concept(security, date=resolved_date)
    except Exception as e:
        _raise_if_not_implemented(e)
        _raise_permission_error(e, "get_concept")
        log.error(f"获取概念信息失败: {e}")
        return {}


def get_fund_info(security: str, date: Optional[Union[str, datetime]] = None) -> Any:
    """
    获取基金信息（聚宽风格）。
    """
    _ensure_auth()
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_fund_info.date")
    try:
        return _get_default_provider().get_fund_info(security, date=resolved_date)
    except Exception as e:
        _raise_if_not_implemented(e)
        _raise_permission_error(e, "get_fund_info")
        log.error(f"获取基金信息失败: {e}")
        return {}


def get_margincash_stocks(date: Optional[Union[str, datetime]] = None) -> Any:
    """
    获取融资标的列表（聚宽风格）。
    """
    _ensure_auth()
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_margincash_stocks.date")
    _ensure_history_view("get_margincash_stocks", resolved_date)
    try:
        return _get_default_provider().get_margincash_stocks(resolved_date)
    except Exception as e:
        _raise_if_not_implemented(e)
        _raise_permission_error(e, "get_margincash_stocks")
        log.error(f"获取融资标的失败: {e}")
        return []


def get_marginsec_stocks(date: Optional[Union[str, datetime]] = None) -> Any:
    """
    获取融券标的列表（聚宽风格）。
    """
    _ensure_auth()
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_marginsec_stocks.date")
    _ensure_history_view("get_marginsec_stocks", resolved_date)
    try:
        return _get_default_provider().get_marginsec_stocks(resolved_date)
    except Exception as e:
        _raise_if_not_implemented(e)
        _raise_permission_error(e, "get_marginsec_stocks")
        log.error(f"获取融券标的失败: {e}")
        return []


def get_dominant_future(underlying_symbol: str, date: Optional[Union[str, datetime]] = None) -> Any:
    """
    获取主力期货合约（聚宽风格）。
    """
    _ensure_auth()
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_dominant_future.date")
    try:
        return _get_default_provider().get_dominant_future(underlying_symbol, resolved_date)
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取主力合约失败: {e}")
        return None


def get_future_contracts(
    underlying_symbol: str, date: Optional[Union[str, datetime]] = None
) -> Any:
    """
    获取期货合约列表（聚宽风格）。
    """
    _ensure_auth()
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_future_contracts.date")
    try:
        return _get_default_provider().get_future_contracts(underlying_symbol, resolved_date)
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取期货合约失败: {e}")
        return []


def get_futures_info(
    security_list: Union[str, List[str]],
    date: Optional[Union[str, datetime]] = None,
    fields: Optional[List[str]] = None,
) -> Dict[str, Dict[str, Any]]:
    """
    获取期货合约规格信息（合约乘数、最小变动价位、交易时段）。

    Args:
        security_list: 合约代码或代码列表
        date: 查询日期，缺省取回测当前日
        fields: 字段白名单，缺省为 contract_multiplier/tick_size/trade_time

    Returns:
        Dict[str, Dict[str, Any]]: 合约代码到规格字段的映射
    """
    _ensure_auth()
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_futures_info.date")
    try:
        result = _get_default_provider().get_futures_info(security_list, resolved_date, fields)
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取期货合约规格失败: {e}")
        return {}
    return result if isinstance(result, dict) else {}


def get_billboard_list(
    stock_list: Optional[List[str]] = None,
    start_date: Optional[Union[str, datetime]] = None,
    end_date: Optional[Union[str, datetime]] = None,
    count: Optional[int] = None,
) -> Any:
    """
    获取龙虎榜数据（聚宽风格）。
    """
    _ensure_auth()
    if end_date is None and _current_context:
        end_date = _current_context.current_dt.date() - timedelta(days=1)
    resolved_start = _resolve_context_date(start_date, default_to_context=False)
    resolved_end = _resolve_context_date(end_date, default_to_context=True)
    resolved_end = _ensure_not_future_date(resolved_end, "get_billboard_list.end_date")
    if _should_avoid_future() and resolved_end and _current_context:
        if (
            resolved_end == _current_context.current_dt.date()
            and _current_context.current_dt.time() < Time(15, 0)
        ):
            raise FutureDataError("avoid_future_data=True时，回测中get_billboard_list只能在收盘后获取当日数据")
    try:
        return _get_default_provider().get_billboard_list(
            stock_list=stock_list,
            start_date=resolved_start,
            end_date=resolved_end,
            count=count,
        )
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取龙虎榜数据失败: {e}")
        return pd.DataFrame()


def get_locked_shares(
    stock_list: List[str],
    start_date: Optional[Union[str, datetime]] = None,
    end_date: Optional[Union[str, datetime]] = None,
    forward_count: Optional[int] = None,
) -> Any:
    """
    获取限售股数据（聚宽风格）。
    """
    _ensure_auth()
    resolved_start = _resolve_context_date(start_date, default_to_context=False)
    resolved_end = _resolve_context_date(end_date, default_to_context=True)
    if resolved_start is None and resolved_end is not None:
        resolved_start = resolved_end
    resolved_end = _ensure_not_future_date(resolved_end, "get_locked_shares.end_date")
    try:
        return _get_default_provider().get_locked_shares(
            stock_list=stock_list,
            start_date=resolved_start,
            end_date=resolved_end,
            forward_count=forward_count,
        )
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取限售股数据失败: {e}")
        return pd.DataFrame()


def _should_use_live_current() -> bool:
    """判断是否使用 LiveCurrentData：只要是实盘则启用。"""
    try:
        from ..core.globals import g  # type: ignore

        return bool(getattr(g, "live_trade", False))
    except Exception:
        return False


def get_current_data() -> Any:
    """
    获取当前行情数据容器（避免未来函数）

    返回一个CurrentData对象，支持延迟加载。
    当访问 current_data[security] 时才真正获取该标的的数据。

    Returns:
        CurrentData对象，支持字典式访问

    Examples:
        >>> current_data = get_current_data()
        >>> price = current_data['000001.XSHE'].last_price
        >>> if '000001.XSHE' in current_data:
        >>>     print(current_data['000001.XSHE'].paused)
    """
    if not _current_context:
        # 返回一个空的CurrentData对象
        class EmptyCurrentData:
            def __getitem__(self, key):
                return SecurityUnitData(security=key, last_price=0.0)

            def __contains__(self, key):
                return False

            def keys(self):
                return []

        return EmptyCurrentData()

    if _is_tick_replay_backtest():
        from ..core.runtime import get_current_engine

        return TickReplayCurrentData(_current_context, get_current_engine())

    return (
        LiveCurrentData(_current_context)
        if _should_use_live_current()
        else BacktestCurrentData(_current_context)
    )


def get_trade_days(
    start_date: Optional[Union[str, datetime]] = None,
    end_date: Optional[Union[str, datetime]] = None,
    count: Optional[int] = None,
) -> List[datetime]:
    """
    获取交易日列表（避免未来函数）

    Args:
        start_date: 开始日期
        end_date: 结束日期（会自动限制在当前回测时间之前）
        count: 获取数量

    Returns:
        交易日列表
    """
    if _current_context:
        max_dt = _current_context.current_dt
        resolved_end = _resolve_context_dt(end_date, default_to_context=True)
        if resolved_end is not None:
            if _should_avoid_future():
                if resolved_end > max_dt:
                    raise FutureDataError(
                        f"avoid_future_data=True时，get_trade_days的end_date({resolved_end})不能大于当前时间({max_dt})"
                    )
        end_date = resolved_end
    if start_date is None and count is None:
        if end_date is None:
            end_date = Date.today()
        count = 1

    try:
        trade_days = _get_default_provider().get_trade_days(
            start_date=start_date, end_date=end_date, count=count
        )
        return [pd.to_datetime(d) for d in trade_days]
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取交易日失败: {e}")
        return []


def get_all_securities(
    types: Union[str, List[str]] = "stock", date: Optional[Union[str, datetime]] = None
) -> pd.DataFrame:
    """
    获取所有标的信息

    Args:
        types: 标的类型 ('stock', 'fund', 'index', 'futures', 'etf', 'lof', 'fja', 'fjb')
        date: 日期（会自动限制在当前回测时间之前）

    Returns:
        DataFrame
    """
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_all_securities.date")
    _ensure_history_view("get_all_securities", resolved_date)

    try:
        return _get_default_provider().get_all_securities(types=types, date=resolved_date)
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取标的信息失败: {e}")
        return pd.DataFrame()


def get_index_stocks(index_symbol: str, date: Optional[Union[str, datetime]] = None) -> List[str]:
    """
    获取指数成分股

    Args:
        index_symbol: 指数代码
        date: 日期（会自动限制在当前回测时间之前）

    Returns:
        成分股代码列表
    """
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_index_stocks.date")
    _ensure_history_view("get_index_stocks", resolved_date)

    candidates = _candidate_security_keys(index_symbol)
    try:
        for idx, candidate in enumerate(candidates):
            try:
                result = _get_default_provider().get_index_stocks(candidate, date=resolved_date)
                if idx > 0:
                    log.debug(f"指数代码兼容成功: {index_symbol} -> {candidate}")
                return result
            except Exception as inner_exc:
                if idx >= len(candidates) - 1 or not _is_security_lookup_error(inner_exc):
                    raise
    except Exception as e:
        _raise_if_not_implemented(e)
        log.error(f"获取指数成分股失败: {e}")
        return []


def get_tick_decimals(security: str) -> int:
    """获取标的的价格精度（小数位数）。

    根据 security_overrides.json 的配置确定：
    - stock: 2位小数（0.01步长）
    - fund/money_market_fund: 3位小数（0.001步长）

    Args:
        security: 证券代码，如 '512100.XSHG'

    Returns:
        int: 价格精度，2 或 3
    """
    info = get_security_info(security)
    category = str(info.get("category") or "").lower()
    if category in ("fund", "money_market_fund"):
        return 3
    return 2


__all__ = [
    "get_price",
    "history",
    "attribute_history",
    "get_bars",
    "get_ticks",
    "get_current_tick",
    "get_current_data",
    "get_trade_days",
    "get_trade_day",
    "get_all_securities",
    "get_security_info",
    "get_fund_info",
    "get_index_stocks",
    "get_index_weights",
    "get_industry_stocks",
    "get_industry",
    "get_concept_stocks",
    "get_concept",
    "get_margincash_stocks",
    "get_marginsec_stocks",
    "get_dominant_future",
    "get_future_contracts",
    "get_billboard_list",
    "get_locked_shares",
    "get_extras",
    "get_fundamentals",
    "get_fundamentals_continuously",
    "get_split_dividend",
    "set_current_context",
    "set_data_provider",
    "get_data_provider",
    "set_security_overrides",
    "reset_security_overrides",
    "set_security_tplus_resolver",
    "get_tick_decimals",
]


# =========================
# 分红/拆分数据获取（统一结构）
# =========================
def _to_date(d: Optional[Union[str, datetime, Date]]) -> Optional[Date]:
    if d is None:
        return None
    if isinstance(d, Date) and not isinstance(d, datetime):
        return d
    try:
        return pd.to_datetime(d).date()
    except Exception:
        return None


def _infer_security_type(security: str, ref_date: Optional[Date]) -> str:
    """
    通过 get_all_securities 推断标的类型。
    返回值之一：'stock', 'etf', 'lof', 'fund', 'fja', 'fjb'
    未识别则默认 'stock'。
    """
    try:
        check_date = ref_date or (_current_context.current_dt.date() if _current_context else None)
        for t in ["stock", "etf", "lof", "fund", "fja", "fjb"]:
            df = _get_default_provider().get_all_securities(types=t, date=check_date)
            if not df.empty and security in df.index:
                return t
    except Exception:
        pass
    return "stock"


def _parse_dividend_note(note: str) -> Dict[str, Any]:
    """
    解析股票分红文字说明，提取每10股的送股、转增、派现（税前）数值。
    返回字典：{'per_base': 10, 'stock_paid': float, 'into_shares': float, 'bonus_pre_tax': float}
    若出现“每股”则按每股计，per_base=1。
    该解析为启发式，尽量覆盖常见格式：
    - “每10股派X元(含税)” / “10派X元” / “派X元(每10股)”
    - “每10股送X股” / “10送X股”
    - “每10股转增X股” / “10转X股” / “转增X股(每10股)”
    """
    result = {"per_base": 10, "stock_paid": 0.0, "into_shares": 0.0, "bonus_pre_tax": 0.0}
    if not note:
        return result
    s = note.replace("（", "(").replace("）", ")").replace("，", ",").replace("。", ".")
    s = re.sub(r"\s+", "", s)

    # 基数：每股 或 每10股
    if "每股" in s:
        result["per_base"] = 1
    elif "每10股" in s or re.search(r"(^|[^\d])10(送|转|派)", s):
        result["per_base"] = 10

    # 派现（税前）
    m = re.search(r"(每10股|10派|派)(?P<val>\d+(?:\.\d+)?)(元|现金)?", s)
    if not m and "每股" in s:
        m = re.search(r"每股派(?P<val>\d+(?:\.\d+)?)(元|现金)?", s)
        if m:
            # 每股派 -> 每10股派
            result["bonus_pre_tax"] = float(m.group("val")) * 10
    elif m:
        result["bonus_pre_tax"] = float(m.group("val"))

    # 送股
    m = re.search(r"(每10股|10送|送)(?P<val>\d+(?:\.\d+)?)(股)?", s)
    if not m and "每股" in s:
        m = re.search(r"每股送(?P<val>\d+(?:\.\d+)?)(股)?", s)
        if m:
            result["stock_paid"] = float(m.group("val")) * 10
    elif m:
        result["stock_paid"] = float(m.group("val"))

    # 转增
    m = re.search(r"(每10股|10转|转增|转)(?P<val>\d+(?:\.\d+)?)(股)?", s)
    if not m and "每股" in s:
        m = re.search(r"每股转增(?P<val>\d+(?:\.\d+)?)(股)?", s)
        if m:
            result["into_shares"] = float(m.group("val")) * 10
    elif m:
        result["into_shares"] = float(m.group("val"))

    return result


def get_split_dividend(
    security: str,
    start_date: Optional[Union[str, datetime, Date]] = None,
    end_date: Optional[Union[str, datetime, Date]] = None,
) -> List[Dict[str, Any]]:
    """
    获取指定标的在区间内的分红/拆分事件（统一结构）。

    返回的每个事件为字典：
    - 'security': 代码
    - 'date': 日期（ex_date 或 day）
    - 'security_type': 'stock'/'etf'/'lof'/'fund'/'fja'/'fjb'
    - 'scale_factor': float，拆分/送转后持仓系数；无则为1.0
    - 'bonus_pre_tax': float，每10股（或每份）派现金额（税前）
    - 'per_base': int，基数（股票通常为10，货币基金为1）
    """
    # 统一日期
    sd = _to_date(start_date)
    ed = _to_date(end_date)
    if _current_context:
        cd = _current_context.current_dt.date()
        if ed is None or ed > cd:
            ed = cd
        if sd is None:
            sd = ed
    elif sd is None or ed is None:
        raise UserError("get_split_dividend 需要提供开始/结束日期，或在回测上下文中调用")

    # 直接通过当前数据提供者获取标准化事件
    try:
        return _call_provider_get_split_dividend_with_security_fallback(
            security,
            start_date=sd,
            end_date=ed,
        )
    except Exception as e:
        _raise_if_not_implemented(e)
        log.debug(f"获取分红数据失败[{security}]: {e}")
        return []


def _clamp_backtest_date(value: Optional[Date]) -> Optional[Date]:
    """在回测上下文中把日期上限钳位到当前回测日，防止未来数据泄露。

    Args:
        value: 已解析的目标日期。

    Returns:
        Optional[Date]: 回测模式下不晚于当前回测日的日期；非回测模式原样返回。
    """
    if value is None or _current_context is None or _is_live_mode():
        return value
    current_date = _current_context.current_dt.date()
    return min(value, current_date)


def get_call_auction(
    security: Union[str, List[str]],
    start_date: Optional[Union[str, datetime, Date]] = None,
    end_date: Optional[Union[str, datetime, Date]] = None,
    fields: Optional[List[str]] = None,
) -> pd.DataFrame:
    """获取早盘集合竞价数据，带回测上下文防未来日期保护。

    Args:
        security: 单只或多只证券代码。
        start_date: 可选开始日期。
        end_date: 可选结束日期，回测中缺省取当前回测日并受防未来保护。
        fields: 可选返回字段列表。

    Returns:
        pd.DataFrame: 集合竞价数据表。
    """
    _ensure_auth()
    resolved_start = _resolve_context_date(start_date, default_to_context=False)
    resolved_end = _resolve_context_date(end_date, default_to_context=True)
    resolved_end = _ensure_not_future_date(resolved_end, "get_call_auction.end_date")
    resolved_end = _clamp_backtest_date(resolved_end)
    if resolved_start is not None:
        resolved_start = _ensure_not_future_date(resolved_start, "get_call_auction.start_date")
        resolved_start = _clamp_backtest_date(resolved_start)
    is_equity_bt = _is_equity_strategy_backtest_context(security)
    cur_dt = _current_context.current_dt if is_equity_bt else None
    need_time_filter = bool(
        is_equity_bt
        and cur_dt is not None
        and (resolved_end is None or resolved_end >= cur_dt.date())
    )
    # 回测涉及当日时，若调用方通过 fields 省略了日期/时间列，先拉全列按可见时点过滤后再裁剪 fields，防止绕过
    req_fields_list = list(fields) if fields is not None else None
    query_fields = req_fields_list
    if need_time_filter and req_fields_list is not None:
        has_time_col = any(c in req_fields_list for c in ("trade_time", "time", "datetime"))
        has_date_col = "trade_date" in req_fields_list
        if not (has_time_col and has_date_col):
            query_fields = None
    try:
        frame = _get_default_provider().get_call_auction(
            security=security,
            start_date=resolved_start,
            end_date=resolved_end,
            fields=query_fields,
        )
        if need_time_filter and isinstance(frame, pd.DataFrame):
            before_close_exec = bool(getattr(_current_context, "_before_close_execution", False))
            frame = _filter_backtest_call_auction_frame(
                frame,
                cur_dt,
                before_close_exec=before_close_exec,
            )
            if req_fields_list is not None and query_fields is None:
                if frame.empty:
                    frame = pd.DataFrame(columns=req_fields_list)
                else:
                    missing = [c for c in req_fields_list if c not in frame.columns]
                    if missing:
                        # 保留底层严格字段缺失语义，不悄悄吞掉非法字段名
                        _get_default_provider().get_call_auction(
                            security=security,
                            start_date=resolved_start,
                            end_date=resolved_end,
                            fields=req_fields_list,
                        )
                    frame = frame[req_fields_list].copy()
        return frame
    except Exception as exc:
        _raise_if_not_implemented(exc)
        log.error(f"获取集合竞价数据失败: {exc}")
        return pd.DataFrame()


def get_valuation(
    security_list: Union[str, List[str]],
    date: Optional[Union[str, datetime, Date]] = None,
    start_date: Optional[Union[str, datetime, Date]] = None,
    end_date: Optional[Union[str, datetime, Date]] = None,
    fields: Optional[List[str]] = None,
) -> pd.DataFrame:
    """获取日频估值数据，带回测上下文防未来日期保护。

    Args:
        security_list: 单只或多只证券代码。
        date: 可选单日查询日期。
        start_date: 可选区间开始日期。
        end_date: 可选区间结束日期。
        fields: 可选估值字段列表。

    Returns:
        pd.DataFrame: 估值数据表。
    """
    _ensure_auth()
    if date is not None and (start_date is not None or end_date is not None):
        raise UserError("get_valuation 不能同时指定 date 与 start_date/end_date")
    if date is None and start_date is None and end_date is None:
        resolved_date = _resolve_context_date(None, default_to_context=True)
        resolved_date = _clamp_backtest_date(resolved_date)
        resolved_start = None
        resolved_end = None
    elif date is not None:
        resolved_date = _resolve_context_date(date, default_to_context=False)
        resolved_date = _ensure_not_future_date(resolved_date, "get_valuation.date")
        resolved_date = _clamp_backtest_date(resolved_date)
        resolved_start = None
        resolved_end = None
    else:
        resolved_date = None
        resolved_start = _resolve_context_date(start_date, default_to_context=False)
        resolved_end = _resolve_context_date(end_date, default_to_context=True)
        resolved_end = _ensure_not_future_date(resolved_end, "get_valuation.end_date")
        resolved_end = _clamp_backtest_date(resolved_end)
        if resolved_start is not None:
            resolved_start = _ensure_not_future_date(resolved_start, "get_valuation.start_date")
            resolved_start = _clamp_backtest_date(resolved_start)
    try:
        return _get_default_provider().get_valuation(
            security_list=security_list,
            date=resolved_date,
            start_date=resolved_start,
            end_date=resolved_end,
            fields=fields,
        )
    except Exception as exc:
        _raise_if_not_implemented(exc)
        log.error(f"获取估值数据失败: {exc}")
        return pd.DataFrame()


def get_fundamentals_pit(
    security_list: Union[str, List[str]],
    as_of: Optional[Union[str, datetime, Date]] = None,
    fields: Optional[List[str]] = None,
    latest_only: bool = True,
) -> pd.DataFrame:
    """获取 Point-in-Time 财务数据，自动绑定回测当前日作为 as_of 上界。

    Args:
        security_list: 单只或多只证券代码。
        as_of: 可选观察截点日期；回测中缺省取当前回测日且不得晚于当前回测日。
        fields: 可选财务字段列表。
        latest_only: True 时每只标的仅保留最新一条已公告财报。

    Returns:
        pd.DataFrame: PIT 财务数据表。
    """
    _ensure_auth()
    resolved_as_of = _resolve_context_date(as_of, default_to_context=True)
    resolved_as_of = _ensure_not_future_date(resolved_as_of, "get_fundamentals_pit.as_of")
    resolved_as_of = _clamp_backtest_date(resolved_as_of)
    try:
        return _get_default_provider().get_fundamentals_pit(
            security_list=security_list,
            as_of=resolved_as_of,
            fields=fields,
            latest_only=latest_only,
        )
    except Exception as exc:
        _raise_if_not_implemented(exc)
        log.error(f"获取 PIT 财务数据失败: {exc}")
        return pd.DataFrame()


def get_industry_history(
    security_list: Union[str, List[str]],
    date: Optional[Union[str, datetime, Date]] = None,
    scheme: str = "sw_l1",
) -> pd.DataFrame:
    """获取历史时点行业分类映射，自动绑定回测当前日防未来泄露。

    Args:
        security_list: 单只或多只证券代码。
        date: 可选观察日期，回测中缺省取当前回测日且不得晚于当前回测日。
        scheme: 行业分类体系，默认 'sw_l1'。

    Returns:
        pd.DataFrame: 历史行业分类数据表。
    """
    _ensure_auth()
    resolved_date = _resolve_context_date(date, default_to_context=True)
    resolved_date = _ensure_not_future_date(resolved_date, "get_industry_history.date")
    resolved_date = _clamp_backtest_date(resolved_date)
    try:
        return _get_default_provider().get_industry_history(
            security_list=security_list,
            date=resolved_date,
            scheme=scheme,
        )
    except Exception as exc:
        _raise_if_not_implemented(exc)
        log.error(f"获取历史行业分类失败: {exc}")
        return pd.DataFrame()


def get_macro_series(
    series_ids: Union[str, List[str]],
    as_of: Optional[Union[str, datetime, Date]] = None,
    start_date: Optional[Union[str, datetime, Date]] = None,
    end_date: Optional[Union[str, datetime, Date]] = None,
) -> pd.DataFrame:
    """获取 Point-in-Time 宏观序列数据，自动绑定回测当前日作为 pub_date 上界。

    Args:
        series_ids: 单条或多条宏观序列 ID。
        as_of: 可选观察截点日期，回测中缺省取当前回测日且不得晚于当前回测日。
        start_date: 可选统计期起点（period_date 下界）。
        end_date: 可选统计期终点（period_date 上界）。

    Returns:
        pd.DataFrame: PIT 宏观序列数据表。
    """
    _ensure_auth()
    resolved_as_of = _resolve_context_date(as_of, default_to_context=True)
    resolved_as_of = _ensure_not_future_date(resolved_as_of, "get_macro_series.as_of")
    resolved_as_of = _clamp_backtest_date(resolved_as_of)
    resolved_start = _resolve_context_date(start_date, default_to_context=False)
    resolved_end = _resolve_context_date(end_date, default_to_context=False)
    if resolved_end is not None:
        resolved_end = _ensure_not_future_date(resolved_end, "get_macro_series.end_date")
        resolved_end = _clamp_backtest_date(resolved_end)
    try:
        return _get_default_provider().get_macro_series(
            series_ids=series_ids,
            as_of=resolved_as_of,
            start_date=resolved_start,
            end_date=resolved_end,
        )
    except Exception as exc:
        _raise_if_not_implemented(exc)
        log.error(f"获取宏观序列数据失败: {exc}")
        return pd.DataFrame()
