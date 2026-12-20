"""数据提供者基础接口与权益明细列约定。

作者：BruceLee
职责：定义各数据源对数据 API 提供的公共接口。
输入：证券、交易日期及查询参数。
输出：行情、证券元数据和权益事实的接口约定。
上下游：数据 API 经由这些接口调用具体数据提供者。
环境约定：本模块不初始化外部数据连接。
"""

from abc import ABC, abstractmethod
from decimal import Decimal
from typing import Union, List, Optional, Dict, Any
from datetime import datetime
import pandas as pd


CORPORATE_ACTION_COLUMNS = (
    "canonical_code",
    "action_date",
    "ex_date",
    "announcement_date",
    "record_date",
    "payment_date",
    "action_type",
    "bonus_pre_tax",
    "share_bonus_ratio",
    "share_transfer_ratio",
    "rights_issue_ratio",
    "rights_issue_price",
    "scale_factor",
    "source_name",
)


def _per_share_from_ten(value) -> float:
    """输入每十股派息或送转数量，按十进制换算后返回每股浮点值；非法数字抛 InvalidOperation。"""
    return float(Decimal(str(value)) / Decimal("10"))


class DataProvider(ABC):
    """
    抽象数据提供者接口。
    不同数据源（jqdatasdk、tushare、miniqmt等）实现该接口，
    以便在框架内可插拔切换数据来源。
    """
    name: str = "base"
    strict_query_errors: bool = False
    # 是否要求实时行情必须由 provider 提供（用于 live 模式防止回落到历史数据）
    requires_live_data: bool = False

    def auth(self, user: Optional[str] = None, pwd: Optional[str] = None, host: Optional[str] = None, port: Optional[int] = None) -> None:
        """执行数据源认证或初始化。可选。默认读取环境变量，也可传入账号参数。"""
        pass

    @abstractmethod
    def get_price(
        self,
        security: Union[str, List[str]],
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        frequency: str = 'daily',
        fields: Optional[List[str]] = None,
        skip_paused: bool = False,
        fq: str = 'pre',
        count: Optional[int] = None,
        panel: bool = True,
        fill_paused: bool = True,
        pre_factor_ref_date: Optional[Union[str, datetime]] = None,
        prefer_engine: bool = False,
        force_no_engine: bool = False,
    ) -> pd.DataFrame:
        pass


    @abstractmethod
    def get_trade_days(
        self,
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        count: Optional[int] = None
    ) -> List[datetime]:
        pass

    @abstractmethod
    def get_all_securities(
        self,
        types: Union[str, List[str]] = 'stock',
        date: Optional[Union[str, datetime]] = None
    ) -> pd.DataFrame:
        pass

    @abstractmethod
    def get_index_stocks(
        self,
        index_symbol: str,
        date: Optional[Union[str, datetime]] = None
    ) -> List[str]:
        pass

    @abstractmethod
    def get_split_dividend(
        self,
        security: str,
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None
    ) -> List[Dict[str, Any]]:
        pass

    def __getattr__(self, name: str):
        """
        当 provider 缺少某方法时，允许回退到同一 provider 的 SDK/客户端。
        """
        try:
            resolver = object.__getattribute__(self, "_sdk_fallback")
        except AttributeError:
            resolver = None
        if callable(resolver):
            return resolver(name)
        raise AttributeError(name)

    def get_security_info(
        self,
        security: str,
        date: Optional[Union[str, datetime]] = None,
    ) -> Dict[str, Any]:
        """
        返回指定标的的元信息，例如类型或子类型。
        默认返回空字典，可由具体数据提供者覆盖。
        """
        _ = date
        return {}

    def get_bars(
        self,
        security: Union[str, List[str]],
        count: int,
        unit: str = '1d',
        fields: Optional[List[str]] = None,
        include_now: bool = False,
        end_dt: Optional[Union[str, datetime]] = None,
        fq_ref_date: Union[int, datetime] = 1,
        df: bool = False,
    ) -> Any:
        """
        返回单标的或多标的的 K 线数据（可选实现）。
        默认抛出异常，具体数据源按需覆盖。
        """
        raise NotImplementedError("当前数据源未实现 get_bars")

    def get_ticks(
        self,
        security: str,
        end_dt: Union[str, datetime],
        start_dt: Optional[Union[str, datetime]] = None,
        count: Optional[int] = None,
        fields: Optional[List[str]] = None,
        skip: bool = False,
        df: bool = False,
    ) -> Any:
        """
        返回 tick 数据（可选实现）。
        默认抛出异常，具体数据源按需覆盖。
        """
        raise NotImplementedError("当前数据源未实现 get_ticks")

    def get_current_tick(
        self,
        security: str,
        dt: Optional[Union[str, datetime]] = None,
        df: bool = False,
    ) -> Optional[Any]:
        """
        返回指定时刻的最新 tick（可选实现）。
        默认抛出异常，具体数据源按需覆盖。
        """
        raise NotImplementedError("当前数据源未实现 get_current_tick")

    def get_extras(
        self,
        info: str,
        security_list: List[str],
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        df: bool = True,
        count: Optional[int] = None,
    ) -> Any:
        """
        返回扩展数据（可选实现）。
        默认抛出异常，具体数据源按需覆盖。
        """
        raise NotImplementedError("当前数据源未实现 get_extras")

    def get_fundamentals(
        self,
        query_object: Any,
        date: Optional[Union[str, datetime]] = None,
        statDate: Optional[str] = None,
    ) -> Any:
        """
        返回财务数据（可选实现）。
        默认抛出异常，具体数据源按需覆盖。
        """
        raise NotImplementedError("当前数据源未实现 get_fundamentals")

    def get_fundamentals_continuously(
        self,
        query_object: Any,
        end_date: Optional[Union[str, datetime]] = None,
        count: int = 1,
        panel: bool = True,
    ) -> Any:
        """
        返回连续财务数据（可选实现）。
        默认抛出异常，具体数据源按需覆盖。
        """
        raise NotImplementedError("当前数据源未实现 get_fundamentals_continuously")

    def get_index_weights(self, index_id: str, date: Optional[Union[str, datetime]] = None) -> Any:
        """返回指数权重（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_index_weights")

    def get_industry_stocks(self, industry_code: str, date: Optional[Union[str, datetime]] = None) -> List[str]:
        """返回行业成分股（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_industry_stocks")

    def get_industry(self, security: Union[str, List[str]], date: Optional[Union[str, datetime]] = None) -> Any:
        """返回标的行业信息（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_industry")

    def get_concept_stocks(self, concept_code: str, date: Optional[Union[str, datetime]] = None) -> List[str]:
        """返回概念成分股（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_concept_stocks")

    def get_concept(self, security: Union[str, List[str]], date: Optional[Union[str, datetime]] = None) -> Any:
        """返回标的概念信息（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_concept")

    def get_fund_info(self, security: str, date: Optional[Union[str, datetime]] = None) -> Any:
        """返回基金信息（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_fund_info")

    def get_margincash_stocks(self, date: Optional[Union[str, datetime]] = None) -> Any:
        """返回融资标的列表（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_margincash_stocks")

    def get_marginsec_stocks(self, date: Optional[Union[str, datetime]] = None) -> Any:
        """返回融券标的列表（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_marginsec_stocks")

    def get_dominant_future(self, underlying_symbol: str, date: Optional[Union[str, datetime]] = None) -> Any:
        """返回主力期货合约（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_dominant_future")

    def get_future_contracts(self, underlying_symbol: str, date: Optional[Union[str, datetime]] = None) -> Any:
        """返回期货合约列表（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_future_contracts")

    def get_futures_info(
        self,
        security_list: Union[str, List[str]],
        date: Optional[Union[str, datetime]] = None,
        fields: Optional[List[str]] = None,
    ) -> Any:
        """返回期货合约规格信息（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_futures_info")

    def get_billboard_list(
        self,
        stock_list: Optional[List[str]] = None,
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        count: Optional[int] = None,
    ) -> Any:
        """返回龙虎榜数据（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_billboard_list")

    def get_locked_shares(
        self,
        stock_list: List[str],
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        forward_count: Optional[int] = None,
    ) -> Any:
        """返回限售股数据（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_locked_shares")

    def get_trade_day(self, security: Union[str, List[str]], query_dt: Union[str, datetime]) -> Any:
        """返回指定时间的交易日（可选实现）。"""
        raise NotImplementedError("当前数据源未实现 get_trade_day")

    def get_call_auction(
        self,
        security: Union[str, List[str]],
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        fields: Optional[List[str]] = None,
    ) -> pd.DataFrame:
        """返回早盘集合竞价数据（可选实现）。

        Args:
            security: 单只或多只证券代码。
            start_date: 可选开始日期。
            end_date: 可选结束日期。
            fields: 可选字段白名单。

        Returns:
            pd.DataFrame: 集合竞价数据表。

        Raises:
            NotImplementedError: 数据源未实现时抛出。
        """
        raise NotImplementedError("当前数据源未实现 get_call_auction")

    def get_valuation(
        self,
        security_list: Union[str, List[str]],
        date: Optional[Union[str, datetime]] = None,
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        fields: Optional[List[str]] = None,
    ) -> pd.DataFrame:
        """返回日频估值数据（可选实现）。

        Args:
            security_list: 单只或多只证券代码。
            date: 可选单一查询日期。
            start_date: 可选区间开始日期。
            end_date: 可选区间结束日期。
            fields: 可选字段列表。

        Returns:
            pd.DataFrame: 估值数据表。

        Raises:
            NotImplementedError: 数据源未实现时抛出。
        """
        raise NotImplementedError("当前数据源未实现 get_valuation")

    def get_fundamentals_pit(
        self,
        security_list: Union[str, List[str]],
        as_of: Optional[Union[str, datetime]] = None,
        fields: Optional[List[str]] = None,
        latest_only: bool = True,
    ) -> pd.DataFrame:
        """返回 Point-in-Time 财务数据（可选实现）。

        Args:
            security_list: 单只或多只证券代码。
            as_of: 观察截点日期，仅返回 pub_date <= as_of 的记录。
            fields: 可选财务字段列表。
            latest_only: 是否每只标的仅保留最新一份已披露财报。

        Returns:
            pd.DataFrame: PIT 财务数据表。

        Raises:
            NotImplementedError: 数据源未实现时抛出。
        """
        raise NotImplementedError("当前数据源未实现 get_fundamentals_pit")

    def get_industry_history(
        self,
        security_list: Union[str, List[str]],
        date: Optional[Union[str, datetime]] = None,
        scheme: str = "sw_l1",
    ) -> pd.DataFrame:
        """返回历史时点行业分类映射（可选实现）。

        Args:
            security_list: 单只或多只证券代码。
            date: 观察日期，仅返回 effective_date <= date 的最新分类。
            scheme: 行业分类标准（如 'sw_l1'）。

        Returns:
            pd.DataFrame: 行业分类数据表。

        Raises:
            NotImplementedError: 数据源未实现时抛出。
        """
        raise NotImplementedError("当前数据源未实现 get_industry_history")

    def get_macro_series(
        self,
        series_ids: Union[str, List[str]],
        as_of: Optional[Union[str, datetime]] = None,
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
    ) -> pd.DataFrame:
        """返回 Point-in-Time 宏观序列数据（可选实现）。

        Args:
            series_ids: 单条或多条宏观序列 ID。
            as_of: 观察截点日期，仅返回 pub_date <= as_of 的数据。
            start_date: 可选统计期起点（period_date 下界）。
            end_date: 可选统计期终点（period_date 上界）。

        Returns:
            pd.DataFrame: 宏观序列数据表。

        Raises:
            NotImplementedError: 数据源未实现时抛出。
        """
        raise NotImplementedError("当前数据源未实现 get_macro_series")

    def subscribe_ticks(self, symbols: List[str]) -> None:
        """
        订阅指定标的 tick（可选实现）。默认不操作。
        """
        return None

    def subscribe_markets(self, markets: List[str]) -> None:
        """
        订阅市场级 tick（可选实现，如 ['SH','SZ']）。默认不操作。
        """
        return None

    def unsubscribe_ticks(self, symbols: Optional[List[str]] = None) -> None:
        """
        取消 tick 订阅（可选实现）。symbols 为 None 表示全部取消。默认不操作。
        """
        return None

    def unsubscribe_markets(self, markets: Optional[List[str]] = None) -> None:
        """
        取消市场级 tick 订阅（可选实现）。默认不操作。
        """
        return None
