"""
券商接口基类

定义券商必须实现的接口
"""

from abc import ABC, abstractmethod
from typing import Dict, List, Optional, Any
from datetime import datetime


class BrokerBase(ABC):
    """
    券商接口基类
    
    所有券商实现都必须继承此类并实现相关方法
    """
    
    def __init__(self, account_id: str, account_type: str = 'stock'):
        """
        初始化券商
        
        Args:
            account_id: 账户ID
            account_type: 账户类型（stock/futures）
        """
        self.account_id = account_id
        self.account_type = account_type
        self._connected = False
    
    @abstractmethod
    def connect(self) -> bool:
        """
        连接券商
        
        Returns:
            是否连接成功
        """
        pass
    
    @abstractmethod
    def disconnect(self) -> bool:
        """
        断开连接
        
        Returns:
            是否断开成功
        """
        pass
    
    @abstractmethod
    def get_account_info(self) -> Dict[str, Any]:
        """
        获取账户信息
        
        Returns:
            账户信息字典，包含：
            - total_value: 总资产
            - available_cash: 可用资金
            - positions: 持仓列表
        """
        pass

    def get_account_identity(self) -> Dict[str, Any]:
        """无输入，返回独立只读实体身份；默认待核对，不拿配置账号或余额查询推断。

        旧适配器无需实现新抽象方法；不连接服务、不下单、不读取资产，也不改变
        旧账户/委托接口。实现者必须使用真实账号查询并明确券商依据。
        """
        from .identity import identity_pending

        return identity_pending()

    def get_account_facts(self) -> Dict[str, Any]:
        """无输入，返回严格只读四类事实；默认明确不支持，不回退到可能吞异常的旧查询。

        实现必须区分实际空列表和SDK查询失败，遵循broker.facts的版本化合同。
        不连接服务、不修改现有查询或交易行为，也不发送订单或撤单。
        """
        raise NotImplementedError("当前券商尚未提供严格只读事实接口")
    
    @abstractmethod
    def get_positions(self) -> List[Dict[str, Any]]:
        """
        获取持仓
        
        Returns:
            持仓列表，每个持仓包含：
            - security: 证券代码
            - amount: 持仓数量
            - avg_cost: 平均成本
            - market_value: 市值
        """
        raise NotImplementedError
    
    @abstractmethod
    async def buy(
        self,
        security: str,
        amount: int,
        price: Optional[float] = None,
        wait_timeout: Optional[float] = None,
        remark: Optional[str] = None,
        *,
        market: bool = False,
        extra: Optional[Dict[str, Any]] = None,
    ) -> str:
        """
        买入
        
        Args:
            security: 证券代码
            amount: 买入数量
            price: 委托价格（None为市价；market=True 时亦视为市价，可用作保护价/参考价）
            wait_timeout: 本次下单等待超时（秒），None 表示使用默认配置
            remark: 订单备注（可选）
            market: 是否按市价委托（由券商映射到对应价格类型）
            extra: 订单扩展字段（可选），用于远程网关透传审计信息
            
        Returns:
            订单ID
        """
        raise NotImplementedError
    
    @abstractmethod
    async def sell(
        self,
        security: str,
        amount: int,
        price: Optional[float] = None,
        wait_timeout: Optional[float] = None,
        remark: Optional[str] = None,
        *,
        market: bool = False,
        extra: Optional[Dict[str, Any]] = None,
    ) -> str:
        """
        卖出
        
        Args:
            security: 证券代码
            amount: 卖出数量
            price: 委托价格（None为市价；market=True 时亦视为市价，可用作保护价/参考价）
            wait_timeout: 本次下单等待超时（秒），None 表示使用默认配置
            remark: 订单备注（可选）
            market: 是否按市价委托（由券商映射到对应价格类型）
            extra: 订单扩展字段（可选），用于远程网关透传审计信息
            
        Returns:
            订单ID
        """
        raise NotImplementedError
    
    @abstractmethod
    async def cancel_order(self, order_id: str) -> bool:
        """
        撤销订单
        
        Args:
            order_id: 订单ID
            
        Returns:
            是否撤销成功
        """
        raise NotImplementedError
    
    @abstractmethod
    async def get_order_status(self, order_id: str) -> Dict[str, Any]:
        """
        获取订单状态
        
        Args:
            order_id: 订单ID
            
        Returns:
            订单信息字典
        """
        raise NotImplementedError

    def get_orders(
        self,
        order_id: Optional[str] = None,
        security: Optional[str] = None,
        status: Optional[object] = None,
        from_broker: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        获取当日订单快照（可选过滤），默认空实现。

        Args:
            order_id: 订单ID
            security: 标的代码
            status: 订单状态（可为字符串或 OrderStatus）
            from_broker: 是否要求返回券商侧全量订单

        Returns:
            订单列表
        """
        return []

    def matches_recovered_order(
        self, request: Dict[str, Any], snapshot: Dict[str, Any]
    ) -> bool:
        """用原提交请求和唯一候选回报补充核对委托身份，默认沿用引擎的通用校验。

        适配器仅做本地只读比较，不发送请求。只有明确返回 True 才允许认领；
        返回 False 或抛出异常时保留待确认状态，不得据此重发。
        """
        return True

    def get_open_orders(self) -> List[Dict[str, Any]]:
        """
        获取当日未完成订单列表，默认空实现。
        """
        return []

    def get_trades(
        self,
        order_id: Optional[str] = None,
        security: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """
        获取当日成交记录，默认空实现。

        Args:
            order_id: 订单ID
            security: 标的代码

        Returns:
            成交列表
        """
        return []
    
    def is_connected(self) -> bool:
        """
        检查是否已连接
        
        Returns:
            是否已连接
        """
        return self._connected

    def preflight(self) -> None:
        """在策略初始化前执行无业务写入的本地前置检查。

        Returns:
            None。默认实现不做检查，保持既有券商兼容。

        Raises:
            RuntimeError: 子类可在平台、依赖或本地制品未就绪时抛出稳定错误。

        Side Effects:
            默认实现无副作用；子类不得在此连接柜台、启动监听、编译或发起交易。
        """

        return None
    
    def run_strategy(self, strategy_file: str, **kwargs):
        """
        运行策略
        
        Args:
            strategy_file: 策略文件路径
            **kwargs: 其他参数
        """
        raise NotImplementedError("run_strategy 方法尚未实现")

    def supports_orders_sync(self) -> bool:

        """是否支持订单同步钩子（默认否，可以由子类覆盖）



        引擎会在后台任务中调用 sync_orders。

        """

        return False



    def supports_account_sync(self) -> bool:

        """是否支持账户同步钩子（默认否，可以由子类覆盖）



        引擎会按配置定期调用 sync_account。

        """

        return False



    def sync_orders(self) -> None:

        """同步订单状态，子类可按需实现。



        推荐返回订单快照列表，格式：

        [{'order_id': str, 'status': 'filled', 'security': '000001.XSHE', ...}, ...]

        """

        return None



    def sync_account(self) -> None:

        """同步账户持仓与资金信息，子类可按需实现。



        推荐返回 dict：

        {

            'available_cash': float,

            'total_value': float,

            'positions': [

                {'security': str, 'amount': int, 'avg_cost': float, 'market_value': float}

            ]

        }

        """

        return None



    def before_open(self) -> None:

        """盘前生命周期钩子，默认空实现。"""

        return None

    def after_close(self) -> None:

        """盘后生命周期钩子，默认空实现。"""

        return None

    def heartbeat(self) -> None:

        """触发一次心跳检测，默认空实现。



        引擎会按照 HEARTBEAT 配置调用，子类可抛出异常提示重连。

        """

        return None



    def cleanup(self) -> None:

        """引擎退出前的清理钩子，默认尝试断开连接。

        """

        try:

            self.disconnect()

        except Exception:

            pass
