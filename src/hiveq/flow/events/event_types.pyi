from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime as datetime
from hiveq.flow.config import EventType as EventType
from hiveq.flow.data.data_types import Bar as Bar, CustomData as CustomData, ImbalanceData as ImbalanceData, IndexPrice as IndexPrice, QuoteTick as QuoteTick, SnapData as SnapData, TimerEventData as TimerEventData, TradeTick as TradeTick
from hiveq.flow.oms.sigma.types import SigmaOrder as Order, SigmaPosition as Position
from hiveq.flow.oms.sigma.types.multileg import SigmaMultilegEvent as SigmaMultilegEvent
from hiveq.flow.oms.sigma.types.mbo_event import SigmaMboEvent as SigmaMboEvent
from hiveq.flow.utils.timezone_utils import get_configured_timezone as get_configured_timezone, nanos_to_local_datetime as nanos_to_local_datetime
from typing import Any

class Event(ABC):
    ts_event: float
    type: EventType
    @abstractmethod
    def data(self) -> Any: ...
    @property
    def time(self) -> datetime | None: ...
    @property
    def time_utc(self) -> datetime | None: ...

class CustomDataEvent(Event):
    custom_data: CustomData
    event_id: str = ...
    type: EventType = ...
    def data(self) -> CustomData: ...

class BarEvent(Event):
    bar: Bar
    type: EventType = ...
    def data(self) -> Bar: ...

class TradeEvent(Event):
    trade: TradeTick
    type: EventType = ...
    def data(self) -> TradeTick: ...

class QuoteEvent(Event):
    quote: QuoteTick
    type: EventType = ...
    def data(self) -> QuoteTick: ...

class SnapEvent(Event):
    snap: SnapData
    type: EventType = ...
    def data(self) -> SnapData: ...

class IndexPriceEvent(Event):
    index_price: IndexPrice
    type: EventType = ...
    def data(self) -> IndexPrice: ...

class Rollover:
    continuous_symbol: str
    prev_contract: str
    current_contract: str
    ts_event: int

class RolloverEvent(Event):
    rollover: Rollover
    type: EventType = ...
    def data(self) -> Rollover: ...

class StartEvent(Event):
    type: EventType = ...
    def data(self) -> None: ...

class StopEvent(Event):
    type: EventType = ...
    def data(self) -> None: ...

class OrderEvent(Event):
    order: Order
    type: EventType = ...
    def data(self) -> Order: ...

class PositionEvent(Event):
    position: Position
    type: EventType = ...
    def data(self) -> Position: ...

class TimerEvent(Event):
    timer_event_data: TimerEventData
    type: EventType = ...
    def data(self) -> TimerEventData: ...

class ExecutorEventData:
    executor_id: str
    state: str
    symbol: str
    ts_event: int

class ExecutorEvent(Event):
    executor_data: ExecutorEventData
    type: EventType = ...
    def data(self) -> ExecutorEventData: ...

class SecurityEventData:
    event_type: str
    symbol: str
    rollover_symbol: str
    ts_event: int

class SecurityEvent(Event):
    security_data: SecurityEventData
    type: EventType = ...
    def data(self) -> SecurityEventData: ...

class ImbalanceEvent(Event):
    imbalance: ImbalanceData
    type: EventType = ...
    def data(self) -> ImbalanceData: ...

class ParamChange:
    """One strategy parameter change."""
    name: str
    old_value: Any
    new_value: Any

class ParamChangeEvent(Event):
    """Delivered to ``on_param_change(ctx, event)`` when a parameter changes.

    Fires for ``deployment.set_params()``, the viewer, and the strategy's own
    ``ctx.strategy_config.params[name] = value``; not when the value written is
    the one already held. The parameter is already updated when the hook runs.
    A value that comes back from the engine can be a string -- cast it.
    """
    param_change: ParamChange
    type: EventType = ...
    def data(self) -> ParamChange: ...

class MultilegEvent(Event):
    """Delivered to ``on_multileg(ctx, event)`` for every transition of a
    package placed with ``ctx.place_multileg_order``. ``event.data()`` is a
    ``SigmaMultilegEvent``: ``event_type`` (NEW_REQUEST, ACCEPTED, LEG_FILL,
    PARTIALLY_FILLED, FILLED, REPLACE_REQUEST, REPLACED, REPLACE_REJECTED,
    CANCEL_REQUEST, CANCELLED, CANCEL_REJECTED, REJECTED), the package snapshot
    ``order``, and for LEG_FILL the leg fill (already in the leg's position).
    """
    multileg_event: SigmaMultilegEvent
    type: EventType = ...
    def data(self) -> SigmaMultilegEvent: ...

class MboEvent(Event):
    """Delivered to ``on_mbo(ctx, event)`` for each market-by-order book event
    on a symbol passed to ``ctx.subscribe_mbo``. ``event.data()`` is a
    ``SigmaMboEvent`` -- the feed's add / modify / remove / clear for one order,
    as published. Keeping a book from these events is up to the strategy.
    """
    mbo: SigmaMboEvent
    type: EventType = ...
    def data(self) -> SigmaMboEvent: ...
