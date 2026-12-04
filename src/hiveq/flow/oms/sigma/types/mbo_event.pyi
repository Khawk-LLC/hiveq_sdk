from datetime import datetime as datetime
from hiveq.flow.utils.timezone_utils import get_configured_timezone as get_configured_timezone, nanos_to_local_datetime as nanos_to_local_datetime

class SigmaMboEvent:
    """One market-by-order (MBO) book event, exactly as the feed published it:
    an add / modify / remove of a single resting order, or a clear of the whole
    book for the symbol (L3). The current book is
    ``ctx.instrument(...).orderBookDepth``: the top L2 levels, each with its
    queue (``level.orders``: the orders at that price, front first, under the
    same ``order_key``) -- so the event's ``order_key`` says which entry of
    which queue changed.

    A plain snapshot (a tuple: symbol, action, order_key, is_buy, price, size,
    ts_event) -- safe to keep after the callback.
    """
    def __init__(self, symbol: str, sigma_mbo) -> None: ...
    @property
    def symbol(self) -> str:
        """Contract the feed published the event for -- the RESOLVED outright
        contract (e.g. ``"ESZ5"``), never the continuous alias you subscribed with."""
        ...
    @property
    def action(self) -> str:
        """``"ADD"`` (new resting order), ``"MODIFY"`` (price and/or size changed;
        size 0 means it left the book), ``"REMOVE"`` (cancelled or traded away) or
        ``"CLEAR"`` (drop every order for ``symbol``; also sent first on a book reset)."""
        ...
    @property
    def order_key(self) -> str:
        """The feed's identity for the order. Empty for CLEAR."""
        ...
    @property
    def price(self) -> float:
        """Order price; for MODIFY the new price. Not set on REMOVE/CLEAR --
        look the order up by ``order_key``."""
        ...
    @property
    def size(self) -> float:
        """Resting size; for MODIFY the new size."""
        ...
    @property
    def is_buy(self) -> bool: ...
    @property
    def side(self) -> str:
        """``"BID"`` or ``"ASK"``."""
        ...
    @property
    def ts_event(self) -> int | None:
        """Event time in ns since the epoch: the exchange stamp in backtests; live,
        the exchange transaction time when the feed sends it, else the receive
        time. ``None`` only when nothing stamped the event."""
        ...
    @property
    def ts_init(self) -> int | None: ...
    @property
    def time(self) -> datetime | None: ...
    @property
    def time_utc(self) -> datetime | None: ...
