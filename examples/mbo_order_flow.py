#!/usr/bin/env python3
"""Market-by-order (L3) order flow on MES: on_mbo events plus the depth book's queues.

Run: python examples/mbo_order_flow.py --date 2026-10-20

What it teaches (§3.1.1, §7.10, §7.16):
  - opting in to raw MBO events: ``enable_mbo`` + ``DepthPaperBroker`` in
    EngineConfig, then ``ctx.subscribe_mbo`` in ``on_start``. The MBO replay covers
    the contracts and window of the ``fut_trades`` request, so the strategy
    subscribes trades for the same symbol too;
  - handling every ``SigmaMboEvent`` action: ADD / MODIFY / REMOVE / CLEAR. REMOVE
    carries no price or size, so the strategy keeps ``order_key -> order`` to know
    what left the book;
  - timing from ``m.ts_event`` (ns), because MBO events do not advance ``ctx.now()``;
  - reading ``ctx.instrument(sym).orderBookDepth``: the top 10 L2 levels and each
    level's queue (``level.orders``, front first), and checking it before use;
  - keeping ``on_mbo`` cheap: a liquid contract sends hundreds of events a second.
    Per event the strategy does only dict updates. The book and the orders are
    read once per window.

Signal (a teaching toy, not an edge): in each 5-second window of event time, add up
the resting size that joined the bid minus the size that joined the ask (adds and
size increases count positive, cancels and size decreases negative). When bids build
much faster than asks, join the best bid with one lot. When the flow turns, exit.
Session-close flattening exits anything left.

``level.orders`` needs an engine built from Sigma alpha_release d865f772 (2026-12-04)
or later. On an older executor it raises AttributeError; price/size/count work on both.
"""
import argparse
from datetime import datetime

import hiveq.flow as hf
from hiveq.flow import BacktestConfig, EngineConfig, StrategyConfig
from hiveq.flow.config import AssetType
from hiveq.flow.logger import logger as _get_logger
from hiveq.flow.trading_types import OrderType

logger = _get_logger()

SYMBOL = "MES.c.0"
WINDOW_NS = 5 * 10**9         # evaluate the flow every 5 s of event (exchange) time
ENTRY_FLOW = 200.0            # net bid-minus-ask contracts added in a window to enter
EXIT_FLOW = -100.0            # ...and to exit once long
STALE_WINDOWS = 6             # cancel an unfilled join after 30 s


class MboOrderFlow:
    def __init__(self):
        self.orders = {}          # order_key -> (price, size, is_buy): resolves REMOVE
        self.flow = 0.0           # bid size added minus ask size added, this window
        self.window_end = None    # ns
        self.counts = {"ADD": 0, "MODIFY": 0, "REMOVE": 0, "CLEAR": 0}
        self.working = None       # order_id of the resting entry
        self.working_windows = 0

    def on_start(self, ctx, event):
        ctx.subscribe_trades([SYMBOL], asset_type=AssetType.FUTURES)   # drives the MBO replay
        ctx.subscribe_mbo([SYMBOL], asset_type=AssetType.FUTURES)
        logger.info(f"[START] subscribed trades + MBO for {SYMBOL}")

    def on_trade(self, ctx, event):
        pass                      # trades are needed for the replay window, not for the signal

    # -- one MBO event: book bookkeeping only ---------------------------------

    def on_mbo(self, ctx, event):
        m = event.data()          # SigmaMboEvent; m.symbol is the outright, e.g. "MESZ6"
        self.counts[m.action] += 1

        if m.action == "CLEAR":   # book reset: every resting order for the symbol is gone
            self.orders.clear()
            self.flow = 0.0
            return

        signed = 0.0
        old = self.orders.pop(m.order_key, None)
        if old is not None:       # MODIFY and REMOVE take the old order out first
            signed -= old[1] if old[2] else -old[1]
        if m.action in ("ADD", "MODIFY") and m.size > 0:
            self.orders[m.order_key] = (m.price, m.size, m.is_buy)
            signed += m.size if m.is_buy else -m.size
        self.flow += signed

        ts = m.ts_event           # ctx.now() does not move on MBO events
        if ts is None:
            return
        if self.window_end is None:
            self.window_end = ts + WINDOW_NS
        elif ts >= self.window_end:
            self.on_window(ctx, m.symbol)
            self.flow = 0.0
            self.window_end = ts + WINDOW_NS

    # -- once per window: read the book and decide ------------------------------

    def on_window(self, ctx, contract):
        inst = ctx.instrument(contract, AssetType.FUTURES)
        depth = inst.orderBookDepth if inst is not None else None
        if depth is None or not depth.isValid or not depth.bids or not depth.asks:
            return                # no depth snapshot yet

        if self.working is not None:
            self.working_windows += 1
            if self.working_windows >= STALE_WINDOWS:
                ctx.cancel_order(self.working)
                logger.info(f"[CANCEL] join {self.working} unfilled after "
                            f"{STALE_WINDOWS * WINDOW_NS // 10**9}s")
                self.working = None
            return

        if ctx.is_flat(contract) and self.flow >= ENTRY_FLOW:
            best = depth.bids[0]  # L2 level: price, size, count and its queue
            front = best.orders[0] if best.orders else None
            order = ctx.buy_order(contract, quantity=1.0, order_type=OrderType.LIMIT,
                                  limit_price=best.price, time_in_force="GTC")
            if order is not None:
                self.working, self.working_windows = order.order_id, 0
            front_txt = f", front {front.order_key} x{front.size:g}" if front else ""
            logger.info(f"[ENTRY] join bid {contract} @ {best.price} flow={self.flow:+.0f} "
                        f"queue ahead={best.size:g} in {best.count} orders{front_txt}")
        elif ctx.is_net_long(contract) and self.flow <= EXIT_FLOW:
            ctx.close_position(contract)
            logger.info(f"[EXIT] {contract} flow={self.flow:+.0f} "
                        f"bid {depth.bestBid} x{depth.bestBidSize:g} / "
                        f"ask {depth.bestAsk} x{depth.bestAskSize:g}")

    def on_order(self, ctx, event):
        order = event.data()
        if order.is_filled:
            if order.order_id == self.working:
                self.working = None
            logger.info(f"[FILL] {order.symbol} {order.side} {order.filled_qty:g} @ {order.avg_px}")

    def on_stop(self, ctx, event):
        logger.info(f"[STOP] MBO events {self.counts}, resting orders tracked {len(self.orders)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--date", default="2026-10-20", help="One trading day, YYYY-MM-DD")
    args = parser.parse_args()
    datetime.strptime(args.date, "%Y-%m-%d")
    run = hf.run_backtest(
        strategy_configs=[StrategyConfig(name="MboOrderFlow_MES", type="MboOrderFlow",
                                         symbols=[SYMBOL])],
        symbols=[SYMBOL],
        start_date=args.date,
        end_date=args.date,
        data_configs=[{"type": "hiveq_historical", "dataset": "HIVEQ_US_FUT",
                       "schema": ["fut_trades"]}],
        backtest_config=BacktestConfig(
            enable_auto_rollover=True, session_start="10:00", session_end="10:40",
            auto_flatten_at_close=True, futures_fee=0.50, initial_capital=1_000_000.0,
        ),
        engine_config=EngineConfig(timezone="America/New_York", params={
            "enable_mbo": True,                       # publish MBO -> on_mbo + orderBookDepth
            "exchange_sim_adapter": "DepthPaperBroker",
            "databento.dataset": "GLBX.MDP3",
            "latency_millis": 20,
        }),
        task_name=f"MBO order flow MES {args.date}",
    )
    print("Run ID:", run.run_id)
    run.wait(progress=False)
    print(run.report())


if __name__ == "__main__":
    main()
