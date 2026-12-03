"""HIVEQ_US_EQ early_imbalance delivered as custom data (on_custom_data).

Early imbalance is consumed the same way in backtest and LiveSim: as custom data
under one logical source id, so strategy code is identical in both.

  backtest  {"type": "hiveq_historical", "id": SOURCE_ID,
             "dataset": "HIVEQ_US_EQ", "schema": ["early_imbalance"],
             "symbols": [...]}
  LiveSim   {"type": "hiveq", "id": SOURCE_ID,
             "topic_configs": [{"topic": "market_data.equity.early_imb",
                                "keys": [...]}]}

The live topic is keyed by symbol and carries the same columns as the table.
This case runs the backtest half and pins it to reference rows captured from
the live Kafka topic for the same day, so a drift between the two sources
(values, side encoding, or the UTC -> ET time label) fails here.
"""
from datetime import datetime
from pathlib import Path
import sys

sys.path[:0] = [str(Path(__file__).resolve().parent)]
from qa_common import completed_checkpoint, emit_checkpoint, finish
from qa_fixtures import profile, require

import hiveq.flow as hf
from hiveq.flow import StrategyConfig
from hiveq.flow.config import AssetType

NAME = "t89_early_imbalance_custom_data"
SOURCE_ID = "EarlyImbalance"
SYMBOLS = ["TEL", "GGB"]
PAYLOAD_COLUMNS = {"date", "time", "sym", "imbalance", "paired", "price", "side"}

# Live Kafka rows (market_data.equity.early_imb, 2026-11-30). Kafka labels time
# in UTC; on_custom_data must present it as ET (R5) with time_utc as published.
# Key: (sym, ET time) -> (UTC time, imbalance, paired, side).
LIVE_REFERENCE = {
    ("TEL", "2026-11-30 15:50:47.123"): ("2026-11-30 20:50:47.123", 446000, 1036000, 2),
    ("GGB", "2026-11-30 15:50:11.266"): ("2026-11-30 20:50:11.266", 515000, 53000, 2),
}
# Rows per symbol on the live topic that day, all inside 13:59-15:50 ET.
LIVE_ROW_COUNTS = {"TEL": 22, "GGB": 19}


def _ms(value):
    """'YYYY-MM-DD HH:MM:SS.mmm' for a datetime, tz dropped; None stays None."""
    if not isinstance(value, datetime):
        return None
    return value.replace(tzinfo=None).isoformat(sep=" ", timespec="milliseconds")


class SdkT89:
    def on_start(self, ctx, event):
        self.state = {"bars": 0, "rows": 0, "completed": 0, "per_symbol": {}, "bad_event_id": 0,
                      "bad_side": 0, "bad_number": 0, "missing_columns": [],
                      "tz_mismatch": 0, "outside_window": 0, "header": "",
                      "reference": {}, "samples": []}
        ctx.subscribe_bars(ctx.strategy_config.symbols, asset_type=AssetType.EQUITY, interval="1m")
        ctx.subscribe_data(SOURCE_ID)

    def on_bar(self, ctx, event):
        self.state["bars"] += 1

    def on_custom_data(self, ctx, event):
        data = event.data()
        st = self.state
        st["rows"] += 1
        if not st["header"]:
            st["header"] = str(data.header)
            columns = set(data.data.keys())
            st["missing_columns"] = sorted(PAYLOAD_COLUMNS - columns)
        if len(st["samples"]) < 3:
            st["samples"].append({"row": str(data.row), "time": str(data.time),
                                  "time_utc": str(data.time_utc)})
        if data.event_id != SOURCE_ID:
            st["bad_event_id"] += 1

        sym = str(data.column_data("sym", default=""))
        st["per_symbol"][sym] = st["per_symbol"].get(sym, 0) + 1

        side = str(data.column_data("side", default=""))
        if side not in ("1", "2"):
            st["bad_side"] += 1
        try:
            imbalance = int(float(data.column_data("imbalance")))
            paired = int(float(data.column_data("paired")))
            float(data.column_data("price"))
        except (TypeError, ValueError):
            st["bad_number"] += 1
            imbalance = paired = None

        et, utc = data.time, data.time_utc
        if isinstance(et, datetime) and isinstance(utc, datetime):
            offset = et.utcoffset()
            if offset is None or et.replace(tzinfo=None) - offset != utc.replace(tzinfo=None):
                st["tz_mismatch"] += 1
            if not ("13:59" <= et.strftime("%H:%M") <= "15:51"):
                st["outside_window"] += 1
        else:
            st["tz_mismatch"] += 1

        key = f"{sym}|{_ms(et)}"
        if (sym, _ms(et)) in LIVE_REFERENCE:
            st["reference"][key] = [_ms(utc), imbalance, paired, int(side) if side.isdigit() else side]
        # Last line: a callback that raised part-way never gets here, so the
        # per-row checks above cannot pass vacuously.
        st["completed"] += 1

    def on_stop(self, ctx, event):
        emit_checkpoint(ctx, NAME, self.state)


if __name__ == "__main__":
    fixture = require("early_imbalance", NAME)
    run = hf.run_backtest(
        strategy_configs=[StrategyConfig(name="SdkT89", type="SdkT89", symbols=SYMBOLS)],
        symbols=SYMBOLS,
        start_date=fixture.start_date,
        end_date=fixture.end_date,
        data_configs=[
            {"type": "hiveq_historical", "dataset": "HIVEQ_US_EQ", "schema": ["bars_1m"]},
            {
                "type": "hiveq_historical",
                "id": SOURCE_ID,
                "dataset": "HIVEQ_US_EQ",
                "schema": ["early_imbalance"],
                "symbols": SYMBOLS,
            },
        ],
    )
    state = completed_checkpoint(run, NAME)
    rows = state["rows"]
    reference_ok = all(
        state["reference"].get(f"{sym}|{et}") == [utc, imb, paired, side]
        for (sym, et), (utc, imb, paired, side) in LIVE_REFERENCE.items()
    )
    finish(NAME, {
        "timeline_bars_present": state["bars"] > 0,
        "custom_data_rows_present": rows > 0,
        "every_callback_completed": rows > 0 and state["completed"] == rows,
        "row_counts_match_live_topic": state["per_symbol"] == LIVE_ROW_COUNTS,
        "event_id_is_source_id": rows > 0 and state["bad_event_id"] == 0,
        "payload_columns_present": rows > 0 and not state["missing_columns"],
        "side_is_1_or_2": rows > 0 and state["bad_side"] == 0,
        "numeric_columns_parse": rows > 0 and state["bad_number"] == 0,
        "time_is_et_and_time_utc_consistent": rows > 0 and state["tz_mismatch"] == 0,
        "times_inside_pre_close_window": rows > 0 and state["outside_window"] == 0,
        "values_match_live_kafka_reference": reference_ok,
    }, extra=f"profile={profile()}, fixture={fixture}, {state}")
