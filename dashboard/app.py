"""
Stock dashboard: live prices and candlestick charts from the Gold tables.

Runs as the dashboard service in infra/docker-compose.yml:
    http://localhost:8501
"""

import os

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from deltalake import DeltaTable
from plotly.subplots import make_subplots

GOLD = os.environ.get("GOLD_PATH", "/data/gold")
MARKET_TZ = "Asia/Kolkata"
REFRESH_SECONDS = 15
STALE_AFTER = pd.Timedelta(minutes=3)

UP, DOWN, VOLUME = "#0aac23", "#dc3c3d", "#338ced"
INTERVALS = {"1 minute": "candles_1m", "Day": "candles_1d", "Week": "candles_1w"}
START_COLUMN = {
    "candles_1m": "candle_start", "candles_1d": "trade_date", "candles_1w": "week_start",
}


def load(table: str, filters=None) -> pd.DataFrame:
    """Read a Gold table; empty if Spark hasn't created it yet."""
    path = f"{GOLD}/{table}"
    if not DeltaTable.is_deltatable(path):
        return pd.DataFrame()
    return DeltaTable(path).to_pandas(filters=filters, engine="datafusion")


def short_name(ticker: str) -> str:
    return ticker.removesuffix(".NS").removesuffix(".BO")


def money(value: float, currency: str) -> str:
    symbol = {"INR": "₹", "USD": "$"}.get(currency, f"{currency} ")
    return f"{symbol}{value:,.2f}"


def show_status(last_quote: pd.Timestamp):
    """Say how fresh the prices are, and why they might not be moving."""
    now = pd.Timestamp.now(tz=MARKET_TZ)
    last = last_quote.tz_convert(MARKET_TZ)
    minutes = now.hour * 60 + now.minute
    market_open = now.weekday() < 5 and 9 * 60 + 15 <= minutes < 15 * 60 + 30

    st.caption(f"Last price received {last:%d %b %Y, %H:%M:%S} IST")
    if not market_open:
        st.info("The market is closed, so prices won't change.")
    elif now - last > STALE_AFTER:
        st.warning("No new prices for over 3 minutes. Check that the producer is running.")


def show_prices(latest: pd.DataFrame):
    for column, row in zip(st.columns(len(latest)), latest.itertuples()):
        column.metric(
            short_name(row.ticker),
            money(row.price, row.currency),
            f"{row.change:+,.2f} ({row.change_pct:+.2f}%)",
            border=True,
            help="Change since the previous close",
        )


def candle_chart(candles: pd.DataFrame, interval: str, view: str) -> go.Figure:
    """Candles with a separate volume panel underneath."""
    intraday = interval == "1 minute"
    if intraday:
        x = candles["start"]
    else:
        # Text labels avoid empty gaps for weekends and holidays
        x = candles["start"].dt.strftime("%d %b %Y")

    figure = make_subplots(
        rows=2, cols=1, shared_xaxes=True, row_heights=[0.75, 0.25], vertical_spacing=0.06,
        subplot_titles=("Price", "Volume"),
    )
    figure.add_trace(
        go.Candlestick(
            x=x, open=candles["open"], high=candles["high"],
            low=candles["low"], close=candles["close"], name="Price",
            # Rising candles are hollow, so colour isn't the only cue
            increasing=dict(line=dict(color=UP, width=1.5), fillcolor="rgba(0,0,0,0)"),
            decreasing=dict(line=dict(color=DOWN, width=1.5), fillcolor=DOWN),
        ),
        row=1, col=1,
    )
    figure.add_trace(
        go.Bar(x=x, y=candles["volume"], name="Volume", marker=dict(color=VOLUME, line_width=0)),
        row=2, col=1,
    )
    figure.update_layout(
        height=560, showlegend=False, hovermode="x unified", bargap=0.3,
        margin=dict(l=10, r=10, t=30, b=10),
        # Keep the zoom when prices refresh, but reset it for a different view
        uirevision=view,
    )
    figure.update_xaxes(rangeslider_visible=False, showgrid=False)
    figure.update_yaxes(tickformat=",.2f", row=1, col=1)
    figure.update_yaxes(rangemode="tozero", row=2, col=1)
    if intraday:
        # Leave some room, so the first few candles aren't drawn very wide
        pad = pd.Timedelta(minutes=1)
        end = max(x.max(), x.min() + pd.Timedelta(minutes=30))
        figure.update_xaxes(range=[x.min() - pad, end + pad], tickformat="%H:%M")
    else:
        figure.update_xaxes(type="category", range=[-0.5, max(len(x), 15) - 0.5], nticks=12)
    return figure


def show_chart(tickers: list[str]):
    left, middle, right = st.columns([2, 2, 1])
    ticker = left.selectbox("Stock", tickers, format_func=short_name, key="stock")
    interval = middle.segmented_control(
        "Candle size", list(INTERVALS), default="1 minute", required=True, key="interval"
    )

    table = INTERVALS[interval]
    candles = load(table, filters=[("ticker", "=", ticker)])
    if candles.empty:
        st.info("No candles yet. They appear once prices arrive during market hours.")
        return

    candles["start"] = pd.to_datetime(candles[START_COLUMN[table]])
    view = f"{ticker} {interval}"
    if interval == "1 minute":
        candles["start"] = candles["start"].dt.tz_convert(MARKET_TZ).dt.tz_localize(None)
        dates = sorted(candles["trade_date"].unique(), reverse=True)
        date = right.selectbox(
            "Date", dates, format_func=lambda d: f"{d:%d %b %Y}", key="date"
        )
        candles = candles[candles["trade_date"] == date]
        view += f" {date}"
    candles = candles.sort_values("start")

    st.plotly_chart(
        candle_chart(candles, interval, view), key="chart", config={"displaylogo": False}
    )
    note = "Hollow green candles closed higher than they opened; solid red ones closed lower."
    if interval == "1 minute":
        note += " Gaps are times when the producer wasn't running."
    st.caption(note)

    with st.expander("Show as a table"):
        columns = ["start", "open", "high", "low", "close", "volume"]
        columns += [c for c in ("quotes", "days") if c in candles]
        time_format = "HH:mm" if interval == "1 minute" else "DD MMM YYYY"
        st.dataframe(
            candles[columns].iloc[::-1],
            hide_index=True,
            column_config={
                "start": st.column_config.DatetimeColumn(
                    "Week starting" if interval == "Week" else "Time" if interval == "1 minute" else "Date",
                    format=time_format,
                ),
                **{c: st.column_config.NumberColumn(c.title(), format="%.2f")
                   for c in ("open", "high", "low", "close")},
                "volume": st.column_config.NumberColumn("Volume", format="localized"),
                "quotes": st.column_config.NumberColumn("Prices seen"),
                "days": st.column_config.NumberColumn("Days included"),
            },
        )


@st.fragment(run_every=REFRESH_SECONDS)
def dashboard():
    latest = load("latest_prices")
    if latest.empty:
        st.info("Waiting for the first prices. Start the producer, then allow about 90 seconds.")
        return
    latest = latest.sort_values("ticker")
    show_status(latest["pulled_at"].max())
    show_prices(latest)
    show_chart(latest["ticker"].tolist())


st.set_page_config(page_title="Stock prices", page_icon="📈", layout="wide")
st.title("Stock prices")
dashboard()
