import os
from datetime import datetime, timezone

import pandas as pd
import plotly.graph_objects as go
import psycopg
from psycopg.rows import dict_row
import streamlit as st
from model_panel import render_model_panel


st.set_page_config(
    page_title="Market Replay Monitor",
    page_icon="📈",
    layout="wide",
)

st.title("Market Replay Monitor")
st.caption(
    "HISTORICAL REPLAY · Binance spot aggregate trades · "
    "January 1, 2024 · Repeated historical replay, not live market quotes."
)


def connect():
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
        row_factory=dict_row,
    )


def style_chart(fig, y_title):
    fig.update_layout(
        height=340,
        margin=dict(l=15, r=15, t=20, b=20),
        xaxis_title="Historical event time (UTC)",
        yaxis_title=y_title,
        legend=dict(orientation="h", y=1.12),
    )
    return fig


@st.fragment(run_every="3s")
def live_dashboard():
    try:
        with connect() as conn:
            # All queries in this refresh use one consistent DB snapshot.
            conn.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
            )

            runs = conn.execute("""
                SELECT run_id::text AS run_id,
                       MIN(replay_timestamp) AS started
                FROM market_trades
                GROUP BY run_id
                ORDER BY started DESC
            """).fetchall()

            if not runs:
                st.info("Waiting for the first events.")
                return

            labels = {
                row["run_id"]:
                f"{row['started'].strftime('%Y-%m-%d %H:%M UTC')} "
                f"· {row['run_id'][:8]}"
                for row in runs
            }

            left, right = st.columns([2, 1])
            with left:
                follow_latest = st.checkbox(
                    "Follow latest replay run",
                    value=True,
                    key="follow_latest",
                )
                if follow_latest:
                    run_id = runs[0]["run_id"]
                    st.caption(f"Current run: {labels[run_id]}")
                else:
                    run_id = st.selectbox(
                        "Replay run",
                        options=list(labels),
                        format_func=lambda value: labels[value],
                        key="selected_run",
                    )
            with right:
                symbol = st.selectbox(
                    "Trading pair",
                    ["BTCUSDT", "ETHUSDT"],
                    key="selected_symbol",
                )

            params = (run_id, symbol)

            summary = conn.execute("""
                SELECT COUNT(*) AS events,
                       COALESCE(SUM(quantity), 0) AS volume,
                       SUM(price * quantity) /
                           NULLIF(SUM(quantity), 0) AS vwap,
                       MAX(replay_timestamp) AS last_sent,
                       MAX(ingested_at) AS last_ingested
                FROM market_trades
                WHERE run_id = %s AND symbol = %s
            """, params).fetchone()

            raw = conn.execute("""
                SELECT source_timestamp, source_event_id,
                       price, quantity, taker_side
                FROM market_trades
                WHERE run_id = %s AND symbol = %s
                ORDER BY source_timestamp DESC, source_event_id DESC
                LIMIT 2000
            """, params).fetchall()

            minute_rows = conn.execute("""
                SELECT window_start, event_count, volume,
                       notional, buy_volume, vwap, updated_at
                FROM market_minute_stats
                WHERE run_id = %s AND symbol = %s
                ORDER BY window_start
            """, params).fetchall()

        if not raw:
            st.info("No events for this pair in the selected run yet.")
            return

        base_asset = symbol.removesuffix("USDT")
        latest_price = float(raw[0]["price"])
        age = max(
            0,
            (datetime.now(timezone.utc) - summary["last_sent"]).total_seconds(),
        )

        st.caption(
            f"Page refreshed: {datetime.now(timezone.utc):%H:%M:%S} UTC "
            f"· Latest stored event was sent {age:,.0f}s ago "
            "· Automatic refresh: every 3 seconds"
        )
        if age > 30:
            st.warning(
                "No recently sent events for this selection. "
                "The run may be paused, finished, catching up, "
                "or this pair may have no remaining records."
            )

        a, b, c, d = st.columns(4)
        a.metric("Aggregate trade events", f"{summary['events']:,}")
        b.metric(
            f"Traded volume ({base_asset})",
            f"{float(summary['volume']):,.4f}",
        )
        c.metric("Latest historical price (USDT)", f"{latest_price:,.2f}")
        d.metric(
            "Run VWAP (USDT)",
            f"{float(summary['vwap']):,.2f}",
        )

        prices = pd.DataFrame(raw).sort_values(
            ["source_timestamp", "source_event_id"]
        )
        prices["price"] = prices["price"].astype(float)

        st.subheader("Historical price and streaming minute VWAP")
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=prices["source_timestamp"],
            y=prices["price"],
            mode="lines",
            name="Price · latest 2,000 events",
            line=dict(color="#38bdf8", width=1.5),
        ))

        minutes = pd.DataFrame(minute_rows)
        if not minutes.empty:
            for column in ["volume", "notional", "buy_volume", "vwap"]:
                minutes[column] = minutes[column].astype(float)
            minutes["sell_volume"] = (
                minutes["volume"] - minutes["buy_volume"]
            )
            fig.add_trace(go.Scatter(
                x=minutes["window_start"],
                y=minutes["vwap"],
                mode="lines+markers",
                name="Stored minute VWAP",
                line=dict(color="#f59e0b", width=2),
            ))

        st.plotly_chart(
            style_chart(fig, "Price (USDT)"),
            use_container_width=True,
        )
        st.caption(
            "VWAP points are placed at the start of each historical minute. "
            "Windows update as events arrive; the latest window can be partial."
        )

        if minutes.empty:
            st.info("Waiting for the analytics consumer.")
            return

        left, right = st.columns(2)
        with left:
            st.subheader("Volume by historical minute")
            volume_fig = go.Figure(go.Bar(
                x=minutes["window_start"],
                y=minutes["volume"],
                name="Volume",
                marker_color="#38bdf8",
            ))
            st.plotly_chart(
                style_chart(volume_fig, f"Volume ({base_asset})"),
                use_container_width=True,
            )

        with right:
            st.subheader("Taker buy / sell volume")
            side_fig = go.Figure()
            for column, label, color in [
                ("buy_volume", "Taker buy", "#34d399"),
                ("sell_volume", "Taker sell", "#fb7185"),
            ]:
                side_fig.add_trace(go.Bar(
                    x=minutes["window_start"],
                    y=minutes[column],
                    name=label,
                    marker_color=color,
                ))
            side_fig.update_layout(barmode="stack")
            st.plotly_chart(
                style_chart(side_fig, f"Volume ({base_asset})"),
                use_container_width=True,
            )

        st.subheader("Stored streaming results")
        st.caption(
            f"Analytics covers {int(minutes['event_count'].sum()):,} events "
            f"for this selection. Latest result update: "
            f"{minutes['updated_at'].max():%Y-%m-%d %H:%M:%S} UTC. "
            "Storage and analytics consume independently, so counts may "
            "briefly differ while the stream runs."
        )
        st.dataframe(
            minutes[[
                "window_start", "event_count", "volume",
                "vwap", "buy_volume", "sell_volume",
            ]].sort_values("window_start", ascending=False),
            hide_index=True,
            use_container_width=True,
        )

        st.divider()
        render_model_panel(connect, run_id, symbol)

        with st.expander("How to interpret this dashboard"):
            st.write(
                "Each event is a historical aggregate trade record. "
                "The producer replays about five events per second, "
                "so historical time progresses at a different speed "
                "from wall-clock time. Volume and VWAP reflect only "
                "the replayed sample, not the entire market or day."
            )
            st.write(
                "The analytics consumer groups events by replay run, "
                "symbol and historical UTC minute. It stores volume, "
                "notional, event count and buy volume in PostgreSQL; "
                "VWAP is stored as notional divided by volume. "
                "Charts read these persisted results."
            )

    except psycopg.Error:
        st.error(
            "Database unavailable or tables are not ready. "
            "Check the database and consumer services."
        )


live_dashboard()
