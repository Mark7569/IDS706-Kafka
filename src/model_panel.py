import pandas as pd
import plotly.graph_objects as go
import streamlit as st


def render_model_panel(connect, run_id, symbol):
    st.subheader("Sequential model: online return anomalies")

    with connect() as conn:
        conn.execute(
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
        )
        exists = conn.execute(
            "SELECT to_regclass('public.market_anomaly_scores') AS name"
        ).fetchone()
        if exists["name"] is None:
            st.info("Waiting for the sequence model tables.")
            return

        params = (run_id, symbol)
        summary = conn.execute("""
            SELECT
                COUNT(*) AS scored,
                COUNT(*) FILTER (WHERE ready) AS eligible,
                COUNT(*) FILTER (
                    WHERE ready AND is_anomaly
                ) AS anomalies,
                AVG(ABS(price - predicted_price))
                    FILTER (WHERE ready) AS model_mae,
                AVG(ABS(price - previous_price))
                    FILTER (WHERE ready) AS baseline_mae,
                MAX(scored_at) AS latest_score
            FROM market_anomaly_scores
            WHERE run_id = %s AND symbol = %s
        """, params).fetchone()

        rows = conn.execute("""
            SELECT event_id, source_timestamp, price,
                   predicted_price, z_score, is_anomaly
            FROM market_anomaly_scores
            WHERE run_id = %s AND symbol = %s AND ready
            ORDER BY source_timestamp DESC, event_id DESC
            LIMIT 2000
        """, params).fetchall()

        alerts = conn.execute("""
            SELECT source_timestamp, price, predicted_price, z_score
            FROM market_anomaly_scores
            WHERE run_id = %s AND symbol = %s
              AND ready AND is_anomaly
            ORDER BY source_timestamp DESC, event_id DESC
            LIMIT 20
        """, params).fetchall()

    if not summary["eligible"]:
        st.info(
            "Waiting for model warmup or for the model consumer "
            "to reach this replay run."
        )
        return

    a, b, c, d = st.columns(4)
    a.metric("Eligible model events", f"{summary['eligible']:,}")
    b.metric("Anomaly candidates", f"{summary['anomalies']:,}")
    c.metric(
        "Model MAE (USDT)",
        f"{summary['model_mae']:.6f}",
    )
    d.metric(
        "Last-price baseline MAE (USDT)",
        f"{summary['baseline_mae']:.6f}",
    )

    alert_rate = 100 * summary["anomalies"] / summary["eligible"]
    st.caption(
        f"Candidate rate: {alert_rate:.3f}% · "
        f"Latest score stored: "
        f"{summary['latest_score']:%Y-%m-%d %H:%M:%S} UTC · "
        "Metrics cover all eligible events in the selected run and pair."
    )

    frame = pd.DataFrame(rows).sort_values(
        ["source_timestamp", "event_id"]
    )
    flagged = frame[frame["is_anomaly"]]

    price_fig = go.Figure()
    price_fig.add_trace(go.Scatter(
        x=frame["source_timestamp"],
        y=frame["price"],
        name="Observed price",
        mode="lines",
        line=dict(color="#38bdf8"),
    ))
    price_fig.add_trace(go.Scatter(
        x=frame["source_timestamp"],
        y=frame["predicted_price"],
        name="One-event-ahead prediction",
        mode="lines",
        line=dict(color="#f59e0b", dash="dot"),
    ))
    price_fig.add_trace(go.Scatter(
        x=flagged["source_timestamp"],
        y=flagged["price"],
        name="Anomaly candidate",
        mode="markers",
        marker=dict(color="#fb7185", size=10, symbol="diamond"),
    ))
    price_fig.update_layout(
        title="Observed price, prior prediction, and anomaly candidates",
        xaxis_title="Historical event time (UTC)",
        yaxis_title="Price (USDT)",
        height=360,
        legend=dict(orientation="h"),
    )
    st.markdown("**Price prediction and anomaly candidates**")
    price_fig.update_layout(
        title=None,
        height=430,
        margin=dict(l=15, r=15, t=20, b=150),
        legend=dict(
            orientation="h",
            x=0,
            xanchor="left",
            y=-0.42,
            yanchor="top",
            font=dict(size=10),
        ),
        xaxis=dict(
            title="Historical time (UTC)",
            tickformat="%H:%M:%S",
            nticks=4,
            automargin=True,
        ),
    )
    st.plotly_chart(
        price_fig,
        use_container_width=True,
        config={"displayModeBar": False},
    )

    score_fig = go.Figure(go.Scatter(
        x=frame["source_timestamp"],
        y=frame["z_score"],
        name="Standardized return deviation",
        mode="lines",
        line=dict(color="#a78bfa"),
    ))
    score_fig.add_hline(
        y=4, line_dash="dash", line_color="#fb7185"
    )
    score_fig.add_hline(
        y=-4, line_dash="dash", line_color="#fb7185"
    )
    score_fig.update_layout(
        title="Sequential anomaly score: thresholds at -4 and +4",
        xaxis_title="Historical event time (UTC)",
        yaxis_title="Signed z-score",
        height=300,
    )
    st.markdown("**Anomaly score and thresholds**")
    score_fig.update_layout(
        title=None,
        height=330,
        margin=dict(l=15, r=15, t=20, b=65),
        xaxis=dict(
            title="Historical time (UTC)",
            tickformat="%H:%M:%S",
            nticks=4,
            automargin=True,
        ),
    )
    st.plotly_chart(
        score_fig,
        use_container_width=True,
        config={"displayModeBar": False},
    )
    st.caption(
        "Model charts show the latest 2,000 eligible events. "
        "Older anomaly candidates may appear in the table below "
        "without appearing in the chart."
    )

    st.markdown("**Most recent anomaly candidates**")
    if alerts:
        st.dataframe(
            pd.DataFrame(alerts),
            hide_index=True,
            use_container_width=True,
        )
    else:
        st.info("No anomaly candidates in this run and pair so far.")

    with st.expander("Model method and interpretation", expanded=True):
        st.write(
            "For each replay run and symbol, an exponentially weighted "
            "model estimates the mean and variance of log returns. "
            "The next price is predicted from the previous price and "
            "the prior estimated mean return. Each new observation is "
            "scored before updating the model, avoiding current-event "
            "leakage into its own prediction."
        )
        st.write(
            "Configuration: alpha = 0.05; warmup = 30 prior returns; "
            "minimum return standard deviation = 0.00001; "
            "anomaly threshold = absolute z-score of at least 4."
        )
        st.write(
            "MAE is the mean absolute price prediction error on eligible "
            "events. The baseline predicts the previous observed price. "
            "Both use the same events, and lower MAE is better. "
            "The model is not assumed to outperform the baseline."
        )
        st.write(
            "Scores indicate unusual changes relative to recent history. "
            "They are not calibrated probabilities or verified market "
            "anomalies. No labeled anomaly ground truth is available, "
            "so precision and recall are not reported. Replayed cycles "
            "repeat the same sample and are not independent evidence."
        )
