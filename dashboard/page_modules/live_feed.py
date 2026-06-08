import streamlit as st


def render(db):
    st.header("Live Prediction Feed")
    with st.expander("Refresh settings", expanded=False):
        col1, col2 = st.columns(2)
        interval = col1.slider("Refresh interval (seconds)", 2, 30, 5, key="lr_refresh")
        page_size = col2.slider("Rows to show", 10, 200, 100, key="lr_page")

    @st.fragment(run_every=interval)
    def feed():
        try:
            df = db.get_latest_predictions(limit=page_size)
            total, fraud = db.get_total_count(), db.get_fraud_count()
            last = db.get_last_update_time()
        except Exception:
            st.error("Prediction data is temporarily unavailable.")
            return
        columns = st.columns(4)
        columns[0].metric("Transactions Processed", f"{total:,}")
        columns[1].metric("Flagged for Review", f"{fraud:,}")
        columns[2].metric("Flagged Rate", f"{fraud / total * 100 if total else 0:.2f}%")
        columns[3].metric(
            "Last Prediction",
            last.strftime("%H:%M:%S UTC") if last is not None else "—",
        )
        if df.empty:
            st.info("No predictions have been received yet.")
            return
        names = [
            "transaction_id",
            "customer_id",
            "terminal_id",
            "tx_amount",
            "fraud_probability",
            "is_fraud_predicted",
            "model_version",
            "predicted_at",
        ]
        display = df[[name for name in names if name in df.columns]].copy()

        def decision_style(row):
            return [
                "background-color: #ffa500; color: black"
                if row["is_fraud_predicted"] == 1
                and name in ("fraud_probability", "is_fraud_predicted")
                else ""
                for name in row.index
            ]

        styled = display.style.apply(decision_style, axis=1).format(
            {"tx_amount": "{:.2f}", "fraud_probability": "{:.4f}"}
        )
        st.dataframe(styled, use_container_width=True, height=500)
        st.caption(
            f"Refreshes every {interval}s. Highlighting follows the stored model decision."
        )

    feed()
