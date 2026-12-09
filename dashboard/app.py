"""Streamlit Analytics Dashboard querying DuckDB Gold Marts."""

from __future__ import annotations

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

from src.config import WAREHOUSE_PATH

st.set_page_config(
    page_title="E-Commerce Data Engineering Dashboard",
    page_icon="📊",
    layout="wide",
)


@st.cache_data(ttl=30)
def query_df(sql: str) -> pd.DataFrame:
    conn = duckdb.connect(str(WAREHOUSE_PATH), read_only=True)
    try:
        return conn.execute(sql).df()
    finally:
        conn.close()


def main() -> None:
    st.title("📊 E-Commerce Modern Data Stack Analytics")
    st.caption("Powered by Python Crawler + DuckDB + dbt (Bronze -> Silver -> Gold)")

    if not WAREHOUSE_PATH.exists():
        st.error(
            f"Warehouse database not found at `{WAREHOUSE_PATH}`. "
            "Run `python run_pipeline.py` first."
        )
        return

    kpis = query_df(
        """
        SELECT
            COUNT(*) AS total_orders,
            SUM(CASE WHEN order_status = 'completed' THEN 1 ELSE 0 END) AS completed_orders,
            ROUND(SUM(CASE WHEN order_status = 'completed' THEN total_order_amount_gbp ELSE 0 END), 2) AS revenue_gbp,
            ROUND(AVG(CASE WHEN order_status = 'completed' THEN total_order_amount_gbp END), 2) AS aov_gbp
        FROM gold.fct_orders
        """
    ).iloc[0]

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Total Orders", f"{int(kpis['total_orders']):,}")
    col2.metric("Completed Orders", f"{int(kpis['completed_orders']):,}")
    col3.metric("Realized Revenue", f"£{kpis['revenue_gbp']:,.2f}")
    col4.metric("Avg Order Value", f"£{kpis['aov_gbp']:,.2f}")

    st.divider()

    left, right = st.columns(2)

    with left:
        st.subheader("Daily Realized Revenue (£)")
        daily_df = query_df("SELECT * FROM gold.mart_daily_sales ORDER BY order_date")
        fig_daily = px.area(
            daily_df,
            x="order_date",
            y="realized_revenue_gbp",
            markers=True,
            labels={"order_date": "Order Date", "realized_revenue_gbp": "Revenue (£)"},
        )
        st.plotly_chart(fig_daily, use_container_width=True)

    with right:
        st.subheader("Top Categories by Revenue")
        cat_df = query_df("SELECT * FROM gold.mart_category_performance LIMIT 10")
        fig_cat = px.bar(
            cat_df,
            x="realized_revenue_gbp",
            y="category",
            orientation="h",
            color="total_units_sold",
            labels={"realized_revenue_gbp": "Revenue (£)", "category": "Category"},
        )
        fig_cat.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig_cat, use_container_width=True)

    st.divider()

    col_rfm, col_stream = st.columns(2)

    with col_rfm:
        st.subheader("Customer RFM Segments")
        rfm_df = query_df(
            """
            SELECT rfm_segment, COUNT(*) AS customers, ROUND(SUM(monetary_gbp), 2) AS total_spend
            FROM gold.mart_customer_rfm
            GROUP BY rfm_segment
            ORDER BY total_spend DESC
            """
        )
        fig_rfm = px.pie(rfm_df, names="rfm_segment", values="customers", hole=0.4)
        st.plotly_chart(fig_rfm, use_container_width=True)

    with col_stream:
        st.subheader("Streaming Events Breakdown")
        stream_df = query_df(
            """
            SELECT event_type, channel, COUNT(*) AS events_count
            FROM silver.stg_stream_events
            GROUP BY event_type, channel
            ORDER BY events_count DESC
            """
        )
        if stream_df.empty:
            st.info("No streaming events ingested yet. Run `python -m src.streaming.producer`.")
        else:
            fig_stream = px.bar(
                stream_df,
                x="event_type",
                y="events_count",
                color="channel",
                barmode="group",
            )
            st.plotly_chart(fig_stream, use_container_width=True)

    st.subheader("Top 15 Customers (RFM Leaderboard)")
    top_customers = query_df("SELECT * FROM gold.mart_customer_rfm LIMIT 15")
    st.dataframe(top_customers, use_container_width=True)


if __name__ == "__main__":
    main()
