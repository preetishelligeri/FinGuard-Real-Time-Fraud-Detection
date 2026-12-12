
import streamlit as st
import pandas as pd
import psycopg2
import os
from pathlib import Path
from dotenv import load_dotenv
from streamlit_autorefresh import st_autorefresh

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

st.set_page_config(
    page_title="FinGuard Fraud Analytics",
    page_icon="🛡️",
    layout="wide"
)

st_autorefresh(interval=5000, key="finguard_refresh")

st.title("🛡️ FinGuard – Real-Time Fraud Analytics")
st.caption("Real-time transaction monitoring and fraud intelligence")

@st.cache_data(ttl=5)
def load_data():
    connection = psycopg2.connect(
        host=os.getenv("DB_HOST"),
        database=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        port=int(os.getenv("DB_PORT", "5432"))
    )

    try:
        query = """
            SELECT transaction_id, user_id, amount, location,
                   status, is_fraud, fraud_reason, created_at
            FROM transactions
            ORDER BY created_at DESC
        """
        return pd.read_sql_query(query, connection)
    finally:
        connection.close()


if st.button("🔄 Refresh Dashboard"):
    load_data.clear()
    st.rerun()

try:
    df = load_data()

    if df.empty:
        st.info("No transactions available yet.")
        st.stop()

    total = len(df)
    fraud_count = int(df["is_fraud"].sum())
    normal_count = total - fraud_count
    fraud_rate = fraud_count / total * 100
    total_amount = df["amount"].sum()
    fraud_amount = df.loc[df["is_fraud"], "amount"].sum()
    failed_count = int((df["status"] == "FAILED").sum())
    successful_count = int((df["status"] == "SUCCESS").sum())

    st.subheader("📊 Key Performance Indicators")

    col1, col2, col3, col4 = st.columns(4)

    col1.metric("Total Transactions", f"{total:,}")
    col2.metric("Fraud Transactions", f"{fraud_count:,}")
    col3.metric("Fraud Rate", f"{fraud_rate:.2f}%")
    col4.metric("Total Transaction Value", f"{total_amount:,.2f}")

    col5, col6, col7, col8 = st.columns(4)

    col5.metric("Normal Transactions", f"{normal_count:,}")
    col6.metric("Fraud Amount", f"{fraud_amount:,.2f}")
    col7.metric("Successful Transactions", successful_count)
    col8.metric("Failed Transactions", failed_count)

    st.divider()

    st.subheader("📈 Transaction Analytics")

    left, right = st.columns(2)

    with left:
        st.markdown("**Fraud vs Normal Transactions**")
        chart_data = pd.DataFrame({
            "Transaction Type": ["Fraud", "Normal"],
            "Count": [fraud_count, normal_count]
        })
        st.bar_chart(chart_data.set_index("Transaction Type"))

    with right:
        st.markdown("**Successful vs Failed Transactions**")
        status_data = pd.DataFrame({
            "Status": ["SUCCESS", "FAILED"],
            "Count": [successful_count, failed_count]
        })
        st.bar_chart(status_data.set_index("Status"))

    st.divider()

    st.subheader("🚨 Fraud Analysis")

    fraud_df = df[df["is_fraud"] == True]

    if not fraud_df.empty:
        reason_data = (
            fraud_df["fraud_reason"]
            .fillna("Unspecified")
            .value_counts()
        )
        st.markdown("**Fraud Reasons**")
        st.bar_chart(reason_data)
    else:
        st.success("No fraud transactions detected.")

    st.divider()

    st.subheader("📋 Recent Transaction Records")

    search = st.text_input("Search by Transaction ID or User ID")

    display_df = df.copy()

    if search:
        display_df = display_df[
            display_df["transaction_id"].astype(str).str.contains(
                search, case=False, na=False
            ) |
            display_df["user_id"].astype(str).str.contains(
                search, case=False, na=False
            )
        ]

    st.dataframe(
        display_df,
        use_container_width=True,
        hide_index=True
    )

    st.caption("Dashboard refreshes automatically every 5 seconds.")

except Exception as error:
    st.error(f"Unable to load dashboard: {error}")
