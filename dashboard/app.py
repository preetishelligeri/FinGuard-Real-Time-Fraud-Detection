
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
st.caption("Monitor transactions and detect suspicious activity.")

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

    total = len(df)
    fraud_count = int(df["is_fraud"].sum()) if total else 0
    normal_count = total - fraud_count
    fraud_rate = (fraud_count / total * 100) if total else 0

    col1, col2, col3, col4 = st.columns(4)

    col1.metric("Total Transactions", total)
    col2.metric("Fraud Transactions", fraud_count)
    col3.metric("Normal Transactions", normal_count)
    col4.metric("Fraud Rate", f"{fraud_rate:.2f}%")

    st.subheader("Transaction Records")
    st.dataframe(df, use_container_width=True)

    st.subheader("Fraud vs Normal Transactions")

    chart_data = pd.DataFrame({
        "Transaction Type": ["Fraud", "Normal"],
        "Count": [fraud_count, normal_count]
    })

    st.bar_chart(chart_data.set_index("Transaction Type"))

except Exception as error:
    st.error(f"Unable to load dashboard: {error}")
