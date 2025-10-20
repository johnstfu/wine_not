#!/usr/bin/env python3
"""
Wine-NOT - Dashboard Streamlit Local
=====================================
Dashboard temps réel pour monitorer les ventes et le stock.
Connecté à Snowflake pour afficher les données PROD.

Lancement: streamlit run src/dashboard_streamlit.py
URL: http://localhost:8501
"""

import os
import streamlit as st
import pandas as pd
import snowflake.connector
from dotenv import load_dotenv
import time
from datetime import datetime

load_dotenv("config.env")

# Configuration Snowflake
SF_USER = os.getenv("SNOWFLAKE_USER")
SF_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SF_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SF_ROLE = os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN")
SF_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SF_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "WINENOT")

# Configuration page Streamlit
st.set_page_config(
    page_title="Wine-NOT Analytics",
    page_icon="🍷",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Auto-refresh pour la démo live
if st.button("🔄 Refresh Live Data"):
    st.rerun()

# Cache la connexion Snowflake
@st.cache_resource
def get_snowflake_connection():
    """Crée une connexion Snowflake réutilisable"""
    try:
        conn = snowflake.connector.connect(
            user=SF_USER,
            password=SF_PASSWORD,
            account=SF_ACCOUNT,
            role=SF_ROLE,
            warehouse=SF_WAREHOUSE,
            database=SF_DATABASE,
        )
        return conn
    except Exception as e:
        st.error(f"❌ Erreur connexion Snowflake: {e}")
        st.stop()

def run_query(query, schema="PROD"):
    """Exécute une requête Snowflake et retourne un DataFrame"""
    conn = get_snowflake_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(f"USE SCHEMA {schema}")
        cursor.execute(query)
        df = cursor.fetch_pandas_all()
        cursor.close()
        return df
    except Exception as e:
        st.error(f"Erreur query: {e}")
        return pd.DataFrame()

# ==================== HEADER ====================
st.title("🍷 Wine-NOT Analytics Dashboard")
st.markdown("**Pipeline temps réel Kafka → Snowflake**")
st.markdown("---")

# ==================== SIDEBAR ====================
st.sidebar.title("⚙️ Configuration")
st.sidebar.markdown(f"**Snowflake Account:** {SF_ACCOUNT}")
st.sidebar.markdown(f"**Database:** {SF_DATABASE}")
st.sidebar.markdown(f"**User:** {SF_USER}")

# Auto-refresh
auto_refresh = st.sidebar.checkbox("🔄 Auto-refresh (10s)", value=False)
if auto_refresh:
    time.sleep(10)
    st.rerun()

# Manual refresh button
if st.sidebar.button("🔃 Refresh Now"):
    st.cache_data.clear()
    st.rerun()

st.sidebar.markdown("---")
st.sidebar.markdown(f"**Last Update:** {datetime.now().strftime('%H:%M:%S')}")

# ==================== KPIs GLOBAUX ====================
st.header("📊 KPIs Temps Réel")

col1, col2, col3, col4 = st.columns(4)

# KPI 1: Total Orders (RAW data - temps réel)
query_orders = "SELECT COUNT(DISTINCT \"order_id\") AS total FROM RAW.ORDERS"
df_orders = run_query(query_orders)
total_orders = df_orders['TOTAL'].iloc[0] if not df_orders.empty else 0

with col1:
    st.metric("📦 Total Orders", f"{total_orders:,}")

# KPI 2: Total Revenue (calcul en temps réel)
query_revenue = """
    SELECT ROUND(SUM(o."quantity" * w."price_eur"), 2) AS revenue 
    FROM RAW.ORDERS o
    JOIN RAW.WINES w ON o."wine_id" = w."id"
"""
df_revenue = run_query(query_revenue)
total_revenue = df_revenue['REVENUE'].iloc[0] if not df_revenue.empty else 0

with col2:
    st.metric("💰 Revenue (EUR)", f"€{total_revenue:,.2f}")

# KPI 3: Total Bottles
query_bottles = "SELECT SUM(\"quantity\") AS bottles FROM RAW.ORDERS"
df_bottles = run_query(query_bottles)
total_bottles = df_bottles['BOTTLES'].iloc[0] if not df_bottles.empty else 0

with col3:
    st.metric("🍾 Bottles Sold", f"{total_bottles:,}")

# KPI 4: Avg Order Value
avg_order_value = (total_revenue / total_orders) if total_orders > 0 else 0

with col4:
    st.metric("📈 Avg Order Value", f"€{avg_order_value:.2f}")

st.markdown("---")

# ==================== GRAPHIQUES ====================
col_left, col_right = st.columns(2)

with col_left:
    st.subheader("🗺️ Ventes par Région")
    query_region = """
        SELECT 
            w."region" as region,
            COUNT(DISTINCT o."order_id") AS nb_orders,
            ROUND(SUM(o."quantity" * w."price_eur"), 2) AS revenue
        FROM RAW.ORDERS o
        JOIN RAW.WINES w ON o."wine_id" = w."id"
        WHERE w."region" IS NOT NULL
        GROUP BY w."region"
        ORDER BY revenue DESC
        LIMIT 10
    """
    df_region = run_query(query_region)
    
    if not df_region.empty:
        st.bar_chart(
            df_region.set_index('REGION')['REVENUE'],
            use_container_width=True
        )
        st.dataframe(df_region, use_container_width=True)
    else:
        st.info("Pas encore de données disponibles")

with col_right:
    st.subheader("💎 Ventes par Catégorie de Prix")
    query_price = """
        SELECT 
            price_category,
            COUNT(DISTINCT order_id) AS nb_orders,
            ROUND(SUM(total_amount), 2) AS revenue
        FROM FACT_SALES
        WHERE price_category IS NOT NULL
        GROUP BY price_category
        ORDER BY 
            CASE price_category
                WHEN 'Budget' THEN 1
                WHEN 'Mid-Range' THEN 2
                WHEN 'Premium' THEN 3
                WHEN 'Luxury' THEN 4
            END
    """
    df_price = run_query(query_price)
    
    if not df_price.empty:
        st.bar_chart(
            df_price.set_index('PRICE_CATEGORY')['REVENUE'],
            use_container_width=True
        )
        st.dataframe(df_price, use_container_width=True)
    else:
        st.info("Pas encore de données disponibles")

st.markdown("---")

# ==================== VENTES RÉCENTES ====================
st.subheader("🕐 Dernières Commandes (Top 20)")

query_recent = """
    SELECT 
        o."order_id",
        o."order_date" as order_timestamp,
        o."wine_id",
        o."customer_id",
        o."quantity",
        ROUND(o."quantity" * w."price_eur", 2) AS total_eur,
        w."region"
    FROM RAW.ORDERS o
    JOIN RAW.WINES w ON o."wine_id" = w."id"
    ORDER BY o."order_date" DESC
    LIMIT 20
"""
df_recent = run_query(query_recent)

if not df_recent.empty:
    st.dataframe(df_recent, use_container_width=True)
else:
    st.info("Aucune commande trouvée")

st.markdown("---")

# ==================== STOCK ALERTS ====================
st.subheader("⚠️ Alertes Stock (< 50 bouteilles)")

query_stock = """
    SELECT 
        "id" as wine_id,
        "reference",
        "color",
        "region",
        "country",
        "price_eur",
        "stock_quantity"
    FROM RAW.WINES
    WHERE "stock_quantity" < 50 AND "stock_quantity" > 0
    ORDER BY "stock_quantity" ASC
    LIMIT 20
"""
df_stock = run_query(query_stock)

if not df_stock.empty:
    st.dataframe(df_stock, use_container_width=True)
    st.warning(f"⚠️ {len(df_stock)} vins ont un stock faible!")
else:
    st.success("✅ Tous les vins ont un stock suffisant")

st.markdown("---")

# ==================== VENTES QUOTIDIENNES ====================
st.subheader("📅 Ventes Quotidiennes")

query_daily = """
    SELECT 
        TO_DATE(sale_date) AS sale_date,
        nb_orders,
        total_bottles_sold,
        total_revenue_eur,
        avg_order_value
    FROM AGG_SALES_DAILY
    WHERE sale_date IS NOT NULL
    ORDER BY sale_date DESC
    LIMIT 30
"""
df_daily = run_query(query_daily)

if not df_daily.empty:
    st.line_chart(
        df_daily.set_index('SALE_DATE')['TOTAL_REVENUE_EUR'],
        use_container_width=True
    )
    st.dataframe(df_daily, use_container_width=True)
else:
    st.info("Pas encore de données quotidiennes")

# ==================== FOOTER ====================
st.markdown("---")
st.caption("🍷 Wine-NOT Analytics Dashboard | Powered by Kafka + Snowflake + Streamlit")

