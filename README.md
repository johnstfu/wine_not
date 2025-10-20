# 🍷 Wine-NOT — Real-Time ETL Pipeline

[![Snowflake](https://img.shields.io/badge/Snowflake-Data%20Warehouse-blue)](https://www.snowflake.com/)
[![Kafka](https://img.shields.io/badge/Kafka-Streaming-red)](https://kafka.apache.org/)
[![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-orange)](https://streamlit.io/)
[![Docker](https://img.shields.io/badge/Docker-Containerized-blue)](https://www.docker.com/)

End-to-end streaming data pipeline built with modern data engineering stack. Real-time wine order processing with automated inventory management and live analytics.

**Built for**: ETL & Warehousing Course — Albert School 2025

---

## 🏗️ Architecture

```
Producer → Redpanda (Kafka) → Consumer → Snowflake → Streamlit Dashboard
```

- **Producer**: Generates realistic order events every 3 seconds
- **Kafka/Redpanda**: Event streaming broker
- **Consumer**: Processes events, writes to Snowflake, updates stock
- **Snowflake**: Cloud data warehouse (RAW → STAGING → PROD)
- **Streamlit**: Real-time analytics dashboard

---

## 📂 Project Structure

```
wine_not/
├── src/
│   ├── consumer_to_snowflake.py    # Kafka → Snowflake ETL
│   └── dashboard_streamlit.py      # Live dashboard
├── producer_wine_orders.py          # Event generator
├── docker-compose.yml               # Redpanda + services
├── Dockerfile                       # Python runtime
├── config.env.template              # Environment variables template
├── requirements.txt                 # Python dependencies
├── DEMO_DOCUMENTATION.md            # Technical specifications
├── .gitignore
└── README.md
```

---

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.9+
- Snowflake account ([free trial](https://signup.snowflake.com/))

### 1. Clone & Setup

```bash
git clone https://github.com/johnstfu/wine_not.git
cd wine_not

# Configure Snowflake credentials
cp config.env.template config.env
nano config.env  # Add your Snowflake credentials
```

### 2. Initialize Snowflake

Open [Snowflake Web UI](https://app.snowflake.com/) and execute `../setup_snowflake.sql` to create:
- Database: `WINENOT`
- Schemas: `RAW`, `STAGING`, `PROD`
- Tables: `WINES`, `ORDERS`, `CUSTOMERS`, `DIM_WINES`, `FACT_SALES`, etc.

### 3. Launch Pipeline

```bash
# Build Docker image
docker compose build

# Start Kafka + Producer + Consumer
docker compose up -d

# Verify services
docker compose ps

# Check logs
docker compose logs producer --tail 20
docker compose logs consumer --tail 20
```

### 4. Launch Dashboard

```bash
# Install dependencies (if running locally)
pip install -r requirements.txt

# Run dashboard
streamlit run src/dashboard_streamlit.py
```

### 5. Access Services

- **Dashboard**: http://localhost:8501
- **Redpanda Console**: http://localhost:8080
- **Kafka Broker**: localhost:9092

---

## 📊 Data Flow

### Real-Time Pipeline

1. **Event Generation** (Producer)
   - Generates order: `{order_id, wine_id, customer_id, quantity, timestamp}`
   - Publishes to Kafka topic `wine-orders`
   - Frequency: 1 event every 3 seconds

2. **Stream Processing** (Consumer)
   - Consumes batches of 3 messages (max 10s timeout)
   - Inserts into `RAW.ORDERS`
   - Updates `RAW.WINES.stock_quantity` (decrements)

3. **Data Transformation** (Snowflake)
   - **RAW**: Raw ingested data
   - **STAGING**: Cleaned, deduplicated
   - **PROD**: Dimensional model with business logic

4. **Analytics** (Streamlit)
   - Real-time KPIs (orders, revenue, bottles sold)
   - Sales by region & price category
   - Stock alerts
   - Manual refresh via button

---

## 🗄️ Snowflake Schema

| Schema | Tables | Purpose |
|--------|--------|---------|
| **RAW** | `ORDERS`, `WINES`, `CUSTOMERS` | Raw ingested data |
| **STAGING** | `WINES_CLEAN`, `ORDERS_CLEAN`, `CUSTOMERS_CLEAN` | Cleaned & deduplicated |
| **PROD** | `DIM_WINES`, `FACT_SALES`, `AGG_SALES_BY_REGION`, `AGG_SALES_DAILY` | Dimensional model |

### Business Logic (PROD Layer)

**Regional Classification**:
- `Premium French - Bordeaux`, `Prestige French - Champagne`
- `Premium Spanish - Rioja`, `Georgian Heritage`, etc.

**Price Segmentation**:
- Budget: <15€
- Mid-Range: 15-30€
- Premium: 30-50€
- Luxury: >50€

**Quality Tiers**:
- Exceptional: ≥95
- Excellent: 90-94
- Very Good: 85-89
- Good: 80-84

---

## ⚙️ Configuration

Edit `config.env` to customize:

| Parameter | Default | Description |
|-----------|---------|-------------|
| `EVENT_INTERVAL` | 3s | Order generation frequency |
| `BATCH_SIZE` | 3 | Consumer batch size |
| `BATCH_TIMEOUT` | 10s | Max wait before flush |
| `KAFKA_TOPIC` | `wine-orders` | Kafka topic name |
| `KAFKA_GROUP_ID` | `wine-consumers-bi` | Consumer group ID |

---

## 🔍 Monitoring

### Producer Status
```bash
docker compose logs producer -f
```

### Consumer Status
```bash
docker compose logs consumer -f
```

### Kafka Topics
Access Redpanda Console: http://localhost:8080

### Dashboard Refresh
Click "🔄 Refresh Live Data" button in Streamlit UI.

---

## 🧪 Sample Queries

### Check Real-Time Orders
```sql
SELECT COUNT(*) FROM WINENOT.RAW.ORDERS;
```

### Total Revenue
```sql
SELECT 
    ROUND(SUM(o."quantity" * w."price_eur"), 2) AS revenue
FROM WINENOT.RAW.ORDERS o
JOIN WINENOT.RAW.WINES w ON o."wine_id" = w."id";
```

### Low Stock Alerts
```sql
SELECT * 
FROM WINENOT.RAW.WINES 
WHERE "stock_quantity" < 50 
ORDER BY "stock_quantity" ASC;
```

### Sales by Region (PROD)
```sql
SELECT 
    regional_classification,
    total_orders,
    total_revenue
FROM WINENOT.PROD.AGG_SALES_BY_REGION
ORDER BY total_revenue DESC;
```

---

## 🛑 Stopping / Restarting

```bash
# Stop all services
docker compose down

# Restart services
docker compose up -d

# Stop and remove volumes
docker compose down -v
```

---

## 🛠️ Tech Stack

| Layer | Technology |
|-------|-----------|
| Streaming | Redpanda (Kafka-compatible) |
| Data Warehouse | Snowflake |
| Visualization | Streamlit |
| Containerization | Docker Compose |
| Language | Python 3.9, SQL |

---

## 📝 Documentation

- **Technical Specs**: See [`DEMO_DOCUMENTATION.md`](./DEMO_DOCUMENTATION.md)
- **Architecture Details**: See above diagram
- **Snowflake Setup**: See `../setup_snowflake.sql`

---

## 🐛 Troubleshooting

### Consumer not processing messages
```bash
# Check consumer logs
docker compose logs consumer --tail 50

# Restart consumer with new group ID
# Edit config.env: KAFKA_GROUP_ID=wine-consumers-new
docker compose restart consumer
```

### Snowflake connection error
- Verify credentials in `config.env`
- Check Snowflake account is active
- Ensure warehouse is running

### Dashboard not updating
- Click "🔄 Refresh Live Data" button
- Check Snowflake queries in terminal
- Verify RAW tables have data

---

## 🤝 Contributing

This is an educational project. Contributions for improvements are welcome:
1. Fork the repository
2. Create a feature branch
3. Submit a pull request

---

## 📧 Contact

**Author**: Albert School Student  
**Course**: ETL & Warehousing 2025  
**Repository**: https://github.com/johnstfu/wine_not

---

## 📄 License

Educational project — Albert School 2025

