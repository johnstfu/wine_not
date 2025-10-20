# Wine-NOT - Pipeline ETL Temps Réel

## Architecture

```
Producer → Redpanda (Kafka) → Consumer → Snowflake → Dashboard Streamlit
```

Pipeline de streaming simulant un système de vente de vins avec ingestion temps réel et mise à jour automatique des stocks.

---

## Composants

### Producer Kafka
- Génère une commande toutes les **3 secondes**
- Format : `order_id`, `wine_id`, `customer_id`, `quantity`, `timestamp`
- Publie sur le topic `wine-orders`

### Consumer Kafka
- Consomme par batch de **3 messages** (max 10s timeout)
- Insère dans `RAW.ORDERS` (Snowflake)
- Décrémente `stock_quantity` dans `RAW.WINES`
- Logique : `stock_quantity = GREATEST(0, stock_quantity - quantity)`

### Base Snowflake

**Schéma RAW**
- `ORDERS` : Commandes ingérées en temps réel
- `WINES` : Catalogue vins avec stock mis à jour
- `CUSTOMERS` : Données clients

**Schéma STAGING**
- `WINES_CLEAN` : Déduplication et nettoyage
- `ORDERS_CLEAN` : Conversion timestamps et validation

**Schéma PROD**
- `DIM_WINES` : Dimension vins (classification régions, prix, qualité)
- `FACT_SALES` : Table de faits ventes
- `AGG_SALES_BY_REGION` : Agrégations régionales
- `AGG_SALES_DAILY` : Métriques quotidiennes

### Dashboard Streamlit
- Interroge `PROD.*` tables
- Rafraîchissement manuel via bouton
- Affichage : KPIs, graphiques, alertes stock

---

## Flux de Données

1. Producer génère une commande → Redpanda
2. Consumer lit le message
3. Insert `RAW.ORDERS` + Update `RAW.WINES.stock_quantity`
4. Transformations SQL (STAGING → PROD)
5. Dashboard affiche les données actualisées

---

## Métriques Dashboard

- **Total Commandes** : Count(FACT_SALES)
- **Revenu Total** : Sum(total_amount)
- **Bouteilles Vendues** : Sum(quantity)
- **Panier Moyen** : Avg(total_amount)
- **Alertes Stock** : Vins avec stock < 50

---

## Stack Technique

- **Streaming** : Redpanda (Kafka-compatible)
- **Data Warehouse** : Snowflake
- **Orchestration** : Docker Compose
- **Visualisation** : Streamlit
- **Langages** : Python, SQL

---

## Configuration Production

- **EVENT_INTERVAL** : 3s (fréquence génération)
- **BATCH_SIZE** : 3 messages
- **BATCH_TIMEOUT** : 10s
- **Ports** : Redpanda (9092), Console (8080), Streamlit (8501)
