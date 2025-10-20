#!/bin/bash
# ============================================================
# 🍷 Wine-NOT - Script Démo Live
# ============================================================
# Ce script ouvre tous les composants pour la démo en live

echo "🍷 Wine-NOT - Démo Live Pipeline Kafka → Snowflake → Dashboard"
echo "============================================================"

# 1. Vérifier que Docker est lancé
echo "📦 Vérification Docker..."
if ! docker ps > /dev/null 2>&1; then
    echo "❌ Docker n'est pas lancé. Lance Docker Desktop d'abord !"
    exit 1
fi

# 2. Lancer le pipeline Kafka
echo "🚀 Lancement du pipeline Kafka..."
cd "/Users/rayanekryslak-medioub/Desktop/AlbertSchool1/ETL & Warehousing/Kafka-Streaming"
docker compose up -d

# Attendre que les services soient prêts
echo "⏳ Attente du démarrage des services (10s)..."
sleep 10

# 3. Ouvrir Redpanda Console
echo "🌐 Ouverture Redpanda Console..."
open "http://localhost:8080"

# 4. Ouvrir Dashboard Streamlit
echo "📊 Ouverture Dashboard Streamlit..."
open "http://localhost:8501"

# 5. Afficher les logs en temps réel
echo "📋 Logs du Producer (Ctrl+C pour arrêter)..."
echo "============================================================"
echo "🎯 DÉMO LIVE - Ordre de présentation :"
echo "1. Redpanda Console (http://localhost:8080) - Voir les messages Kafka"
echo "2. Dashboard Streamlit (http://localhost:8501) - Analytics temps réel"
echo "3. Logs ci-dessous - Pipeline en action"
echo "============================================================"

# Afficher les logs du producer
docker compose logs producer --tail 10 --follow
