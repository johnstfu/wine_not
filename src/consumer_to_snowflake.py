import os
import json
import time
from typing import List, Dict, Any

from kafka import KafkaConsumer
import snowflake.connector

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "redpanda:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_ORDERS", "wine-orders")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "wine-consumers-bi")
AUTO_OFFSET_RESET = os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))
BATCH_TIMEOUT_SECS = float(os.getenv("BATCH_TIMEOUT_SECS", "5"))

SF_USER = os.getenv("SNOWFLAKE_USER")
SF_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SF_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SF_ROLE = os.getenv("SNOWFLAKE_ROLE", "SYSADMIN")
SF_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SF_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "WINENOT")
SF_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA", "RAW")


def get_sf_conn():
    conn = snowflake.connector.connect(
        user=SF_USER,
        password=SF_PASSWORD,
        account=SF_ACCOUNT,
        role=SF_ROLE,
        warehouse=SF_WAREHOUSE,
    )
    cs = conn.cursor()
    try:
        cs.execute(f"CREATE DATABASE IF NOT EXISTS {SF_DATABASE}")
        cs.execute(f"USE DATABASE {SF_DATABASE}")
        cs.execute(f"CREATE SCHEMA IF NOT EXISTS {SF_SCHEMA}")
        cs.execute(f"USE SCHEMA {SF_SCHEMA}")
        # Ne pas créer la table ORDERS si elle existe déjà
        try:
            cs.execute(
                f"""
                CREATE TABLE IF NOT EXISTS ORDERS (
                  ORDER_ID STRING,
                  WINE_ID NUMBER,
                  CUSTOMER_ID STRING,
                  QUANTITY NUMBER,
                  PAYMENT_METHOD STRING,
                  CITY STRING,
                  EVENT_TIMESTAMP TIMESTAMP_TZ,
                  KAFKA_PARTITION NUMBER,
                  KAFKA_OFFSET NUMBER,
                  KAFKA_TS TIMESTAMP_TZ,
                  RAW_EVENT VARIANT
                )
                """
            )
        except Exception as e:
            print(f"⚠️ Table ORDERS might already exist: {e}")
    finally:
        cs.close()
    return conn


def parse_event(evt: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "ORDER_ID": evt.get("order_id"),
        "WINE_ID": evt.get("wine_id"),
        "CUSTOMER_ID": evt.get("customer_id"),
        "QUANTITY": evt.get("quantity"),
        "PAYMENT_METHOD": evt.get("payment_method"),
        "CITY": evt.get("city"),
        "EVENT_TIMESTAMP": evt.get("timestamp"),
        "RAW_EVENT": evt,
    }


def insert_batch(conn, rows: List[Dict[str, Any]]):
    if not rows:
        return
    sql = f"""
        INSERT INTO {SF_SCHEMA}.ORDERS
        ("order_id", "wine_id", "customer_id", "quantity", "status", "order_date")
        SELECT
            t.$1, t.$2, t.$3, t.$4, t.$5, t.$6
        FROM VALUES {",".join(["(%s,%s,%s,%s,%s,%s)"] * len(rows))} AS t
    """
    bindings = []
    for r in rows:
        # Convertir timestamp ISO en epoch
        import datetime
        timestamp_str = r["EVENT_TIMESTAMP"]
        if isinstance(timestamp_str, str):
            dt = datetime.datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            epoch = int(dt.timestamp())
        else:
            epoch = int(timestamp_str)
        
        # Générer des IDs numériques depuis les strings
        order_id_num = int(r["ORDER_ID"].split('-')[-1])  # ORD-2025-123456 -> 123456
        customer_id_num = int(r["CUSTOMER_ID"].split('-')[-1])  # CUST-1234 -> 1234
            
        bindings.extend([
            order_id_num,  # order_id as NUMBER
            r["WINE_ID"],
            customer_id_num,  # customer_id as NUMBER
            r["QUANTITY"],
            'completed',  # status par défaut
            epoch  # order_date en epoch
        ])
    with conn.cursor() as cs:
        cs.execute(sql, bindings)
        
        # Update stock quantity for each wine ordered
        for r in rows:
            stock_update_sql = f"""
                UPDATE {SF_SCHEMA}.WINES
                SET "stock_quantity" = GREATEST(0, "stock_quantity" - %s)
                WHERE "id" = %s
            """
            cs.execute(stock_update_sql, (r["QUANTITY"], r["WINE_ID"]))


def main():
    print(f"🔌 Kafka consumer connecting to {KAFKA_BROKER}, topic={KAFKA_TOPIC}, group={KAFKA_GROUP_ID}")
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=[KAFKA_BROKER],
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset=AUTO_OFFSET_RESET,
        enable_auto_commit=False,
        group_id=KAFKA_GROUP_ID,
        consumer_timeout_ms=1000,  # Vérifie toutes les secondes
        max_poll_records=10,  # Traite max 10 messages à la fois
    )
    
    # Essayer de se connecter à Snowflake, mais continuer même si ça échoue
    conn = None
    try:
        conn = get_sf_conn()
        print("✅ Connected to Snowflake")
    except Exception as e:
        print(f"⚠️ Could not connect to Snowflake: {e}")
        print("📝 Will only log messages without processing them")

    batch = []
    last_flush = time.time()
    
    print(f"🎯 Starting consumer loop. Batch size: {BATCH_SIZE}, Timeout: {BATCH_TIMEOUT_SECS}s")

    try:
        while True:
            try:
                for msg in consumer:
                    print(f"🔍 Processing message: partition={msg.partition}, offset={msg.offset}")
                    evt = msg.value
                    print(f"📦 Received order: {evt.get('order_id')} - Wine {evt.get('wine_id')} - Qty {evt.get('quantity')}")
                    
                    if conn:
                        parsed = parse_event(evt)
                        parsed["KAFKA_PARTITION"] = msg.partition
                        parsed["KAFKA_OFFSET"] = msg.offset
                        parsed["KAFKA_TS"] = int(msg.timestamp / 1000)
                        batch.append(parsed)

                        now = time.time()
                        if len(batch) >= BATCH_SIZE or (now - last_flush) >= BATCH_TIMEOUT_SECS:
                            try:
                                insert_batch(conn, batch)
                                conn.commit()
                                consumer.commit()
                                print(f"✅ Flushed {len(batch)} events to Snowflake")
                                batch.clear()
                                last_flush = now
                            except Exception as e:
                                print(f"❌ Error flushing to Snowflake: {e}")
                                batch.clear()
                    else:
                        # Si pas de connexion Snowflake, juste commit le message
                        consumer.commit()
                        print(f"📝 Committed message without processing")
                        
            except StopIteration:
                # Consumer timeout - vérifier si on doit flush le batch
                if conn and batch and (time.time() - last_flush) >= BATCH_TIMEOUT_SECS:
                    try:
                        insert_batch(conn, batch)
                        conn.commit()
                        consumer.commit()
                        print(f"✅ Flushed {len(batch)} events to Snowflake (timeout)")
                        batch.clear()
                        last_flush = time.time()
                    except Exception as e:
                        print(f"❌ Error flushing on timeout: {e}")
                        batch.clear()
                # Attendre un peu avant de réessayer
                time.sleep(1)
                
    except KeyboardInterrupt:
        print("⏹️ Stopping consumer...")
    except Exception as e:
        print(f"❌ Error in main loop: {e}")
        import traceback
        traceback.print_exc()
    finally:
        if conn and batch:
            try:
                insert_batch(conn, batch)
                conn.commit()
                consumer.commit()
                print(f"✅ Flushed remaining {len(batch)} events")
            except Exception as e:
                print(f"❌ Error flushing remaining events: {e}")
        consumer.close()
        if conn:
            conn.close()


if __name__ == "__main__":
    main()
