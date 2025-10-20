#!/usr/bin/env python3
"""
Kafka Producer - Wine Order Events
===================================
Generates purchase order events for wine catalog.
Sends events to Kafka/Redpanda every 10 seconds.

Part of Wine-NOT ETL Pipeline (Rayane's streaming component)
"""

import json
import os
import random
import time
from datetime import datetime
from typing import Dict, List

from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()

# Configuration
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "redpanda:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_ORDERS", "wine-orders")
EVENT_INTERVAL_SECONDS = int(os.getenv("EVENT_INTERVAL", "10"))  # 1 event every 10 seconds

# Sample wine IDs (should match your wines.csv)
# In production, load this from Snowflake or CSV
WINE_IDS = list(range(1, 501))  # 500 wines

# Sample customer data
CUSTOMER_FIRST_NAMES = [
    "Jean", "Marie", "Pierre", "Sophie", "Luc", "Claire", "Antoine", "Emma",
    "Nicolas", "Julie", "Thomas", "Camille", "Alexandre", "Laura", "François"
]

CUSTOMER_LAST_NAMES = [
    "Dubois", "Martin", "Bernard", "Petit", "Robert", "Richard", "Durand",
    "Leroy", "Moreau", "Simon", "Laurent", "Lefebvre", "Michel", "Garcia"
]

CITIES = [
    "Paris", "Lyon", "Marseille", "Toulouse", "Nice", "Nantes", "Bordeaux",
    "Lille", "Strasbourg", "Rennes", "Montpellier", "Grenoble"
]

PAYMENT_METHODS = ["card", "paypal", "bank_transfer", "apple_pay"]


def generate_customer_id(rng: random.Random) -> str:
    """Generate a customer ID"""
    return f"CUST-{rng.randint(1000, 9999)}"


def generate_order_event(rng: random.Random) -> Dict:
    """
    Generate a single wine purchase order event.

    Returns:
        dict: Order event with structure:
        {
            "order_id": "ORD-2025-001234",
            "customer_id": "CUST-5678",
            "wine_id": 42,
            "quantity": 2,
            "timestamp": "2025-01-14T14:32:10.123456",
            "customer_name": "Jean Dubois",
            "city": "Paris",
            "payment_method": "card"
        }
    """
    order_id = f"ORD-{datetime.now().year}-{rng.randint(100000, 999999)}"
    customer_id = generate_customer_id(rng)
    wine_id = rng.choice(WINE_IDS)

    # Quantity: most orders are 1-3 bottles, rarely 6-12
    if rng.random() < 0.8:
        quantity = rng.randint(1, 3)
    else:
        quantity = rng.randint(6, 12)

    customer_name = f"{rng.choice(CUSTOMER_FIRST_NAMES)} {rng.choice(CUSTOMER_LAST_NAMES)}"
    city = rng.choice(CITIES)
    payment_method = rng.choice(PAYMENT_METHODS)

    event = {
        "order_id": order_id,
        "customer_id": customer_id,
        "wine_id": wine_id,
        "quantity": quantity,
        "timestamp": datetime.now().isoformat(),
        "customer_name": customer_name,
        "city": city,
        "payment_method": payment_method,
    }

    return event


def main():
    """Main producer loop"""
    print(f"🍷 Wine Order Producer starting...")
    print(f"Kafka Broker: {KAFKA_BROKER}")
    print(f"Topic: {KAFKA_TOPIC}")
    print(f"Event interval: {EVENT_INTERVAL_SECONDS} seconds\n")

    # Initialize Kafka producer
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        key_serializer=lambda k: str(k).encode('utf-8'),
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',  # Wait for all replicas to acknowledge
    )

    rng = random.Random()
    event_count = 0

    try:
        while True:
            # Generate order event
            event = generate_order_event(rng)

            # Send to Kafka with customer_id as key (for partitioning)
            # All orders from same customer go to same partition = order guaranteed
            producer.send(
                KAFKA_TOPIC,
                key=event['customer_id'],
                value=event
            )

            event_count += 1
            print(f"[{event_count}] 📦 Order sent: {event['order_id']} | "
                  f"Wine ID {event['wine_id']} | Qty {event['quantity']} | "
                  f"Customer: {event['customer_name']}")

            # Wait before next event
            time.sleep(EVENT_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print(f"\n\n⏹️  Producer stopped. Total events sent: {event_count}")
    except Exception as e:
        print(f"\n❌ Error: {e}")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
