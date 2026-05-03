import json
import os
import time
import random
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

TOPIC = "stock-prices"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

STOCKS = {
    "AAPL":  175.00,
    "GOOGL": 140.00,
    "MSFT":  380.00,
    "AMZN":  185.00,
    "TSLA":  250.00,
    "META":  500.00,
    "NVDA":  800.00,
}

VOLATILITY = {
    "AAPL":  0.0015,
    "GOOGL": 0.0012,
    "MSFT":  0.0010,
    "AMZN":  0.0018,
    "TSLA":  0.0035,
    "META":  0.0020,
    "NVDA":  0.0030,
}


def connect(retries=10, delay=3):
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            print("Connected to Kafka.")
            return producer
        except NoBrokersAvailable:
            print(f"Broker not ready, retrying ({attempt}/{retries})...")
            time.sleep(delay)
    raise RuntimeError("Could not connect to Kafka after retries.")


def main():
    producer = connect()
    open_prices = dict(STOCKS)
    current_prices = dict(STOCKS)

    print(f"Publishing to topic '{TOPIC}'. Press Ctrl+C to stop.\n")

    try:
        while True:
            for symbol in STOCKS:
                vol = VOLATILITY[symbol]
                pct_move = random.gauss(0, vol)
                current_prices[symbol] *= 1 + pct_move
                current_prices[symbol] = max(current_prices[symbol], 0.01)

                price = round(current_prices[symbol], 2)
                change = round(price - open_prices[symbol], 2)
                change_pct = round((price - open_prices[symbol]) / open_prices[symbol] * 100, 3)

                message = {
                    "symbol": symbol,
                    "price": price,
                    "change": change,
                    "change_pct": change_pct,
                    "volume": random.randint(500, 50_000),
                    "timestamp": datetime.now().isoformat(timespec="seconds"),
                }

                producer.send(TOPIC, value=message)
                print(f"  {symbol:5s}  ${price:>8.2f}  ({change:+.2f})")

            producer.flush()
            print()
            time.sleep(1)

    except KeyboardInterrupt:
        print("\nProducer stopped.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
