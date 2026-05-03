import json
import os
from kafka import KafkaConsumer

TOPIC = "stock-prices"
GROUP_ID = "terminal-consumer"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def color(value):
    if value > 0:
        return f"\033[92m+{value:.2f}\033[0m"
    elif value < 0:
        return f"\033[91m{value:.2f}\033[0m"
    return f"{value:.2f}"


def make_consumer():
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        group_id=GROUP_ID,
        auto_offset_reset="latest",
    )


def main():
    import time
    print(f"[terminal] Listening on '{TOPIC}' (group: {GROUP_ID}). Press Ctrl+C to stop.\n")
    print(f"{'TIME':<10} {'SYMBOL':<6} {'PRICE':>10} {'CHANGE':>10} {'CHANGE%':>10} {'VOLUME':>8}")
    print("-" * 60)

    try:
        while True:
            consumer = make_consumer()
            try:
                for msg in consumer:
                    d = msg.value
                    print(
                        f"{d['timestamp'][-8:]:<10} "
                        f"{d['symbol']:<6} "
                        f"${d['price']:>9.2f} "
                        f"{color(d['change']):>10} "
                        f"{color(d['change_pct']):>10} "
                        f"{d['volume']:>8,}"
                    )
            except ValueError as e:
                if "Invalid file descriptor" in str(e):
                    print("Connection reset, reconnecting...")
                    time.sleep(2)
                    continue
                raise
            finally:
                consumer.close()
    except KeyboardInterrupt:
        print("\nTerminal consumer stopped.")


if __name__ == "__main__":
    main()
