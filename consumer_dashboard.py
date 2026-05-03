import json
import os
from kafka import KafkaConsumer
from rich.live import Live
from rich.table import Table
from rich.console import Console
from rich.text import Text
from rich import box

TOPIC = "stock-prices"
GROUP_ID = "dashboard-consumer"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

console = Console()
stocks: dict[str, dict] = {}


def fmt_change(value: float, suffix: str = "") -> Text:
    sign = "+" if value > 0 else ""
    label = f"{sign}{value:.2f}{suffix}"
    if value > 0:
        return Text(label, style="bold green")
    elif value < 0:
        return Text(label, style="bold red")
    return Text(label, style="white")


def build_table() -> Table:
    table = Table(
        title="[bold cyan]Stock Market — Live Feed[/bold cyan]",
        box=box.ROUNDED,
        border_style="bright_black",
        header_style="bold white",
        min_width=70,
    )
    table.add_column("Symbol",     style="bold white",  width=8)
    table.add_column("Price",      justify="right",     width=12)
    table.add_column("Change",     justify="right",     width=10)
    table.add_column("Change %",   justify="right",     width=10)
    table.add_column("Volume",     justify="right",     width=10)
    table.add_column("Updated",    justify="center",    width=10)

    for symbol, d in sorted(stocks.items()):
        price_style = "green" if d["change"] >= 0 else "red"
        table.add_row(
            symbol,
            Text(f"${d['price']:.2f}", style=f"bold {price_style}"),
            fmt_change(d["change"]),
            fmt_change(d["change_pct"], suffix="%"),
            f"{d['volume']:,}",
            d["timestamp"][-8:],
        )

    if not stocks:
        table.add_row("[dim]waiting for data...[/dim]", "", "", "", "", "")

    return table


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
    console.print(f"[dim]Dashboard consumer started (group: {GROUP_ID}). Press Ctrl+C to stop.[/dim]\n")

    try:
        while True:
            consumer = make_consumer()
            try:
                with Live(build_table(), console=console, refresh_per_second=4, screen=False) as live:
                    for msg in consumer:
                        d = msg.value
                        stocks[d["symbol"]] = d
                        live.update(build_table())
            except ValueError as e:
                if "Invalid file descriptor" in str(e):
                    console.print("[yellow]Connection reset, reconnecting...[/yellow]")
                    time.sleep(2)
                    continue
                raise
            finally:
                consumer.close()
    except KeyboardInterrupt:
        console.print("\n[dim]Dashboard stopped.[/dim]")


if __name__ == "__main__":
    main()
