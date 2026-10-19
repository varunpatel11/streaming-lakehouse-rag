"""Event generator and dual-mode producer (Kafka/Redpanda + local NDJSON stream)."""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

from streaming_lakehouse_rag.schemas import EventType, MarketEvent, Region

RETAILERS_BY_REGION: dict[Region, list[str]] = {
    "US": ["Kroger", "HEB", "Amazon US", "Target"],
    "EU": ["Tesco CE", "Fnac ES", "Manor CH", "Gamelife IT", "Wave DE"],
    "ANZ": ["Woolworths AU", "Big W AU", "Coles AU", "The Warehouse NZ"],
    "LATAM": ["Palacio de Hierro", "Carrefour BR", "Liverpool MX"],
}

CATALOG: list[tuple[str, str, str, float]] = [
    ("SKU-101", "AeroPulse Wireless Earbuds Pro", "Electronics", 149.99),
    ("SKU-102", "NovaBlock Modular Robotics Kit", "Toys", 89.50),
    ("SKU-103", "HydroPeak Insulated Flask 1L", "Outdoors", 34.00),
    ("SKU-104", "Lumina 4K Smart Dashcam", "Automotive", 179.00),
    ("SKU-105", "TerraBrew Precision Coffee Grinder", "Home", 119.00),
    ("SKU-106", "Velocity Carbon Running Shoes", "Apparel", 159.00),
    ("SKU-107", "CloudSleep Ergonomic Memory Pillow", "Home", 64.99),
    ("SKU-108", "Zenith Mechanical Keyboard 75%", "Electronics", 129.00),
    ("SKU-109", "TurboPlay Action Drone Mini", "Toys", 74.99),
    ("SKU-110", "PureFlow HEPA Air Purifier", "Appliances", 219.00),
]

BULLETIN_TEMPLATES: dict[EventType, list[str]] = {
    "price_change": [
        (
            "Promotional markdown of {delta}% detected for {product} ({sku}) at "
            "{retailer} in {region}; new shelf price ${price:.2f}."
        ),
        (
            "Automated price monitor flagged competitor match for {product} ({sku}) "
            "on {retailer} ({region}) moving to ${price:.2f}."
        ),
    ],
    "stock_update": [
        (
            "Warehouse replenishment alert for {product} ({sku}) at {retailer} "
            "({region}): {units} units available, stockout risk mitigated."
        ),
        (
            "Low inventory threshold triggered for {product} ({sku}) in {region} "
            "at {retailer}; remaining stock dropped to {units} units."
        ),
    ],
    "incident_bulletin": [
        (
            "Vendor feed incident on {retailer} ({region}) for {product} ({sku}): "
            "schema drift in discount column mitigated via idempotent backfill."
        ),
        (
            "Supply chain disruption bulletin impacting {product} ({sku}) across "
            "{retailer} ({region}); port delay causing 48h replenishment lag."
        ),
    ],
    "launch_note": [
        (
            "New seasonal bundle launch for {product} ({sku}) live on {retailer} "
            "({region}) at ${price:.2f} with {units} initial units allocated."
        ),
        (
            "Regional expansion rollout completed for {product} ({sku}) in "
            "{region} via {retailer}; initial telemetry and parity checks green."
        ),
    ],
}


def generate_market_events(
    count: int,
    *,
    duplicate_rate: float = 0.1,
    seed: int = 42,
    start_index: int = 0,
    base_time: datetime | None = None,
) -> list[MarketEvent]:
    """Generate synthetic retail market events with optional duplicate/late deliveries."""
    rng = random.Random(seed)
    t0 = base_time or datetime(2026, 11, 1, 8, 0, tzinfo=UTC)
    regions: list[Region] = ["US", "EU", "ANZ", "LATAM"]
    event_types: list[EventType] = [
        "price_change",
        "stock_update",
        "incident_bulletin",
        "launch_note",
    ]

    unique_events: list[MarketEvent] = []
    for i in range(start_index, start_index + count):
        sku, product, category, base_price = CATALOG[i % len(CATALOG)]
        region = regions[i % len(regions)]
        retailer = RETAILERS_BY_REGION[region][i % len(RETAILERS_BY_REGION[region])]
        event_type = event_types[(i + rng.randint(0, 3)) % len(event_types)]

        delta_pct = rng.choice([-20, -15, -10, 5, 10, 15])
        price = round(max(5.0, base_price * (1 + delta_pct / 100.0)), 2)
        units = rng.randint(0, 850)
        ts = t0 + timedelta(minutes=i * 3)

        template = rng.choice(BULLETIN_TEMPLATES[event_type])
        bulletin = template.format(
            delta=abs(delta_pct),
            product=product,
            sku=sku,
            retailer=retailer,
            region=region,
            price=price,
            units=units,
        )

        unique_events.append(
            MarketEvent(
                event_id=f"evt-{i:06d}",
                sku=sku,
                product_name=product,
                category=category,
                region=region,
                retailer=retailer,
                price_usd=price,
                inventory_units=units,
                event_type=event_type,
                bulletin_text=bulletin,
                event_ts=ts,
                updated_at=ts,
                source_url=f"https://feeds.example.com/{region.lower()}/{sku.lower()}/evt-{i:06d}",
            )
        )

    stream_events = list(unique_events)
    if duplicate_rate > 0 and unique_events:
        dup_count = max(1, int(len(unique_events) * duplicate_rate))
        for j in range(dup_count):
            orig = unique_events[rng.randrange(len(unique_events))]
            # Alternate between exact duplicates and slightly newer state updates
            if j % 2 == 0:
                stream_events.append(orig.model_copy())
            else:
                stream_events.append(
                    orig.model_copy(
                        update={
                            "updated_at": orig.updated_at + timedelta(seconds=30),
                            "inventory_units": max(0, orig.inventory_units - 5),
                        }
                    )
                )
    rng.shuffle(stream_events)
    return stream_events


def write_events_ndjson(events: list[MarketEvent], output_path: Path) -> Path:
    """Append validated events to a local NDJSON stream file."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("a", encoding="utf-8") as f:
        for evt in events:
            f.write(evt.model_dump_json() + "\n")
    return output_path


def read_events_ndjson(input_path: Path) -> list[MarketEvent]:
    """Read and validate MarketEvents from an NDJSON stream file."""
    events: list[MarketEvent] = []
    if not input_path.exists():
        return events
    with input_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                events.append(MarketEvent.model_validate_json(line))
    return events


def publish_to_kafka(
    events: list[MarketEvent],
    *,
    bootstrap_servers: str,
    topic: str,
) -> int:
    """Publish events to a Kafka/Redpanda topic keyed by event_id."""
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": bootstrap_servers})
    for evt in events:
        producer.produce(
            topic=topic,
            key=evt.event_id.encode("utf-8"),
            value=evt.model_dump_json().encode("utf-8"),
        )
    producer.flush(timeout=15.0)
    return len(events)
