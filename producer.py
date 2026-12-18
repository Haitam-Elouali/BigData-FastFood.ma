#!/usr/bin/env python3
"""Générateur d'événements de commandes pour FastFood.ma.

Trois modes :
  --mode restaurants  génère le référentiel statique data/restaurants.json (200 lignes)
  --mode file         génère un historique JSONL (data/orders_history.jsonl)
  --mode kafka        publie le flux en continu dans le topic `orders`

Le générateur simule volontairement deux cas réels :
  * ~5 % d'événements "en retard" : event_time reculé de 1 à 15 minutes
    (livreur hors réseau), ce qui permet de démontrer le watermark ;
  * ~2 % de doublons stricts (même order_id + même status), que le pipeline
    doit éliminer en Partie 6.

Exemples :
  python producer.py --mode restaurants
  python producer.py --mode file --n 50000
  python producer.py --mode kafka --rate 20          # boucle infinie
  python producer.py --mode kafka --rate 20 --n 5000 # 5000 événements puis stop
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

CITIES = {
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811),
    "Tanger": (35.7595, -5.8340),
}
COURIER_PREFIX = {
    "Casablanca": "L-CAS",
    "Rabat": "L-RAB",
    "Marrakech": "L-MAR",
    "Tanger": "L-TAN",
}


def courier_prefix(city: str) -> str:
    """Préfixe livreur pour une ville (gère aussi les villes hors dictionnaire)."""
    if city in COURIER_PREFIX:
        return COURIER_PREFIX[city]
    return "L-" + city.strip()[:3].upper()
CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "salade"]
CUSTOMERS = 500          # petit vivier : les clients recommandonnent, donc graphe dense
LATE_RATIO = 0.05        # 5 % d'événements en retard
DUPLICATE_RATIO = 0.02   # 2 % de doublons
TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


# --------------------------------------------------------------------------- #
# Référentiel restaurants
# --------------------------------------------------------------------------- #
def build_restaurants(n: int = 200, seed: int = 42) -> list[dict]:
    rng = random.Random(seed)
    cities = list(CITIES)
    prefixes = ["Chez", "Dar", "Snack", "Pizza", "Tacos", "Sushi", "Burger", "Salade"]
    restaurants = []
    for i in range(1, n + 1):
        city = cities[(i - 1) % len(cities)]          # ~50 restaurants par ville
        lat, lon = CITIES[city]
        restaurants.append(
            {
                "restaurant_id": f"R-{i:03d}",
                "name": f"{rng.choice(prefixes)} {city} {i:03d}",
                "city": city,
                "category": rng.choice(CATEGORIES),
                "latitude": round(lat + rng.uniform(-0.07, 0.07), 5),
                "longitude": round(lon + rng.uniform(-0.07, 0.07), 5),
            }
        )
    return restaurants


# --------------------------------------------------------------------------- #
# Fabrique d'événements
# --------------------------------------------------------------------------- #
def new_order(rng: random.Random, restaurants: list[dict], seq: int) -> dict:
    restaurant = restaurants[rng.randrange(len(restaurants))]
    items = rng.randint(1, 6)
    unit_price = rng.uniform(25.0, 70.0)
    return {
        "order_id": f"ORD-{seq:07d}",
        "restaurant_id": restaurant["restaurant_id"],
        "customer_id": f"C-{rng.randint(1, CUSTOMERS):05d}",
        "city": restaurant["city"],
        "amount_mad": round(items * unit_price, 2),
        "items_count": items,
        "distance_km": round(rng.uniform(0.4, 12.0), 1),
        "courier_id": f"{courier_prefix(restaurant['city'])}-{rng.randint(1, 25):02d}",
    }


def make_event(order: dict, status: str, when: datetime) -> dict:
    # Ordre des clés identique à l'exemple du PDF.
    return {
        "order_id": order["order_id"],
        "restaurant_id": order["restaurant_id"],
        "customer_id": order["customer_id"],
        "city": order["city"],
        "status": status,
        "amount_mad": order["amount_mad"],
        "items_count": order["items_count"],
        "distance_km": order["distance_km"],
        "courier_id": order["courier_id"],
        "event_time": when.strftime(TS_FORMAT),
    }


def generate_events(
    n: int, restaurants: list[dict], seed: int = 7, start: datetime | None = None
):
    """Produit n événements respectant le cycle de vie des commandes.

    CREATED -> PICKED_UP -> DELIVERED, avec ~10 % d'annulations.
    L'horloge logique avance irrégulièrement pour que les fenêtres temporelles
    de la Partie 6 aient du sens.
    """
    rng = random.Random(seed)
    pending: list[dict] = []          # commandes en cours de livraison
    now = start or datetime.now(timezone.utc).replace(microsecond=0)
    seq = 0
    produced = 0

    while n <= 0 or produced < n:
        now += timedelta(seconds=rng.uniform(0.2, 3.0))

        if not pending or rng.random() < 0.45:
            seq += 1
            order = new_order(rng, restaurants, seq)
            pending.append({"order": order, "stage": 0})
            event = make_event(order, "CREATED", now)
        else:
            idx = rng.randrange(len(pending))
            item = pending[idx]
            order, stage = item["order"], item["stage"]

            if stage == 0:
                item["stage"] = 1
                status = "CANCELLED" if rng.random() < 0.08 else "PICKED_UP"
            else:
                status = "CANCELLED" if rng.random() < 0.10 else "DELIVERED"

            if status in ("DELIVERED", "CANCELLED"):
                pending.pop(idx)
            now += timedelta(seconds=rng.uniform(30, 420))
            event = make_event(order, status, now)

        produced += 1
        yield event


def with_realism(event: dict, rng: random.Random) -> list[dict]:
    """Applique le retard et le doublon. Retourne 1 ou 2 payloads à publier."""
    payload = dict(event)
    if rng.random() < LATE_RATIO:
        # Le livreur était hors réseau : l'événement arrive maintenant mais
        # porte un event_time vieux de 1 à 15 minutes.
        late_by = rng.uniform(60, 900)
        real_time = datetime.strptime(payload["event_time"], TS_FORMAT).replace(
            tzinfo=timezone.utc
        )
        payload["event_time"] = (real_time - timedelta(seconds=late_by)).strftime(
            TS_FORMAT
        )
    payloads = [payload]
    if rng.random() < DUPLICATE_RATIO:
        payloads.append(dict(payload))   # doublon strict : même order_id, même status
    return payloads


# --------------------------------------------------------------------------- #
# Modes
# --------------------------------------------------------------------------- #
def mode_restaurants(path: str, n: int, seed: int = 42) -> None:
    restaurants = build_restaurants(n, seed)
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        for row in restaurants:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(f"[restaurants] {len(restaurants)} restaurants écrits dans {path}")


def mode_file(path: str, n: int, restaurants: list[dict]) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    rng = random.Random(99)
    count = 0
    start = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(days=1)
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        for event in generate_events(n, restaurants, start=start):
            for payload in with_realism(event, rng):
                fh.write(json.dumps(payload, ensure_ascii=False) + "\n")
                count += 1
    print(f"[file] {count} événements écrits dans {path}")
    print("[file] copie vers MinIO :")
    print(
        "  docker compose run --rm mc cp /data/orders_history.jsonl "
        "local/lake/bronze/history/orders_history.jsonl"
    )


def mode_kafka(topic: str, bootstrap: str, rate: float, n: int, restaurants: list[dict]) -> None:
    try:
        from kafka import KafkaProducer
        from kafka.errors import NoBrokersAvailable
    except ImportError:
        sys.exit(
            "kafka-python manquant : pip install -r requirements.txt "
            "(ou docker compose exec jupyter pip install -r requirements.txt)"
        )

    producer = None
    for attempt in range(1, 31):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                linger_ms=20,
            )
            break
        except NoBrokersAvailable:
            print(f"Kafka indisponible, tentative {attempt}/30...", file=sys.stderr)
            time.sleep(2)
    if producer is None:
        sys.exit(f"Impossible de joindre Kafka sur {bootstrap}")

    rng = random.Random()
    delay = 1.0 / rate if rate > 0 else 0.0
    sent = 0
    started = time.time()
    print(f"[kafka] publication vers {bootstrap} / topic={topic} à {rate} evt/s")
    try:
        for event in generate_events(n, restaurants):
            for payload in with_realism(event, rng):
                producer.send(
                    topic,
                    key=payload["order_id"],
                    value=payload,
                )
                sent += 1
                if delay:
                    time.sleep(delay)
            if sent and sent % 100 == 0:
                producer.flush()
                elapsed = time.time() - started
                print(
                    f"[kafka] {sent} événements publiés "
                    f"({sent / elapsed:.1f} evt/s) dernier={event['order_id']} "
                    f"{event['status']}",
                    flush=True,
                )
    except KeyboardInterrupt:
        print("\n[kafka] arrêt demandé (Ctrl+C)")
    finally:
        producer.flush()
        producer.close(timeout=10)
        print(f"[kafka] total publié : {sent} événements")


# --------------------------------------------------------------------------- #
def main() -> None:
    parser = argparse.ArgumentParser(description="Générateur FastFood.ma")
    parser.add_argument("--mode", choices=["restaurants", "file", "kafka"], default="kafka")
    parser.add_argument("--n", type=int, default=0, help="nombre d'événements (0 = infini)")
    parser.add_argument("--rate", type=float, default=20.0, help="événements/seconde")
    parser.add_argument("--out", default=None, help="fichier de sortie (modes fichier)")
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "orders"))
    parser.add_argument(
        "--bootstrap",
        default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092"),
        help="localhost:29092 depuis l'hôte, kafka:9092 depuis un conteneur",
    )
    parser.add_argument("--restaurants-out", default="data/restaurants.json")
    parser.add_argument("--restaurants", default="data/restaurants.json")
    parser.add_argument("--seed", type=int, default=42, help="graine du référentiel restaurants")
    args = parser.parse_args()

    if args.mode == "restaurants":
        mode_restaurants(args.restaurants_out, 200, args.seed)
        return

    restaurants = [
        json.loads(line)
        for line in open(args.restaurants, encoding="utf-8")
        if line.strip()
    ]
    if not restaurants:
        sys.exit(f"Aucun restaurant dans {args.restaurants}")
    missing = [
        i for i, r in enumerate(restaurants, 1)
        if "restaurant_id" not in r or "city" not in r
    ]
    if missing:
        sys.exit(
            f"{args.restaurants} : champs restaurant_id/city manquants aux lignes {missing[:5]}"
        )

    if args.mode == "file":
        mode_file(args.out or "data/orders_history.jsonl", args.n or 50000, restaurants)
    else:
        mode_kafka(args.topic, args.bootstrap, args.rate, args.n, restaurants)


if __name__ == "__main__":
    main()
