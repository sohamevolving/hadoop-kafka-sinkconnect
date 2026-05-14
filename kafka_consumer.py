"""
=============================================================================
Kafka Consumer — OrderCompletion Topic
Broker : 192.168.253.117:9092
Topic  : OrderCompletion
Key    : String (orderId)
Value  : JSON (OrderStatusChange event)
=============================================================================
"""

import json
import signal
import sys
from datetime import datetime
from confluent_kafka import Consumer, KafkaException, KafkaError


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
KAFKA_CONFIG = {
    "bootstrap.servers":  "192.168.253.117:9092",
    "group.id":           "order-completion-consumer-group",
    "auto.offset.reset":  "earliest",       # start from beginning if no offset
    "enable.auto.commit": False,            # manual commit for exactly-once safety
    "session.timeout.ms": 30000,
    "max.poll.interval.ms": 300000,
}

TOPIC = "OrderCompletion"


# ---------------------------------------------------------------------------
# Data model helpers
# ---------------------------------------------------------------------------
def parse_service_ids(service_list: list) -> dict:
    """Flatten the service id array into a keyed dict for easier access."""
    result = {}
    for entry in service_list or []:
        id_type  = entry.get("externalIdType", "UNKNOWN")
        id_value = entry.get("externalIdTypeValue", "")
        result[id_type] = id_value
    return result


def parse_order_event(key: str, value: dict) -> dict:
    """
    Flatten the nested OrderStatusChange event into a single-level record
    suitable for downstream processing or storage.
    """
    order = value.get("event", {}).get("order", {})
    service_order = order.get("serviceOrder", {})
    service_ids   = parse_service_ids(service_order.get("service", []))

    return {
        # ── Kafka message metadata ───────────────────────────────────────
        "kafka_key":              key,

        # ── Top-level event fields ───────────────────────────────────────
        "event_id":               value.get("eventId"),
        "event_time":             value.get("eventTime"),
        "event_type":             value.get("eventType"),
        "domain":                 value.get("domain"),
        "title":                  value.get("title"),
        "description":            value.get("description"),

        # ── Order fields ─────────────────────────────────────────────────
        "order_id":               order.get("orderId"),
        "primary_intent":         order.get("primaryIntent"),
        "secondary_intent":       order.get("secondaryIntent"),
        "account_category_id":    order.get("accountCategoryId"),
        "account_segment_id":     order.get("accountSegmentId"),
        "account_internal_id":    order.get("accountInternalId"),
        "service_internal_id":    order.get("serviceInternalId"),
        "service_internal_id_resets": order.get("serviceInternalIdResets"),
        "offer_id":               order.get("offerId"),
        "product_offering_ids":   order.get("productOfferingId", []),
        "creator_store_id":       order.get("creatorStoreId"),
        "create_who":             order.get("createWho"),
        "order_type_id":          order.get("orderTypeId"),
        "customer_preferred_date": order.get("customerPreferredDate"),
        "create_dt":              order.get("createDt"),

        # ── Service order fields ─────────────────────────────────────────
        "service_order_id":       service_order.get("serviceOrderId"),

        # ── Flattened service identifiers ────────────────────────────────
        "msisdn":                 service_ids.get("MSISDN"),
        "iccid":                  service_ids.get("ICCID"),
        "imsi":                   service_ids.get("IMSI"),

        # ── Processing metadata ──────────────────────────────────────────
        "processed_at":           datetime.utcnow().isoformat() + "Z",
    }


# ---------------------------------------------------------------------------
# Message handler
# ---------------------------------------------------------------------------
def handle_message(msg) -> dict | None:
    """Decode and validate a Kafka message. Returns parsed record or None."""
    raw_key   = msg.key()
    raw_value = msg.value()

    if raw_value is None:
        print(f"[WARN] Tombstone message on partition {msg.partition()} "
              f"offset {msg.offset()} — skipping.")
        return None

    key = raw_key.decode("utf-8") if isinstance(raw_key, bytes) else str(raw_key)

    try:
        value = json.loads(raw_value.decode("utf-8")
                           if isinstance(raw_value, bytes) else raw_value)
    except json.JSONDecodeError as exc:
        print(f"[ERROR] Failed to parse JSON at offset {msg.offset()}: {exc}")
        return None

    record = parse_order_event(key, value)
    return record


# ---------------------------------------------------------------------------
# Graceful shutdown
# ---------------------------------------------------------------------------
_running = True

def _shutdown(signum, frame):
    global _running
    print("\n[INFO] Shutdown signal received — stopping consumer...")
    _running = False

signal.signal(signal.SIGINT,  _shutdown)
signal.signal(signal.SIGTERM, _shutdown)


# ---------------------------------------------------------------------------
# Main consumer loop
# ---------------------------------------------------------------------------
def consume():
    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe([TOPIC])
    print(f"[INFO] Subscribed to topic '{TOPIC}' on {KAFKA_CONFIG['bootstrap.servers']}")
    print("[INFO] Waiting for messages... (Ctrl+C to stop)\n")

    total = 0

    try:
        while _running:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f"[INFO] Reached end of partition {msg.partition()} "
                          f"at offset {msg.offset()}")
                else:
                    raise KafkaException(msg.error())
                continue

            record = handle_message(msg)
            if record is None:
                consumer.commit(message=msg)
                continue

            # ── Print parsed record ──────────────────────────────────────
            total += 1
            print(f"[{total}] offset={msg.offset()} partition={msg.partition()}")
            print(f"    order_id    : {record['order_id']}")
            print(f"    event_type  : {record['event_type']}")
            print(f"    msisdn      : {record['msisdn']}")
            print(f"    iccid       : {record['iccid']}")
            print(f"    imsi        : {record['imsi']}")
            print(f"    primary     : {record['primary_intent']}")
            print(f"    secondary   : {record['secondary_intent']}")
            print(f"    offer_id    : {record['offer_id']}")
            print(f"    event_time  : {record['event_time']}")
            print()

            # ── Commit offset after successful processing ────────────────
            consumer.commit(message=msg)

    except KafkaException as exc:
        print(f"[ERROR] Kafka error: {exc}", file=sys.stderr)
        sys.exit(1)
    finally:
        print(f"[INFO] Closing consumer. Total messages processed: {total}")
        consumer.close()


if __name__ == "__main__":
    consume()