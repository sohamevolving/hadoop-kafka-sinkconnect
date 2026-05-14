-- =============================================================================
-- Hive External Table — OrderCompletion
-- Mirrors the Kafka topic schema using nested STRUCT types.
-- Data is written by the Kafka Connect HDFS Sink as Parquet files under
-- /user/hive/warehouse/OrderCompletion/
-- =============================================================================

-- Drop if re-creating
DROP TABLE IF EXISTS default.order_completion;

CREATE EXTERNAL TABLE default.order_completion (

    -- ── Kafka message key ────────────────────────────────────────────────────
    kafka_key               STRING                  COMMENT 'Kafka message key (orderId string)',

    -- ── Top-level event envelope ─────────────────────────────────────────────
    eventId                 STRING                  COMMENT 'Unique event UUID',
    eventTime               STRING                  COMMENT 'ISO-8601 event timestamp',
    eventType               STRING                  COMMENT 'e.g. OrderStatusChange',
    domain                  STRING                  COMMENT 'e.g. Order-fulfillment',
    title                   STRING,
    description             STRING,

    -- ── Nested event payload ─────────────────────────────────────────────────
    event STRUCT<
        order: STRUCT<
            primaryIntent           : STRING,
            secondaryIntent         : STRING,

            serviceOrder: STRUCT<
                serviceOrderId      : STRING,
                service             : ARRAY<
                    STRUCT<
                        externalIdType      : STRING,
                        externalIdTypeValue : STRING
                    >
                >
            >,

            productOfferingId       : ARRAY<BIGINT>,
            accountCategoryId       : INT,
            accountSegmentId        : INT,
            serviceInternalId       : BIGINT,
            serviceInternalIdResets : INT,
            offerId                 : BIGINT,
            creatorStoreId          : STRING,
            accountInternalId       : BIGINT,
            orderId                 : STRING,
            createWho               : STRING,
            customerPreferredDate   : STRING,
            createDt                : STRING,
            orderTypeId             : INT
        >
    >                                               COMMENT 'Full nested order event payload'

)
STORED AS PARQUET
LOCATION '/user/hive/warehouse/OrderCompletion'
TBLPROPERTIES (
    'parquet.compression' = 'SNAPPY',
    'comment'             = 'External table over Kafka Connect HDFS sink output for OrderCompletion topic'
);


-- =============================================================================
-- Useful queries
-- =============================================================================

-- Count total records
-- SELECT COUNT(*) FROM default.order_completion;

-- Inspect latest events
-- SELECT
--     kafka_key,
--     eventId,
--     eventTime,
--     eventType,
--     event.order.orderId,
--     event.order.primaryIntent,
--     event.order.secondaryIntent,
--     event.order.offerId,
--     event.order.accountInternalId,
--     event.order.serviceOrder.serviceOrderId
-- FROM default.order_completion
-- ORDER BY eventTime DESC
-- LIMIT 20;

-- Extract MSISDN / ICCID / IMSI from the service array
-- SELECT
--     event.order.orderId,
--     si.externalIdType,
--     si.externalIdTypeValue
-- FROM default.order_completion
-- LATERAL VIEW EXPLODE(event.order.serviceOrder.service) t AS si
-- WHERE si.externalIdType IN ('MSISDN', 'ICCID', 'IMSI');

-- Filter by intent
-- SELECT
--     event.order.orderId,
--     event.order.primaryIntent,
--     event.order.secondaryIntent,
--     eventTime
-- FROM default.order_completion
-- WHERE event.order.primaryIntent = 'SRVCHG'
--   AND event.order.secondaryIntent = 'UNSUBSCRIBEADDONS';
