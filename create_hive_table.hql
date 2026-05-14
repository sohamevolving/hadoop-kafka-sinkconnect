-- =============================================================================
-- Hive External Table — OrderCompletion
-- Mirrors the Kafka topic schema using nested STRUCT types.
-- Data is written by the Kafka Connect HDFS Sink as Parquet files under
-- /user/hive/warehouse/OrderCompletion/
-- =============================================================================

-- Drop if re-creating
DROP TABLE IF EXISTS default.order_completion;

CREATE EXTERNAL TABLE default.OrderCompletion (
    eventId STRING,
    eventTime STRING,
    eventType STRING,
    domain STRING,
    title STRING,
    description STRING,
    event STRUCT<
        `order`: STRUCT<
            primaryIntent: STRING,
            secondaryIntent: STRING,
            serviceOrder: STRUCT<
                serviceOrderId: STRING,
                service: ARRAY<STRUCT<externalIdType: STRING, externalIdTypeValue: STRING>>
            >,
            productOfferingId: ARRAY<BIGINT>,
            accountCategoryId: INT,
            accountSegmentId: INT,
            serviceInternalId: BIGINT,
            serviceInternalIdResets: INT,
            offerId: BIGINT,
            creatorStoreId: STRING,
            accountInternalId: BIGINT,
            orderId: STRING,
            createWho: STRING,
            customerPreferredDate: STRING,
            createDt: STRING,
            orderTypeId: INT
        >
    >
)
PARTITIONED BY (`partition` INT) -- Backticks added here
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/user/hive/warehouse/OrderCompletion';



-- =============================================================================
-- Useful queries
-- =============================================================================

-- Count total records
-- SELECT COUNT(*) FROM default.OrderCompletion;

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
-- FROM default.OrderCompletion
-- ORDER BY eventTime DESC
-- LIMIT 20;

-- Extract MSISDN / ICCID / IMSI from the service array
-- SELECT
--     event.order.orderId,
--     si.externalIdType,
--     si.externalIdTypeValue
-- FROM default.OrderCompletion
-- LATERAL VIEW EXPLODE(event.order.serviceOrder.service) t AS si
-- WHERE si.externalIdType IN ('MSISDN', 'ICCID', 'IMSI');

-- Filter by intent
-- SELECT
--     event.order.orderId,
--     event.order.primaryIntent,
--     event.order.secondaryIntent,
--     eventTime
-- FROM default.OrderCompletion
-- WHERE event.order.primaryIntent = 'SRVCHG'
--   AND event.order.secondaryIntent = 'UNSUBSCRIBEADDONS';
