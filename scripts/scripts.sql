CREATE STREAM messages_stream (
    userId STRING,
    recipientId STRING,
    message STRING,
    timeStamp STRING
) WITH (
    KAFKA_TOPIC='messages',
    VALUE_FORMAT='JSON',
    PARTITIONS=2
);

CREATE TABLE MESSAGES_TOTAL AS
SELECT COUNT(*) AS TOTAL
FROM messages_stream;