package dev.kafkademo.compare.config;

/**
 * Every Kafka topic and RabbitMQ exchange or queue the experiments use. The Kafka topics are
 * created by topic-init from docker/kafka/topics.csv; the RabbitMQ objects are declared by {@link
 * RabbitTopologyConfig} when the service connects.
 */
public final class CompareNames {

    public static final String KAFKA_PUBSUB_TOPIC = "compare.pubsub.v1";
    public static final String KAFKA_ORDERING_TOPIC = "compare.ordering.v1";
    public static final String KAFKA_REPLAY_TOPIC = "compare.replay.v1";

    /** Fanout exchange: every bound queue gets its own copy, like a topic with many groups. */
    public static final String PUBSUB_EXCHANGE = "compare.pubsub";

    public static final String PUBSUB_QUEUE_PREFIX = "compare.pubsub.subscriber-";

    /**
     * Classic queue shared by competing consumers: the broker hands each message to one of them.
     */
    public static final String WORK_QUEUE = "compare.ordering.work";

    /** Same, but x-single-active-consumer=true: only one consumer receives at a time. */
    public static final String SINGLE_ACTIVE_QUEUE = "compare.ordering.single-active";

    /** Classic queue: a message is deleted once it is acknowledged. */
    public static final String REPLAY_CLASSIC_QUEUE = "compare.replay.classic";

    /** Stream queue (x-queue-type=stream): an append-only log readable from any offset. */
    public static final String REPLAY_STREAM_QUEUE = "compare.replay.stream";

    public static final String RETRY_EXCHANGE = "compare.retry";
    public static final String RETRY_MAIN_QUEUE = "compare.retry.main";
    public static final String RETRY_WAIT_EXCHANGE = "compare.retry.wait";
    public static final String RETRY_WAIT_QUEUE = "compare.retry.wait";
    public static final String RETRY_PARKING_QUEUE = "compare.retry.parking";
    public static final String RETRY_MAIN_KEY = "main";
    public static final String RETRY_PARKING_KEY = "parking";

    /** Header that tags every message with the run that published it. */
    public static final String RUN_ID_HEADER = "run-id";

    public static final int MAX_SUBSCRIBERS = 5;

    private CompareNames() {}

    public static String pubsubQueue(int subscriber) {
        return PUBSUB_QUEUE_PREFIX + subscriber;
    }
}
