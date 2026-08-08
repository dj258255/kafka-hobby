package kafkahobby.proto;

/** 초반에 다룰 Kafka API 키들. (전체 목록: https://kafka.apache.org/protocol) */
public final class ApiKeys {
    public static final short PRODUCE = 0;
    public static final short FETCH = 1;
    public static final short METADATA = 3;
    public static final short API_VERSIONS = 18;

    private ApiKeys() {}
}
