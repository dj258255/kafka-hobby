package kafkahobby.proto;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;

/**
 * 파싱된 Kafka 요청 헤더.
 *
 * Kafka 요청 헤더(단순화 — 앞 세 필드만 읽는다):
 *   api_key        INT16   어떤 API인지 (예: 18 = ApiVersions)
 *   api_version    INT16   클라이언트가 쓰는 그 API의 버전
 *   correlation_id INT32   클라이언트가 고른 번호. 브로커가 그대로 돌려줘야 함
 *   client_id      NULLABLE_STRING   <- 지금은 무시 (Track A 심화)
 *   tag_buffer     (flexible 버전)   <- 지금은 무시 (Track A 심화)
 *
 * 모든 정수는 빅엔디언(네트워크 바이트 순서)이다 — DataInputStream.readShort()(INT16)와
 * readInt()(INT32)가 정확히 그렇게 디코딩한다.
 */
public record KafkaRequest(short apiKey, short apiVersion, int correlationId) {

    public static KafkaRequest parse(byte[] payload) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));

        // ===== 네 TODO #1 (Track A — 첫 번째 과제) =====
        //   `in`에서 헤더 세 필드를 순서대로 읽어서 반환하세요:
        //       short apiKey        = in.readShort();   // INT16
        //       short apiVersion    = in.readShort();   // INT16
        //       int   correlationId = in.readInt();     // INT32
        //       return new KafkaRequest(apiKey, apiVersion, correlationId);
        //
        //   왜 중요한가: 이 순간이 "Kafka를 말하기" 시작하는 지점이다 — 소켓에서 온
        //   raw 바이트를 구조화된 요청으로 바꾸는 것. 필드 순서와 크기만 맞으면
        //   프로토콜 전체가 열린다. (SCENARIO.md 참고)
        // ================================================
        throw new UnsupportedOperationException("TODO #1: 요청 헤더를 파싱하세요 (KafkaRequest.parse)");
    }
}
