package kafkahobby.handler;

import kafkahobby.proto.ApiKeys;
import kafkahobby.proto.KafkaRequest;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/**
 * ApiVersions 응답의 BODY를 만든다 (correlation_id 헤더는 ConnectionHandler가 이미 썼고,
 * 너는 그 뒤에 오는 것만 만든다).
 *
 * ApiVersions는 모든 클라이언트가 맨 처음 보내는 요청이다 — Produce나 Fetch를 하기 전에
 * 하는 버전 핸드셰이크. "이 브로커가 어떤 API를 어느 버전 범위까지 지원하나?"에 답한다.
 * (SCENARIO.md 참고)
 *
 * 우리 ClientSimulator가 이해하는 단순화된 body 레이아웃:
 *   error_code        INT16    0 = 정상, 35 = UNSUPPORTED_VERSION
 *   num_api_keys      INT32
 *   num_api_keys 번 반복:
 *       api_key       INT16
 *       min_version   INT16
 *       max_version   INT16
 *   throttle_time_ms  INT32    (우리는 0)
 *
 * 참고 (Track A 심화): 진짜 Kafka는 flexible 버전(v3+)에서 COMPACT_ARRAY(varint 길이)와
 * tagged field를 쓴다. 나중에 이 단순 레이아웃을 진짜 포맷으로 바꾸면 실제 Kafka 클라이언트가
 * 붙는다. 지금은 우리 클라이언트를 통과시키는 게 목표다.
 */
public class ApiVersionsHandler {

    // 이 브로커가 지원한다고 주장하는 ApiVersions API의 버전 범위.
    private static final short MIN_SUPPORTED = 0;
    private static final short MAX_SUPPORTED = 4;

    public byte[] buildResponseBody(KafkaRequest req) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(buf);

        // ===== 네 TODO #2 (Track A — 두 번째 과제) =====
        //   위 레이아웃 주석에 적힌 body를 쓰세요. 최소한 이 브로커가 ApiVersions API
        //   자체를 지원한다고 광고하면 됩니다:
        //       out.writeShort(0);                    // error_code = 정상
        //       out.writeInt(1);                       // num_api_keys
        //       out.writeShort(ApiKeys.API_VERSIONS);  // api_key = 18
        //       out.writeShort(MIN_SUPPORTED);         // min_version
        //       out.writeShort(MAX_SUPPORTED);         // max_version
        //       out.writeInt(0);                       // throttle_time_ms
        //
        //   설계 결정(이게 진짜 선택 지점 — SCENARIO.md):
        //     req.apiVersion()이 [MIN_SUPPORTED, MAX_SUPPORTED] 범위 밖이면,
        //     대신 error_code = 35 (UNSUPPORTED_VERSION)을 써야 할까?
        //     진짜 Kafka는 그렇게 한다. 클라이언트는 어떻게 복구할까? 직접 정하고 구현하세요.
        // ================================================
        throw new UnsupportedOperationException("TODO #2: ApiVersions 응답 body를 만드세요");
    }
}
