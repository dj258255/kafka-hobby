package kafkahobby.sim;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;

/**
 * 상황 시뮬레이션 (SCENARIO.md 참고).
 *
 * 진짜 Kafka 클라이언트가 맨 처음 하는 일을 흉내낸다: 브로커에 붙어서 "너 어떤 API 버전을
 * 지원해?"라고 묻는 것(ApiVersions). 그리고 브로커의 답을 검사해 PASS/FAIL을 찍는다 —
 * Track A용 작은 테스트 스위트다.
 *
 *   make run    # 터미널 1: 브로커 실행
 *   make sim    # 터미널 2: 이 시뮬레이션 실행
 *   make test   # 또는 둘을 자동으로
 *
 * TODO #1(KafkaRequest.parse)과 TODO #2(ApiVersionsHandler.buildResponseBody)를 구현할
 * 때까지 요란하게 실패한다. 그 red -> green 루프가 곧 공부다.
 */
public class ClientSimulator {

    private static final short API_VERSIONS = 18;

    public static void main(String[] args) throws IOException {
        String host = args.length > 0 ? args[0] : "localhost";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 9092;

        int failures = 0;
        try (Socket socket = new Socket(host, port);
             DataOutputStream out = new DataOutputStream(socket.getOutputStream());
             DataInputStream in = new DataInputStream(socket.getInputStream())) {

            System.out.println("[sim] connected to " + host + ":" + port);

            // --- 알아볼 수 있는 correlation id를 넣어 ApiVersions 요청을 보낸다 ---
            int correlationId = 42;
            byte[] request = buildRequestHeader(API_VERSIONS, (short) 4, correlationId);
            out.writeInt(request.length);   // 길이 프리픽스
            out.write(request);
            out.flush();
            System.out.println("[sim] sent ApiVersions request (correlationId=" + correlationId + ")");

            // --- 응답 프레임을 읽는다: [ 길이 ][ correlation_id | body ] ---
            int len = in.readInt();
            byte[] resp = new byte[len];
            in.readFully(resp);
            DataInputStream body = new DataInputStream(new ByteArrayInputStream(resp));

            // 체크 1: 브로커가 우리 correlation id를 그대로 돌려줘야 한다 (응답 헤더)
            int echoed = body.readInt();
            failures += check("correlation id echoed", echoed == correlationId,
                    "expected " + correlationId + " got " + echoed);

            // 체크 2: error_code == 0
            short errorCode = body.readShort();
            failures += check("error_code == 0", errorCode == 0, "got " + errorCode);

            // 체크 3: 브로커가 최소 하나의 API를(ApiVersions(18) 포함) 광고해야 한다
            int numApiKeys = body.readInt();
            failures += check("advertises >= 1 api key", numApiKeys >= 1, "got " + numApiKeys);
            boolean sawApiVersions = false;
            for (int i = 0; i < numApiKeys; i++) {
                short apiKey = body.readShort();
                short min = body.readShort();
                short max = body.readShort();
                if (apiKey == API_VERSIONS) sawApiVersions = true;
                System.out.printf("[sim]   broker supports apiKey=%d (v%d..v%d)%n", apiKey, min, max);
            }
            failures += check("advertises ApiVersions(18)", sawApiVersions, "not in list");

        } catch (IOException e) {
            System.out.println("[sim] connection/protocol error: " + e.getMessage()
                    + "  (브로커가 실행 중이고, TODO가 구현됐나요?)");
            System.exit(1);
        }

        System.out.println();
        if (failures == 0) {
            System.out.println("[sim] ALL CHECKS PASSED  --  Track A 핸드셰이크 동작. 통과!");
        } else {
            System.out.println("[sim] " + failures + " CHECK(S) FAILED  --  계속 가자.");
            System.exit(1);
        }
    }

    /** 요청 payload를 만든다: 헤더(api_key, api_version, correlation_id)만. */
    private static byte[] buildRequestHeader(short apiKey, short apiVersion, int correlationId)
            throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream w = new DataOutputStream(buf);
        w.writeShort(apiKey);          // INT16
        w.writeShort(apiVersion);      // INT16
        w.writeInt(correlationId);     // INT32
        // (진짜 클라이언트는 여기서 client_id + tagged field도 보낸다. 우리는 지금 세 필드만
        //  읽는 KafkaRequest.parse에 맞춰 최소한으로 유지한다)
        return buf.toByteArray();
    }

    private static int check(String name, boolean ok, String detail) {
        System.out.println((ok ? "  PASS  " : "  FAIL  ") + name + (ok ? "" : "   (" + detail + ")"));
        return ok ? 0 : 1;
    }
}
