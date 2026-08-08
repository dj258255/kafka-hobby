package kafkahobby.net;

import kafkahobby.handler.ApiVersionsHandler;
import kafkahobby.proto.ApiKeys;
import kafkahobby.proto.KafkaRequest;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;

/**
 * 한 연결에서 Kafka 요청 프레임을 읽고 응답 프레임을 쓴다.
 *
 * 와이어 프레이밍(이 부분은 그냥 배관이라 다 구현해뒀다):
 *   [ 4바이트 빅엔디언 길이 N ][ N 바이트 payload ]
 * 요청 payload = 요청 헤더 + 요청 body.
 * 응답 payload = 응답 헤더(correlation_id) + 응답 body.
 *
 * 흥미로운 부분 — 요청 헤더 디코딩과 ApiVersions body 인코딩 — 은
 * KafkaRequest.parse()와 ApiVersionsHandler에 위임했고, 거기에 네 TODO가 있다.
 */
public class ConnectionHandler {
    private final Socket socket;

    public ConnectionHandler(Socket socket) {
        this.socket = socket;
    }

    public void handle() {
        try (DataInputStream in = new DataInputStream(socket.getInputStream());
             DataOutputStream out = new DataOutputStream(socket.getOutputStream())) {
            while (true) {
                byte[] requestPayload = readFrame(in);        // 클라이언트가 떠나면 EOF를 던진다
                byte[] responsePayload = process(requestPayload);
                writeFrame(out, responsePayload);
                out.flush();
            }
        } catch (EOFException eof) {
            // 클라이언트가 연결을 닫음 — 정상
        } catch (RuntimeException notImplemented) {
            System.out.println("[conn] " + notImplemented.getMessage()
                    + "  <- 이 TODO를 구현하고 다시 실행하세요");
        } catch (IOException e) {
            System.out.println("[conn] error: " + e.getMessage());
        }
    }

    /** 요청 payload 하나를 알맞은 핸들러로 보내고 응답 payload를 돌려준다. */
    private byte[] process(byte[] requestPayload) throws IOException {
        KafkaRequest req = KafkaRequest.parse(requestPayload);   // <-- 네 TODO #1
        System.out.printf("[conn] apiKey=%d apiVersion=%d correlationId=%d%n",
                req.apiKey(), req.apiVersion(), req.correlationId());

        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        DataOutputStream w = new DataOutputStream(payload);
        w.writeInt(req.correlationId());                         // 응답 헤더 (v0)

        byte[] body;
        if (req.apiKey() == ApiKeys.API_VERSIONS) {
            body = new ApiVersionsHandler().buildResponseBody(req);   // <-- 네 TODO #2
        } else {
            body = new byte[0];                                  // 모르는 API: 일단 빈 body
        }
        w.write(body);
        return payload.toByteArray();
    }

    private byte[] readFrame(DataInputStream in) throws IOException {
        int length = in.readInt();                               // 4바이트 빅엔디언 길이
        if (length < 0 || length > 100 * 1024 * 1024) {
            throw new IOException("bad frame length: " + length);
        }
        byte[] payload = new byte[length];
        in.readFully(payload);
        return payload;
    }

    private void writeFrame(DataOutputStream out, byte[] payload) throws IOException {
        out.writeInt(payload.length);                            // 길이 프리픽스
        out.write(payload);
    }
}
