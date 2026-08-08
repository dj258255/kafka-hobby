package kafkahobby.net;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;

/**
 * Track A1: TCP 포트에 바인드하고 클라이언트 연결을 받는다.
 *
 * 처음엔 SERIAL로 시작한다 — 연결 하나를 끝까지 처리하고 다음 연결을 받는다.
 * 클라이언트 하나가 핸드셰이크하는 로드맵 A1~A3 단계엔 이걸로 충분하다.
 *
 * CONCURRENT로 만드는 것(연결마다 스레드, 또는 Redis처럼 단일 스레드 NIO Selector
 * 루프)은 로드맵 A4다 — 그때를 위한 TODO를 아래에 표시해뒀다.
 */
public class BrokerServer {
    private final int port;

    public BrokerServer(int port) {
        this.port = port;
    }

    public void start() throws IOException {
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            serverSocket.setReuseAddress(true);
            System.out.println("[broker] listening on port " + port);
            while (true) {
                Socket client = serverSocket.accept();
                System.out.println("[broker] client connected: " + client.getRemoteSocketAddress());
                // TODO (로드맵 A4): 연결마다 별도 스레드(또는 Selector)로 처리해서
                // 여러 생산자·소비자가 동시에 붙을 수 있게 한다.
                // 지금은 한 번에 하나의 연결만 처리한다(serial).
                new ConnectionHandler(client).handle();
            }
        }
    }
}
