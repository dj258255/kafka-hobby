package kafkahobby;

import kafkahobby.net.BrokerServer;

/** 진입점. 주어진 포트(기본 9092)에서 브로커를 실행한다. */
public class Main {
    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9092;
        new BrokerServer(port).start();
    }
}
