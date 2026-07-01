# kafka-hobby

밑바닥부터 직접 구현하는 **분산 이벤트 로그(메시징 시스템)** — 실제 Apache Kafka가
어떻게 *append-only 로그를 여러 노드에 복제*하는지를 해부하는 학습 프로젝트.
Kafka 이진 와이어 프로토콜, 세그먼트 로그 저장, 파티션/토픽, 프로듀서·컨슈머,
복제(ISR), 그리고 메타데이터 **합의(Raft/KRaft)**까지.

이 프로젝트는 새로운 걸 발명하려는 게 아니다. **실제 Kafka의 구조를 정확히 재현**해서
"분산 시스템의 핵심(복제·합의·파티션)"을 코드로 몸에 새기는 게 목표다. **내 첫 분산 시스템.**

> **언어:** 진짜 Kafka가 **JVM(Java/Scala)**이라 언어까지 미러링한다 — **Java**로 구현.
> 실제 Kafka 소스와 개념·용어가 1:1로 맞아 대조 학습에 최적.

> **자작 스택에서의 위치:** `db-hobby`의 **WAL을 주인공으로 승격**시킨 프로젝트다.
> 나는 이미 단일 노드 append-only 로그(WAL)를 만들어봤다 — 여기서 새로 쓰는 근육은
> 그 로그를 **여러 노드로 복제·파티셔닝하고, 노드들이 합의를 보는 것** = 순수 분산.

---

## 핵심 통찰: Kafka = "분산된 append-only 로그"

Kafka 창시자 Jay Kreps의 유명한 글 *"The Log"*의 요지: **로그는 DB·복제·스트림 처리를
관통하는 단 하나의 통합 추상**이다. 레코드를 맨 뒤에 순서대로 붙이고(append-only), 각
레코드에 단조 증가하는 **offset**을 준다. 그게 전부다.

- **왜 빠른가** — 순차 디스크 쓰기는 랜덤 접근보다 압도적으로 빠르다(+ page cache + zero-copy).
- **왜 강력한가** — "총 순서(total order) + 재생 가능(replay)"이 복제·장애복구·스트림처리를 전부 공짜로 만든다.
- **네 출발점** — db-hobby의 WAL이 정확히 이 로그다. 여기선 그걸 **파티션으로 쪼개고 노드로 복제**한다.

```
Topic "orders"
├── Partition 0:  [msg0][msg1][msg2][msg3]...   (append-only 로그 파일 하나)
├── Partition 1:  [msg0][msg1][msg2]...
└── Partition 2:  [msg0][msg1]...
                   ▲ offset 0,1,2...  (파티션 내에서만 순서 보장)
```

## Quick start (목표 모습)

진짜 Kafka 클라이언트/프로토콜과 호환되는 브로커가 목표.

```sh
$ ./kafka-hobby --broker-id 1 --port 9092 &
# produce: "orders" 토픽 파티션 0에 레코드 추가 -> offset 반환
# fetch:   offset 0부터 읽기 -> 레코드 스트림
```

## What's inside (아래 -> 위, bottom-up)

| 계층 | 하는 일 | Mirrors (실제 Kafka) |
|---|---|---|
| **TCP + 와이어 프로토콜** | 이진 요청/응답, `ApiVersions` 협상 | `SocketServer`, `KafkaApis` |
| **로그 저장 엔진** | append-only 세그먼트 파일 + offset 인덱스 | `Log`, `LogSegment`, `.index` |
| **파티션 / 토픽** | 토픽 = 파티션들, 파티션 = 로그 하나 | `Partition`, `UnifiedLog` |
| **프로듀서/컨슈머 경로** | `Produce`/`Fetch`, 컨슈머 그룹, offset 커밋 | `ReplicaManager`, `GroupCoordinator` |
| **복제 (ISR)** | leader-follower, in-sync replica, `acks` | `ReplicaFetcherThread` |
| **합의 (메타데이터)** | 브로커/파티션 메타데이터 합의 = **Raft** | KRaft controller (`RaftClient`) |

핵심 사실: **모든 것은 파티션 = 로그 파일 하나 위에 얹힌다.** 그 로그를 복제하면 내구성이,
파티션으로 쪼개면 확장성이, 노드들이 합의를 보면 일관성이 나온다. 그래서 로그 저장부터 짓는다.

## 이 프로젝트로 배우는 분산 시스템 핵심

| 분산 개념 | kafka-hobby 어디서 |
|---|---|
| **복제 (replication)** | 트랙 D — leader-follower 로그 복제, ISR |
| **합의 (Raft)** | 트랙 E — KRaft 컨트롤러(리더선출 + 로그복제) |
| **파티셔닝** | 트랙 B — 토픽 파티션 |
| **장애 내성 / 리더선출** | 트랙 D·E — 브로커 다운 시 |
| **전달 보장 (delivery semantics)** | 트랙 C — at-least-once / 멱등 / exactly-once |
| **CAP / 쿼럼** | 트랙 D — `acks`, `min.insync.replicas` |

## Scope (의도된 단순화)

- 먼저 **단일 브로커**로 프로토콜 + 로그 저장을 완성하고(트랙 A~C), 그다음 **다중 브로커**로 복제·합의(트랙 D~E).
- 실제 Kafka 와이어 프로토콜의 부분집합만 구현(핵심 API: ApiVersions, Metadata, Produce, Fetch).
- 압축·트랜잭션(exactly-once의 완전형)·티어드 스토리지는 후반/선택.
- 각 계층은 테스트로 검증. 가능하면 실제 Kafka 클라이언트로 붙는 통합 테스트를 지향.

자세한 단계는 `ROADMAP.md` 참고.

## License

MIT
