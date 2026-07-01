# kafka-hobby 로드맵 (트랙별)

진행 상황 한눈에. 트랙 문자로 나누고, 각 항목 뒤에 **실제 Kafka 대응**과 **어떤 분산 개념을 배우나**를 붙인다.
단계 번호(#N)는 CodeCrafters "Build Your Own Kafka" 트랙과 대응(단일 브로커까지). 트랙 D부터는 CodeCrafters 밖 = **진짜 분산 자작**.

현재: **설계 단계. 코드 없음.**

> 두 국면으로 나뉜다 — **단일 브로커**(트랙 A~C: 프로토콜 + 로그 저장 + 프로듀서/컨슈머)로
> Kafka의 뼈대를 세우고, **다중 브로커**(트랙 D~E: 복제 + 합의)로 진짜 분산 시스템이 된다.
> A~C가 "동작하는 카프카", D~E가 "분산 카프카". 분산 학습의 알맹이는 D~E에 있다.

---

# 국면 1 — 단일 브로커 (뼈대)

## 트랙 A — 와이어 프로토콜 + 서버  · CodeCrafters #1~7

Kafka는 커스텀 이진 프로토콜을 쓴다. 여기가 전부의 입구.
- [ ] **A1. TCP 바인드** (#1) — `ServerSocketChannel`로 9092 리슨
- [ ] **A2. Correlation ID 파싱/응답** (#2·3) — 요청/응답 매칭용 ID. 이진 프로토콜 헤더 감 잡기
- [ ] **A3. `ApiVersions` 핸들** (#4·5) — 클라이언트-브로커 버전 협상. *Kafka 프로토콜의 핸드셰이크*
- [ ] **A4. 순차 -> 동시 요청 처리** (#6·7) — 다중 클라이언트. (redis-hobby 이벤트 루프 경험 재활용)

## 트랙 B — 로그 저장 + 토픽/파티션  · #8~18

**이 프로젝트의 심장.** append-only 로그 = 네 WAL의 확장판.
- [ ] **B1. 로그 세그먼트 저장** — 파티션 = 세그먼트 파일들. 파일명이 **base offset**(예: `00000000000000000000.log`), 크기 차면 롤링해 새 세그먼트. 레코드를 순차 append하고 **offset** 부여. *db-hobby WAL 재활용 지점*
- [ ] **B2. offset 인덱스(`.index`) + 시간 인덱스(`.timeindex`)** — `.index`는 relative offset(4B)->파일 위치(4B) 희소 매핑으로 O(log n) 탐색(전체 스캔 회피). `.timeindex`는 timestamp(8B)->offset(4B). *db-hobby B+Tree 감각 — 근데 훨씬 단순(정렬된 append-only라 이진탐색)*
- [ ] **B3. `DescribeTopicPartitions`** (#8~12) — 토픽/파티션 메타데이터 조회(미지/단일/다중/다토픽)
- [ ] **B4. `Fetch` (디스크에서 읽기)** (#13~18) — 컨슈머가 offset부터 레코드를 읽음. 로그 저장과 연결

## 트랙 C — 프로듀스 + 컨슈머 의미론  · #19~25 + 그 너머

- [ ] **C1. `Produce` (레코드 쓰기)** (#19~23) — 유효성 검증 -> 로그에 append -> offset 반환
- [ ] **C2. 다중 파티션/토픽 분산** (#24·25) — 키 해싱으로 파티션 라우팅. *파티셔닝의 시작*
- [ ] **C3. 컨슈머 그룹 + offset 커밋** — 그룹 내 파티션 분배(rebalance), 어디까지 읽었나 저장. `GroupCoordinator`
- [ ] **C4. 전달 보장** — at-least-once(기본) -> 프로듀서 **멱등성**(producer id + sequence 번호로 중복 제거, 실제 Kafka는 `.snapshot`에 producer state 저장) -> exactly-once 맛보기. *delivery semantics*

---

# 국면 2 — 다중 브로커 (진짜 분산) · CodeCrafters 밖, 여기가 핵심

## 트랙 D — 복제 (replication)

노드가 여러 개가 되는 순간. **분산 시스템 첫 알맹이.**
- [ ] **D1. leader-follower 복제** — 파티션마다 리더 1 + 팔로워 N. 팔로워가 리더 로그를 fetch해 따라감. `ReplicaFetcherThread`
- [ ] **D2. High Watermark(HW) + ISR** — **HW = 모든 ISR이 복제 완료한 offset. 컨슈머는 HW까지만 읽힌다**(안 커밋된 레코드 노출 방지). ISR = 리더를 충분히 따라잡은 복제본 집합, 뒤처지면 방출. *분산 일관성의 핵심 장치*
- [ ] **D3. `acks` + `min.insync.replicas`** — 몇 개가 받아야 커밋? *CAP·쿼럼을 손으로*. acks=0/1/all의 내구성 vs 지연 트레이드
- [ ] **D4. 리더 장애 -> 새 리더 선출 + leader epoch** — 리더 죽으면 ISR 중 하나 승격. `leader-epoch-checkpoint`로 "몇 번째 리더의 어느 offset부터"를 기록해 로그 불일치(divergence) 방지. *장애 내성의 진짜 디테일*

## 트랙 E — 합의 (consensus) = Raft/KRaft

"누가 리더냐, 파티션이 어디 있냐" 같은 메타데이터를 노드들이 **합의**로 정한다.
**여기서 Raft를 직접 구현하게 된다** — etcd·Consul·CockroachDB의 심장.
- [ ] **E1. Raft 리더 선출** — term, 투표, 하트비트, 랜덤 타임아웃. *분단에도 리더는 하나*
- [ ] **E2. Raft 로그 복제** — 메타데이터 변경을 Raft 로그로 복제, 과반 커밋. *로그 복제 = 또 로그다*
- [ ] **E3. KRaft 컨트롤러** — 위 Raft를 브로커/파티션 메타데이터에 연결(ZooKeeper 없이). 메타데이터 자체를 `__cluster_metadata`라는 **내부 토픽(=또 로그)**으로 모든 노드에 복제. 실제 최신 Kafka 구조 — *"로그로 로그를 관리한다"는 재귀가 아름다운 지점*
- [ ] **E4. 네트워크 분단/재조인 테스트** — 노드 죽이고 살리며 일관성 검증. *분산의 진짜 시험*

## 트랙 F — 성능/현실 (선택)

- [ ] **배치 + 압축** — 레코드 배치 전송, gzip/lz4
- [ ] **zero-copy(`sendfile`)** — 디스크 -> 소켓 커널 직행. Kafka 처리량의 비결
- [ ] **page cache 활용** — 왜 Kafka가 JVM 힙 대신 OS page cache에 기대는가
- [ ] **retention / log compaction** — 시간·크기 기반 삭제, 키별 최신만 남기기

---

## 추천 순서

1. **트랙 A -> B -> C1·C2** — "단일 브로커 카프카" 완성. produce/fetch가 실제로 도는 지점까지.
2. **트랙 D (복제)** — 노드를 둘로. **분산의 첫 실감.** 여기까지가 포트폴리오 최소 완성형("분산 로그 만들었다").
3. **트랙 E (Raft)** — 합의 직접 구현. **분산 시스템의 왕관.** 시간 많이 드는 대신 배움이 가장 큼.
4. C3·C4·F는 사이사이.

> **예열 경로:** redis-hobby 트랙 A(이벤트 루프)·B3(streams=미니 로그)·E(복제)를 먼저 하면
> kafka-hobby의 A(서버)·B(로그)·D(복제)가 훨씬 수월하다. Redis에서 네트워크·로그·복제 근육을
> 예열하고, Kafka에서 **파티션·합의**라는 진짜 분산에만 집중하는 게 최적 코스.

---

## 참고 자료 (레퍼런스)

- **Jay Kreps, "The Log"** (필독 — 로그가 왜 분산의 통합 추상인가) — <https://engineering.linkedin.com/distributed-systems/log-what-every-software-engineer-should-know-about-real-time-datas-unifying>
- **Raft 논문 + 시각화** — <https://raft.github.io/> · 논문: <https://raft.github.io/raft.pdf>
- **Kafka 저장 내부(세그먼트/인덱스/리텐션)** — <https://strimzi.io/blog/2021/12/17/kafka-segment-retention/> · <https://rohithsankepally.github.io/Kafka-Storage-Internals/>
- **KRaft 저장/메타데이터** — <https://medium.com/@prakashpsgcse/kraft-kafka-storage-internals-a-look-at-storage-and-metadata-directories-7dbbd4d17f2d>
- **Kafka 프로토콜 가이드** (와이어 포맷) — <https://kafka.apache.org/protocol>
- **CodeCrafters "Build Your Own Kafka"** (단계별 자동채점) — <https://codecrafters.io/kafka>
- **MIT 6.5840** (Raft를 처음부터 랩으로) — <https://pdos.csail.mit.edu/6.824/>
- **참고 구현** — Go-Kafka: <https://github.com/quangh33/Go-Kafka>
