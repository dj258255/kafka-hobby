# kafka-hobby — plain JDK 빌드 (Gradle 불필요)
# 필요: PATH에 JDK (javac / java). Java 17+.

OUT  := out
SRC  := $(shell find src -name '*.java')
SIM  := $(shell find sim -name '*.java')
PORT ?= 9092

.PHONY: build run sim test clean

## 브로커 + 시뮬레이터를 out/ 에 컴파일
build:
	@mkdir -p $(OUT)
	javac -d $(OUT) $(SRC) $(SIM)

## 브로커를 포그라운드로 실행 (Ctrl-C로 종료)
run: build
	java -cp $(OUT) kafkahobby.Main $(PORT)

## 실행 중인 브로커에 상황 시뮬레이션을 붙인다 (브로커가 켜져 있어야 함)
sim: build
	java -cp $(OUT) kafkahobby.sim.ClientSimulator localhost $(PORT)

## 자동: 브로커를 백그라운드로 띄우고 → 시뮬레이션 실행 → 브로커 종료
test: build
	@java -cp $(OUT) kafkahobby.Main $(PORT) & echo $$! > .broker.pid; \
	sleep 1; \
	java -cp $(OUT) kafkahobby.sim.ClientSimulator localhost $(PORT); \
	status=$$?; \
	kill `cat .broker.pid` 2>/dev/null; rm -f .broker.pid; \
	exit $$status

clean:
	rm -rf $(OUT) .broker.pid
