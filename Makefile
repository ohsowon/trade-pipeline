TOPIC ?= upbit-trades
KAFKA_BIN = /opt/kafka/bin

.PHONY: up stop down clean ps logs topic consume groups producer producer-up producer-logs producer-down

## 인프라(Kafka, Kafka UI, PostgreSQL, MinIO) 실행
up:
	docker compose up -d
	docker compose logs kafka-init

## 컨테이너 일시 정지 (Kafka 데이터 유지)
stop:
	docker compose --profile producer stop

## 컨테이너 삭제 (주의: Kafka에 쌓인 메시지도 사라짐, PostgreSQL와 MinIO 볼륨은 유지)
down:
	docker compose --profile producer down

## 볼륨까지 전부 삭제 (완전 초기화)
clean:
	docker compose --profile producer down -v

ps:
	docker compose --profile producer ps

logs:
	docker compose logs -f kafka

## 토픽 정보 (파티션, 리더, offset 등)
topic:
	docker compose exec kafka $(KAFKA_BIN)/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $(TOPIC)

## 메시지 5개만 읽어 보기 (키 = 종목코드, 파티션 번호 함께 출력)
consume:
	docker compose exec kafka $(KAFKA_BIN)/kafka-console-consumer.sh \
		--bootstrap-server localhost:9092 --topic $(TOPIC) --from-beginning --max-messages 5 \
		--property print.key=true --property print.partition=true

## 컨슈머 그룹 목록과 lag
groups:
	docker compose exec kafka $(KAFKA_BIN)/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups

## 로컬 Python으로 수집기 실행 (개발용)
producer:
	cd producer && python main.py

## 수집기를 컨테이너로 상주 실행 (데이터 축적용)
producer-up:
	docker compose --profile producer up -d --build producer

producer-logs:
	docker compose logs -f producer

producer-down:
	docker compose --profile producer stop producer
