import json
import logging

from confluent_kafka import KafkaError, Message, Producer

log = logging.getLogger(__name__)


class TradeProducer:
    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        self.topic = topic
        self.delivered = 0
        self.failed = 0
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "upbit-trade-producer",
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 20,
                "compression.type": "lz4",
            }
        )

    def _on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self.failed += 1
            log.error("전송 실패 key=%s err=%s", msg.key(), err)
        else:
            self.delivered += 1

    def send(self, key: str, value: dict) -> None:
        payload = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
        while True:
            try:
                self._producer.produce(
                    self.topic,
                    key=key.encode(),
                    value=payload,
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:
                # 로컬 전송 버퍼가 꽉 찼을 때: 전송 완료를 처리하며 잠깐 기다린 뒤 재시도
                log.warning("Producer 버퍼 가득 참, 대기 후 재시도")
                self._producer.poll(1)
        # 전송 완료 콜백(_on_delivery)을 처리
        self._producer.poll(0)

    def pending(self) -> int:
        """아직 브로커 확인을 받지 못한 메시지 수."""
        return len(self._producer)

    def flush(self, timeout: float = 10.0) -> int:
        remaining = self._producer.flush(timeout)
        if remaining:
            log.warning("종료 시 미전송 메시지 %d건", remaining)
        return remaining
