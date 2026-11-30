# 업비트 WebSocket 체결(trade) 데이터를 받아 Kafka로 보내는 수집기.

import asyncio
import json
import logging
import signal
import time
import uuid

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake

from config import settings
from kafka_client import TradeProducer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s | %(message)s",
)
log = logging.getLogger("producer")


class Stats:
    # 초당 수신 건수 등을 모으는 집계기

    def __init__(self) -> None:
        self.total = 0
        self.reconnects = 0
        self.skipped = 0
        self.peak_per_sec = 0
        self._window_counts: dict[int, int] = {}

    def record(self) -> None:
        self.total += 1
        sec = int(time.time())
        self._window_counts[sec] = self._window_counts.get(sec, 0) + 1

    def flush_window(self) -> tuple[float, int]:
        # 지난 구간의 평균 초당 건수, 최대 초당 건수를 반환하고 구간을 비움
        now = int(time.time())
        done = {s: c for s, c in self._window_counts.items() if s < now}
        self._window_counts = {s: c for s, c in self._window_counts.items() if s >= now}
        if not done:
            return 0.0, 0
        span = max(done) - min(done) + 1
        window_max = max(done.values())
        self.peak_per_sec = max(self.peak_per_sec, window_max)
        return sum(done.values()) / span, window_max


def subscribe_message(markets: list[str]) -> str:
    return json.dumps(
        [
            {"ticket": f"trade-pipeline-{uuid.uuid4()}"},
            {"type": "trade", "codes": markets},
            {"format": "DEFAULT"},
        ]
    )


def handle_message(raw: bytes | str, producer: TradeProducer, stats: Stats) -> None:
    data = json.loads(raw)
    if data.get("type") != "trade":
        # 에러 응답 등 체결이 아닌 메시지
        stats.skipped += 1
        log.warning("체결이 아닌 메시지: %s", data)
        return
    # 수신 시각을 함께 저장
    data["received_at"] = int(time.time() * 1000)
    producer.send(key=data["code"], value=data)
    stats.record()


async def stream_trades(producer: TradeProducer, stats: Stats) -> None:
    # 끊기면 백오프(1, 2, 4 ... 최대 30초)로 재연결
    backoff = 1
    while True:
        try:
            async with connect(
                settings.upbit_ws_url,
                ping_interval=20,  # 업비트는 일정 시간 데이터가 없으면 연결을 끊음 → ping으로 유지
                ping_timeout=20,
                max_size=2**20,
            ) as ws:
                await ws.send(subscribe_message(settings.markets))
                log.info("연결됨: %d개 종목 구독 %s", len(settings.markets), settings.markets)
                backoff = 1
                async for raw in ws:
                    handle_message(raw, producer, stats)
        except (ConnectionClosed, InvalidHandshake, OSError) as e:
            stats.reconnects += 1
            log.warning("연결 끊김 (%s). %d초 후 재연결 (누적 %d회)", e, backoff, stats.reconnects)
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, settings.max_backoff_sec)


async def report_stats(producer: TradeProducer, stats: Stats) -> None:
    while True:
        await asyncio.sleep(settings.stats_interval_sec)
        avg, window_max = stats.flush_window()
        log.info(
            "수신 %.1f건/초 (구간 최대 %d, 전체 최대 %d) | 누적 %d | 전송 성공 %d 실패 %d 대기 %d | 재연결 %d",
            avg, window_max, stats.peak_per_sec, stats.total,
            producer.delivered, producer.failed, producer.pending(), stats.reconnects,
        )


async def main() -> None:
    producer = TradeProducer(settings.kafka_bootstrap_servers, settings.kafka_topic)
    stats = Stats()
    log.info("Kafka %s / 토픽 %s", settings.kafka_bootstrap_servers, settings.kafka_topic)

    # docker stop(SIGTERM)도 Ctrl+C와 똑같이 정상 종료하도록 처리
    current = asyncio.current_task()
    try:
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, current.cancel)
    except NotImplementedError:  # Windows
        pass

    try:
        await asyncio.gather(stream_trades(producer, stats), report_stats(producer, stats))
    except asyncio.CancelledError:
        pass
    finally:
        log.info("종료 중: 남은 메시지 전송")
        producer.flush()
        log.info("종료: 누적 수신 %d, 전송 성공 %d, 실패 %d, 최대 %d건/초",
                 stats.total, producer.delivered, producer.failed, stats.peak_per_sec)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
