import os
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

# 로컬 실행 시 .env를 읽음 (컨테이너에서는 compose가 환경변수를 넣어 줌)
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

DEFAULT_MARKETS = "KRW-BTC,KRW-ETH,KRW-XRP,KRW-SOL,KRW-DOGE"


def _markets() -> list[str]:
    raw = os.getenv("UPBIT_MARKETS") or DEFAULT_MARKETS
    return [m.strip().upper() for m in raw.split(",") if m.strip()]


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "upbit-trades")
    upbit_ws_url: str = os.getenv("UPBIT_WS_URL", "wss://api.upbit.com/websocket/v1")
    markets: list[str] = field(default_factory=_markets)
    stats_interval_sec: int = int(os.getenv("STATS_INTERVAL_SEC", "10"))
    max_backoff_sec: int = int(os.getenv("MAX_BACKOFF_SEC", "30"))


settings = Settings()
