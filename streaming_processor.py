"""
Streaming Processor Module — Contentful Data Platform POC
Kafka/Kinesis/SQS patterns, event-driven processing, consumer groups.
"""
from __future__ import annotations
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional


@dataclass
class StreamEvent:
    event_id: str
    topic: str
    payload: Any
    partition: int = 0
    timestamp: float = field(default_factory=time.time)

    @classmethod
    def create(cls, topic: str, payload: Any, partition: int = 0) -> "StreamEvent":
        return cls(
            event_id=str(uuid.uuid4()),
            topic=topic,
            payload=payload,
            partition=partition,
        )


class InMemoryBroker:
    """Simulated Kafka/Kinesis-style message broker."""

    def __init__(self):
        self._topics: Dict[str, List[StreamEvent]] = defaultdict(list)
        self._offsets: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))

    def publish(self, event: StreamEvent) -> None:
        self._topics[event.topic].append(event)

    def consume(self, topic: str, group_id: str, max_records: int = 10) -> List[StreamEvent]:
        offset = self._offsets[topic][group_id]
        messages = self._topics[topic][offset: offset + max_records]
        self._offsets[topic][group_id] += len(messages)
        return messages

    def topic_size(self, topic: str) -> int:
        return len(self._topics[topic])

    def consumer_lag(self, topic: str, group_id: str) -> int:
        total = len(self._topics[topic])
        consumed = self._offsets[topic][group_id]
        return max(0, total - consumed)


class StreamConsumer:
    """Event-driven consumer with message handler."""

    def __init__(self, broker: InMemoryBroker, topic: str, group_id: str):
        self.broker = broker
        self.topic = topic
        self.group_id = group_id
        self._handlers: List[Callable[[StreamEvent], None]] = []
        self._processed = 0
        self._errors = 0

    def on_message(self, handler: Callable[[StreamEvent], None]) -> "StreamConsumer":
        self._handlers.append(handler)
        return self

    def poll(self, max_records: int = 10) -> int:
        events = self.broker.consume(self.topic, self.group_id, max_records)
        for event in events:
            for handler in self._handlers:
                try:
                    handler(event)
                    self._processed += 1
                except Exception:
                    self._errors += 1
        return len(events)

    @property
    def processed(self) -> int:
        return self._processed

    @property
    def errors(self) -> int:
        return self._errors


class StreamProcessor:
    """Stateful stream processor with windowing."""

    def __init__(self, window_size: int = 100):
        self.window_size = window_size
        self._buffer: List[Any] = []
        self._windows_processed = 0

    def ingest(self, value: Any) -> Optional[List[Any]]:
        self._buffer.append(value)
        if len(self._buffer) >= self.window_size:
            window = list(self._buffer)
            self._buffer.clear()
            self._windows_processed += 1
            return window
        return None

    def flush(self) -> List[Any]:
        remaining = list(self._buffer)
        self._buffer.clear()
        return remaining

    @property
    def buffer_size(self) -> int:
        return len(self._buffer)

    @property
    def windows_processed(self) -> int:
        return self._windows_processed


class DeadLetterQueue:
    """Captures failed events for reprocessing."""

    def __init__(self, name: str):
        self.name = name
        self._queue: List[Dict[str, Any]] = []

    def put(self, event: StreamEvent, reason: str) -> None:
        self._queue.append({"event": event, "reason": reason, "ts": time.time()})

    def drain(self, limit: int = 50) -> List[Dict[str, Any]]:
        batch = self._queue[:limit]
        self._queue = self._queue[limit:]
        return batch

    @property
    def size(self) -> int:
        return len(self._queue)
