"""
Day 07: Kafka Producer/Consumer 실습
=====================================
이 실습에서는 kafka-python의 Producer/Consumer 동작을 시뮬레이션합니다.
실제 Kafka 연결 없이 개념을 이해하고 코드 패턴을 익힙니다.
"""

from dataclasses import dataclass, field, asdict
from typing import Dict, List, Optional, Any, Callable
from enum import Enum
from datetime import datetime
from collections import defaultdict
import json
import uuid
import hashlib
import time


# ============================================================
# Part 1: 이벤트 스키마 정의
# ============================================================

@dataclass
class Message:
    """Kafka 메시지 구조"""
    key: Optional[str]
    value: Any
    topic: str
    partition: int = 0
    offset: int = 0
    timestamp: float = field(default_factory=time.time)
    headers: Dict[str, str] = field(default_factory=dict)


@dataclass
class ProducerRecord:
    """Producer 전송 결과"""
    topic: str
    partition: int
    offset: int
    timestamp: float
    success: bool = True
    error: Optional[str] = None


# ============================================================
# Part 2: Mock Kafka Broker (테스트용)
# ============================================================

class MockKafkaBroker:
    """테스트용 가상 Kafka Broker"""

    def __init__(self, num_partitions: int = 3):
        self.num_partitions = num_partitions
        # {topic: {partition: [messages]}}
        self._storage: Dict[str, Dict[int, List[Message]]] = defaultdict(
            lambda: {i: [] for i in range(num_partitions)}
        )
        # {(group_id, topic, partition): offset}
        self._committed_offsets: Dict[tuple, int] = {}

    def get_partition_for_key(self, key: str) -> int:
        """키 기반 파티션 결정"""
        if key is None:
            return 0
        hash_val = int(hashlib.md5(key.encode()).hexdigest(), 16)
        return hash_val % self.num_partitions

    def send(self, topic: str, key: Optional[str], value: Any) -> ProducerRecord:
        """메시지 저장"""
        partition = self.get_partition_for_key(key)
        offset = len(self._storage[topic][partition])

        message = Message(
            key=key,
            value=value,
            topic=topic,
            partition=partition,
            offset=offset,
        )
        self._storage[topic][partition].append(message)

        return ProducerRecord(
            topic=topic,
            partition=partition,
            offset=offset,
            timestamp=message.timestamp,
            success=True
        )

    def poll(
        self,
        topic: str,
        group_id: str,
        max_records: int = 100
    ) -> Dict[int, List[Message]]:
        """메시지 조회"""
        result = {}
        for partition in range(self.num_partitions):
            offset_key = (group_id, topic, partition)
            current_offset = self._committed_offsets.get(offset_key, 0)
            messages = self._storage[topic][partition][current_offset:current_offset + max_records]
            if messages:
                result[partition] = messages
        return result

    def commit(self, topic: str, group_id: str, partition: int, offset: int):
        """오프셋 커밋"""
        self._committed_offsets[(group_id, topic, partition)] = offset

    def get_end_offsets(self, topic: str) -> Dict[int, int]:
        """각 파티션의 마지막 오프셋"""
        return {p: len(msgs) for p, msgs in self._storage[topic].items()}


# ============================================================
# Part 3: Producer 구현
# ============================================================

class SimpleProducer:
    """간단한 Kafka Producer 시뮬레이션"""

    def __init__(
        self,
        broker: MockKafkaBroker,
        value_serializer: Callable = None,
        key_serializer: Callable = None,
        acks: str = "1",
        enable_batching: bool = False
    ):
        self.broker = broker
        self.value_serializer = value_serializer or (lambda x: json.dumps(x))
        self.key_serializer = key_serializer or (lambda x: x)
        self.acks = acks
        self.enable_batching = enable_batching

        self._batch: List[tuple] = []
        self._batch_size = 10

        # 통계
        self._sent_count = 0
        self._error_count = 0

    def send(
        self,
        topic: str,
        value: Any,
        key: Optional[str] = None,
        callback: Callable = None
    ) -> ProducerRecord:
        """
        메시지 전송

        Args:
            topic: 토픽 이름
            value: 메시지 값
            key: 메시지 키 (선택)
            callback: 전송 완료 콜백 (선택)

        Returns:
            ProducerRecord: 전송 결과
        """
        # key를 key_serializer로 직렬화
        serialized_key = self.key_serializer(key) if key else None

        # value를 value_serializer로 직렬화
        serialized_value = self.value_serializer(value)

        # broker.send()를 호출하여 메시지 전송
        record = self.broker.send(topic, serialized_key, serialized_value)

        # 전송 성공 시 _sent_count 증가
        if record.success:
            self._sent_count += 1
        else:
            self._error_count += 1

        # callback이 있으면 호출
        if callback:
            callback(record)

        return record

    def send_batch(self, topic: str, messages: List[Dict[str, Any]]) -> List[ProducerRecord]:
        """
        배치 메시지 전송

        Args:
            topic: 토픽 이름
            messages: [{"key": ..., "value": ...}] 형태의 메시지 리스트

        Returns:
            List[ProducerRecord]: 전송 결과 리스트
        """
        results = []

        # messages를 순회하며 각 메시지를 send()로 전송
        for message in messages:
            key = message.get("key")
            value = message.get("value")
            record = self.send(topic, key=key, value=value)
            results.append(record)

        return results

    def get_stats(self) -> Dict[str, int]:
        """전송 통계 반환"""
        return {
            "sent": self._sent_count,
            "errors": self._error_count
        }


# ============================================================
# Part 4: Consumer 구현
# ============================================================

class SimpleConsumer:
    """간단한 Kafka Consumer 시뮬레이션"""

    def __init__(
        self,
        broker: MockKafkaBroker,
        topic: str,
        group_id: str,
        value_deserializer: Callable = None,
        auto_commit: bool = True
    ):
        self.broker = broker
        self.topic = topic
        self.group_id = group_id
        self.value_deserializer = value_deserializer or (lambda x: json.loads(x))
        self.auto_commit = auto_commit

        # 현재 위치 추적 (커밋 전)
        self._current_offsets: Dict[int, int] = {}
        self._processed_count = 0

    def poll(self, max_records: int = 100) -> List[Message]:
        """
        메시지 폴링

        Args:
            max_records: 최대 가져올 메시지 수

        Returns:
            List[Message]: 메시지 리스트
        """
        # broker.poll()을 호출하여 메시지 가져오기
        records = self.broker.poll(self.topic, self.group_id, max_records)

        # 가져온 메시지들을 평탄화
        messages = []
        for partition, msgs in records.items():
            for msg in msgs:
                messages.append(msg)
                # 각 파티션의 마지막 오프셋을 저장
                self._current_offsets[partition] = msg.offset + 1

        # 역직렬화된 value로 메시지 업데이트
        for message in messages:
            try:
                message.value = self.value_deserializer(message.value)
            except:
                pass

        return messages

    def commit(self):
        """
        현재 오프셋 커밋
        """
        # _current_offsets의 각 파티션에 대해 broker.commit() 호출
        for partition, offset in self._current_offsets.items():
            self.broker.commit(self.topic, self.group_id, partition, offset)

    def process_messages(
        self,
        handler: Callable[[Message], None],
        max_messages: int = 100,
        commit_every: int = 10
    ) -> int:
        """
        메시지 처리 루프

        Args:
            handler: 메시지 처리 함수
            max_messages: 최대 처리할 메시지 수
            commit_every: N개 메시지마다 커밋

        Returns:
            int: 처리한 메시지 수
        """
        count = 0

        while count < max_messages:
            messages = self.poll(max_records=commit_every)

            if not messages:
                break

            for message in messages:
                # TODO: handler 함수로 메시지 처리
                pass  # TODO: 구현하세요

                count += 1
                self._processed_count += 1

                # TODO: commit_every마다 커밋 (auto_commit이 False일 때)
                if not self.auto_commit and count % commit_every == 0:
                    pass  # TODO: 구현하세요

        # 마지막 커밋
        if not self.auto_commit:
            self.commit()

        return count

    def get_stats(self) -> Dict[str, Any]:
        """처리 통계 반환"""
        return {
            "processed": self._processed_count,
            "current_offsets": dict(self._current_offsets)
        }


# ============================================================
# Part 5: Consumer Group 시뮬레이션
# ============================================================

class ConsumerGroup:
    """Consumer Group 시뮬레이션"""

    def __init__(
        self,
        broker: MockKafkaBroker,
        topic: str,
        group_id: str,
        num_consumers: int = 3
    ):
        self.broker = broker
        self.topic = topic
        self.group_id = group_id
        self.num_consumers = num_consumers
        self.consumers: List[SimpleConsumer] = []
        self.partition_assignment: Dict[int, int] = {}  # partition -> consumer_index

    def assign_partitions(self) -> Dict[int, List[int]]:
        """
        파티션 할당 (Range 방식)

        Returns:
            {consumer_index: [partition_list]} 형태
        """
        num_partitions = self.broker.num_partitions
        assignment = {i: [] for i in range(self.num_consumers)}

        # TODO: Range 방식으로 파티션 할당
        # 힌트: 파티션을 컨슈머 수로 나누어 순차 할당
        # 예: 6 파티션, 3 컨슈머 → {0: [0,1], 1: [2,3], 2: [4,5]}
        for partition in range(num_partitions):
            # TODO: 어떤 컨슈머가 이 파티션을 받을지 결정
            consumer_index = None  # TODO: 구현하세요
            assignment[consumer_index].append(partition)
            self.partition_assignment[partition] = consumer_index

        return assignment


# ============================================================
# Part 6: LAG 계산
# ============================================================

def calculate_consumer_lag(
    broker: MockKafkaBroker,
    topic: str,
    group_id: str
) -> Dict[str, Any]:
    """
    Consumer Group의 LAG 계산

    Args:
        broker: MockKafkaBroker 인스턴스
        topic: 토픽 이름
        group_id: Consumer Group ID

    Returns:
        {
            "partitions": {partition: {"end": N, "committed": M, "lag": L}},
            "total_lag": int,
            "status": "healthy" | "warning" | "critical"
        }
    """
    # TODO: broker.get_end_offsets()로 각 파티션의 끝 오프셋 조회
    end_offsets = None  # TODO: 구현하세요

    partitions = {}
    total_lag = 0

    for partition, end_offset in end_offsets.items():
        # TODO: 커밋된 오프셋 조회
        # 힌트: broker._committed_offsets[(group_id, topic, partition)] 사용
        # 없으면 0
        committed = None  # TODO: 구현하세요

        # TODO: LAG 계산 (end_offset - committed)
        lag = None  # TODO: 구현하세요

        partitions[partition] = {
            "end": end_offset,
            "committed": committed,
            "lag": lag
        }
        total_lag += lag

    # TODO: 상태 판단
    # total_lag == 0 → "healthy"
    # total_lag < 100 → "warning"
    # total_lag >= 100 → "critical"
    status = None  # TODO: 구현하세요

    return {
        "partitions": partitions,
        "total_lag": total_lag,
        "status": status
    }


# ============================================================
# Part 7: 이벤트 처리 예제
# ============================================================

@dataclass
class UserEvent:
    """사용자 이벤트"""
    event_id: str
    user_id: str
    event_type: str
    data: Dict[str, Any]
    timestamp: str = field(default_factory=lambda: datetime.now().isoformat())

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'UserEvent':
        return cls(**data)


def create_event_pipeline(
    broker: MockKafkaBroker,
    topic: str = "user-events"
) -> tuple:
    """
    이벤트 처리 파이프라인 생성

    Returns:
        (producer, consumer, event_handler)
    """
    # Producer 생성
    producer = SimpleProducer(
        broker=broker,
        value_serializer=lambda x: json.dumps(x) if isinstance(x, dict) else x
    )

    # Consumer 생성
    consumer = SimpleConsumer(
        broker=broker,
        topic=topic,
        group_id="event-processor",
        value_deserializer=lambda x: json.loads(x) if isinstance(x, str) else x,
        auto_commit=False
    )

    # 이벤트 핸들러
    processed_events = []

    def event_handler(message: Message):
        event_data = message.value
        if isinstance(event_data, str):
            event_data = json.loads(event_data)
        event = UserEvent.from_dict(event_data)
        processed_events.append(event)

    return producer, consumer, event_handler, processed_events


# ============================================================
# 실행 예시
# ============================================================

if __name__ == "__main__":
    print("=" * 60)
    print("Kafka Producer/Consumer 실습")
    print("=" * 60)

    # 브로커 생성
    broker = MockKafkaBroker(num_partitions=3)

    # Producer 테스트
    print("\n[Part 3] Producer 테스트")
    producer = SimpleProducer(broker)

    for i in range(5):
        record = producer.send(
            topic="test-topic",
            key=f"user{i % 3}",
            value={"id": i, "message": f"Hello #{i}"}
        )
        print(f"전송: partition={record.partition}, offset={record.offset}")

    print(f"통계: {producer.get_stats()}")

    # Consumer 테스트
    print("\n[Part 4] Consumer 테스트")
    consumer = SimpleConsumer(
        broker=broker,
        topic="test-topic",
        group_id="test-group",
        auto_commit=False
    )

    messages = consumer.poll()
    print(f"수신: {len(messages)}개 메시지")
    for msg in messages:
        print(f"  - partition={msg.partition}, offset={msg.offset}, key={msg.key}")

    consumer.commit()
    print(f"통계: {consumer.get_stats()}")

    # LAG 계산
    print("\n[Part 6] LAG 계산")
    lag_info = calculate_consumer_lag(broker, "test-topic", "test-group")
    print(f"Total LAG: {lag_info['total_lag']}")
    print(f"Status: {lag_info['status']}")

    print("\n" + "=" * 60)
    print("pytest로 테스트를 실행하세요!")
    print("=" * 60)
