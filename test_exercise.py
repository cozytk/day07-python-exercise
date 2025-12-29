"""
Day 07: Kafka Producer/Consumer 실습 테스트
"""

import pytest
import json
from exercise import (
    MockKafkaBroker,
    Message,
    ProducerRecord,
    SimpleProducer,
    SimpleConsumer,
    ConsumerGroup,
    UserEvent,
    calculate_consumer_lag,
    create_event_pipeline,
)


class TestMockBroker:
    """MockKafkaBroker 테스트"""

    def test_partition_assignment_consistency(self):
        """같은 키는 항상 같은 파티션"""
        broker = MockKafkaBroker(num_partitions=3)

        key = "user123"
        partitions = [broker.get_partition_for_key(key) for _ in range(10)]

        assert all(p == partitions[0] for p in partitions)

    def test_send_and_retrieve(self):
        """메시지 저장 및 조회"""
        broker = MockKafkaBroker(num_partitions=3)

        # 메시지 저장
        record = broker.send("test-topic", "key1", {"data": "test"})

        assert record.success
        assert record.topic == "test-topic"
        assert record.offset == 0

        # 메시지 조회
        messages = broker.poll("test-topic", "group1")

        assert len(messages) > 0


class TestSimpleProducer:
    """SimpleProducer 테스트"""

    def test_send_message(self):
        """기본 메시지 전송"""
        broker = MockKafkaBroker()
        producer = SimpleProducer(broker)

        record = producer.send(
            topic="test-topic",
            key="user1",
            value={"message": "hello"}
        )

        assert record is not None
        assert record.success
        assert record.topic == "test-topic"

    def test_send_with_serializer(self):
        """직렬화 테스트"""
        broker = MockKafkaBroker()
        producer = SimpleProducer(
            broker,
            value_serializer=lambda x: json.dumps(x),
            key_serializer=lambda x: x.upper() if x else None
        )

        record = producer.send(
            topic="test-topic",
            key="user1",
            value={"id": 1}
        )

        assert record.success

    def test_send_updates_stats(self):
        """전송 통계 업데이트"""
        broker = MockKafkaBroker()
        producer = SimpleProducer(broker)

        for i in range(5):
            producer.send("test-topic", key=f"key{i}", value={"id": i})

        stats = producer.get_stats()
        assert stats["sent"] == 5
        assert stats["errors"] == 0

    def test_send_with_callback(self):
        """콜백 호출 테스트"""
        broker = MockKafkaBroker()
        producer = SimpleProducer(broker)

        callback_called = []

        def callback(record):
            callback_called.append(record)

        producer.send(
            topic="test-topic",
            key="key1",
            value={"data": "test"},
            callback=callback
        )

        assert len(callback_called) == 1
        assert callback_called[0].success

    def test_send_batch(self):
        """배치 전송 테스트"""
        broker = MockKafkaBroker()
        producer = SimpleProducer(broker)

        messages = [
            {"key": "user1", "value": {"id": 1}},
            {"key": "user2", "value": {"id": 2}},
            {"key": "user3", "value": {"id": 3}},
        ]

        results = producer.send_batch("test-topic", messages)

        assert len(results) == 3
        assert all(r.success for r in results)


class TestSimpleConsumer:
    """SimpleConsumer 테스트"""

    def test_poll_messages(self):
        """메시지 폴링 테스트"""
        broker = MockKafkaBroker()

        # 메시지 전송
        for i in range(5):
            broker.send("test-topic", f"key{i}", {"id": i})

        # Consumer로 수신
        consumer = SimpleConsumer(
            broker=broker,
            topic="test-topic",
            group_id="test-group"
        )

        messages = consumer.poll()

        assert len(messages) == 5

    def test_commit_offsets(self):
        """오프셋 커밋 테스트"""
        broker = MockKafkaBroker()

        # 메시지 전송
        for i in range(3):
            broker.send("test-topic", f"key{i}", {"id": i})

        consumer = SimpleConsumer(
            broker=broker,
            topic="test-topic",
            group_id="test-group",
            auto_commit=False
        )

        # 폴링
        consumer.poll()

        # 커밋 전 오프셋 확인
        assert len(consumer._current_offsets) > 0

        # 커밋
        consumer.commit()

        # 커밋된 오프셋 확인
        for partition, offset in consumer._current_offsets.items():
            key = ("test-group", "test-topic", partition)
            assert broker._committed_offsets.get(key) == offset

    def test_process_messages_with_handler(self):
        """메시지 처리 핸들러 테스트"""
        broker = MockKafkaBroker()

        # 메시지 전송
        for i in range(10):
            broker.send("test-topic", f"key{i}", json.dumps({"id": i}))

        consumer = SimpleConsumer(
            broker=broker,
            topic="test-topic",
            group_id="test-group",
            auto_commit=False
        )

        processed = []

        def handler(message):
            processed.append(message)

        count = consumer.process_messages(handler, max_messages=10)

        assert count == 10
        assert len(processed) == 10

    def test_poll_respects_committed_offset(self):
        """커밋된 오프셋 이후부터 읽기"""
        broker = MockKafkaBroker(num_partitions=1)

        # 5개 메시지 전송
        for i in range(5):
            broker.send("test-topic", "key", {"id": i})

        consumer1 = SimpleConsumer(
            broker=broker,
            topic="test-topic",
            group_id="test-group",
            auto_commit=False
        )

        # 첫 번째 consumer가 읽고 커밋
        messages1 = consumer1.poll()
        consumer1.commit()

        assert len(messages1) == 5

        # 같은 그룹의 새 consumer
        consumer2 = SimpleConsumer(
            broker=broker,
            topic="test-topic",
            group_id="test-group",
            auto_commit=False
        )

        # 새 메시지가 없으므로 빈 결과
        messages2 = consumer2.poll()
        assert len(messages2) == 0


class TestConsumerGroup:
    """ConsumerGroup 테스트"""

    def test_partition_assignment_range(self):
        """Range 방식 파티션 할당"""
        broker = MockKafkaBroker(num_partitions=6)
        group = ConsumerGroup(
            broker=broker,
            topic="test-topic",
            group_id="test-group",
            num_consumers=3
        )

        assignment = group.assign_partitions()

        # 3개 컨슈머가 2개씩 할당
        assert len(assignment) == 3
        total_partitions = sum(len(p) for p in assignment.values())
        assert total_partitions == 6

        # 각 컨슈머가 파티션을 받음
        for i in range(3):
            assert len(assignment[i]) == 2

    def test_partition_assignment_uneven(self):
        """불균등 할당 (5 파티션, 3 컨슈머)"""
        broker = MockKafkaBroker(num_partitions=5)
        group = ConsumerGroup(
            broker=broker,
            topic="test-topic",
            group_id="test-group",
            num_consumers=3
        )

        assignment = group.assign_partitions()

        total_partitions = sum(len(p) for p in assignment.values())
        assert total_partitions == 5


class TestCalculateConsumerLag:
    """LAG 계산 테스트"""

    def test_no_lag(self):
        """LAG 없음 (healthy)"""
        broker = MockKafkaBroker(num_partitions=3)

        # 메시지 전송
        for i in range(9):
            broker.send("test-topic", f"key{i}", {"id": i})

        # 모든 메시지 읽고 커밋
        consumer = SimpleConsumer(
            broker=broker,
            topic="test-topic",
            group_id="test-group",
            auto_commit=False
        )
        consumer.poll()
        consumer.commit()

        # LAG 계산
        lag_info = calculate_consumer_lag(broker, "test-topic", "test-group")

        assert lag_info["total_lag"] == 0
        assert lag_info["status"] == "healthy"

    def test_with_lag(self):
        """LAG 존재"""
        broker = MockKafkaBroker(num_partitions=3)

        # 메시지 전송
        for i in range(30):
            broker.send("test-topic", f"key{i}", {"id": i})

        # 일부만 읽고 커밋
        consumer = SimpleConsumer(
            broker=broker,
            topic="test-topic",
            group_id="test-group",
            auto_commit=False
        )
        consumer.poll(max_records=10)
        consumer.commit()

        # LAG 계산
        lag_info = calculate_consumer_lag(broker, "test-topic", "test-group")

        assert lag_info["total_lag"] > 0

    def test_lag_status_warning(self):
        """LAG warning 상태"""
        broker = MockKafkaBroker(num_partitions=1)

        # 50개 메시지 전송
        for i in range(50):
            broker.send("test-topic", "key", {"id": i})

        # LAG 계산 (커밋 없음)
        lag_info = calculate_consumer_lag(broker, "test-topic", "test-group")

        assert lag_info["total_lag"] == 50
        assert lag_info["status"] == "warning"

    def test_lag_status_critical(self):
        """LAG critical 상태"""
        broker = MockKafkaBroker(num_partitions=1)

        # 150개 메시지 전송
        for i in range(150):
            broker.send("test-topic", "key", {"id": i})

        # LAG 계산 (커밋 없음)
        lag_info = calculate_consumer_lag(broker, "test-topic", "test-group")

        assert lag_info["total_lag"] == 150
        assert lag_info["status"] == "critical"


class TestEventPipeline:
    """이벤트 파이프라인 테스트"""

    def test_end_to_end_pipeline(self):
        """전체 파이프라인 테스트"""
        broker = MockKafkaBroker(num_partitions=3)
        producer, consumer, handler, processed_events = create_event_pipeline(
            broker, "user-events"
        )

        # 이벤트 생성 및 전송
        events = [
            UserEvent(
                event_id=f"evt{i}",
                user_id=f"user{i % 3}",
                event_type="click",
                data={"page": f"page{i}"}
            )
            for i in range(10)
        ]

        for event in events:
            producer.send(
                topic="user-events",
                key=event.user_id,
                value=event.to_dict()
            )

        # 이벤트 처리
        count = consumer.process_messages(handler, max_messages=10)

        assert count == 10
        assert len(processed_events) == 10


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
