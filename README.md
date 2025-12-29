# Day 07 실습: Kafka Producer/Consumer

## 🎯 이 실습을 완료하면?

| 배우는 것 | 실무 활용 |
|----------|----------|
| Producer 구현 (직렬화, 콜백) | 메시지 전송 패턴 |
| Consumer 구현 (역직렬화, 커밋) | 메시지 처리 패턴 |
| Consumer Group 파티션 할당 | 병렬 처리 이해 |
| LAG 계산 | 모니터링 |

> 💡 Mock Broker를 사용하여 **실제 Kafka 없이** Producer/Consumer 동작을 시뮬레이션합니다!

---

## 🚀 Step by Step 실습 가이드

### Step 1: 저장소 Fork & Clone

```bash
git clone https://github.com/YOUR_USERNAME/day07-python-exercise.git
cd day07-python-exercise
```

### Step 2: 현재 상태 확인

```bash
docker compose run --rm test
```

### Step 3: 단계별 구현

| 브랜치 | 포함된 함수 |
|--------|-----------|
| `base` | 빈칸 상태 |
| `step-1` | Producer.send(), send_batch() |
| `step-2` | Consumer.poll(), commit() |
| `step-3` | Consumer.process_messages() |
| `step-4` | ConsumerGroup.assign_partitions(), calculate_consumer_lag() |
| `main` | 모든 함수 완성 |

### Step 4: 전체 테스트 통과 확인

```bash
docker compose run --rm test
```

---

## 💡 막혔을 때는?

```bash
git diff base step-1 -- exercise.py
```

---

## 📝 구현 힌트

### Producer.send()
```python
serialized_key = self.key_serializer(key) if key else None
serialized_value = self.value_serializer(value)
record = self.broker.send(topic, serialized_key, serialized_value)
```

### Consumer.poll()
```python
records = self.broker.poll(self.topic, self.group_id, max_records)
for partition, msgs in records.items():
    for msg in msgs:
        messages.append(msg)
        self._current_offsets[partition] = msg.offset + 1
```

### ConsumerGroup.assign_partitions()
```python
consumer_index = partition % self.num_consumers
```

---

## 🎉 완료 체크리스트

- [ ] 모든 테스트 통과
- [ ] GitHub에 Push 완료
- [ ] GitHub Actions에서 ✅ 확인
