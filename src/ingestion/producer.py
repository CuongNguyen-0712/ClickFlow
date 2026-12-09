"""Producer confluent-kafka gửi message C3 vào ecom.events.raw: JSON UTF-8, key = user_id (TV2; E1 đổi cấu hình).

Cấu hình lấy từ configs/pipeline.yaml → producer (enable.idempotence, acks=all, lz4, linger.ms, batch.size),
có thể ghi đè qua `overrides` khi benchmark.
"""
import json

from confluent_kafka import KafkaException, Producer

from src.common.config import load


class EventProducer:
    def __init__(self, bootstrap_servers=None, topic=None, overrides=None, on_delivery=None):
        cfg = load()
        conf = {"bootstrap.servers": bootstrap_servers or cfg["kafka"]["bootstrap_servers"], **cfg["producer"]}
        conf.update(overrides or {})
        self.topic = topic or cfg["kafka"]["topic"]
        self.delivered = 0
        self.failed = 0
        self.last_error = None
        self._hook = on_delivery
        self._p = Producer(conf)

    def _on_delivery(self, err, msg):
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1
            self.last_error = str(err)
        if self._hook:
            self._hook(err, msg)

    def send(self, value, key):
        """Đưa 1 message (dict C3) vào hàng đợi gửi."""
        payload = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.send_raw(payload, str(key).encode())

    def send_raw(self, payload, key):
        """Gửi payload JSON đã mã hoá sẵn (bytes) với key bytes. Hàng đợi đầy thì poll chờ giải phóng;
        lỗi khác ném KafkaException."""
        while True:
            try:
                self._p.produce(self.topic, payload, key=key, on_delivery=self._on_delivery)
                break
            except BufferError:
                self._p.poll(0.05)
        self._p.poll(0)

    def poll(self, timeout=0):
        return self._p.poll(timeout)

    def flush(self, timeout=60):
        """Chờ gửi hết; trả về số message còn kẹt trong hàng đợi."""
        return self._p.flush(timeout)


__all__ = ["EventProducer", "KafkaException"]
