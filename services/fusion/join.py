"""Bounded event rendezvous and per-partition acknowledgment tracking."""

from collections import OrderedDict, deque
from dataclasses import dataclass, field
import json


def reject_constant(_value):
    raise ValueError("Non-JSON numeric constant")


def identity(payload):
    return payload["eventId"], payload["vehicleId"], payload["timestamp"]


def decode(raw):
    try:
        if len(raw) > 65536:
            raise ValueError
        payload = json.loads(raw.decode("utf-8"), parse_constant=reject_constant)
        event, vehicle, timestamp = identity(payload)
        for value in (event, vehicle):
            if not isinstance(value, str) or not value.strip() or len(value) > 512:
                raise ValueError
            value.encode("utf-8")
        if type(timestamp) is not int or not 0 < timestamp <= 253402300799:
            raise ValueError
    except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
        raise ValueError("Invalid result JSON or event identity") from None
    return payload


@dataclass
class Receipt:
    offset: int
    done: bool = False


class OffsetLedger:
    """Advance only through the acknowledged prefix of each observed partition."""

    def __init__(self):
        self.partitions = {}
        self.size = 0

    def record(self, topic, partition, offset):
        queue = self.partitions.setdefault((topic, partition), deque())
        if queue and offset <= queue[-1].offset:
            raise RuntimeError("Kafka offsets regressed within a partition")
        receipt = Receipt(offset)
        queue.append(receipt)
        self.size += 1
        return receipt

    def ready_offsets(self):
        offsets = {}
        for key, queue in self.partitions.items():
            for receipt in queue:
                if not receipt.done:
                    break
                offsets[key] = receipt.offset + 1
        return offsets

    def committed(self, offsets):
        for key, offset in offsets.items():
            queue = self.partitions[key]
            while queue and queue[0].offset < offset:
                queue.popleft()
                self.size -= 1
            if not queue:
                del self.partitions[key]


@dataclass
class Pending:
    first_seen: float
    items: dict
    receipts: list = field(default_factory=list)
    duplicate_conflict: bool = False


@dataclass
class Joined:
    physics: dict | None
    ml: dict | None
    receipts: list
    status: str
    wait_ms: float
    duplicate_conflict: bool


class Joiner:
    """First result per source wins. Late counterparts never replace a published result."""

    def __init__(self, timeout_s, max_pending):
        self.timeout_s = timeout_s
        self.max_pending = max_pending
        self.pending = OrderedDict()
        self.completed = OrderedDict()
        self.completed_limit = max(1024, max_pending * 4)

    def finish(self, event_id, status, now):
        entry = self.pending.pop(event_id)
        return Joined(entry.items.get("physics"), entry.items.get("ml"), entry.receipts, status,
                      max(0, (now - entry.first_seen) * 1000), entry.duplicate_conflict)

    def expire(self, now):
        while self.pending:
            event_id, entry = next(iter(self.pending.items()))
            if now - entry.first_seen < self.timeout_s:
                break
            yield self.finish(event_id, "timeout", now)

    def evict(self, now):
        return self.finish(next(iter(self.pending)), "capacity", now)

    def add(self, source, payload, receipt, now):
        # The caller drains expired work first and acknowledges each returned result.
        event_id = payload["eventId"]
        if event_id in self.completed:
            receipt.done = True
            return
        entry = self.pending.get(event_id)
        if entry is None:
            if len(self.pending) >= self.max_pending:
                yield self.evict(now)
            self.pending[event_id] = Pending(now, {source: payload}, [receipt])
            return
        entry.receipts.append(receipt)
        first = next(iter(entry.items.values()))
        if identity(first) != identity(payload):
            yield self.finish(event_id, "identity_mismatch", now)
        elif source in entry.items:
            entry.duplicate_conflict |= entry.items[source] != payload
        else:
            entry.items[source] = payload
            yield self.finish(event_id, "matched", now)

    def acknowledged(self, event_id, joined):
        for receipt in joined.receipts:
            receipt.done = True
        self.completed[event_id] = None
        self.completed.move_to_end(event_id)
        if len(self.completed) > self.completed_limit:
            self.completed.popitem(last=False)
