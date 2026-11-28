"""Run the vehicle telemetry input connector."""

import logging
import signal
import sys
from collections.abc import Callable
from contextlib import suppress
from time import monotonic, sleep

from config import Config, kafka_settings
from motion import STEP_S
from publishing import KafkaPublisher, StdoutPublisher
from simulation import Simulation

LOG = logging.getLogger("telemetry-simulator")


def run(
    config: Config, publisher: KafkaPublisher | StdoutPublisher, should_stop: Callable[[], bool]
) -> None:
    simulation = Simulation(config)
    started = monotonic()
    LOG.info("Started run %s with %d vehicle(s)", simulation.run_id, config.vehicle_count)
    while not should_stop():
        if config.realtime:
            deadline = started + (simulation.tick + 1) * STEP_S
            sleep(max(0.0, deadline - monotonic()))
            if should_stop():
                break
        for event in simulation.step():
            publisher.publish(event)
        publisher.poll()
        if config.max_frames and simulation.sequence_id >= config.max_frames:
            break
    LOG.info("Run %s ended after %d frame(s)", simulation.run_id, simulation.sequence_id)


def create_publisher(config: Config) -> KafkaPublisher | StdoutPublisher:
    if config.output == "stdout":
        return StdoutPublisher()

    settings = kafka_settings()
    from confluent_kafka import KafkaException, Producer

    try:
        producer = Producer(settings, logger=LOG)
    except KafkaException as exc:
        raise RuntimeError(f"Kafka producer initialization failed: {exc}") from exc
    return KafkaPublisher(producer, settings["message.timeout.ms"] / 1000)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop_requested = False

    def request_stop(_signum, _frame) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    try:
        config = Config.from_env()
        publisher = create_publisher(config)
        try:
            run(config, publisher, lambda: stop_requested)
        except Exception:
            try:
                publisher.close()
            except RuntimeError as exc:
                LOG.debug("Publisher reported an error while closing: %s", exc)
            raise
        publisher.close()
    except BrokenPipeError:
        with suppress(BrokenPipeError):
            sys.stdout.close()
        return 0
    except (ValueError, RuntimeError, ImportError) as exc:
        LOG.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
