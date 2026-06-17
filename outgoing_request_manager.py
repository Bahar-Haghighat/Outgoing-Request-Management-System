import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from itertools import count
from queue import PriorityQueue
from threading import Thread
from typing import Any, Dict, List, Optional


@dataclass(frozen=True)
class OutgoingRequest:
    request_id: str
    provider_id: str
    payload: Dict[str, Any]
    priority: int = 0

    def __post_init__(self) -> None:
        if not self.request_id.strip():
            raise ValueError("request_id must not be empty")

        if self.priority < 0:
            raise ValueError("priority must not be negative")


@dataclass(frozen=True)
class ProviderConfig:
    provider_id: str
    route: str
    rate_limit_per_second: float
    adapter: "ProviderAdapter"

    @property
    def interval_seconds(self) -> float:
        if self.rate_limit_per_second <= 0:
            raise ValueError("rate_limit_per_second must be greater than zero")
        return 1 / self.rate_limit_per_second


class ProviderAdapter(ABC):
    @abstractmethod
    def send(self, request: OutgoingRequest) -> None:
        pass


class ProviderOneAdapter(ProviderAdapter):
    def send(self, request: OutgoingRequest) -> None:
        provider_specific_body = {
            "transactionId": request.request_id,
            "data": request.payload,
        }
        print(f"P1 API call -> body={provider_specific_body}")


class ProviderTwoAdapter(ProviderAdapter):
    def send(self, request: OutgoingRequest) -> None:
        provider_specific_body = {
            "id": request.request_id,
            "attributes": request.payload,
        }
        print(f"P2 API call -> json={provider_specific_body}")


@dataclass(order=True, frozen=True)
class QueuedItem:
    priority: int
    sequence: int
    request: Optional[OutgoingRequest] = field(compare=False)


class ProviderQueue:
    def __init__(self) -> None:
        self._queue: PriorityQueue[QueuedItem] = PriorityQueue()
        self._sequence = count()

    def put(self, request: OutgoingRequest) -> None:
        self._queue.put(
            QueuedItem(
                priority=-request.priority,
                sequence=next(self._sequence),
                request=request,
            )
        )

    def stop(self) -> None:
        self._queue.put(
            QueuedItem(
                priority=10**9,
                sequence=next(self._sequence),
                request=None
            )
        )

    def get(self) -> Optional[OutgoingRequest]:
        queued_item = self._queue.get()
        return queued_item.request

    def task_done(self) -> None:
        self._queue.task_done()

    def join(self) -> None:
        self._queue.join()


class ProviderWorker:
    def __init__(
        self,
        config: ProviderConfig,
        queue: ProviderQueue,
    ) -> None:
        self.config = config
        self.queue = queue
        self._thread = Thread(target=self._run, daemon=True)

    def start(self) -> None:
        print(
            f"Starting worker for {self.config.provider_id} "
            f"(rate limit: {self.config.rate_limit_per_second} req/sec)"
        )
        self._thread.start()

    def enqueue(self, request: OutgoingRequest) -> None:
        self.queue.put(request)

    def wait_until_done(self) -> None:
        self.queue.join()

    def stop(self) -> None:
        print(f"Stopping worker for {self.config.provider_id}")
        self.queue.stop()

    def join(self) -> None:
        self._thread.join()

    def _run(self) -> None:
        while True:
            request = self.queue.get()
            try:
                if request is None:
                    print(
                        f"Worker for {self.config.provider_id} received stop signal")
                    break

                elapsed = time.strftime("%H:%M:%S")
                print(
                    f"[{elapsed}] Processing "
                    f"{request.request_id} for {self.config.provider_id} "
                    f"(priority: {request.priority})"
                )
                self.config.adapter.send(request)
                print(
                    f"Rate limit wait for {self.config.provider_id}: "
                    f"{int(self.config.interval_seconds)} seconds"
                )
                time.sleep(self.config.interval_seconds)
            finally:
                self.queue.task_done()


class OutgoingRequestManager:
    def __init__(self, workers: Dict[str, ProviderWorker]) -> None:
        self.workers = workers
        self.routes = {
            worker.config.route: worker.config.provider_id
            for worker in workers.values()
        }

    def start_workers(self) -> None:
        print("Starting provider workers")
        for worker in self.workers.values():
            worker.start()

    def enqueue(self, request: OutgoingRequest) -> None:
        if request.provider_id not in self.workers:
            raise ValueError(f"Unknown provider: {request.provider_id}")

        self.workers[request.provider_id].enqueue(request)
        print(
            f"Queued {request.request_id} for "
            f"{request.provider_id} with priority {request.priority}"
        )

    def enqueue_by_route(
        self,
        request_id: str,
        route: str,
        payload: Dict[str, Any],
        priority: int,
    ) -> None:
        if route not in self.routes:
            raise ValueError(f"Unknown route: {route}")

        provider_id = self.routes[route]
        request = OutgoingRequest(
            request_id=request_id,
            provider_id=provider_id,
            payload=payload,
            priority=priority,
        )
        print(f"Resolved route {route} to provider {provider_id}")
        self.enqueue(request)

    def wait_until_done(self) -> None:
        print("Waiting until all queued requests are processed")
        for worker in self.workers.values():
            worker.wait_until_done()
        print("All queued requests are processed")

    def shutdown(self) -> None:
        print("Shutting down provider workers")
        for worker in self.workers.values():
            worker.stop()

        for worker in self.workers.values():
            worker.join()
        print("All workers shut down gracefully")


def build_request_manager() -> OutgoingRequestManager:
    provider_configs: List[ProviderConfig] = [
        ProviderConfig(
            provider_id="P1",
            route="/payments",
            rate_limit_per_second=0.2,
            adapter=ProviderOneAdapter(),
        ),
        ProviderConfig(
            provider_id="P2",
            route="/refunds",
            rate_limit_per_second=0.1,
            adapter=ProviderTwoAdapter(),
        ),
    ]
    workers = {
        config.provider_id: ProviderWorker(
            config=config,
            queue=ProviderQueue(),
        )
        for config in provider_configs
    }
    return OutgoingRequestManager(workers)


def run_cli() -> None:
    print("Building outgoing request manager")
    manager = build_request_manager()

    manager.start_workers()
    print("Available routes:")
    for route, provider_id in manager.routes.items():
        print(f"  {route} -> {provider_id}")
    print("Commands:")
    print("  add <request_id> <route> <priority> <amount> <currency>")
    print("  exit")

    try:
        while True:
            command = input("> ").strip()
            if command == "":
                continue

            if command.lower() == "exit":
                break

            parts = command.split()
            if len(parts) != 6 or parts[0].lower() != "add":
                print("Invalid command. Example: add R1 /payments 5 100 USD")
                continue

            _, request_id, route, priority_text, amount_text, currency = parts
            try:
                priority = int(priority_text)
                amount = float(amount_text)
                payload = {
                    "amount": amount,
                    "currency": currency,
                }
                manager.enqueue_by_route(
                    request_id=request_id,
                    route=route,
                    payload=payload,
                    priority=priority,
                )
            except ValueError as error:
                print(f"Error: {error}")
    finally:
        manager.wait_until_done()
        manager.shutdown()


# Previous static demo:
def run_demo() -> None:
    print("Building outgoing request manager")
    manager = build_request_manager()

    incoming_requests = [
        ("R1", "/payments", {"amount": 100, "currency": "USD"}, 1),
        ("R2", "/payments", {"amount": 200, "currency": "USD"}, 5),
        ("R3", "/refunds", {"amount": 300, "currency": "EUR"}, 1),
        ("R4", "/refunds", {"amount": 400, "currency": "EUR"}, 3),
        ("R5", "/payments", {"amount": 500, "currency": "USD"}, 5),
    ]

    for request_id, route, payload, priority in incoming_requests:
        manager.enqueue_by_route(
            request_id=request_id,
            route=route,
            payload=payload,
            priority=priority,
        )

    manager.start_workers()
    try:
        manager.wait_until_done()
    finally:
        manager.shutdown()


if __name__ == "__main__":
    # run_cli()
    run_demo()
