from dataclasses import dataclass
import signal
import threading
import time

from app.services.external_service_https_backend import (
    ExternalServiceHTTPSBackend,
    HTTPSServiceObservation,
    TARGETS,
)

SERVICE_DEADLINE_SECONDS = 5.0


class ServiceDeadlineExceeded(BaseException):
    pass


@dataclass(frozen=True)
class DeadlineObservation:
    observation: HTTPSServiceObservation | None
    reason: str

    @property
    def completed(self) -> bool:
        return (
            self.reason == "OBSERVATION_COMPLETED"
            and type(self.observation)
            is HTTPSServiceObservation
        )

    @property
    def finalization_authorized(self) -> bool:
        return False

    @property
    def lock_release_allowed(self) -> bool:
        return False


class DeadlineServiceObserver:

    def __init__(self):
        self._backend = ExternalServiceHTTPSBackend()

    def observe(self, *, target: str) -> DeadlineObservation:

        if type(target) is not str or target not in TARGETS:
            raise ValueError("Unsupported service target")

        if threading.current_thread() is not threading.main_thread():
            return DeadlineObservation(
                None, "MAIN_THREAD_REQUIRED"
            )

        if not all(
            hasattr(signal, name)
            for name in (
                "SIGALRM",
                "ITIMER_REAL",
                "setitimer",
                "getitimer",
            )
        ):
            return DeadlineObservation(
                None, "DEADLINE_UNAVAILABLE"
            )

        if signal.getitimer(signal.ITIMER_REAL) != (0.0, 0.0):
            return DeadlineObservation(
                None, "EXISTING_TIMER_ACTIVE"
            )

        previous = signal.getsignal(signal.SIGALRM)

        if previous != signal.SIG_DFL:
            return DeadlineObservation(
                None, "EXISTING_SIGNAL_HANDLER"
            )

        if hasattr(signal, "pthread_sigmask"):
            mask = signal.pthread_sigmask(
                signal.SIG_BLOCK, set()
            )
            if signal.SIGALRM in mask:
                return DeadlineObservation(
                    None, "DEADLINE_SIGNAL_BLOCKED"
                )

        def deadline_handler(signum, frame):
            raise ServiceDeadlineExceeded()

        started = time.monotonic()

        signal.signal(
            signal.SIGALRM, deadline_handler
        )

        try:
            signal.setitimer(
                signal.ITIMER_REAL,
                SERVICE_DEADLINE_SECONDS,
            )

            result = self._backend.observe(
                target=target
            )

            elapsed = time.monotonic() - started

            if elapsed >= SERVICE_DEADLINE_SECONDS:
                return DeadlineObservation(
                    None, "DEADLINE_EXCEEDED"
                )

            if type(result) is not HTTPSServiceObservation:
                return DeadlineObservation(
                    None, "INVALID_OBSERVATION"
                )

            if result.target != target:
                return DeadlineObservation(
                    None, "OBSERVATION_TARGET_MISMATCH"
                )

            if result.hostname != TARGETS[target]:
                return DeadlineObservation(
                    None, "OBSERVATION_HOSTNAME_MISMATCH"
                )

            return DeadlineObservation(
                result, "OBSERVATION_COMPLETED"
            )

        except ServiceDeadlineExceeded:
            return DeadlineObservation(
                None, "DEADLINE_EXCEEDED"
            )

        except Exception:
            return DeadlineObservation(
                None, "OBSERVATION_FAILED"
            )

        finally:
            signal.setitimer(
                signal.ITIMER_REAL, 0.0
            )
            signal.signal(
                signal.SIGALRM, previous
            )
