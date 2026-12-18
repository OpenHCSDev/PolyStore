"""Qualify ImageJ selection/retry rules against a real JVM, in a fresh process.

Only the explicitly requested initialization failures are injected. Java imports,
gateway creation, bundled Java selection, thread attachment and shutdown are real.
The process must not have started another JVM before this driver runs.
"""

from __future__ import annotations

import argparse
import json
import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from types import ModuleType
from typing import cast

import scyjava

import polystore.imagej_runtime
from polystore.formats import FileFormatDependency
from polystore.imagej_runtime import (
    FIJI_IMAGEJ_RUNTIME,
    ImageJRuntimeUnavailableError,
    JPypeShutdownConfig,
)


class InjectedInitializationFailure(TimeoutError):
    """A controlled failure around the real ImageJ initialization call."""


@dataclass(frozen=True)
class InitializationAttempt:
    target: str | None
    mode: str
    java_home: str | None
    already_started: bool
    fetch_java: str
    requested_java: str
    endpoints: tuple[str, ...]


@dataclass
class ObservedImageJInitialization:
    imagej: ModuleType
    failures_before_start: int
    fail_after_start: bool
    attempts: list[InitializationAttempt] = field(default_factory=list)
    gateway: object | None = None

    def init(self, target: str | None, *, mode: str) -> object:
        self.attempts.append(InitializationAttempt(
            target=target,
            mode=mode,
            java_home=os.environ.get("JAVA_HOME"),
            already_started=scyjava.jvm_started(),
            fetch_java=scyjava.config.get_fetch_java(),
            requested_java=scyjava.config.get_java_version(),
            endpoints=tuple(scyjava.config.endpoints),
        ))
        if self.attempts[-1].endpoints:
            raise AssertionError("External endpoints reached the initialization call.")
        if len(self.attempts) <= self.failures_before_start:
            raise InjectedInitializationFailure("injected before JVM startup")
        self.gateway = self.imagej.init(target, mode=mode)
        if self.fail_after_start:
            raise InjectedInitializationFailure("injected after real JVM startup")
        return self.gateway


def qualify(failures_before_start: int, fail_after_start: bool) -> None:
    if scyjava.jvm_started():
        raise RuntimeError("Initialization qualification requires a fresh process.")
    runtime = FIJI_IMAGEJ_RUNTIME
    launch = runtime.distribution.materialize()
    original_java_home = os.environ.get("JAVA_HOME")
    scyjava.config.endpoints.append("example:external-runtime")
    imagej = ObservedImageJInitialization(
        imagej=FileFormatDependency.IMAGEJ.load(),
        failures_before_start=failures_before_start,
        fail_after_start=fail_after_start,
    )
    print(json.dumps({"phase": "start", "owner": polystore.imagej_runtime.__file__}), flush=True)
    executor = ThreadPoolExecutor(max_workers=1)
    try:
        try:
            gateway = executor.submit(runtime.initialize, imagej, scyjava, mode="headless").result()
            if fail_after_start:
                raise AssertionError("The injected post-start failure did not propagate.")
            assert gateway is imagej.gateway
        except ImageJRuntimeUnavailableError as failure:
            if not fail_after_start:
                raise
            if not isinstance(failure.__cause__, InjectedInitializationFailure):
                raise
            assert scyjava.jvm_started()
            print(json.dumps({"phase": "expected_post_start_failure"}), flush=True)

        assert len(imagej.attempts) == failures_before_start + 1
        for attempt in imagej.attempts:
            assert not attempt.already_started
            assert attempt.target == str(launch.imagej_directory)
            assert attempt.mode == "headless"
            assert attempt.java_home == str(launch.java_home)
            assert attempt.fetch_java == "never"
            assert attempt.requested_java == runtime.java_version
            assert not attempt.endpoints
        assert os.environ.get("JAVA_HOME") == original_java_home
        assert scyjava.jvm_started()
        runtime.require_compatible_active_java(scyjava)
        runtime.distribution.require_compatible_gateway(imagej.gateway)
        configuration = cast(JPypeShutdownConfig, FileFormatDependency.JPYPE_CONFIG.load())
        assert configuration.destroy_jvm is True
        print(json.dumps({"phase": "requirements_passed", "attempts": [asdict(a) for a in imagej.attempts],
                          "retry_schedule": runtime.initialization_retry_delays_seconds}), flush=True)
    finally:
        try:
            runtime.shutdown(imagej.gateway, scyjava)
            assert not scyjava.jvm_started()
            print(json.dumps({"phase": "cleanup_returned", "jvm_started": scyjava.jvm_started()}), flush=True)
        finally:
            executor.shutdown(wait=True)
    print(json.dumps({"phase": "complete"}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--failures-before-start", type=int, default=2)
    parser.add_argument("--fail-after-start", action="store_true")
    args = parser.parse_args()
    if args.failures_before_start < 0:
        parser.error("--failures-before-start must be nonnegative")
    qualify(args.failures_before_start, args.fail_after_start)
