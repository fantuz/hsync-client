# SPDX-License-Identifier: BSD-3-Clause
"""Own an async hub transport on one event loop shared by synchronous workers."""

import asyncio
import threading
from collections.abc import Awaitable
from concurrent.futures import CancelledError
from inspect import iscoroutine

from requests import exceptions


async def _await[T](operation: Awaitable[T]) -> T:
    return await operation


class HubLoop:
    def __init__(self) -> None:
        self._loop = asyncio.new_event_loop()
        self._lock = threading.Lock()
        self._closed = False
        self._thread = threading.Thread(target=self._serve, name="hsync-hub-io", daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        with asyncio.Runner(loop_factory=lambda: self._loop):
            self._loop.run_forever()

    @property
    def closed(self) -> bool:
        with self._lock:
            return self._closed

    def run[T](self, operation: Awaitable[T]) -> T:
        with self._lock:
            if self._closed or threading.current_thread() is self._thread:
                if iscoroutine(operation):
                    operation.close()
                if self._closed:
                    raise exceptions.ConnectionError("The hub transport has closed")
                raise RuntimeError("The hub event loop cannot wait on itself")
            future = asyncio.run_coroutine_threadsafe(_await(operation), self._loop)
        try:
            return future.result()
        except CancelledError as exc:
            raise exceptions.ConnectionError("The hub operation was cancelled") from exc
        except BaseException:
            future.cancel()
            raise

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join()
