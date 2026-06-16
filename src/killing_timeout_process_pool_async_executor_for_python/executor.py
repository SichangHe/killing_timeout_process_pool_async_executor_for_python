from __future__ import annotations

import atexit
import asyncio
import multiprocessing
import sys
import traceback
from asyncio import Semaphore, to_thread, wait_for
from collections.abc import Callable
from dataclasses import dataclass
from multiprocessing.connection import Connection
from threading import Thread
from typing import ParamSpec, TypeVar


P = ParamSpec("P")
R = TypeVar("R")
type ChildMessage = tuple[str, object] | tuple[str, str, str]

_running_from_script_cache: bool | None = None
_global_executor: KillingProcessExecutor | None = None


class ChildProcessRaised(Exception):
    """Raised when a child process reports an exception."""

    def __init__(self, error_repr: str, child_traceback: str):
        super().__init__(error_repr)
        self.error_repr = error_repr
        self.child_traceback = child_traceback

    def __str__(self) -> str:
        return f"{self.error_repr}\n\nchild traceback:\n{self.child_traceback}"


@dataclass(frozen=True, slots=True)
class _Timeout:
    timeout_s: float


def running_from_script() -> bool:
    """Return whether `__main__` has a file path usable by multiprocessing."""

    global _running_from_script_cache
    if _running_from_script_cache is None:
        main_mod = sys.modules.get("__main__")
        _running_from_script_cache = main_mod is not None and hasattr(
            main_mod, "__file__"
        )
    return _running_from_script_cache


async def run_in_fresh_thread(
    func: Callable[P, R],
    *args: P.args,
    **kwargs: P.kwargs,
) -> R:
    """Run `func` on a new daemon thread and await the result."""

    loop = asyncio.get_running_loop()
    fut: asyncio.Future[R] = loop.create_future()

    def target() -> None:
        try:
            result = func(*args, **kwargs)
        except BaseException as err:
            loop.call_soon_threadsafe(fut.set_exception, err)
            return
        loop.call_soon_threadsafe(fut.set_result, result)

    Thread(target=target, daemon=True).start()
    return await fut


def _run_child(
    conn: Connection,
    func: Callable[..., object],
    args: tuple[object, ...],
    kwargs: dict[str, object],
) -> None:
    try:
        conn.send(("ok", func(*args, **kwargs)))
    except BaseException as err:
        conn.send(("err", repr(err), traceback.format_exc()))
    finally:
        conn.close()


def _recv_child_message(
    conn: Connection,
    timeout_s: float | None,
) -> ChildMessage | _Timeout:
    if timeout_s is None:
        return conn.recv()
    if conn.poll(timeout_s):
        return conn.recv()
    return _Timeout(timeout_s)


class KillingProcessExecutor:
    """Bounded async executor that kills a child process when a call times out."""

    def __init__(
        self,
        max_workers: int | None = None,
        *,
        context_name: str = "spawn",
        force_threads: bool = False,
        join_timeout_s: float = 5.0,
    ):
        self.max_workers = max_workers or (multiprocessing.cpu_count() or 1)
        self.context_name = context_name
        self.force_threads = force_threads
        self.join_timeout_s = join_timeout_s
        self._semaphore = Semaphore(self.max_workers)
        self._closed = False

    async def run(
        self,
        timeout_s: float | None,
        func: Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R:
        """Run `func` and kill its child process if `timeout_s` expires."""

        if self._closed:
            raise RuntimeError("Executor is closed.")
        if self.force_threads or not running_from_script():
            task = to_thread(func, *args, **kwargs)
            if timeout_s is None:
                return await task
            return await wait_for(task, timeout_s)
        async with self._semaphore:
            return await self._run_in_process(timeout_s, func, *args, **kwargs)

    async def _run_in_process(
        self,
        timeout_s: float | None,
        func: Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R:
        ctx = multiprocessing.get_context(self.context_name)
        parent_conn, child_conn = ctx.Pipe(duplex=False)
        process = ctx.Process(
            target=_run_child,
            args=(child_conn, func, args, kwargs),
            daemon=True,
        )
        process.start()
        child_conn.close()
        try:
            message = await to_thread(_recv_child_message, parent_conn, timeout_s)
            if isinstance(message, _Timeout):
                self._kill(process)
                raise asyncio.TimeoutError(
                    f"Timed out after {message.timeout_s} seconds."
                )
            tag = message[0]
            if tag == "ok":
                process.join(self.join_timeout_s)
                return message[1]  # type: ignore[return-value]
            if tag == "err":
                process.join(self.join_timeout_s)
                raise ChildProcessRaised(message[1], message[2])
            raise RuntimeError(f"Unknown child message tag: `{tag}`.")
        except BaseException:
            self._kill(process)
            raise
        finally:
            parent_conn.close()
            if process.is_alive():
                process.join(self.join_timeout_s)

    def _kill(self, process: multiprocessing.Process) -> None:
        if process.is_alive():
            process.kill()
        process.join(self.join_timeout_s)
        if process.is_alive():
            process.terminate()
            process.join(self.join_timeout_s)

    async def shutdown(self) -> None:
        self._closed = True

    def unsafe_shutdown_sync(self) -> None:
        self._closed = True

    async def __aenter__(self) -> KillingProcessExecutor:
        return self

    async def __aexit__(self, exc_type, exc_value, tb) -> None:
        await self.shutdown()

    def __call__(
        self,
        func: Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> asyncio.Future[R]:
        return asyncio.ensure_future(self.run(None, func, *args, **kwargs))


ProcessExecutor = KillingProcessExecutor


def executor() -> KillingProcessExecutor:
    """Return a process executor shared by the current interpreter."""

    global _global_executor
    if _global_executor is None:
        _global_executor = KillingProcessExecutor()
        atexit.register(_global_executor.unsafe_shutdown_sync)
    return _global_executor
