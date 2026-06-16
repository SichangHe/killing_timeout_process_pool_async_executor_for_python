# killing_timeout_process_pool_async_executor_for_python

Async execution for blocking work where a timed-out task must not keep the
pipeline stuck. This is a public-safe extraction of DW1's process execution
idea, not a copy of DW1's CPython-private warm-pool subclass.

## what is included

- `KillingProcessExecutor.run(timeout_s, func, *args, **kwargs)`
- bounded process concurrency
- per-call child-process kill on timeout
- child exception reporting with traceback text
- fresh-thread fallback for REPL contexts or `force_threads=True`

The current implementation starts one child process per process-mode call and
uses a semaphore for bounded concurrency. It intentionally does not preserve the
original warm worker pool, forkserver preload list, or idle-worker shrinking
logic, because those pieces depended on private CPython internals.

## usage

```python
import asyncio
import time

from killing_timeout_process_pool_async_executor_for_python import (
    KillingProcessExecutor,
)

def parse_page(page: str) -> int:
    time.sleep(0.1)
    return len(page)

async def main() -> None:
    async with KillingProcessExecutor(max_workers=4) as executor:
        n_chars = await executor.run(1.0, parse_page, "<html></html>")
        print(n_chars)

asyncio.run(main())
```

Functions and results must be picklable when process mode is used. In a REPL,
use `force_threads=True`; thread timeouts stop waiting but cannot kill the
underlying thread.

## public extraction boundary

DW1's original implementation subclasses private `concurrent.futures.process`
internals to keep a warm shrinking process pool. This repository ships the
smaller reusable core first: bounded async calls, child exception reporting, and
kill-on-timeout cleanup without private stdlib hooks.
