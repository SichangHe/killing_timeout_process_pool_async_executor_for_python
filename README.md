# killing_timeout_process_pool_async_executor_for_python

Purpose: extract DW1's async process executor that can kill timed-out worker
processes.

Original DW1 sources:

- `../dw1/degentweb_core/src/degentweb_core/process/pool.py`
- `../dw1/degentweb_core/src/degentweb_core/process/execute.py`

Initial contents to extract:

- async `ProcessExecutor`
- kill-on-timeout process pool
- forkserver preload configuration
- REPL/thread fallback path
- reference-counted shutdown
- tests for timeout, worker replacement, idle shutdown, and broken-pool retry

Dependencies:

- `aio-sync`
- Python 3.13/3.14 compatibility test matrix

Extraction notes:

- current implementation subclasses CPython private executor internals
- every supported Python minor version needs CI coverage
- document that keyword args are not supported for process-pool calls
- provide a minimal public API before copying internals

