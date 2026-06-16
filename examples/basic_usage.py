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


if __name__ == "__main__":
    asyncio.run(main())
