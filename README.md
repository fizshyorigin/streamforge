# StreamForge

Small, dependency-free scheduling and retry helpers for Python's asyncio.

StreamForge is an early-stage open-source library for applications that already run an event loop but need to schedule work, limit concurrent operations, or recover from transient errors without deploying a separate worker service.

## Install from source

Requires Python 3.10 or newer.

    python -m pip install .

## Example

    import asyncio
    from streamforge import Scheduler, RetryPolicy

    async def work(name):
        print(f"Processing {name}")
        return name

    async def main():
        policy = RetryPolicy(attempts=3, exceptions=(OSError,))
        async with Scheduler(concurrency=2) as scheduler:
            task = scheduler.submit(work, "example", delay=0.1, policy=policy)
            print(await task)

    asyncio.run(main())

## Features

- Submit immediate or delayed coroutine calls.
- Bound simultaneous operations with a shared concurrency limit.
- Retry selected exceptions with exponential backoff and jitter.
- Await ordinary asyncio task handles for results and exceptions.
- Drain or cancel pending tasks during shutdown.

## Limitations

Tasks live in memory. This library does not provide persistent queues, distributed execution, or exactly-once delivery. Retry only operations that are safe to repeat, select appropriate exception types, and await returned tasks to observe errors.

## Development

    PYTHONPATH=src python -m unittest discover -s tests -v

Issues and contributions are welcome. See CONTRIBUTING.md.

## License

MIT.
