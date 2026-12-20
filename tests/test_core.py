import asyncio
import unittest

from streamforge import RetryPolicy, Scheduler, retry


class RetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_retries_then_succeeds(self):
        calls = 0

        async def flaky():
            nonlocal calls
            calls += 1
            if calls < 3:
                raise OSError("temporary")
            return "ok"

        self.assertEqual(await retry(flaky, policy=RetryPolicy(initial_delay=0)), "ok")
        self.assertEqual(calls, 3)

    async def test_non_retryable_error(self):
        async def fail():
            raise ValueError("permanent")

        with self.assertRaises(ValueError):
            await retry(fail, policy=RetryPolicy(exceptions=(OSError,)))

    async def test_exhausted(self):
        calls = 0

        async def fail():
            nonlocal calls
            calls += 1
            raise OSError("temporary")

        with self.assertRaises(OSError):
            await retry(fail, policy=RetryPolicy(attempts=2, initial_delay=0))
        self.assertEqual(calls, 2)

    async def test_cancellation(self):
        async def cancel():
            raise asyncio.CancelledError()

        with self.assertRaises(asyncio.CancelledError):
            await retry(cancel)

    def test_validation(self):
        for kwargs in ({"attempts": 0}, {"jitter": 2}, {"initial_delay": -1}, {"max_delay": float("inf")}):
            with self.assertRaises(ValueError):
                RetryPolicy(**kwargs)


class SchedulerTests(unittest.IsolatedAsyncioTestCase):
    async def test_concurrency(self):
        active = peak = 0

        async def job():
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0.01)
            active -= 1
            return 7

        async with Scheduler(2) as scheduler:
            results = await asyncio.gather(*(scheduler.submit(job) for _ in range(6)))
        self.assertEqual(results, [7] * 6)
        self.assertEqual(peak, 2)

    async def test_delay_and_cancel(self):
        async def job():
            return 1

        scheduler = Scheduler()
        task = scheduler.submit(job, delay=10)
        await scheduler.close(cancel=True)
        self.assertTrue(task.cancelled())
        with self.assertRaises(RuntimeError):
            scheduler.submit(job)

    async def test_retry(self):
        count = 0

        async def job():
            nonlocal count
            count += 1
            if count == 1:
                raise OSError()
            return count

        async with Scheduler(1) as scheduler:
            task = scheduler.submit(job, policy=RetryPolicy(initial_delay=0))
            self.assertEqual(await task, 2)

    async def test_drain(self):
        async def job():
            return 42

        scheduler = Scheduler()
        task = scheduler.submit(job)
        await scheduler.close()
        self.assertEqual(task.result(), 42)
