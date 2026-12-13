using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace Soenneker.Asyncs.Locks.Tests;

public sealed class LockRegressionTests
{
    [Test]
    public async ValueTask Bursts_preserve_order_across_cancellation_and_reuse(CancellationToken cancellationToken)
    {
        using var gate = new AsyncLock();
        for (int i = 0; i < 256; i++)
        {
            using var source = new CancellationTokenSource();
            Releaser holder = gate.LockSync();
            ValueTask<Releaser> first = gate.Lock();
            ValueTask<Releaser> canceled = gate.Lock(source.Token);
            ValueTask<Releaser> last = gate.Lock();
            source.Cancel();
            if ((i & 1) == 0)
                await ConsumeCancellation(canceled, source.Token);

            holder.Dispose();
            if (!first.IsCompletedSuccessfully || last.IsCompleted || gate.TryLock(out _))
                throw new InvalidOperationException("The front waiter lost its turn.");
            (await first).Dispose();
            if (!last.IsCompletedSuccessfully)
                throw new InvalidOperationException("Canceled waiter blocked the queue.");
            (await last).Dispose();

            if ((i & 1) != 0)
                await ConsumeCancellation(canceled, source.Token);

            holder = gate.LockSync(cancellationToken);
            ValueTask<Releaser> single = gate.Lock();
            holder.Dispose();
            (await single).Dispose();
        }

        static async ValueTask ConsumeCancellation(ValueTask<Releaser> pending, CancellationToken token)
        {
            try
            {
                (await pending).Dispose();
                throw new InvalidOperationException("Cancellation was lost.");
            }
            catch (OperationCanceledException exception) when (exception.CancellationToken == token)
            {
            }
        }
    }

    [Test]
    [Arguments(2)]
    [Arguments(8)]
    public async ValueTask Direct_and_overflow_handoffs_preserve_exclusion(int workers, CancellationToken cancellationToken)
    {
        using var gate = new AsyncLock();
        int holders = 0, violations = 0, completed = 0;
        await Task.WhenAll(Enumerable.Range(0, workers).Select(_ => Task.Run(async () =>
        {
            for (int i = 0; i < 10000; i++)
            {
                using Releaser lease = await gate.Lock(cancellationToken: cancellationToken);
                if (Interlocked.Increment(ref holders) != 1)
                    Interlocked.Increment(ref violations);
                if ((i & 7) == 0)
                    await Task.Yield();
                completed++;
                Interlocked.Decrement(ref holders);
            }
        }, cancellationToken: cancellationToken))).WaitAsync(TimeSpan.FromSeconds(15), cancellationToken: cancellationToken);
        await Assert.That(violations).IsEqualTo(0);
        await Assert.That(completed).IsEqualTo(workers * 10000);
    }
}
