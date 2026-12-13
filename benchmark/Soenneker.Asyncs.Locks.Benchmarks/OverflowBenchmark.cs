using BenchmarkDotNet.Attributes;
using System.Threading.Tasks;

namespace Soenneker.Asyncs.Locks.Tests.Benchmarks;

[MemoryDiagnoser]
public class OverflowBenchmark
{
    private AsyncLock _gate = null!;
    private AsyncLock _busy = null!;
    private Releaser _holder;

    [GlobalSetup]
    public void Setup()
    {
        _gate = new AsyncLock();
        Burst(_gate);
        _busy = new AsyncLock();
        _holder = _busy.LockSync();
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _holder.Dispose();
        _busy.Dispose();
        _gate.Dispose();
    }

    [Benchmark]
    public bool FailedTryLock() => _busy.TryLock(out _);

    [Benchmark]
    public void SingleAfterOverflow()
    {
        Releaser holder = _gate.LockSync();
        ValueTask<Releaser> pending = _gate.Lock();
        holder.Dispose();
        pending.Result.Dispose();
    }

    [Benchmark]
    public void RepeatedOverflow() => Burst(_gate);

    [Benchmark]
    public void FirstOverflow() => Burst(new AsyncLock());

    private static void Burst(AsyncLock gate)
    {
        Releaser holder = gate.LockSync();
        ValueTask<Releaser> first = gate.Lock();
        ValueTask<Releaser> second = gate.Lock();
        holder.Dispose();
        // No continuation is registered. Each release completes the next
        // ValueTask synchronously so the measurement excludes scheduling.
        first.Result.Dispose();
        second.Result.Dispose();
    }
}
