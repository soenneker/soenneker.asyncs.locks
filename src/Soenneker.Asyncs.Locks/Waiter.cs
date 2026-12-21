using Soenneker.Atomics.ValueInts;
using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;

namespace Soenneker.Asyncs.Locks;

internal sealed class Waiter : WaiterNode, IValueTaskSource<Releaser>
{
    private const int _completedBit = 4;
    private const int _consumedBit = 1;
    private const int _dequeuedBit = 2;

    // Keep common bursts reusable without permanently rooting peak queue depth per thread.
    private const int _maxPooledWaiters = 128;

    [ThreadStatic]
    private static (Waiter? Head, int Count) _pool;

    private ValueAtomicInt _state;
    private ManualResetValueTaskSourceCore<Releaser> _core = new() {RunContinuationsAsynchronously = true};
    private CancellationTokenRegistration _registration;

    // Async modes are immutable for the rental. Synchronous waiters always need
    // arbitration because Thread.Interrupt can compete even without a token.
    private const int _async = -1;
    private const int _cancelableAsync = -2;

    // Nonnegative states: 0 spinning, 1 waiting on monitor, 2 completion published.
    private int _syncState;

    private Waiter()
    {
    }

    internal bool CanGrantDirectly
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _syncState == _async;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static Waiter Rent()
    {
        Waiter? waiter = _pool.Head;

        if (waiter is not null)
        {
            _pool.Count--;
            _pool.Head = (Waiter?)waiter.Next;
            waiter.Next = null;
            return waiter;
        }

        return new Waiter();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal ValueTask<Releaser> NewValueTask()
    {
        _syncState = _async;
        return new ValueTask<Releaser>(this, _core.Version);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal ValueTask<Releaser> NewValueTask(CancellationToken cancellationToken)
    {
        _syncState = _cancelableAsync;
        RegisterCancellation(cancellationToken);
        return new ValueTask<Releaser>(this, _core.Version);
    }

    internal void PrepareSync(CancellationToken cancellationToken)
    {
        _syncState = 0;
        if (cancellationToken.CanBeCanceled)
            RegisterCancellation(cancellationToken);
    }

    internal Releaser GetResultSync()
    {
        ThreadInterruptedException? interrupted = null;
        short version = _core.Version;
        var spinner = new SpinWait();
        while (Volatile.Read(ref _syncState) != 2 && !spinner.NextSpinWillYield)
            spinner.SpinOnce();

        while (Volatile.Read(ref _syncState) != 2)
        {
            try
            {
                lock (this)
                {
                    if (interrupted is not null)
                        TrySetException(interrupted);

                    // Register the need for a pulse while holding the monitor so a
                    // completion cannot slip between the predicate and Wait.
                    Interlocked.CompareExchange(ref _syncState, 1, 0);
                    while (Volatile.Read(ref _syncState) != 2)
                        Monitor.Wait(this);
                }

                break;
            }
            catch (ThreadInterruptedException exception)
            {
                // Entering the monitor can also be interrupted. Reserve the failure
                // after reacquiring it so completion cannot be abandoned midway.
                interrupted = exception;
            }
        }

        // Consume outside the monitor: disposing a cancellation registration may
        // wait for a callback that needs this monitor to finish its notification.
        Releaser result = GetResult(version);
        if (interrupted is not null)
        {
            result.Dispose();
            throw interrupted;
        }

        return result;
    }

    private void RegisterCancellation(CancellationToken cancellationToken)
    {
        // UnsafeRegister also invokes the callback for an already-canceled token.
        _registration = cancellationToken.UnsafeRegister(static (state, token) =>
        {
            var waiter = (Waiter)state!;
            if (waiter.TryComplete())
                waiter.CompleteException(new OperationCanceledException(token));
        }, this);
    }

    // Registration disposal joins the callback before reuse. After a failure both
    // parties must finish before this word can be reset for the next rental.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryComplete() => _state.TryCompareExchange(_completedBit, 0);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryReserveGrant() => CanGrantDirectly || TryComplete();

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void CompleteGrant(Releaser releaser)
    {
        if (_syncState >= 0)
            CompleteSync(releaser);
        else
            _core.SetResult(releaser);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void CompleteSync(Releaser releaser)
    {
        _core.SetResult(releaser);
        NotifySync();
    }

    private void CompleteException(Exception exception)
    {
        if (_syncState < 0)
        {
            _core.SetException(exception);
            return;
        }

        _core.SetException(exception);
        NotifySync();
    }

    private void NotifySync()
    {
        // This is the last access to completion state: a spinning consumer may
        // immediately consume and recycle the waiter after observing 2.
        if (Interlocked.Exchange(ref _syncState, 2) == 1)
            PulseSync();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void PulseSync()
    {
        bool interrupted = false;
        while (true)
        {
            try
            {
                lock (this)
                    Monitor.Pulse(this);
                break;
            }
            catch (ThreadInterruptedException)
            {
                // A producer must finish notification even if interrupted while
                // entering the monitor; restore the pending interrupt afterward.
                interrupted = true;
            }
        }

        // A delayed pulse can reach a reused waiter. It is harmless because every
        // monitor wait checks its own completion predicate before proceeding.
        if (interrupted)
            Thread.CurrentThread.Interrupt();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TrySetException(Exception exception)
    {
        if (!TryComplete())
            return false;

        CompleteException(exception);
        return true;
    }

    public Releaser GetResult(short token)
    {
        // Failed waiters can still be queued. Only a grant allows immediate reuse.
        bool granted = false;

        try
        {
            Releaser result = _core.GetResult(token);
            granted = true;
            return result;
        }
        finally
        {
            ResetCancellation();
            _core.Reset();

            if (granted)
                Recycle(this);
            else
                MarkConsumed();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ResetCancellation()
    {
        if (CanGrantDirectly)
            return;

        _registration.Dispose();
        _registration = default;
    }

    public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
        => _core.OnCompleted(continuation, state, token, flags);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void MarkConsumed()
    {
        if ((_state.Or(_consumedBit) & _dequeuedBit) != 0)
            Recycle(this);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void MarkDequeued()
    {
        if ((_state.Or(_dequeuedBit) & _consumedBit) != 0)
            Recycle(this);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void Recycle(Waiter waiter)
    {
        waiter._state = default;
        if (_pool.Count >= _maxPooledWaiters)
            return;

        _pool.Count++;
        waiter.Next = _pool.Head;
        _pool.Head = waiter;
    }
}
