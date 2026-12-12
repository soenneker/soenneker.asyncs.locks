using System;
using System.Runtime.CompilerServices;
using System.Threading;

namespace Soenneker.Asyncs.Locks;

/// <summary>Token that releases the lock when disposed.</summary>
/// <remarks>Dispose the acquired variable once. Copies have independent ownership state.</remarks>
public struct Releaser(AsyncLock owner) : IDisposable
{
    private AsyncLock? _owner = owner;

    /// <summary>
    /// Releases resources used by the current instance.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Dispose() => Interlocked.Exchange(ref _owner, null)?.Exit();
}