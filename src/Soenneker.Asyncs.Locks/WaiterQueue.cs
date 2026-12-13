using Soenneker.Queues.Intrusive.ValueMpsc;

namespace Soenneker.Asyncs.Locks;

// Allocate padded queue storage only when more than the direct waiter slot is needed.
internal sealed class WaiterQueue : WaiterNode
{
    internal ValueIntrusiveMpscReclaimingQueue<WaiterNode> Queue;

    internal WaiterQueue() => Queue = new ValueIntrusiveMpscReclaimingQueue<WaiterNode>(this);
}
