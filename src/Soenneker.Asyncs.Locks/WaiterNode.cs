using Soenneker.Queues.Intrusive.Abstractions;

namespace Soenneker.Asyncs.Locks;

// Both the permanent stub and pooled waiters need only one forward link.
internal abstract class WaiterNode : IntrusiveNode<WaiterNode>;
