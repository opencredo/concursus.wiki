# Aggregates

The term “aggregate” comes from Domain Driven Design, and refers to a “cluster” of domain objects whose consistency and integrity is managed via a single addressable “aggregate root”. In an event sourcing context, we regard an aggregate as the subject of a single event history: every event happens to something.

For example, consider a person who may have multiple phone numbers. We can see the person and their phone numbers together as a single aggregate, managing the collection of the person’s phone numbers through the person themselves as the “aggregate root”. The person’s event history would then include events that add, change and remove phone numbers. We regard these events as occurring to the person, rather than to the phone numbers.

A slightly different case is the relationship between people and addresses. A person may have multiple addresses (including historical addresses), and an address may have multiple occupants. Here we may need to treat “person” and “address” as different aggregate types. When a person moves into a new address, we can regard this as an event occurring to the person, or as an event occurring to the address, or both. From the person’s point of view, two events occur when they change address: they leave the previous address, and move into the new address. However, two addresses are altered by this change: the previous address loses an occupant, and the new address gains an occupant. The change is then visible in three different event histories belonging to three different aggregates: the person, their previous address and their new address.

# Events

The `Event` type is the core abstraction in the Concursus system, and represents something that is recorded to have happened to an aggregate. An `Event` in Concursus has the following properties:

* An _aggregateId_, consisting of an aggregate type (e.g. “person”), and a UUID.
* An _eventTimestamp_, consisting of a millisecond-resolution timestamp and a stream identifier, used to distinguish between events which have the same timestamp but come from different sources.
* An _eventName_, consisting of a name (e.g. “created”) and a version (e.g. “0.1”).
* A _processingId_, which is a type-1 UUID which doubles as a system reference for the event, and a system-generated timestamp indicating when the event was processed.
* A set of boolean _characteristics_, encoded as an integer bit field for extensibility.
* A set of _parameters_, encoded as a named tuple with named and typed “slots”. These represent the *data* of the event, whereas the other properties represent its *metadata*.

We regard an aggregate as being globally uniquely identified by its _aggregateId_, and as having an event history consisting of a time-ordered series of events, each locally (within the context of that history) uniquely identified by its _eventTimestamp_. The _aggregateId_ and _eventTimestamp_ together globally uniquely identify each event.

The _eventName_ (e.g. "created") determines the *type* of the event, and is used to route events to suitable handlers.

The _processingId_ offers an alternative globally unique reference for each event, but is not treated as an identifier. The difference is that the _eventTimestamp_ comes from the originator of the event, while the _processingId_ is assigned by the processing system. If the system were to process two identical events, each would receive a distinct _processingId_. If we want to detect and filter out duplicate or conflicting events, we have to use the _eventTimestamp_ as a guide to whether two events should be considered the same.

The main function of the _processingId_ is to record the processing time of each event. This can then be used to estimate the time delay between when an event was emitted and when it was processed, as well as the degree of “jitter” in the system. It also strictly captures the processing order of events (as distinct from the order in which they occurred), which can be used to determine how often events arrive out-of-order. The structure of type 1 UUIDs allows a _processingId_ to be broken up into a "timestamp" part and a "node identifier" part, analogous to the _timestamp_ / _streamId_ structure of the _eventTimestamp_, so that *processingId*s recorded by different processors - which may not be perfectly synchronised - can be distinguished).

The _characteristics_ bitfield enables us to tag events with boolean flags which can be used to direct subsequent processing, e.g. by a Spark batch process. Two significant characteristics are `IS_INITIAL` (value `1`), and `IS_TERMINAL` (value `2`) for initial and terminal events respectively, which can be used to manage the insertion and removal of _aggregateIds_ in an aggregate catalogue.