# Aggregates

The term “aggregate” comes from Domain Driven Design, and refers to a “cluster” of domain objects whose consistency and integrity is managed via a single addressable “aggregate root”. In an event sourcing context, we regard an aggregate as the subject of a single event history: every event happens to something.

For example, consider a person who may have multiple phone numbers. We can see the person and their phone numbers together as a single aggregate, managing the collection of the person’s phone numbers through the person themselves as the “aggregate root”. The person’s event history would then include events that add, change and remove phone numbers. We regard these events as occurring to the person, rather than to the phone numbers.

A slightly different case is the relationship between people and addresses. A person may have multiple addresses (including historical addresses), and an address may have multiple occupants. Here we may need to treat “person” and “address” as different aggregate types. When a person moves into a new address, we can regard this as an event occurring to the person, or as an event occurring to the address, or both. From the person’s point of view, two events occur when they change address: they leave the previous address, and move into the new address. However, two addresses are altered by this change: the previous address loses and occupant, and the new address gains an occupant. The change is then visible in three different event histories belonging to three different aggregates: the person, their previous address and their new address.

# Events

The `Event` type is the core abstraction in the Concourse system, and represents something that is recorded to have happened to an aggregate. An `Event` in Concourse has the following properties:

* An _aggregateId_, consisting of an aggregate type (e.g. “person”), and a UUID.
* An _eventTimestamp_, consisting of a millisecond-resolution timestamp and a stream identifier, used to distinguish between events which have the same timestamp but come from different sources.
* An _eventName_, consisting of a name (e.g. “created”) and a version (e.g. “0.1”).
* A _processingId_, which is a type-1 UUID which doubles as a system reference for the event, and a system-generated timestamp indicating when the event was processed.
* A set of boolean _characteristics_, encoded as an integer bit field for extensibility.
* A set of _parameters_, encoded as a named tuple with named and typed “slots”. These represent the *data* of the event, whereas the other properties represent its *metadata*.

We regard an aggregate as being globally uniquely identified by its _aggregateId_, and as having an event history consisting of a time-ordered series of events, each locally (within the context of that history) uniquely identified by its _eventTimestamp_. The _aggregateId_ and _eventTimestamp_ together globally uniquely identify each event.

The _eventName_ (e.g. "created") determines the *type* of the event, and is used to route events to suitable handlers.

The _processingId_ offers an alternative globally unique reference for each event, but is not treated as an identifier. The difference is that the _eventTimestamp_ comes from the originator of the event, while the _processingId_ is assigned by the processing system. If the system were to process two identical events, each would receive a distinct _processingId_. If we want to detect and filter out duplicate or conflicting events, we have to use the _eventTimestamp_ as a guide to whether two events should be considered the same.

The main function of the _processingId_ is to record the processing time of each event. This can then be used to estimate the time delay between when an event was emitted and when it was processed, as well as the degree of “jitter” in the system. It also strictly captures the processing order of events (as distinct from the order in which they occurred), which can be used to determine how often events arrive out-of-order. The structure of type 1 UUIDs allows a _processingId_ to be broken up into a "timestamp" part and a "node identifier" part, analogous to the _timestamp_ / _streamId_ structure of the _eventTimestamp_, so that _processingId_s recorded by different processors - which may not be perfectly synchronised - can be distinguished).

The _characteristics_ bitfield enables us to tag events with boolean flags which can be used to direct subsequent processing, e.g. by a Spark batch process. Two significant characteristics are `IS_INITIAL` (value `1`), and `IS_TERMINAL` (value `2`) for initial and terminal events respectively, which can be used to manage the insertion and removal of _aggregateIds_ in an aggregate catalogue.

The structure of the named and typed tuple used to store each event’s parameters is the subject of the next section.

# Typed Tuples

By far the most common pattern for representing “record” types in Java is to associate each type of record with a POJO class adorned with getters and setters for each property - this is how ORM frameworks such as Hibernate represent rows in RDBMS tables, and how JSON-formatted data is typically mapped in and out of the Java type system. Concourse is unusual in rejecting this approach, favouring a mapping which binds key/type pairs to method parameter names and types, and key/value pairs to method arguments, to create typed tuples whose “schemas” are matched to Java method signatures

There are two reasons for this. The first is that method signatures are much more compact than POJO definitions: it is possible to define a collection of event types in a single interface definition:

```java
@HandlesEventsFor(“person”)
public interface PersonEvents {
    void created(StreamTimestamp ts, UUID personId, String name, LocalDate dateOfBirth);
    void changedName(StreamTimestamp ts, UUID personId, String newName);
    void addedToGroup(StreamTimestamp ts, UUID personId, UUID groupId);
    void removedFromGroup(StreamTimestamp ts, UUID personId, UUID groupId);
    void deleted(StreamTimestamp ts, UUID personId);
}
```

This greatly simplifies the operations of emitting and consuming events, since to create an event an emitter need only call an interface method on a proxy object that knows how to marshall the method arguments into event parameters, and a consumer need only expose a method with a matching signature to receive events and process them.

```java
PersonEvents handler = mock(PersonEvents.class);

// An EventOutChannel that dispatches events to the mock instance of PersonEvents.
EventOutChannel outChannel = DispatchingEventOutChannel.toHandler(PersonEvents.class, handler);

// A proxy object that converts method calls into Events, and sends them to the outChannel.
PersonEvents proxy = EventEmittingProxy.proxying(outChannel, PersonEvents.class);

final StreamTimestamp timestamp = StreamTimestamp.now();
final UUID uuid = UUID.randomUUID();

// Send an event.
proxy.created(timestamp, uuid, "Arthur Putey", LocalDate.parse("1968-05-28"));

// Verify that the handler received the event.
verify(handler).created(timestamp, uuid, "Arthur Putey", LocalDate.parse("1968-05-28"));
```

The second reason is that while tuples carry type information with them, they are untyped from the point of view of the Java type system. The `Event` class is a single concrete class capable of representing every type of event. We do not have to create subclasses (e.g. `class PersonCreatedEvent extends Event`)  or add a type parameter (e.g. `Event<PersonCreatedEvent>`)  to represent events with different parameters.

Of course the flip-side of this is a weakening of type-safety: we have no way of ensuring at compile-time that a method that expects a “person created” `Event` will receive one. But in practice, all of the classes that deal with `Event`s directly are “common carriers” intended to process events of every type. When we want to handle a specific sort of event, we do so by mapping it to an appropriate method, and dispatching it to a handler object which exposes that method. At that point, provided the types and names in the method signature match up with those in the `Event`’s parameters, we re-enter the type-checked world.

In most cases, a user of Concourse will never interact with `Event`s directly, but will use the mapping layer to generate and handle events via mapped method calls. However, it is useful to understand how event data is mapped internally. A `Tuple` is a very simple data structure with two fields: a `TupleSchema`, and an array of `Object`s. `TupleSchema`s can be shared between `Tuples` which have the same schema, and ideally should be. Neither a `TupleSchema` nor a `Tuple` has any mutable state: `Tuples` are fully populated on creation with a fixed number of values stored in their `Object` arrays.

A `TupleSchema` has a name and an array of `TupleSlots`, each of which corresponds to a position in the `Object` array stored by a Tuple which has that schema. Each `TupleSlot` has a name and a Java `Type`. Based on this information, we can convert a `Map<String, Object>` of name/value pairs into an `Object[]` array to be stored in a `Tuple`, by finding the `TupleSlot` whose name corresponds to each `Map` key and storing the value for that key in the `Object[]` array at that `TupleSlot`’s index (fig 1). We can also find out from the `TupleSchema` what the expected `Type` of each value in the map is, which is useful both for run-time type-checking and for providing type hints to a deserialiser.



Fig 1. Converting between a `Tuple`’s data and a `Map<String, Object>` via a `TupleSchema`.

For efficient lookup of `Tuple` values and `TupleSlot` definitions, the `TupleSchema` caches a `Map<String, Integer>` of slot names to array indices. Alternatively, a client can request by name a `TupleKey<T>` which stores the array index and Java `Type` of a particular `TupleSlot`, and use this key to address slots in the `Tuple`’s `Object` array, saving a hashmap lookup. If we have a complete set of `TupleKey`s in hand, we can construct and destructure `Tuple`s using only array access. This brings performance reasonably close to POJO construction and field access via getters and setters (and much closer than it would have been if we’d stored our `Tuple` data in a `Map`).

When a `Tuple` is persisted into a database, e.g. as part of an `Event`, its `TupleSchema` is typically not persisted with it. When querying for events, it is up to the client to provide an `EventTypeMapper` which can find the right `TupleSchema` for each type of event stored in the event log, so that serialised `Tuple` values can be deserialised into the right Java `Types`. In practice this is normally handled by the mapping layer, which will generate an `EventTypeMapper` based on the method signatures it knows about.

# State

An aggregate’s *state* at a particular time is a function of all of the events in its event history up to that time. In order to obtain a representation of that state, we need to replay the relevant portion of the event history to an event handler that can build it. In Concourse, this is done by dispatching events to handler methods on a concrete class, which will first create an instance of that class using a static factory method, and then call instance methods on the resulting object to mutate its state.

This is a departure from the general rule of preferring immutable data structures in Concourse, and there are two pragmatic reasons for it. The first is that representations of aggregate state are transient: the “source of truth” is the event history, from which the state can always be reconstructed. As temporary containers of information, state objects are relatively safe to mutate, provided that mutation is always done in the context of replaying an event history into them. The second is that a purely functional approach, in which each event was applied to a state object to produce a new state object representing the updated state, would run into difficulties when dealing with events that added an item to a collection or updated some value nested deeply in a data structure. Languages designed for pure functional programming have persistent data structures and constructs such as lenses to facilitate this; Java doesn’t (although there is support in libraries like PCollections and Javaslang), and it’s hard to implement this pattern in regular Java in a way that isn’t cumbersome, inefficient or both.

Given the `PersonEvents` interface defined earlier, here is a `PersonState` class that can receive events generated by an emitter using that interface:

```java
@HandlesEventsFor(“person”)
public final class PersonState {
    @HandlesEvent
    public static PersonState created(UUID personId, String name, LocalDate dob) {
        return new PersonState(personId, name, dob);
    }

    private final UUID id;
    private String name;
    private final LocalDate dob;
    private final Set<UUID> groupIds = new HashSet<>();
    private boolean deleted = false;

    private PersonState(UUID id, String name, LocalDate dob) {
        this.id = id;
        this.name = name;
        this.dob = dob;
    }

    @HandlesEvent
    public void changedName(String newName) {
        name = newName;
    }

    @HandlesEvent
    public void addedToGroup(UUID groupId) {
        groupIds.add(groupId);
    }

    @HandlesEvent
    public void removedFromGroup(UUID groupId) {
        groupIds.remove(groupId);
    }

    @HandlesEvent
    public void deleted() {
        deleted = true;
    }

    // getters go here
}
```

Note that the `PersonState` class doesn’t actually implement `PersonEvents`, and that the method signatures don’t include the event timestamps or (with the exception of the factory method) the aggregate’s UUID. The mapping from emitter method to state handler method is by convention, keyed on method name (although this can be overridden in the `@HandlesEvent` annotation). This is more brittle than having the class implement the same interface as the one used to emit events, but it has the advantage that initial events can be dispatched to static factory methods (thereby creating the state on which subsequent events will operate), and we don’t need to pass in redundant method parameters.

It’s also worth noting that the `PersonState` class isn’t used to emit events at all. In a break with the “classic” Domain Driven Design pattern, we don’t process commands by obtaining an object representing the current state of the aggregate, then calling methods on it to update its state, then persisting those updates to the event log. Instead, it is quite common for a command processor to emit events by dispatching them straight to the event bus, without consulting the existing state of the aggregate in any way. Do we need to check whether a particular person exists before recording a “changedName” event against that person’s aggregate id? It is quite possible that the “created” event and the “changedName” event will arrive out-of-order; provided they *both* arrive, and we ensure that initial events are replayed before subsequent state-changing events when building any state representation, there is no problem with simply recording them as they come in.