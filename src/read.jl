"""
    TypedTopic(name::AbstractString, T::Type)

Select the topic `name` for reading with the message type `T`, which [`messages`](@ref) checks against the bags.

`T` is a parameter of `TypedTopic`, so that the check calls the functions of `T` by static dispatch, which a trimmed
program needs. A pair `name => T` is no alternative, as it holds `T` as a value of type `DataType`.
"""
struct TypedTopic{T}
    name::String
end
TypedTopic(name::AbstractString, ::Type{T}) where T = TypedTopic{T}(name)

topicname(name::AbstractString) = String(name)
topicname(topic::TypedTopic) = topic.name

"""
    Message

A message read from a bag, valid until the iterator returned by [`messages`](@ref) advances.

| Field       | Content                                                         |
|:----------- |:--------------------------------------------------------------- |
| `topic`     | Name of the topic                                               |
| `index`     | Index of the topic among the selected topics                    |
| `timestamp` | Receive time in nanoseconds since the Unix epoch, plus `offset` |
| `offset`    | Clock offset of the bag in nanoseconds                          |
| `position`  | Place of the bag file among all files read                      |
| `id`        | Row id of the message in its bag file                           |
| `data`      | Pointer to the CDR bytes of the payload, owned by SQLite        |
| `size`      | Number of bytes at `data`                                       |

`data` points into the current row of an SQLite query, so the payload is not copied. A consumer that keeps the
payload beyond the current iteration copies it, e.g. with `copy(unsafe_wrap(Array, m.data, m.size))`.
"""
struct Message
    topic::String
    index::Int
    timestamp::Int64
    offset::Int64
    position::Int
    id::Int64
    data::Ptr{UInt8}
    size::Int
end

"""
    ROSMessages.deserialize!(x, m::Message) -> x

Overwrite the mutable message `x`, initialized with `ROSMessages.init!`, with the payload of `m`.

Call it before the iterator that returned `m` advances, which invalidates the payload.
"""
ROSMessages.deserialize!(x, m::Message) = ROSMessages.deserialize!(x, m.data, m.size)

"""
    Cursor

The interface between the merge of [`messages`](@ref) and a storage format: a query on one bag file and its current row.

A cursor type has the fields `position::Int` and `offset::Int64`, and for its current row `timestamp::Int64` (with the
offset), `id::Int64`, `topic::Int` (the index among the selected topics), `data::Ptr{UInt8}` and `size::Int`. Its
methods are `start!(c)`, which makes the next step return the first row, `step!(c)::Bool`, which steps to the next
row and returns whether there is one, and `close!(c)`, which frees the resources of the cursor. The rows of one cursor
come in the order of `(timestamp, id)`.
"""
abstract type Cursor end

# A query on one SQLite bag file. The cursor has its own connection while the query has rows left.
mutable struct SQLiteCursor <: Cursor
    const path::String
    const sql::String
    const lower::Int64
    const upper::Int64
    const position::Int
    const offset::Int64
    # The index of each topic id of the file among the selected topics, or 0.
    const index::Vector{Int}
    db::Ptr{Cvoid}
    stmt::Ptr{Cvoid}
    id::Int64
    timestamp::Int64
    topic::Int
    data::Ptr{UInt8}
    size::Int
end
SQLiteCursor(path::String, sql::String, lower::Int64, upper::Int64, position::Int, offset::Int64, index::Vector{Int}) =
    SQLiteCursor(path, sql, lower, upper, position, offset, index, C_NULL, C_NULL, 0, 0, 0, C_NULL, 0)

# Open the connection and prepare the query, or reset the query of an open connection.
function start!(c::SQLiteCursor)
    if c.db != C_NULL
        reset_statement(c.stmt)
        return nothing
    end
    c.db = sqlite_open(c.path, SQLITE_OPEN_READONLY)
    c.stmt = prepare(c.db, c.sql)
    bind_int(c.stmt, 1, c.lower)
    bind_int(c.stmt, 2, c.upper)
    return nothing
end

# Close the connection, which frees its page cache.
function close!(c::SQLiteCursor)
    finalize_statement(c.stmt)
    sqlite_close(c.db)
    c.stmt = C_NULL
    c.db = C_NULL
    return nothing
end

# A cursor without rows left closes its connection.
function step!(c::SQLiteCursor)
    step!(c.stmt) || (close!(c); return false)
    c.id = column_int(c.stmt, 0)
    c.topic = c.index[column_int(c.stmt, 1)]
    c.timestamp = column_int(c.stmt, 2) + c.offset
    c.data = column_blob(c.stmt, 3)
    c.size = column_bytes(c.stmt, 3)
    return true
end

# The order of messages from different bag files.
before(a::Cursor, b::Cursor) = a.timestamp < b.timestamp || a.timestamp == b.timestamp && a.position < b.position

"""
    Messages

The iterator over the messages of several bag files in the order of `(timestamp + offset, position, id)`, returned by [`messages`](@ref).

Each iteration from the start runs the queries again, so it returns the same messages. The iterator has a connection
to each bag file whose query has rows left. It closes the connection of a file when the rows of the file run out,
and the remaining connections when it is closed with `close` or garbage collected.
"""
mutable struct Messages{C <: Cursor}
    const topics::Vector{String}
    const cursors::Vector{C}
    # A binary min-heap of the indices of the cursors on a row.
    const heap::Vector{Int}
    open::Bool
    function Messages(topics::Vector{String}, cursors::Vector{C}) where C <: Cursor
        it = new{C}(topics, cursors, Int[], true)
        sizehint!(it.heap, length(cursors))
        return finalizer(close, it)
    end
end

Base.IteratorSize(::Type{<:Messages}) = Base.SizeUnknown()
Base.eltype(::Type{<:Messages}) = Message

"""
    topics(it::Messages)::Vector{String}

Return the names of the topics selected by `it`, which the field `index` of each [`Message`](@ref ROSBags.Message) refers to.
"""
topics(it::Messages) = it.topics

function Base.close(it::Messages)
    it.open || return nothing
    it.open = false
    foreach(close!, it.cursors)
    return nothing
end

function siftdown!(it::Messages, i::Int)
    heap, cursors = it.heap, it.cursors
    n = length(heap)
    while 2i <= n
        child = 2i
        child < n && before(cursors[heap[child+1]], cursors[heap[child]]) && (child += 1)
        before(cursors[heap[child]], cursors[heap[i]]) || break
        heap[i], heap[child] = heap[child], heap[i]
        i = child
    end
    return nothing
end

# The iteration functions are inlined, so that the returned `Message`, which holds a `String`, is not allocated.
@inline function current(it::Messages)
    isempty(it.heap) && return nothing
    c = it.cursors[it.heap[1]]
    return Message(it.topics[c.topic], c.topic, c.timestamp, c.offset, c.position, c.id, c.data, c.size), nothing
end

@inline function Base.iterate(it::Messages)
    it.open || throw(InvalidStateException("The message iterator is closed.", :closed))
    restart!(it)
    return current(it)
end

function restart!(it::Messages)
    empty!(it.heap)
    for (i, c) in pairs(it.cursors)
        start!(c)
        step!(c) && push!(it.heap, i)
    end
    for i in length(it.heap)÷2:-1:1
        siftdown!(it, i)
    end
    return nothing
end

@inline function Base.iterate(it::Messages, ::Nothing)
    advance!(it)
    return current(it)
end

# Stepping the cursor of the last message invalidates its payload.
function advance!(it::Messages)
    if step!(it.cursors[it.heap[1]])
        siftdown!(it, 1)
    else
        it.heap[1] = it.heap[end]
        pop!(it.heap)
        siftdown!(it, 1)
    end
    return nothing
end

# Saturate to `Int64`, so that the default window covers every timestamp whatever the offset.
shift(t::Integer, offset::Integer) = Int64(clamp(Int128(t) - Int128(offset), typemin(Int64), typemax(Int64)))

checktopic(::AbstractVector{BagFile}, ::AbstractString) = nothing
function checktopic(files::AbstractVector{BagFile}, selected::TypedTopic{T}) where T
    type = ROSMessages.rosname(T)
    installed = nothing
    for file in files, (_, topic) in file.topics
        topic.name == selected.name || continue
        topic.type == type ||
            throw(BagError("The topic $(topic.name) in $(file.path) has the type $(topic.type), but is read as $type."))
        isempty(topic.typehash) && continue
        installed = @something installed ROSMessages.typehash(T) ""
        isempty(installed) || installed == topic.typehash ||
            throw(BagError("The topic $(topic.name) in $(file.path) has the type hash $(topic.typehash), but the installed $type has $installed, so the message definition changed since the recording."))
    end
    return nothing
end

"""
    messages(bags::Bag...; topics = nothing, offsets = zeros(Int64, length(bags)), start = typemin(Int64), stop = typemax(Int64))::Messages
    messages(bags::AbstractVector{Bag}; topics, offsets, start, stop)::Messages

Return an iterator over the messages of `bags` in one stream, ordered by the key `(timestamp + offset, position, id)`.

The iterator returns a [`Message`](@ref ROSBags.Message) per row. Its payload is a pointer into SQLite's buffer, which
is valid until the iterator advances. Iterating allocates nothing per message.

`topics` is a collection of topic names, each optionally with its message type as a [`TypedTopic`](@ref), e.g.
`("/fix", TypedTopic("/imu", Imu))`, or `nothing` for all topics of the bags. A typed topic is checked against the
recorded type name and, where the bag file stores a type hash (schema version 4) and the installed ROS computes one,
against the hash of `T`. A trimmed program passes a tuple, so that the type of each typed topic is known at compile time.

`offsets` holds a clock offset in nanoseconds per bag, which is added to the timestamps of all files of that bag.
`position` is the place of the file among all files of `bags`, after directories are replaced by their files, so the
second file of a directory passed first has position 2. The time window selects the messages with
`start <= timestamp + offset < stop`.

Throw a [`BagError`](@ref ROSBags.BagError) naming the reason if no file of `bags` has a requested topic, if a
selected topic has a serialization format other than CDR, or if a typed topic has another type name or type hash.
"""
function messages(bags::AbstractVector{Bag}; topics = nothing, offsets = zeros(Int64, length(bags)),
        start::Integer = typemin(Int64), stop::Integer = typemax(Int64))
    length(offsets) == length(bags) ||
        throw(ArgumentError("There are $(length(bags)) bags, but $(length(offsets)) offsets."))
    files = BagFile[file for bag in bags for file in bag.files]
    if isnothing(topics)
        names = String[]
        for file in files, (_, topic) in file.topics
            topic.name in names || push!(names, topic.name)
        end
    else
        names = collect(String, map(topicname, topics))
        allunique(names) || throw(ArgumentError("The topics $(join(names, ", ")) contain a name twice."))
        map(t -> checktopic(files, t), topics)
    end
    cursors = SQLiteCursor[]
    complete = false
    try
        position = 0
        for (bag, offset) in zip(bags, offsets), file in bag.files
            position += 1
            index = zeros(Int, maximum(first, file.topics; init = 0))
            for (id, topic) in file.topics
                i = findfirst(==(topic.name), names)
                isnothing(i) && continue
                topic.format == "cdr" ||
                    throw(BagError("The topic $(topic.name) in $(file.path) has the serialization format $(topic.format), but only cdr is supported."))
                index[id] = i
            end
            ids = findall(!iszero, index)
            isempty(ids) && continue
            condition = length(ids) == length(file.topics) ? "" : " AND topic_id IN ($(join(ids, ", ")))"
            sql = "SELECT id, topic_id, timestamp, data FROM messages WHERE timestamp >= ?1 AND timestamp < ?2$condition ORDER BY timestamp, id"
            push!(cursors, SQLiteCursor(file.path, sql, shift(start, offset), shift(stop, offset), position, Int64(offset), index))
            start!(cursors[end])
        end
        complete = true
    finally
        complete || foreach(close!, cursors)
    end
    isnothing(topics) || !isempty(cursors) ||
        throw(BagError("None of the topics $(join(names, ", ")) is in the bags $(join((b.path for b in bags), ", "))."))
    return Messages(names, cursors)
end
messages(bags::Vararg{Bag, N}; kwargs...) where N = messages(collect(Bag, bags); kwargs...)
