"""
    BagWriter(path::AbstractString, inputs::Bag...; schema::Integer)
    BagWriter(f::Function, path::AbstractString, inputs::Bag...; schema::Integer)

Create the rosbag2 directory `path` with an SQLite bag file, into which [`write!`](@ref) writes messages.

`inputs` are the bags whose messages are copied. A copied message gets the metadata of its topic from the first input
having the topic, including its type hash and message definition. `schema` is the schema version of the new bag file,
3 (Humble) or 4 (Jazzy). It defaults to the lowest version of the input files, so that no topic claims a type hash it
does not have. Without inputs, it defaults to 4. A higher version than the lowest of the inputs throws an `ArgumentError`.

`close` commits the messages and writes the `metadata.yaml`, in the format of the ROS distribution of the schema
version. The form with a function `f` calls `f` with the writer, closes it afterwards and returns the result of `f`.

Throw an `ArgumentError` if `path` exists.
"""
mutable struct BagWriter
    const path::String
    const file::String
    const schema::Int
    const distro::String
    const inputs::Vector{Bag}
    # The names of the topics with different types in the inputs, which cannot be copied into one topic.
    const conflicts::Vector{String}
    const topics::Vector{Topic}
    const counts::Vector{Int}
    const ids::Dict{String, Int}
    const definitions::Vector{String}
    const db::Ptr{Cvoid}
    const insert::Ptr{Cvoid}
    const cause::Ptr{Cvoid}
    open::Bool
    count::Int
    first::Int64
    last::Int64
end

lowestschema(inputs) = minimum(f.schema for bag in inputs for f in bag.files; init = 4)

function BagWriter(path::AbstractString, inputs::Vararg{Bag, N}; schema::Integer = lowestschema(inputs)) where N
    lowest = lowestschema(inputs)
    schema == 3 || schema == 4 || throw(ArgumentError("The schema version $schema is not supported, only 3 (Humble) and 4 (Jazzy) are."))
    schema <= lowest ||
        throw(ArgumentError("The schema version $schema is higher than the version $lowest of an input, whose topics have no type hashes."))
    root = abspath(path)
    ispath(root) && throw(ArgumentError("$root already exists."))
    files = BagFile[file for bag in inputs for file in bag.files]
    i = findfirst(f -> f.schema == schema && !isempty(f.distro), files)
    distro = isnothing(i) ? (schema == 3 ? "humble" : "jazzy") : files[i].distro
    conflicts = String[]
    seen = Topic[]
    for file in files, (_, topic) in file.topics
        i = findfirst(t -> t.name == topic.name, seen)
        if isnothing(i)
            push!(seen, topic)
        elseif seen[i].type != topic.type && topic.name ∉ conflicts
            push!(conflicts, topic.name)
        end
    end
    mkpath(root)
    file = joinpath(root, basename(root) * "_0.db3")
    db = sqlite_open(file, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE)
    hash = schema == 4 ? ",type_description_hash TEXT NOT NULL" : ""
    definitions = schema == 4 ? "CREATE TABLE message_definitions(id INTEGER PRIMARY KEY,topic_type TEXT NOT NULL,encoding TEXT NOT NULL,encoded_message_definition TEXT NOT NULL,type_description_hash TEXT NOT NULL);" : ""
    execute(db, """
        PRAGMA journal_mode=MEMORY;
        PRAGMA synchronous=OFF;
        CREATE TABLE schema(schema_version INTEGER PRIMARY KEY,ros_distro TEXT NOT NULL);
        CREATE TABLE metadata(id INTEGER PRIMARY KEY,metadata_version INTEGER NOT NULL,metadata TEXT NOT NULL);
        CREATE TABLE topics(id INTEGER PRIMARY KEY,name TEXT NOT NULL,type TEXT NOT NULL,serialization_format TEXT NOT NULL,offered_qos_profiles TEXT NOT NULL$hash);
        $definitions
        CREATE TABLE messages(id INTEGER PRIMARY KEY,topic_id INTEGER NOT NULL,timestamp INTEGER NOT NULL, data BLOB NOT NULL);
        CREATE INDEX timestamp_idx ON messages (timestamp ASC);
        CREATE TABLE causes(message_id INTEGER PRIMARY KEY,source TEXT NOT NULL,source_id INTEGER NOT NULL);
        """)
    run!(db, "INSERT INTO schema (schema_version, ros_distro) VALUES (?1, ?2)", schema, distro)
    execute(db, "BEGIN")
    insert = prepare(db, "INSERT INTO messages (topic_id, timestamp, data) VALUES (?1, ?2, ?3)")
    cause = prepare(db, "INSERT INTO causes (message_id, source, source_id) VALUES (?1, ?2, ?3)")
    return BagWriter(root, file, schema, distro, collect(Bag, inputs), conflicts, Topic[], Int[], Dict{String, Int}(), String[],
        db, insert, cause, true, 0, typemax(Int64), typemin(Int64))
end

function BagWriter(f::Function, path::AbstractString, inputs::Vararg{Bag, N}; kwargs...) where N
    w = BagWriter(path, inputs...; kwargs...)
    try
        return f(w)
    finally
        close(w)
    end
end

bindvalue(stmt::Ptr{Cvoid}, i::Integer, value::Integer) = bind_int(stmt, i, value)
bindvalue(stmt::Ptr{Cvoid}, i::Integer, value::AbstractString) = bind_text(stmt, i, value)

# Run the SQL statement `sql` with the parameters `values`, which returns no rows.
function run!(db::Ptr{Cvoid}, sql::String, values::Vararg{Union{Integer, AbstractString}, N}) where N
    stmt = prepare(db, sql)
    try
        # A loop over the parameters of different types would call `bindvalue` by dynamic dispatch.
        map((i, value) -> bindvalue(stmt, i, value), ntuple(identity, N), values)
        step!(stmt)
    finally
        finalize_statement(stmt)
    end
    return nothing
end

# Add the topic `topic` with the message definition `definition` of its type and return its id.
function addtopic!(w::BagWriter, topic::Topic, definition::Definition)
    id = length(w.topics) + 1
    if w.schema == 4
        run!(w.db, "INSERT INTO topics (id, name, type, serialization_format, offered_qos_profiles, type_description_hash) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            id, topic.name, topic.type, topic.format, topic.qos, topic.typehash)
        if topic.type ∉ w.definitions
            run!(w.db, "INSERT INTO message_definitions (topic_type, encoding, encoded_message_definition, type_description_hash) VALUES (?1, ?2, ?3, ?4)",
                definition.type, definition.encoding, definition.text, definition.typehash)
            push!(w.definitions, topic.type)
        end
    else
        run!(w.db, "INSERT INTO topics (id, name, type, serialization_format, offered_qos_profiles) VALUES (?1, ?2, ?3, ?4, ?5)",
            id, topic.name, topic.type, topic.format, topic.qos)
    end
    push!(w.topics, topic)
    push!(w.counts, 0)
    w.ids[topic.name] = id
    return id
end

# rosbag2 stores a type whose definition is not found with the encoding "unknown".
function definition(file::BagFile, type::String, typehash::String)
    i = findfirst(d -> d.type == type && d.typehash == typehash, file.definitions)
    return isnothing(i) ? Definition(type, "unknown", "", typehash) : file.definitions[i]
end

# Return the id of the topic `name` of the type `type`, which is added with the hash `typehash()` if it is new.
function topicid!(typehash::Function, w::BagWriter, name::AbstractString, type::AbstractString)
    id = get(w.ids, name, 0)
    if id != 0
        w.topics[id].type == type || throw(ArgumentError("The topic $name has the type $(w.topics[id].type), but a message of type $type is written to it."))
        return id
    end
    for bag in w.inputs, file in bag.files, (_, t) in file.topics
        t.name == name && t.type != type &&
            throw(ArgumentError("The topic $name has the type $(t.type) in the inputs, but a message of type $type is written to it."))
    end
    hash = w.schema == 4 ? typehash() : ""
    # A type in the inputs provides its message definition. It also provides its hash if none is installed.
    for bag in w.inputs, file in bag.files, d in file.definitions
        if d.type == type && (isempty(hash) || d.typehash == hash)
            return addtopic!(w, Topic(name, type, "cdr", d.typehash, "[]"), d)
        end
    end
    return addtopic!(w, Topic(name, type, "cdr", hash, "[]"), Definition(type, "unknown", "", hash))
end

function insertmessage!(w::BagWriter, topic::Int, timestamp::Integer, data::Ptr{UInt8}, size::Integer, cause)
    bind_int(w.insert, 1, topic)
    bind_int(w.insert, 2, timestamp)
    bind_blob(w.insert, 3, data, size)
    try
        step!(w.insert)
    finally
        reset_statement(w.insert)
    end
    id = @ccall libsqlite3.sqlite3_last_insert_rowid(w.db::Ptr{Cvoid})::Int64
    insertcause!(w, id, cause)
    w.count += 1
    w.counts[topic] += 1
    w.first = min(w.first, timestamp)
    w.last = max(w.last, timestamp)
    return id
end

insertcause!(::BagWriter, ::Int64, ::Nothing) = nothing
function insertcause!(w::BagWriter, id::Int64, cause::Tuple{AbstractString, Integer})
    source, source_id = cause
    bind_int(w.cause, 1, id)
    bind_text(w.cause, 2, source)
    bind_int(w.cause, 3, source_id)
    try
        step!(w.cause)
    finally
        reset_statement(w.cause)
    end
    return nothing
end

checkopen(w::BagWriter) = w.open || throw(InvalidStateException("The bag writer of $(w.path) is closed.", :closed))

"""
    write!(w::BagWriter, m::Message; cause = nothing)::Int64
    write!(w::BagWriter, topic::AbstractString, type, timestamp::Integer, bytes; cause = nothing)::Int64

Write the message `m` read from an input of `w`, or a new message, into the bag of `w` and return its row id.

A copy of `m` keeps its recorded timestamp, without the offset it was read with, and its payload byte for byte. Its
topic gets the metadata of the first input of `w` with that topic.

A new message has the CDR `bytes`, e.g. a `ROSMessages.SerializedMessage` filled by `ROSMessages.serialize!`, the
receive time `timestamp` in nanoseconds since the Unix epoch, and the message type `type`. `type` is either a ROS type
name like `"sensor_msgs/msg/NavSatFix"` or a ROSMessages type. With schema version 4, the topic of a ROSMessages type
gets the type hash of the installed type. A type name, or a type without an installed hash, gets the hash recorded
for the type in the inputs, if any. The message definition recorded in the inputs for the type with that hash is
copied.

Row ids follow the order of the calls. `cause` is either `nothing` or a tuple `(source::AbstractString, id::Integer)`,
e.g. the name of an input bag file and the row id of the message in it, stored in the table
`causes(message_id, source, source_id)`.

Throw an `ArgumentError` if the topic has another type in `w` or in its inputs, or if `m` has a topic that no input
of `w` has or that has different types in the inputs. Throw an `InvalidStateException` if `w` is closed.
"""
function write!(w::BagWriter, m::Message; cause::Union{Nothing, Tuple{AbstractString, Integer}} = nothing)
    checkopen(w)
    id = get(w.ids, m.topic, 0)
    if id == 0
        m.topic in w.conflicts && throw(ArgumentError("The topic $(m.topic) has different types in the inputs, so it cannot be copied into one topic."))
        for bag in w.inputs, file in bag.files, (_, topic) in file.topics
            topic.name == m.topic || continue
            typehash = w.schema == 4 ? topic.typehash : ""
            id = addtopic!(w, Topic(topic.name, topic.type, topic.format, typehash, topic.qos), definition(file, topic.type, typehash))
            break
        end
        id == 0 && throw(ArgumentError("The topic $(m.topic) is in no input of the writer, so its metadata is unknown."))
    end
    return insertmessage!(w, id, m.timestamp - m.offset, m.data, m.size, cause)
end

const Bytes = Union{DenseVector{UInt8}, ROSMessages.SerializedMessage}

function write!(w::BagWriter, topic::AbstractString, type::AbstractString, timestamp::Integer, bytes::Bytes;
        cause::Union{Nothing, Tuple{AbstractString, Integer}} = nothing)
    checkopen(w)
    id = topicid!(() -> "", w, topic, type)
    return GC.@preserve bytes insertmessage!(w, id, timestamp, pointer(bytes), length(bytes), cause)
end

function write!(w::BagWriter, topic::AbstractString, ::Type{T}, timestamp::Integer, bytes::Bytes;
        cause::Union{Nothing, Tuple{AbstractString, Integer}} = nothing) where T
    checkopen(w)
    id = topicid!(() -> something(ROSMessages.typehash(T), ""), w, topic, ROSMessages.rosname(T))
    return GC.@preserve bytes insertmessage!(w, id, timestamp, pointer(bytes), length(bytes), cause)
end

function Base.close(w::BagWriter)
    w.open || return nothing
    w.open = false
    finalize_statement(w.insert)
    finalize_statement(w.cause)
    try
        run!(w.db, "INSERT INTO metadata (metadata_version, metadata) VALUES (?1, ?2)", w.schema == 3 ? 5 : 9, sprint(writemetadata, w, ""))
        execute(w.db, "COMMIT")
    finally
        sqlite_close(w.db)
    end
    write(joinpath(w.path, "metadata.yaml"), "rosbag2_bagfile_information:\n", sprint(writemetadata, w, "  "))
    return nothing
end
