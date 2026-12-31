"""
    signals(f, bags::Bag...; topic::TypedTopic, offsets, start, stop)::NamedTuple
    signals(f, bags::AbstractVector{Bag}; topic::TypedTopic, offsets, start, stop)::NamedTuple
    signals(bags...; topic::TypedTopic, offsets, start, stop)::NamedTuple

Return the receive times of the messages of `topic` in `bags`, and `f(message)` of each message, as columns.

The result is a `NamedTuple` of vectors, which is a Tables.jl column table, so `DataFrame(signals(…))` works. Its
first column `time` holds the receive times in nanoseconds since the Unix epoch, with the clock offsets added. If `f`
returns a `NamedTuple`, each of its fields becomes a column, e.g. `t, lat, lon = signals(m -> (; lat = m.latitude,
lon = m.longitude), bag; topic = TypedTopic("/fix", NavSatFix))`. Otherwise the results form the column `value`.

`topic` names the topic and its message type, which is checked as in [`messages`](@ref), whose other keywords and
order the messages follow, so several bags form one stream. Each message is deserialized into one reused message,
whose strings and sequences point to memory that the next message overwrites. So `f` returns values, e.g. numbers,
fixed-size arrays or `unsafe_string` of a string, and not the message or parts of it holding strings or sequences.
Without `f`, the results are copies of the messages, which only works for message types without strings and
sequences. Decoding needs a sourced ROS installation that provides the message type.

Throw an `ArgumentError` without `f` for a message type with strings or sequences, or if `f` returns a `NamedTuple`
with a field `time`.
"""
function signals(f::F, bags::AbstractVector{Bag}; topic::TypedTopic{T}, kwargs...) where {F, T}
    x = T()
    ROSMessages.init!(x)
    rows = try
        [(m.timestamp, (ROSMessages.deserialize!(x, m); f(x))) for m in messages(bags; topics = (topic,), kwargs...)]
    finally
        ROSMessages.fini!(x)
    end
    time = Int64[row[1] for row in rows]
    values = isempty(rows) ? Base.promote_op(f, T)[] : [row[2] for row in rows]
    return columns(time, values)
end
signals(f, bags::Bag...; kwargs...) = signals(f, collect(Bag, bags); kwargs...)
signals(bags::AbstractVector{Bag}; topic::TypedTopic{T}, kwargs...) where T = signals(copier(T), bags; topic, kwargs...)
signals(bag::Bag, bags::Bag...; kwargs...) = signals(Bag[bag, bags...]; kwargs...)

function columns(time::Vector{Int64}, values::AbstractVector{V}) where V
    V <: NamedTuple && isconcretetype(V) || return (; time, value = values)
    names = fieldnames(V)
    :time in names && throw(ArgumentError("The results of `f` have a field `time`, which is the column of the receive times."))
    return merge((; time), NamedTuple{names}(map(name -> [getfield(v, name) for v in values], names)))
end

# A copy of a message only owns its content if no field points to memory, as strings and sequences do.
pointerfree(::Type{T}) where T = !(T <: Union{Ptr, Cstring, Cwstring}) && (isprimitivetype(T) || all(pointerfree, fieldtypes(T)))

function copier(::Type{T}) where T
    pointerfree(T) || throw(ArgumentError(
        "$T has strings or sequences, whose memory the next message overwrites. Pass a function that returns the values needed, e.g. with `unsafe_string`."))
    return x -> copy!(T(), x)
end
