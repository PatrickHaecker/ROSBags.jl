module ROSBagsFileIOExt

using FileIO: FileIO, File, @format_str
using ROSBags: ROSBags, Bag, messages

# FileIO's registry has no entry for rosbag2 files, so the extension registers the format with itself as the loader.
# Every SQLite file starts with the same bytes, so the format is known by its extension only.
function __init__()
    FileIO.add_format(format"ROSBag", (), ".db3", [ROSBagsFileIOExt])
    return nothing
end

"""
    fileio_load(f::File{format"ROSBag"}; kwargs...)::Vector{@NamedTuple{topic::String, timestamp::Int64, id::Int64, data::Vector{UInt8}}}

Return the messages of the bag file `f`, with a copy of each payload, in the order of [`ROSBags.messages`](@ref).

The keyword arguments are passed to `messages`, e.g. `topics`.
"""
function fileio_load(f::File{format"ROSBag"}; kwargs...)
    result = @NamedTuple{topic::String, timestamp::Int64, id::Int64, data::Vector{UInt8}}[]
    it = messages(Bag(FileIO.filename(f)); kwargs...)
    try
        for m in it
            push!(result, (; m.topic, m.timestamp, m.id, data = copy(unsafe_wrap(Array, m.data, m.size))))
        end
    finally
        close(it)
    end
    return result
end

end
