# rosbag2 writes its metadata as YAML through yaml-cpp. These functions read the few fields the reader needs and
# write the format that `ros2 bag reindex` writes, without a YAML parser.

# Return the index of the first line holding `key` as a mapping key, or `nothing`.
function yamlkeyline(lines::AbstractVector{<:AbstractString}, key::AbstractString)
    for (i, line) in pairs(lines)
        content = lstrip(line)
        startswith(content, key) && startswith(SubString(content, ncodeunits(key) + 1), ':') && return i
    end
    return nothing
end

unquote(value::AbstractString) =
    length(value) >= 2 && (startswith(value, '"') && endswith(value, '"') || startswith(value, '\'') && endswith(value, '\'')) ?
    String(chop(value; head = 1, tail = 1)) : String(value)

"""
    yamlvalue(text::AbstractString, key::AbstractString)::Union{Nothing, String}

Return the scalar value of the first mapping key `key` in the YAML `text`, or `nothing` if no line holds `key`.

The keys of the rosbag2 metadata which are read this way, e.g. `compression_mode`, occur once, so their nesting is not checked.
"""
function yamlvalue(text::AbstractString, key::AbstractString)
    lines = split(text, '\n')
    i = yamlkeyline(lines, key)
    isnothing(i) && return nothing
    content = lstrip(lines[i])
    return unquote(strip(SubString(content, ncodeunits(key) + 2)))
end

"""
    yamllist(text::AbstractString, key::AbstractString)::Vector{String}

Return the scalar entries of the block sequence under the first mapping key `key` in the YAML `text`.

Return an empty vector if no line holds `key` or the sequence is empty.
"""
function yamllist(text::AbstractString, key::AbstractString)
    lines = split(text, '\n')
    entries = String[]
    i = yamlkeyline(lines, key)
    isnothing(i) && return entries
    indent = ncodeunits(lines[i]) - ncodeunits(lstrip(lines[i]))
    for line in @view lines[i+1:end]
        content = lstrip(line)
        isempty(content) && continue
        startswith(content, "- ") && ncodeunits(line) - ncodeunits(content) >= indent || break
        push!(entries, unquote(strip(SubString(content, 3))))
    end
    return entries
end

# yaml-cpp writes a string as a plain scalar where YAML allows it, else, e.g. for an empty string or one with a line
# break, as a double-quoted scalar.
function yamlstring(io::IO, value::AbstractString)
    if !isempty(value) && !startswith(value, '-') && all(c -> isletter(c) || isdigit(c) || c in "_/.-", value)
        print(io, value)
        return nothing
    end
    print(io, '"')
    for c in value
        if c == '\n'
            print(io, "\\n")
        elseif c == '"' || c == '\\'
            print(io, '\\', c)
        else
            print(io, c)
        end
    end
    print(io, '"')
    return nothing
end

"""
    writemetadata(io::IO, w::BagWriter, indent::String)

Write the rosbag2 metadata of the bag written by `w` to `io`, with every line indented by `indent`.

Schema version 3 gets the metadata version 5 of Humble. Schema version 4 gets the metadata version 9 of Jazzy.
Version 5 holds the QoS profiles of a topic as a YAML string, version 9 as YAML.
"""
function writemetadata(io::IO, w::BagWriter, indent::String)
    version = w.schema == 3 ? 5 : 9
    empty = w.count == 0
    start = empty ? typemax(Int64) : w.first
    duration = empty ? 0 : w.last - w.first
    file = basename(w.file)
    println(io, indent, "version: ", version)
    println(io, indent, "storage_identifier: sqlite3")
    println(io, indent, "duration:")
    println(io, indent, "  nanoseconds: ", duration)
    println(io, indent, "starting_time:")
    println(io, indent, "  nanoseconds_since_epoch: ", start)
    println(io, indent, "message_count: ", w.count)
    println(io, indent, "topics_with_message_count:")
    isempty(w.topics) && println(io, indent, "  []")
    for (topic, count) in zip(w.topics, w.counts)
        println(io, indent, "  - topic_metadata:")
        print(io, indent, "      name: ")
        yamlstring(io, topic.name)
        print(io, '\n', indent, "      type: ")
        yamlstring(io, topic.type)
        print(io, '\n', indent, "      serialization_format: ")
        yamlstring(io, topic.format)
        if version == 5
            print(io, '\n', indent, "      offered_qos_profiles: ")
            yamlstring(io, topic.qos)
            println(io)
        else
            println(io, '\n', indent, "      offered_qos_profiles:")
            qos = strip(topic.qos)
            if isempty(qos) || qos == "[]"
                println(io, indent, "        []")
            else
                for line in split(qos, '\n')
                    println(io, indent, "        ", line)
                end
            end
            print(io, indent, "      type_description_hash: ")
            yamlstring(io, topic.typehash)
            println(io)
        end
        println(io, indent, "    message_count: ", count)
    end
    println(io, indent, "compression_format: \"\"")
    println(io, indent, "compression_mode: \"\"")
    println(io, indent, "relative_file_paths:")
    println(io, indent, "  - ", file)
    println(io, indent, "files:")
    println(io, indent, "  - path: ", file)
    println(io, indent, "    starting_time:")
    println(io, indent, "      nanoseconds_since_epoch: ", start)
    println(io, indent, "    duration:")
    println(io, indent, "      nanoseconds: ", duration)
    print(io, indent, "    message_count: ", w.count)
    if version == 9
        println(io)
        println(io, indent, "custom_data: ~")
        print(io, indent, "ros_distro: ")
        yamlstring(io, w.distro)
    end
    return nothing
end
