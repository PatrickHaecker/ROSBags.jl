"""
    BagError(message)

Create the exception thrown for a bag that cannot be read as requested, with a `message` naming the reason.
"""
struct BagError <: Exception
    message::String
end
Base.showerror(io::IO, e::BagError) = print(io, "BagError: ", e.message)

"""
    Topic

The metadata of a topic in a bag file: `name`, `type`, serialization `format`, `typehash` and `qos`.

`type` is the ROS name of the message type, e.g. `"sensor_msgs/msg/NavSatFix"`. `typehash` is the hash of the type
description, e.g. `"RIHS01_…"`, which bags with schema version 4 store, or `""`. `qos` is the YAML text of the QoS
profiles offered by the publishers during the recording.
"""
struct Topic
    name::String
    type::String
    format::String
    typehash::String
    qos::String
end

# A row of the table `message_definitions` of schema version 4.
struct Definition
    type::String
    encoding::String
    text::String
    typehash::String
end

# A bag file with the content of its small tables. `topics` holds the topics with their ids.
struct BagFile
    path::String
    schema::Int
    distro::String
    topics::Vector{Pair{Int64, Topic}}
    definitions::Vector{Definition}
end

"""
    Bag(path::AbstractString)

Describe the recording at `path`, which is either a single SQLite bag file or a rosbag2 directory with a `metadata.yaml`.

The files of a directory are those listed in `relative_file_paths` of its `metadata.yaml`, in that order. Each file is
opened once to read its schema version and topics. `Bag` keeps no file open.

Throw a [`BagError`](@ref ROSBags.BagError) naming the reason if `path` does not exist, a directory has no
`metadata.yaml`, the storage is not SQLite, the recording is compressed, a file is not a readable SQLite database, or a
file has a schema version other than 3 (Humble) or 4 (Jazzy).
"""
struct Bag
    path::String
    files::Vector{BagFile}
    function Bag(path::AbstractString)
        root = abspath(path)
        if isdir(root)
            metadata = joinpath(root, "metadata.yaml")
            isfile(metadata) || throw(BagError("The directory $root has no metadata.yaml, so it is no rosbag2 recording."))
            text = read(metadata, String)
            storage = something(yamlvalue(text, "storage_identifier"), "")
            storage == "sqlite3" || throw(BagError("The recording $root is stored as \"$storage\", but only SQLite (sqlite3) is supported."))
            checkcompression(root, text)
            names = yamllist(text, "relative_file_paths")
            isempty(names) && throw(BagError("The metadata.yaml of $root lists no files."))
            # rosbag2 before Humble wrote the paths relative to the parent directory.
            files = [isfile(joinpath(root, name)) || !isfile(joinpath(dirname(root), name)) ? joinpath(root, name) : joinpath(dirname(root), name) for name in names]
        elseif isfile(root)
            files = [root]
        else
            throw(BagError("No bag exists at $root."))
        end
        return new(root, map(readfile, files))
    end
end
Base.show(io::IO, bag::Bag) = print(io, "Bag(", repr(bag.path), ")")

function checkcompression(path::String, metadata::AbstractString)
    mode = something(yamlvalue(metadata, "compression_mode"), "")
    format = something(yamlvalue(metadata, "compression_format"), "")
    isempty(mode) && isempty(format) ||
        throw(BagError("The recording $path is compressed with compression mode \"$mode\" and format \"$format\", but compression is not supported."))
    return nothing
end

"""
    readfile(path::String)::BagFile

Return the bag file at `path` with its schema version, topics and message definitions.
"""
function readfile(path::String)
    isfile(path) || throw(BagError("The bag file $path does not exist."))
    db = C_NULL
    try
        tables = String[]
        try
            db = sqlite_open(path, SQLITE_OPEN_READONLY)
            query(stmt -> push!(tables, column_text(stmt, 0)), db, "SELECT name FROM sqlite_master WHERE type = 'table'")
        catch e
            e isa SQLiteError || rethrow()
            throw(BagError("The file $path is not a readable SQLite database: $(e.message)."))
        end
        "messages" in tables && "topics" in tables || throw(BagError("The SQLite database $path is no rosbag2 bag, as it has no tables messages and topics."))
        # rosbag2 added the table `schema` with schema version 2.
        schema = Ref(1)
        distro = Ref("")
        "schema" in tables && query(db, "SELECT schema_version, ros_distro FROM schema ORDER BY schema_version DESC LIMIT 1") do stmt
            schema[] = Int(column_int(stmt, 0))
            distro[] = column_text(stmt, 1)
        end
        schema[] == 3 || schema[] == 4 || throw(BagError("The bag file $path has the schema version $(schema[]), but only 3 (Humble) and 4 (Jazzy) are supported."))
        "metadata" in tables && query(db, "SELECT metadata FROM metadata ORDER BY id DESC LIMIT 1") do stmt
            checkcompression(path, column_text(stmt, 0))
        end
        topics = Pair{Int64, Topic}[]
        hash = schema[] == 4 ? "type_description_hash" : "''"
        query(db, "SELECT id, name, type, serialization_format, $hash, offered_qos_profiles FROM topics ORDER BY id") do stmt
            topic = Topic(column_text(stmt, 1), column_text(stmt, 2), column_text(stmt, 3), column_text(stmt, 4), column_text(stmt, 5))
            push!(topics, column_int(stmt, 0) => topic)
        end
        definitions = Definition[]
        schema[] == 4 && query(db, "SELECT topic_type, encoding, encoded_message_definition, type_description_hash FROM message_definitions ORDER BY id") do stmt
            push!(definitions, Definition(column_text(stmt, 0), column_text(stmt, 1), column_text(stmt, 2), column_text(stmt, 3)))
        end
        return BagFile(path, schema[], distro[], topics, definitions)
    finally
        sqlite_close(db)
    end
end

"""
    topics(bag::Bag)::Vector{Topic}

Return the metadata of the topics in `bag`, each name once, in the order of the files and of the topic ids in each file.

A topic in several files of a directory has the metadata of its first file.
"""
function topics(bag::Bag)
    result = Topic[]
    for file in bag.files, (_, topic) in file.topics
        any(t -> t.name == topic.name, result) || push!(result, topic)
    end
    return result
end

"""
    causes(bag::Bag)::Vector{@NamedTuple{position::Int, id::Int64, source::String, source_id::Int64}}

Return the causes of the messages in `bag`, which [`BagWriter`](@ref) stores in the table `causes`.

`position` is the place of the file in `bag` and `id` the row id of the message in that file, as in a
[`Message`](@ref ROSBags.Message) read from `bag` alone. `source` and `source_id` are the cause passed to
[`write!`](@ref). The causes are ordered by `position` and `id`. A bag file without a table `causes` contributes none.
"""
function causes(bag::Bag)
    result = @NamedTuple{position::Int, id::Int64, source::String, source_id::Int64}[]
    for (position, file) in pairs(bag.files)
        db = sqlite_open(file.path, SQLITE_OPEN_READONLY)
        try
            exists = Ref(false)
            query(_ -> exists[] = true, db, "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'causes'")
            exists[] && query(db, "SELECT message_id, source, source_id FROM causes ORDER BY message_id") do stmt
                push!(result, (; position, id = column_int(stmt, 0), source = column_text(stmt, 1), source_id = column_int(stmt, 2)))
            end
        finally
            sqlite_close(db)
        end
    end
    return result
end
