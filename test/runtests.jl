using ROSBags
using ROSBags: BagError, Message, Messages
using ROSMessages
using Aqua
using FileIO
using Test

@testset "Aqua.jl" begin
    Aqua.test_all(ROSBags)
end

# Typed reading calls the C libraries of the ROS middleware and of the installed messages.
const HAVE_ROS = all(l -> !isnothing(Base.Libc.Libdl.dlopen(l; throw_error = false)),
    ("librcutils", "librmw_implementation", "libstd_msgs__rosidl_typesupport_c", "libgeometry_msgs__rosidl_typesupport_c"))
HAVE_ROS && @eval @importrosmsg mutable std_msgs/String as Str
HAVE_ROS && @eval @importrosmsg mutable geometry_msgs/Vector3 as Vec3

# The CDR bytes of a `std_msgs/msg/String`.
cdr(text::String) = UInt8[0x00, 0x01, 0x00, 0x00, reinterpret(UInt8, [UInt32(ncodeunits(text) + 1)])..., codeunits(text)..., 0x00]
payload(m::Message) = copy(unsafe_wrap(Array, m.data, m.size))
rows(it) = [(m.topic, m.timestamp, m.position, m.id, payload(m)) for m in it]
streams(it) = [(m.topic, m.timestamp, payload(m)) for m in it]
dbfile(dir::String) = joinpath(dir, basename(dir) * "_0.db3")

# Write a bag of `std_msgs/msg/String` messages with the payloads `text`, given as tuples `(topic, timestamp, text)`.
function writebag(path::String, messages; schema = 4)
    BagWriter(path; schema) do out
        for (topic, timestamp, text) in messages
            write!(out, topic, "std_msgs/msg/String", timestamp, cdr(text))
        end
    end
    return Bag(path)
end

# Change a bag file with SQL to build a bag the writer does not write.
function sql(path::String, statements::String)
    db = ROSBags.sqlite_open(path, ROSBags.SQLITE_OPEN_READWRITE)
    try
        ROSBags.execute(db, statements)
    finally
        ROSBags.sqlite_close(db)
    end
end

# The expected order of messages, from the rows written to each bag, whose ids follow the order of the writes.
function expected(bags, offsets; start = typemin(Int64), stop = typemax(Int64))
    result = []
    for (position, (written, offset)) in enumerate(zip(bags, offsets)), (id, (topic, timestamp, text)) in enumerate(written)
        start <= timestamp + offset < stop && push!(result, (topic, timestamp + offset, position, id, cdr(text)))
    end
    return sort!(result; by = r -> (r[2], r[3], r[4]))
end

consume(it::Messages) = (s = 0; for m in it; s += m.size + m.timestamp + m.index; end; s)

# Return the bytes allocated by iterating `it` after the first message, as the start opens the bag files.
function allocations(f, it::Messages)
    next = iterate(it)
    s = 0
    bytes = @allocated while !isnothing(next)
        m, state = next
        s += f(m)
        next = iterate(it, state)
    end
    return bytes
end

# Return the message of the `BagError` thrown by `f()`, or "" if `f()` throws none.
reason(f) = try
    f()
    ""
catch e
    e isa BagError || rethrow()
    e.message
end

const ROWS_A = [("/a", 20, "a1"), ("/b", 10, "b1"), ("/a", 10, "a2"), ("/b", 30, "b2"), ("/a", 10, "a3")]
const ROWS_B = [("/c", 10, "c1"), ("/a", 20, "a4"), ("/c", 5, "c2")]

mktempdir() do dir
    a = writebag(joinpath(dir, "a"), ROWS_A)
    b = writebag(joinpath(dir, "b"), ROWS_B)

    @testset "Order of the key (timestamp + offset, position, id)" begin
        @test rows(messages(a, b)) == expected((ROWS_A, ROWS_B), (0, 0))
        @test rows(messages(b, a)) == expected((ROWS_B, ROWS_A), (0, 0))
        @test rows(messages(a, b; offsets = (0, 10))) == expected((ROWS_A, ROWS_B), (0, 10))
        @test rows(messages(a, b; offsets = [-10, 0])) == expected((ROWS_A, ROWS_B), (-10, 0))
        @test rows(messages(a)) == expected((ROWS_A,), (0,))
        # The index of a message is the place of its topic among the selected topics.
        it = messages(a, b; topics = ["/c", "/a"])
        @test ROSBags.topics(it) == ["/c", "/a"]
        @test [(m.topic, m.index) for m in it] == [("/c", 1), ("/a", 2), ("/a", 2), ("/c", 1), ("/a", 2), ("/a", 2)]
        @test rows(it) == filter(r -> r[1] != "/b", expected((ROWS_A, ROWS_B), (0, 0)))
        @test ROSBags.topics(messages(b, a)) == ["/c", "/a", "/b"]
        @test [t.name for t in topics(a)] == ["/a", "/b"]
        @test all(t -> t.type == "std_msgs/msg/String" && t.format == "cdr", topics(a))
    end

    @testset "Time window" begin
        @test rows(messages(a, b; start = 10, stop = 20)) == expected((ROWS_A, ROWS_B), (0, 0); start = 10, stop = 20)
        @test rows(messages(a, b; offsets = (3, -3), start = 7, stop = 24)) == expected((ROWS_A, ROWS_B), (3, -3); start = 7, stop = 24)
        @test isempty(rows(messages(a, b; start = 31)))
    end

    @testset "A directory reads like its files" begin
        recording = joinpath(dir, "recording")
        mkpath(recording)
        cp(dbfile(b.path), joinpath(recording, "recording_0.db3"))
        cp(dbfile(a.path), joinpath(recording, "recording_1.db3"))
        write(joinpath(recording, "metadata.yaml"), """
            rosbag2_bagfile_information:
              version: 5
              storage_identifier: sqlite3
              compression_format: ""
              compression_mode: ""
              relative_file_paths:
                - recording_1.db3
                - recording_0.db3
              files:
                - path: recording_1.db3
            """)
        directory = Bag(recording)
        @test length(directory.files) == 2
        @test rows(messages(directory)) == expected((ROWS_A, ROWS_B), (0, 0))
        @test rows(messages(directory, b; offsets = (0, 1))) == expected((ROWS_A, ROWS_B, ROWS_B), (0, 0, 1))
        @test [t.name for t in topics(directory)] == ["/a", "/b", "/c"]
    end

    @testset "A split recording reads like a bag merged from it" begin
        merged = BagWriter(joinpath(dir, "merged"), a, b) do out
            for m in messages(a, b)
                write!(out, m)
            end
            out.path
        end
        @test streams(messages(Bag(merged))) == streams(messages(a, b))
        # Offsets are not written into the timestamps of copies.
        shifted = BagWriter(joinpath(dir, "shifted"), a, b) do out
            foreach(m -> write!(out, m), messages(a, b; offsets = (0, 1000)))
            out.path
        end
        @test streams(messages(Bag(shifted))) == streams(messages(a, b))
        # A bag merged from bags with schema versions 3 and 4 has version 3 and no type hashes.
        humble = writebag(joinpath(dir, "humble"), ROWS_B; schema = 3)
        sql(dbfile(a.path), "UPDATE topics SET type_description_hash = 'RIHS01_$("1"^64)' WHERE name = '/a'")
        a = Bag(a.path)
        mixed = BagWriter(joinpath(dir, "mixed"), a, humble) do out
            foreach(m -> write!(out, m), messages(a, humble))
            out.path
        end
        @test only(Bag(mixed).files).schema == 3
        @test all(t -> isempty(t.typehash), topics(Bag(mixed)))
        @test streams(messages(Bag(mixed))) == streams(messages(a, humble))
        sql(dbfile(a.path), "UPDATE topics SET type_description_hash = ''")
        a = Bag(a.path)
    end

    @testset "Reading twice and from several threads" begin
        it = messages(a, b)
        @test rows(it) == rows(it)
        # The connection of a bag file is closed when its rows run out.
        @test all(c -> c.db == C_NULL, it.cursors)
        recordings = [writebag(joinpath(dir, "thread$i"), [("/t$(k % 3)", (k * 7919) % 500, "$i-$k") for k in 1:300]) for i in 1:4]
        sequential = [rows(messages(r)) for r in recordings]
        @test all(s -> issorted(s; by = r -> (r[2], r[4])), sequential)
        tasks = [Threads.@spawn rows(messages(r)) for r in recordings for _ in 1:2]
        @test fetch.(tasks) == repeat(sequential; inner = 2)
    end

    @testset "Writing and reading back" begin
        # A type hash and a message definition in an input, which the writer copies.
        hash = "RIHS01_$("2"^64)"
        sql(dbfile(b.path), """
            UPDATE topics SET type_description_hash = '$hash';
            UPDATE message_definitions SET encoding = 'ros2msg', encoded_message_definition = 'string data', type_description_hash = '$hash';
            """)
        b = Bag(b.path)
        path = joinpath(dir, "written")
        ids = BagWriter(path, b) do out
            ids = Int64[]
            for m in messages(b)
                push!(ids, write!(out, m; cause = ("b", m.id)))
            end
            push!(ids, write!(out, "/new", "std_msgs/msg/String", 3, cdr("new"); cause = ("timer", 1)))
            push!(ids, write!(out, "/empty", "std_msgs/msg/Empty", 4, UInt8[]))
            push!(ids, write!(out, "/new", "std_msgs/msg/String", 6, cdr("newer"); cause = ("timer", 2)))
            ids
        end
        @test ids == 1:6
        written = Bag(path)
        @test rows(messages(written)) == [
            ("/new", 3, 1, 4, cdr("new")), ("/empty", 4, 1, 5, UInt8[]), ("/c", 5, 1, 1, cdr("c2")),
            ("/new", 6, 1, 6, cdr("newer")), ("/c", 10, 1, 2, cdr("c1")), ("/a", 20, 1, 3, cdr("a4"))]
        @test causes(written) == [(; position = 1, id = Int64(i), source, source_id = Int64(j))
            for (i, source, j) in ((1, "b", 3), (2, "b", 1), (3, "b", 2), (4, "timer", 1), (6, "timer", 2))]
        @test isempty(causes(b))
        @test [(t.name, t.typehash) for t in topics(written)] == [("/c", hash), ("/a", hash), ("/new", hash), ("/empty", "")]
        file = only(written.files)
        @test file.schema == 4 && file.distro == "jazzy"
        @test [(d.type, d.encoding, d.text, d.typehash) for d in file.definitions] ==
            [("std_msgs/msg/String", "ros2msg", "string data", hash), ("std_msgs/msg/Empty", "unknown", "", "")]
        sql(dbfile(b.path), "UPDATE topics SET type_description_hash = ''; UPDATE message_definitions SET encoding = 'unknown', encoded_message_definition = '', type_description_hash = ''")
        b = Bag(b.path)
    end

    @testset "Metadata" begin
        path = joinpath(dir, "metadata")
        writebag(path, [("/a", 5, "x"), ("/b", 8, "y"), ("/a", 6, "z")])
        @test read(joinpath(path, "metadata.yaml"), String) == """
            rosbag2_bagfile_information:
              version: 9
              storage_identifier: sqlite3
              duration:
                nanoseconds: 3
              starting_time:
                nanoseconds_since_epoch: 5
              message_count: 3
              topics_with_message_count:
                - topic_metadata:
                    name: /a
                    type: std_msgs/msg/String
                    serialization_format: cdr
                    offered_qos_profiles:
                      []
                    type_description_hash: ""
                  message_count: 2
                - topic_metadata:
                    name: /b
                    type: std_msgs/msg/String
                    serialization_format: cdr
                    offered_qos_profiles:
                      []
                    type_description_hash: ""
                  message_count: 1
              compression_format: ""
              compression_mode: ""
              relative_file_paths:
                - metadata_0.db3
              files:
                - path: metadata_0.db3
                  starting_time:
                    nanoseconds_since_epoch: 5
                  duration:
                    nanoseconds: 3
                  message_count: 3
              custom_data: ~
              ros_distro: jazzy"""
        humble = joinpath(dir, "humble_metadata")
        BagWriter(humble; schema = 3) do out
            write!(out, "/a", "std_msgs/msg/String", 5, cdr("x"))
        end
        @test read(joinpath(humble, "metadata.yaml"), String) == """
            rosbag2_bagfile_information:
              version: 5
              storage_identifier: sqlite3
              duration:
                nanoseconds: 0
              starting_time:
                nanoseconds_since_epoch: 5
              message_count: 1
              topics_with_message_count:
                - topic_metadata:
                    name: /a
                    type: std_msgs/msg/String
                    serialization_format: cdr
                    offered_qos_profiles: "[]"
                  message_count: 1
              compression_format: ""
              compression_mode: ""
              relative_file_paths:
                - humble_metadata_0.db3
              files:
                - path: humble_metadata_0.db3
                  starting_time:
                    nanoseconds_since_epoch: 5
                  duration:
                    nanoseconds: 0
                  message_count: 1"""
        @test only(Bag(humble).files).distro == "humble"
        qos = "- history: 3\n  depth: 0\n  avoid_ros_namespace_conventions: false"
        @test sprint(ROSBags.yamlstring, qos) == "\"- history: 3\\n  depth: 0\\n  avoid_ros_namespace_conventions: false\""
        empty = joinpath(dir, "empty")
        BagWriter(Returns(nothing), empty)
        text = read(joinpath(empty, "metadata.yaml"), String)
        @test occursin("message_count: 0\n  topics_with_message_count:\n    []\n", text)
        @test occursin("nanoseconds_since_epoch: 9223372036854775807", text)
        @test isempty(rows(messages(Bag(empty))))
    end

    @testset "Reading allocates nothing per message" begin
        big = writebag(joinpath(dir, "big"), [(isodd(k) ? "/x" : "/y", k, "message $k") for k in 1:2000])
        it = messages(big, a, b; topics = ["/x", "/a"], offsets = (0, 1, 2))
        @test consume(it) > 0
        @test allocations(m -> m.size + m.timestamp + m.index, it) == 0
        # Restarting an open iterator reuses its connections.
        first_size(it) = (next = iterate(it); isnothing(next) ? 0 : first(next).size)
        first_size(it)
        @test @allocated(first_size(it)) == 0
    end

    @testset "Rejections name their reason" begin
        text = joinpath(dir, "text.db3")
        write(text, "This is a text file and no SQLite database.\n"^20)
        @test_throws BagError Bag(text)
        @test occursin("not a readable SQLite database", reason(() -> Bag(text)))
        @test occursin("No bag exists", reason(() -> Bag(joinpath(dir, "missing"))))
        other = joinpath(dir, "other.db3")
        db = ROSBags.sqlite_open(other, ROSBags.SQLITE_OPEN_READWRITE | ROSBags.SQLITE_OPEN_CREATE)
        ROSBags.execute(db, "CREATE TABLE things(id INTEGER PRIMARY KEY)")
        ROSBags.sqlite_close(db)
        @test occursin("no rosbag2 bag", reason(() -> Bag(other)))

        newer = writebag(joinpath(dir, "newer"), ROWS_A)
        sql(dbfile(newer.path), "UPDATE schema SET schema_version = 5")
        @test occursin("schema version 5", reason(() -> Bag(newer.path)))
        sql(dbfile(newer.path), "DROP TABLE schema")
        @test occursin("schema version 1", reason(() -> Bag(newer.path)))

        compressed = writebag(joinpath(dir, "compressed"), ROWS_A)
        sql(dbfile(compressed.path), "UPDATE metadata SET metadata = replace(metadata, 'compression_mode: \"\"', 'compression_mode: message')")
        @test occursin("compression mode \"message\"", reason(() -> Bag(dbfile(compressed.path))))
        metadata = joinpath(compressed.path, "metadata.yaml")
        write(metadata, replace(read(metadata, String), "compression_format: \"\"" => "compression_format: zstd"))
        @test occursin("format \"zstd\"", reason(() -> Bag(compressed.path)))
        write(metadata, replace(read(metadata, String), "storage_identifier: sqlite3" => "storage_identifier: mcap"))
        @test occursin("\"mcap\"", reason(() -> Bag(compressed.path)))
        rm(metadata)
        @test occursin("no metadata.yaml", reason(() -> Bag(compressed.path)))

        @test occursin("/x, /y", reason(() -> messages(a, b; topics = ["/x", "/y"])))
        json = writebag(joinpath(dir, "json"), ROWS_A)
        sql(dbfile(json.path), "UPDATE topics SET serialization_format = 'json' WHERE name = '/b'")
        json = Bag(json.path)
        @test occursin("/b", reason(() -> messages(json; topics = ["/b"]))) && occursin("json", reason(() -> messages(json)))
        @test rows(messages(json; topics = ["/a"])) == filter(r -> r[1] == "/a", expected((ROWS_A,), (0,)))

        @test_throws ArgumentError messages(a, b; offsets = (0,))
        @test_throws ArgumentError messages(a; topics = ["/a", "/a"])
        it = messages(a)
        close(it)
        @test_throws InvalidStateException iterate(it)

        @test_throws ArgumentError BagWriter(a.path)
        @test_throws ArgumentError BagWriter(joinpath(dir, "w1"), a, writebag(joinpath(dir, "h"), ROWS_B; schema = 3); schema = 4)
        @test_throws ArgumentError BagWriter(joinpath(dir, "w2"); schema = 2)
        BagWriter(joinpath(dir, "w3"), a) do out
            @test_throws ArgumentError write!(out, "/a", "std_msgs/msg/Header", 1, UInt8[])
            write!(out, "/n", "std_msgs/msg/String", 1, cdr("n"))
            @test_throws ArgumentError write!(out, "/n", "std_msgs/msg/Header", 1, UInt8[])
            # A message of a topic that is not in the inputs of the writer has no metadata to copy.
            @test_throws ArgumentError foreach(m -> write!(out, m), messages(b))
        end
        conflict = writebag(joinpath(dir, "conflict"), [("/a", 1, "x")])
        sql(dbfile(conflict.path), "UPDATE topics SET type = 'std_msgs/msg/Header'")
        conflict = Bag(conflict.path)
        BagWriter(joinpath(dir, "w4"), a, conflict) do out
            @test_throws ArgumentError foreach(m -> write!(out, m), messages(a))
        end
        out = BagWriter(joinpath(dir, "w5"))
        close(out)
        @test_throws InvalidStateException write!(out, "/a", "std_msgs/msg/String", 1, UInt8[])
    end

    @testset "FileIO" begin
        loaded = load(dbfile(a.path))
        @test loaded == [(; topic, timestamp, id, data) for (topic, timestamp, _, id, data) in rows(messages(a))]
        @test all(r -> r.topic == "/b", load(dbfile(a.path); topics = ["/b"]))
    end

    @testset "Typed reading" begin
        if !HAVE_ROS
            @test_skip "no installed ROS middleware and messages"
        else
            texts = ["first", "a longer second message", ""]
            s = ROSMessages.SerializedMessage()
            path = joinpath(dir, "typed")
            BagWriter(path) do out
                for (i, text) in enumerate(texts)
                    GC.@preserve text ROSMessages.serialize!(s, Str(ROSString(text)))
                    write!(out, "/chatter", Str, i, s; cause = ("text", i))
                end
            end
            ROSMessages.fini!(s)
            typed = Bag(path)
            @test only(topics(typed)).typehash == something(ROSMessages.typehash(Str), "")
            x = Str()
            ROSMessages.init!(x)
            it = messages(typed; topics = (TypedTopic("/chatter", Str),))
            @test [unsafe_string(ROSMessages.deserialize!(x, m).data) for m in it] == texts
            @test allocations(m -> ROSMessages.deserialize!(x, m).data.size, it) == 0
            ROSMessages.fini!(x)

            # A recorded type of another name or another hash is rejected.
            header = writebag(joinpath(dir, "header"), [("/a", 1, "x")])
            sql(dbfile(header.path), "UPDATE topics SET type = 'std_msgs/msg/Header'")
            @test occursin("/a", reason(() -> messages(Bag(header.path); topics = (TypedTopic("/a", Str),))))
            if !isnothing(ROSMessages.typehash(Str))
                sql(dbfile(path), "UPDATE topics SET type_description_hash = 'RIHS01_$("0"^64)'")
                text = reason(() -> messages(Bag(path); topics = (TypedTopic("/chatter", Str),)))
                @test occursin("/chatter", text) && occursin("type hash", text)
                # A bag without type hashes is not checked.
                sql(dbfile(path), "UPDATE topics SET type_description_hash = ''")
                @test length(collect(messages(Bag(path); topics = (TypedTopic("/chatter", Str),)))) == 3
            end
        end
    end

    @testset "Signals" begin
        if !HAVE_ROS
            @test_skip "no installed ROS middleware and messages"
        else
            s = ROSMessages.SerializedMessage()
            BagWriter(joinpath(dir, "vectors")) do out
                for i in 1:3
                    ROSMessages.serialize!(s, Vec3(; x = i, y = 2i, z = 3i))
                    write!(out, "/v", Vec3, 100i, s)
                end
            end
            ROSMessages.fini!(s)
            vectors, topic = Bag(joinpath(dir, "vectors")), TypedTopic("/v", Vec3)
            t, x, y = signals(m -> (; x = m.x, y = m.y), vectors; topic)
            @test t == [100, 200, 300] && x == [1.0, 2.0, 3.0] && y == [2.0, 4.0, 6.0]
            copies = signals(vectors; topic)
            @test keys(copies) == (:time, :value) && [v.z for v in copies.value] == [3.0, 6.0, 9.0]
            # The window applies to the time with the offset.
            @test signals(m -> m.x, [vectors]; topic, offsets = (5,), start = 150) == (; time = [205, 305], value = [2.0, 3.0])
            @test signals(m -> m.x, vectors; topic, stop = 0) == (; time = Int64[], value = Float64[])
            @test_throws ArgumentError signals(m -> (; time = m.x), vectors; topic)

            # A message with a string is only read through a function that copies what it needs.
            chatter = (Bag(joinpath(dir, "typed")), TypedTopic("/chatter", Str))
            @test signals(m -> unsafe_string(m.data), chatter[1]; topic = chatter[2]).value == ["first", "a longer second message", ""]
            @test_throws ArgumentError signals(chatter[1]; topic = chatter[2])
        end
    end

    @testset "ros2 bag info" begin
        if isnothing(Sys.which("ros2"))
            @test_skip "no ros2 command"
        else
            for schema in (3, 4)
                path = joinpath(dir, "info$schema")
                input = writebag(joinpath(dir, "input$schema"), ROWS_A; schema)
                BagWriter(path, input) do out
                    foreach(m -> write!(out, m; cause = ("input", m.id)), messages(input))
                end
                output = IOBuffer()
                @test success(pipeline(`ros2 bag info $path`; stdout = output, stderr = output))
                info = String(take!(output))
                @test occursin(r"Messages:\s+5", info)
                @test occursin(r"Topic: /a \| Type: std_msgs/msg/String \| Count: 3", info)
                @test occursin(r"Topic: /b \| Type: std_msgs/msg/String \| Count: 2", info)
            end
        end
    end
end
