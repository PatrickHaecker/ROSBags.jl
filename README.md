# ROSBags.jl

*Read and write ROS 2 bags in the Julia process*

**Status:** design. Nothing is implemented yet. This README states what the package is going to do and why, so that its implementation can be reviewed against it.

**ROSBags.jl** reads and writes rosbag2 recordings without a ROS node, a DDS participant or a `ros2` subprocess. It reads several bags as one stream in timestamp order. Payloads become the message types of [ROSMessages.jl](https://github.com/PatrickHaecker/ROSMessages.jl). [RCLC.jl](https://github.com/PatrickHaecker/RCLC.jl) uses it to replay recordings into a node in the same process.

## Why

`ros2 bag play` publishes a recording over DDS, which has three consequences for offline processing:

- It plays one bag. A recording split by source, e.g. with one recorder per sensor group, has to be merged into a single file before it can be played.
- Deterministic playback needs one service round trip per message (`play_next`), issued by the consumer. Two consumers in different processes race for that step and miss messages.
- It costs a fixed startup time per bag, measured at 1.5 to 2.5 s, for spawning the player and waiting until it is ready. Its throughput per message, measured at 40 to 52 µs, is not the problem.

Reading the bags in the process removes all three: the merge becomes a property of the reader, the order of the messages becomes what a loop does, and nothing has to start.

## Packages

| Package | Contains |
|---|---|
| ROSMessages.jl | Message types and their C functions, including `serialize!` and `deserialize!` between a message and its CDR bytes |
| **ROSBags.jl** | Reading, merging and writing bags. Depends on ROSMessages.jl only |
| RCLC.jl | Replay of bags into a node, with a virtual clock and timers in recorded time, as a package extension on ROSBags.jl |

ROSBags.jl has no node. Reading topics, timestamps and payload bytes needs only `libsqlite3`. Turning payloads into typed messages additionally needs a sourced ROS installation, whose middleware and type support libraries `deserialize!` calls. Analysis scripts, conversion scripts and replay therefore use the same package.

## Storage formats

The reader is written against a cursor interface that does not depend on the storage format.

- **SQLite** (`.db3`) is implemented first: schema version 3, which Humble writes, and schema version 4, which Jazzy writes. Schema 4 adds the column `topics.type_description_hash` and the table `message_definitions`. Another schema version is rejected with an error naming the version found.
- **MCAP**, the rosbag2 default since Jazzy, is the expected second format. It comes as a package extension, because MCAP chunks are compressed and the codecs are dependencies that the SQLite path does not need.
- Compressed recordings (rosbag2 `compression_mode` `file` or `message`) are rejected with an error naming the compression found.

A recording is either a single bag file or a rosbag2 directory with a `metadata.yaml`, whose `relative_file_paths` lists its files in order. A directory reads like its files given in that order.

## Reading

- **Zero copy.** `sqlite3_column_blob` returns a pointer into SQLite's own buffer, which stays valid until the cursor steps to the next row. The reader hands the payload on as a pointer and a length and does not copy it. A consumer that keeps a payload beyond the current iteration copies it.
- **Deserialization on the row.** A payload is deserialized with `ROSMessages.deserialize!` while its cursor is still on its row, into a message the caller owns and has initialized with `ROSMessages.init!`. The same message is reused for every row, so reading allocates nothing per message. No CDR parser is written here.
- **Format check.** A topic whose `serialization_format` is not `cdr` is rejected with an error naming the topic and the format.
- **Type check.** A message definition that changed since the recording deserializes into wrong values without an error. Where the recording stores a type hash (schema 4), it is compared with the hash of the installed type. A mismatch is rejected with an error naming the topic. This needs a function returning the type hash of a ROSMessages type, through `get_type_hash_func` of its type support, which ROSMessages.jl does not have yet. Schema 3 recordings have no hashes, so nothing is checked for them.
- **Selection.** The query names the topics and the time window the caller asks for, so rows of other topics are never handed to Julia. SQLite still walks past them in timestamp order, so the cost of skipping the rows of large camera or lidar topics is measured on such a recording before the query is optimized, e.g. with one cursor per topic.

Every rejection names its reason: a file that is not a readable SQLite database, an unsupported schema version or compression, no requested topic in any bag, a serialization format that is not CDR, a type hash that does not match. Running out of messages is not an error.

## Several bags

- **One stream.** Several bags read as one stream in timestamp order. Each bag file has a cursor, and the next message is the one with the smallest key among the cursors that have rows left. A recording split by source and a recording split into chunks are both read this way, so no file is merged beforehand.
- **A total order.** Messages are ordered by the key `(timestamp + offset, position, id)`. `position` is the place of the bag file in the call, after directories have been replaced by their files. `id` is the row id, which is the order the recorder wrote the rows in. The same bags in the same order therefore give the same sequence, however the cursors are scheduled.
- **Clock offsets.** An offset between the clocks of two recorders that is known from elsewhere is passed per bag and added at read time. It is never written into timestamps or payloads.
- **No repair.** The merge orders by what the bags record, not by what happened. Bags recorded against clocks that disagree interleave in an order that is monotonic and still wrong. The reader does not try to detect this.

## Time

A rosbag2 row holds two times:

- `messages.timestamp` is the time the recorder received the message, in nanoseconds since the Unix epoch, on the recorder's clock. The reader orders by it and reports it with every message.
- The `header.stamp` inside the payload, where the message type has one, is the time of the source, on the source's clock. It is data and passes through unchanged.

## Writing

ROSBags.jl writes **derived** bags: rosbag2 directories with SQLite bags and a `metadata.yaml`, which `ros2 bag info`, `ros2 bag play` and PlotJuggler accept.

- **Copies.** Rows copied from other bags, to merge or extract recordings, keep their timestamp, their payload byte for byte and the type hash and message definition of their topic. Header stamps are not rewritten. A recording therefore reads as the same stream from its original bags and from a derived bag holding all of their rows.
- **New messages.** A message written by the caller, e.g. the output of a replay, is passed as CDR bytes from `ROSMessages.serialize!` with its topic, type and timestamp. Row ids follow the order of the calls.
- **Causes.** The caller may attach a cause to a written row, as a text label and an integer, stored in an extra table `causes(message_id, source, source_id)`. RCLC.jl uses the input bag file and its row id, or the name of a timer and the number of its deadline. Tools that read only the rosbag2 tables are not affected by the extra table. Every output row can be joined exactly with the input that caused it.
- **Schema version.** A derived bag has the schema version of its input bags. With inputs of different versions it has the lowest one, so that no topic claims a type hash it does not have.
- **Not written:** live topics, which stay the job of `ros2 bag record`, MCAP and compression.

## Dependencies and trimming

- **`ccall`s into `libsqlite3`**, which every ROS 2 installation already has, and not [SQLite.jl](https://github.com/JuliaDatabases/SQLite.jl), which brings 27 packages, among them the `Tables` ecosystem, and a second copy of libsqlite3 in `SQLite_jll`. RCLC.jl takes ROSBags.jl as a weak dependency. RCLC.jl is in the closure of every node built on it, so the dependency list stays short. SQLite.jl would also copy each payload into a `Vector{UInt8}`. Systems without the development package have only `libsqlite3.so.0`, so the library is loaded by that name.
- **Trimmable.** Reading and writing use `ccall`s and static dispatch only: no `eval` and no types created at run time. A caller that wants typed messages passes the topics with their message types, so the type of each row is known at compile time. A program reading bags builds with `juliac --trim`.
- **[FileIO.jl](https://github.com/JuliaIO/FileIO.jl)** is an optional weak dependency, for loading a single bag file interactively with `load`. It is not used by anything else, because `FileIO` loads the implementing package at run time through `Base.require` and calls it through `invokelatest`, which a trimmed program cannot contain. It also detects bags only by their extension, because every SQLite file starts with the same bytes. It has no notion of a rosbag2 directory. Its `load` reads the whole file into memory, while the reader streams it. Registering the format needs a pull request to FileIO.jl's registry.

## Interface

The names and signatures are a proposal, to be settled during the implementation.

```julia
using ROSBags, ROSMessages
@importrosmsg sensor_msgs/NavSatFix

recording = Bag("recording")                 # a rosbag2 directory or a single .db3 file
topics(recording)                            # name, type, serialization format and type hash per topic

# Raw: payloads as pointer and length, valid until the next iteration.
for m in messages(Bag("gnss"), Bag("main"); topics = ["/fix", "/imu"], offsets = (0, 250_000))
    m.topic, m.timestamp, m.position, m.id, m.data, m.size
end

# Typed: deserialized into a message the caller owns.
fix = NavSatFix()
ROSMessages.init!(fix)
for m in messages(recording; topics = ["/fix"])
    ROSMessages.deserialize!(fix, m.data, m.size)
end
ROSMessages.fini!(fix)

# Writing a derived bag.
BagWriter("merged", recording) do out
    for m in messages(recording)
        copy!(out, m)
    end
end
```

## Tests

- Rows come in the order of the key above, including ties between bags and within a bag.
- A recording split across bags reads as the same sequence of `(topic, timestamp, payload)` as a derived bag merged from it.
- Reading the same bags twice gives the same sequence, also from several threads reading independent recordings.
- Writing and reading back gives the same bytes, timestamps, type hashes and causes. `ros2 bag info` accepts a derived bag where ROS is installed.
- Reading allocates nothing per message, both raw and typed.
- Every rejection above has a test that checks its reason.
- A script reading a bag builds with `juliac --trim=safe`.

The tests write their own small bags. Typed reading and the comparisons with `ros2` are skipped where ROS is not installed, so CI without ROS still tests the SQLite path.

## Related Packages

[RobotOSData.jl](https://github.com/damiendr/RobotOSData.jl) reads ROS 1 bags, which have a different format.
