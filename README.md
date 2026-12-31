# ROSBags.jl

*Read and write ROS 2 bags in the Julia process*

**ROSBags.jl** reads and writes rosbag2 recordings without a ROS node, a DDS participant or a `ros2` subprocess. It reads several bags as one stream in timestamp order. Payloads become the message types of [ROSMessages.jl](https://github.com/PatrickHaecker/ROSMessages.jl). [RCLC.jl](https://github.com/PatrickHaecker/RCLC.jl) uses it to replay recordings into a node in the same process.

```julia
using ROSBags, ROSMessages
@importrosmsg sensor_msgs/NavSatFix

gnss, main = Bag("recording/gnss"), Bag("recording/main")   # rosbag2 directories or single .db3 files
topics(gnss)                                                 # name, type, serialization format and type hash per topic

# Raw: payloads as pointer and size, valid until the next iteration.
for m in messages(gnss, main; topics = ["/fix", "/imu"], offsets = (0, 250_000))
    m.topic, m.index, m.timestamp, m.position, m.id, m.data, m.size
end

# Typed: deserialized into a message the caller owns.
fix = NavSatFix()
ROSMessages.init!(fix)
for m in messages(gnss; topics = (TypedTopic("/fix", NavSatFix),))
    ROSMessages.deserialize!(fix, m)
end
ROSMessages.fini!(fix)

# Signals for analysis: receive times and values as columns, which `DataFrame` accepts.
time, latitude, longitude = signals(m -> (; latitude = m.latitude, longitude = m.longitude), gnss, main;
    topic = TypedTopic("/fix", NavSatFix))

# Writing a derived bag.
BagWriter("merged", gnss, main) do out
    for m in messages(gnss, main)
        write!(out, m)
    end
end
```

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

- **SQLite** (`.db3`): schema version 3, which Humble writes, and schema version 4, which Jazzy writes. Schema 4 adds the column `topics.type_description_hash` and the table `message_definitions`. Another schema version is rejected with an error naming the version found.
- **MCAP**, the rosbag2 default since Jazzy, is not supported yet. It is planned as a package extension, because MCAP chunks are compressed and the codecs are dependencies that the SQLite path does not need. A recording whose `metadata.yaml` names another storage than `sqlite3` is rejected with an error naming the storage.
- Compressed recordings (rosbag2 `compression_mode` `file` or `message`) are rejected with an error naming the compression found, both from the `metadata.yaml` of a directory and from the table `metadata` of a bag file.

A recording is either a single bag file or a rosbag2 directory with a `metadata.yaml`, whose `relative_file_paths` lists its files in order. A directory reads like its files given in that order.

## Reading

`Bag(path)` reads the schema version, topics and message definitions of each bag file of a recording. It keeps no file open. `topics(bag)` returns a `ROSBags.Topic` per topic name with the fields `name`, `type`, `format` (the serialization format), `typehash` (`""` without a hash) and `qos` (the offered QoS profiles as YAML text).

`messages(bags...; topics, offsets, start, stop)` returns an iterator over the messages of the bags in one stream. Each message is a `ROSBags.Message`:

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

- **Zero copy.** `sqlite3_column_blob` returns a pointer into SQLite's own buffer, which stays valid until the cursor steps to the next row. The reader hands the payload on as a pointer and a size and does not copy it. A consumer that keeps a payload beyond the current iteration copies it, e.g. with `copy(unsafe_wrap(Array, m.data, m.size))`.
- **No allocation.** The iteration is type stable and allocates nothing per message. A consumer like RCLC.jl dispatches each message to its handler by `m.index`, the place of its topic in the topics passed.
- **Deserialization on the row.** A payload is deserialized with `ROSMessages.deserialize!(x, m)` while its cursor is still on its row, into a message `x` the caller owns and has initialized with `ROSMessages.init!`. The same message is reused for every row, so reading allocates nothing per message. No CDR parser is written here.
- **Format check.** A selected topic whose `serialization_format` is not `cdr` is rejected with an error naming the topic and the format.
- **Type check.** A message definition that changed since the recording deserializes into wrong values without an error. A topic selected as `TypedTopic(name, T)` is therefore checked against `T`: its recorded type name has to be `ROSMessages.rosname(T)`, e.g. `sensor_msgs/msg/NavSatFix`. Where the recording stores a type hash (schema 4) and the installed ROS computes one (since Iron), the hash has to be `ROSMessages.typehash(T)`. A mismatch is rejected with an error naming the topic. Schema 3 recordings have no hashes, so only their type names are checked.
- **Selection.** The query names the topics and the time window `start <= timestamp + offset < stop`, so rows of other topics are never handed to Julia. SQLite still walks past them in timestamp order, because the only index of a bag is the one on `timestamp`. Skipping a row costs a lookup of the row in the table, which reads the first page of the row but not the overflow pages of a large payload. One cursor per topic would not help, because each cursor would walk the same index.

Every rejection throws a `ROSBags.BagError` whose message names its reason: no file at the path, a directory without `metadata.yaml`, a storage other than SQLite, a file that is not a readable SQLite database or no rosbag2 bag, an unsupported schema version or compression, no requested topic in any bag, a serialization format that is not CDR, a type name or type hash that does not match. Running out of messages is not an error.

Each iteration from the start runs the queries again, so iterating the same iterator twice returns the same messages. Each bag file has its own connection, so independent recordings can be read from several threads. The connection of a file is closed when the rows of the file run out. `close(it)` or the garbage collector closes the rest.

## Signals for analysis

`signals(f, bags...; topic = TypedTopic(name, T), offsets, start, stop)` reads one topic as columns: `time` with the receive times, and `f(message)` of each message. If `f` returns a `NamedTuple`, each of its fields becomes a column, otherwise the results form the column `value`. The result is a `NamedTuple` of vectors, so it destructures as `time, latitude, longitude = signals(…)`, and it is a Tables.jl column table, which `DataFrame` accepts without any conversion.

The messages are deserialized into one reused message, whose strings and sequences point to memory that the next message overwrites. `f` therefore returns values, like numbers, fixed-size arrays or `unsafe_string` of a string. Without `f`, `signals(bags...; topic)` returns copies of the messages in `value`, which only works for message types without strings and sequences and throws an `ArgumentError` for the others. `signals` allocates per message and is meant for analysis. It is not part of the trim test.

## Several bags

- **One stream.** Several bags read as one stream in timestamp order. Each bag file has a cursor, and the next message is the one with the smallest key among the cursors that have rows left. A recording split by source and a recording split into chunks are both read this way, so no file is merged beforehand.
- **A total order.** Messages are ordered by the key `(timestamp + offset, position, id)`. `position` is the place of the bag file in the call, after directories have been replaced by their files. `id` is the row id, which is the order the recorder wrote the rows in. The same bags in the same order therefore give the same sequence, however the cursors are scheduled.
- **Clock offsets.** An offset between the clocks of two recorders that is known from elsewhere is passed per bag in `offsets` and added at read time. It is never written into timestamps or payloads.
- **No repair.** The merge orders by what the bags record, not by what happened. Bags recorded against clocks that disagree interleave in an order that is monotonic and still wrong. The reader does not try to detect this.

## Time

A rosbag2 row holds two times:

- `messages.timestamp` is the time the recorder received the message, in nanoseconds since the Unix epoch, on the recorder's clock. The reader orders by it and reports it with every message.
- The `header.stamp` inside the payload, where the message type has one, is the time of the source, on the source's clock. It is data and passes through unchanged.

## Writing

`BagWriter(path, inputs...)` creates the rosbag2 directory `path` with a single SQLite bag file `<name>_0.db3`, for **derived** bags. `close`, or the end of the `do` block, commits the messages and writes the `metadata.yaml` in the format that `ros2 bag reindex` writes. `ros2 bag info`, `ros2 bag play` and PlotJuggler accept the result.

- **Copies.** `write!(out, m)` copies a message read from one of the inputs. It keeps its recorded timestamp, without the offset it was read with, its payload byte for byte and the type hash and message definition of its topic in the first input that has the topic. Header stamps are not rewritten. A recording therefore reads as the same stream from its original bags and from a derived bag holding all of their rows.
- **New messages.** `write!(out, topic, type, timestamp, bytes)` writes a message passed as CDR bytes, e.g. from `ROSMessages.serialize!`, with its topic, type and timestamp. `type` is a type name like `"sensor_msgs/msg/NavSatFix"` or a ROSMessages type, whose installed type hash is stored. Row ids follow the order of the calls. `write!` returns the row id.
- **Causes.** `write!(...; cause = (source, id))` attaches a cause to a written row, as a text label and an integer, stored in an extra table `causes(message_id, source, source_id)`. RCLC.jl uses the input bag file and its row id, or the name of a timer and the number of its deadline. Tools that read only the rosbag2 tables are not affected by the extra table. Every output row can be joined exactly with the input that caused it. `causes(bag)` returns them.
- **Schema version.** A derived bag has the schema version of its input bags. With inputs of different versions it has the lowest one, so that no topic claims a type hash it does not have. Without inputs it has version 4. The keyword `schema` selects a lower version. A bag with schema version 3 gets the `metadata.yaml` version 5 of Humble. A bag with schema version 4 gets the `metadata.yaml` version 9 of Jazzy.
- **Not written:** live topics, which stay the job of `ros2 bag record`, MCAP and compression. A new type without a message definition in the inputs is stored with the encoding `unknown`, as rosbag2 does for a definition it does not find.

```julia
recording = Bag("recording_0.db3")
s = ROSMessages.SerializedMessage()
fix = NavSatFix()
ROSMessages.init!(fix)
BagWriter("flat", recording) do out
    for m in messages(recording; topics = (TypedTopic("/fix", NavSatFix),))
        ROSMessages.deserialize!(fix, m)
        fix.altitude = 0.0
        ROSMessages.serialize!(s, fix)
        write!(out, "/fix_flat", NavSatFix, m.timestamp, s; cause = ("recording_0.db3", m.id))
    end
end
ROSMessages.fini!(fix)
ROSMessages.fini!(s)
```

## Dependencies and trimming

- **`ccall`s into `libsqlite3`**, which every ROS 2 installation already has, and not [SQLite.jl](https://github.com/JuliaDatabases/SQLite.jl), which brings 27 packages, among them the `Tables` ecosystem, and a second copy of libsqlite3 in `SQLite_jll`. RCLC.jl takes ROSBags.jl as a weak dependency. RCLC.jl is in the closure of every node built on it, so the dependency list stays short. SQLite.jl would also copy each payload into a `Vector{UInt8}`. Systems without the development package have only `libsqlite3.so.0`, so the library is loaded by that name.
- **Trimmable.** Reading and writing use `ccall`s and static dispatch only: no `eval` and no types created at run time. A caller that wants typed messages passes the topics with their message types as a tuple of `TypedTopic`s, so the type of each topic is known at compile time. A pair `name => T` would hold `T` as a value of type `DataType`, so the functions of `T` would be looked up at run time, which a trimmed program cannot do. A program reading and writing bags builds with `juliac --trim=safe`, which `test/run_trim.jl` checks.
- **[FileIO.jl](https://github.com/JuliaIO/FileIO.jl)** is an optional weak dependency, for loading a single bag file interactively. With FileIO loaded, `load("recording_0.db3")` returns a vector of named tuples `(; topic, timestamp, id, data)` with a copy of each payload. `load` passes its keywords to `messages`, e.g. `topics`. FileIO is not used by anything else, because it loads the implementing package at run time through `Base.require` and calls it through `invokelatest`, which a trimmed program cannot contain. It also detects bags only by their extension `.db3`, because every SQLite file starts with the same bytes. It has no notion of a rosbag2 directory. Its `load` reads the whole file into memory, while the reader streams it. The extension registers the format itself, until a pull request adds it to FileIO.jl's registry.

## Tests

`test/runtests.jl` writes its own small bags with `BagWriter` and checks:

- Rows come in the order of the key above, including ties between bags and within a bag, with and without offsets and time windows.
- A directory reads like its files in the order of its `metadata.yaml`.
- A recording split across bags reads as the same sequence of `(topic, timestamp, payload)` as a derived bag merged from it, also with schema versions 3 and 4 mixed.
- Reading the same bags twice gives the same sequence, also from several threads reading independent recordings.
- Writing and reading back gives the same bytes, timestamps, type hashes, message definitions and causes. The `metadata.yaml` has the format of rosbag2. `ros2 bag info` accepts derived bags of both schema versions where ROS is installed.
- Reading allocates nothing per message, both raw and typed.
- `signals` returns the receive times and the values of a topic as columns, with copies of messages without strings and sequences, and rejects copies of messages with them.
- Every rejection above has a test that checks its reason.

Typed reading, type hashes, `signals` and the comparisons with `ros2` are skipped where ROS is not installed, so CI without ROS still tests the SQLite path. The trim test builds `test/trim.jl`, which writes, merges and reads bags, into an executable and runs it:

```sh
julia --startup-file=no --project=test/trim -e 'using Pkg; Pkg.instantiate()'
julia --startup-file=no --project=test/trim test/run_trim.jl
```

## Related Packages

[RobotOSData.jl](https://github.com/damiendr/RobotOSData.jl) reads ROS 1 bags, which have a different format.
