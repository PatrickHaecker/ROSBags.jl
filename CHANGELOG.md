# Changelog

## Unreleased

- Initial implementation. `Bag` describes a rosbag2 recording, a single SQLite bag file of schema version 3 (Humble) or 4 (Jazzy) or a directory with a `metadata.yaml`.
- `messages` reads several bags as one stream in the order of `(timestamp + offset, position, id)`, with a clock offset per bag, a selection of topics and a time window. Each message holds a pointer to its payload in SQLite's buffer, which `ROSMessages.deserialize!` turns into a message.
- `TypedTopic` selects a topic with its message type, which is checked against the recorded type name and type hash.
- `BagWriter` and `write!` write derived bags with copied and new messages, their causes and the `metadata.yaml` of rosbag2.
- `signals` reads a topic as columns of receive times and values, e.g. for a `DataFrame`.
- With FileIO.jl loaded, `load` reads a `.db3` bag file into memory.
