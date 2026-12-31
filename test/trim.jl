using ROSBags

# Write two bags, merge them into a derived bag and read it, with the payloads of `std_msgs/msg/String` messages.
function (@main)(args::Vector{String})::Cint
    dir = args[1]
    payload = UInt8[0, 1, 0, 0, 3, 0, 0, 0, 'h', 'i', 0]
    BagWriter(joinpath(dir, "first")) do out
        for t in 1:10
            write!(out, isodd(t) ? "/odd" : "/even", "std_msgs/msg/String", 2t, payload; cause = ("first", t))
        end
    end
    BagWriter(joinpath(dir, "second"); schema = 3) do out
        for t in 1:5
            write!(out, "/other", "std_msgs/msg/String", 4t, payload)
        end
    end
    first, second = Bag(joinpath(dir, "first")), Bag(joinpath(dir, "second"))
    BagWriter(joinpath(dir, "merged"), first, second) do out
        for m in messages(first, second; offsets = (0, 1))
            write!(out, m; cause = (m.position == 1 ? "first" : "second", m.id))
        end
    end
    merged = Bag(joinpath(dir, "merged"))
    length(topics(merged)) == 3 || return 1
    length(causes(merged)) == 15 || return 2
    count = 0
    last = typemin(Int64)
    it = messages(merged; topics = ["/odd", "/other"], start = 2, stop = 20)
    for m in it
        m.timestamp >= last && m.size == length(payload) && unsafe_load(m.data, 9) == UInt8('h') || return 3
        last = m.timestamp
        count += 1
    end
    close(it)
    # `/odd` at 2, 6, 10, 14, 18 and `/other` at 4, 8, 12, 16, 20 without the offset.
    count == 9 || return 4
    @ccall puts("ROSBags trim test passed"::Cstring)::Cint
    return 0
end
