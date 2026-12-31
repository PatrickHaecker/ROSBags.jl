# Systems without the SQLite development package have only the versioned library name.
const libsqlite3 = "libsqlite3.so.0"

const SQLITE_OK = Cint(0)
const SQLITE_ROW = Cint(100)
const SQLITE_DONE = Cint(101)
const SQLITE_OPEN_READONLY = Cint(0x01)
const SQLITE_OPEN_READWRITE = Cint(0x02)
const SQLITE_OPEN_CREATE = Cint(0x04)
# The destructor argument of `sqlite3_bind_text` that makes SQLite copy the text.
const SQLITE_TRANSIENT = Ptr{Cvoid}(-1)

"""
    SQLiteError(code, message)

An error returned by `libsqlite3`, with its result code and message.
"""
struct SQLiteError <: Exception
    code::Cint
    message::String
end
Base.showerror(io::IO, e::SQLiteError) = print(io, "SQLite error ", e.code, ": ", e.message)

@noinline sqlite_error(db::Ptr{Cvoid}, code::Cint) =
    SQLiteError(code, unsafe_string(@ccall libsqlite3.sqlite3_errmsg(db::Ptr{Cvoid})::Cstring))

"""
    sqlite_open(path::String, flags::Cint)::Ptr{Cvoid}

Return a new connection to the database at `path`, opened with the `SQLITE_OPEN_*` `flags`.

Throw an [`SQLiteError`](@ref) if the file cannot be opened.
"""
function sqlite_open(path::String, flags::Cint)
    handle = Ref{Ptr{Cvoid}}(C_NULL)
    code = @ccall libsqlite3.sqlite3_open_v2(path::Cstring, handle::Ptr{Ptr{Cvoid}}, flags::Cint, C_NULL::Ptr{Cvoid})::Cint
    if code != SQLITE_OK
        e = sqlite_error(handle[], code)
        sqlite_close(handle[])
        throw(e)
    end
    return handle[]
end

sqlite_close(db::Ptr{Cvoid}) = (@ccall libsqlite3.sqlite3_close_v2(db::Ptr{Cvoid})::Cint; nothing)

"""
    prepare(db::Ptr{Cvoid}, sql::String)::Ptr{Cvoid}

Return the prepared statement of the single SQL statement `sql` on the connection `db`.
"""
function prepare(db::Ptr{Cvoid}, sql::String)
    stmt = Ref{Ptr{Cvoid}}(C_NULL)
    code = @ccall libsqlite3.sqlite3_prepare_v2(db::Ptr{Cvoid}, sql::Cstring, sizeof(sql)::Cint, stmt::Ptr{Ptr{Cvoid}}, C_NULL::Ptr{Cvoid})::Cint
    code == SQLITE_OK || throw(sqlite_error(db, code))
    return stmt[]
end

finalize_statement(stmt::Ptr{Cvoid}) = (@ccall libsqlite3.sqlite3_finalize(stmt::Ptr{Cvoid})::Cint; nothing)
reset_statement(stmt::Ptr{Cvoid}) = (@ccall libsqlite3.sqlite3_reset(stmt::Ptr{Cvoid})::Cint; nothing)
step_statement(stmt::Ptr{Cvoid}) = @ccall libsqlite3.sqlite3_step(stmt::Ptr{Cvoid})::Cint
statement_db(stmt::Ptr{Cvoid}) = @ccall libsqlite3.sqlite3_db_handle(stmt::Ptr{Cvoid})::Ptr{Cvoid}

bind_int(stmt::Ptr{Cvoid}, i::Integer, value::Integer) =
    (@ccall libsqlite3.sqlite3_bind_int64(stmt::Ptr{Cvoid}, i::Cint, value::Int64)::Cint; nothing)
bind_text(stmt::Ptr{Cvoid}, i::Integer, value::AbstractString) =
    (@ccall libsqlite3.sqlite3_bind_text(stmt::Ptr{Cvoid}, i::Cint, value::Cstring, sizeof(value)::Cint, SQLITE_TRANSIENT::Ptr{Cvoid})::Cint; nothing)
# SQLite reads the bytes during the next step, so the caller keeps them valid until then. A null pointer binds NULL, so
# an empty payload binds an empty blob instead.
function bind_blob(stmt::Ptr{Cvoid}, i::Integer, data::Ptr{UInt8}, size::Integer)
    if size == 0
        @ccall libsqlite3.sqlite3_bind_zeroblob(stmt::Ptr{Cvoid}, i::Cint, 0::Cint)::Cint
    else
        @ccall libsqlite3.sqlite3_bind_blob64(stmt::Ptr{Cvoid}, i::Cint, data::Ptr{UInt8}, size::UInt64, C_NULL::Ptr{Cvoid})::Cint
    end
    return nothing
end

column_int(stmt::Ptr{Cvoid}, i::Integer) = @ccall libsqlite3.sqlite3_column_int64(stmt::Ptr{Cvoid}, i::Cint)::Int64
column_blob(stmt::Ptr{Cvoid}, i::Integer) = @ccall libsqlite3.sqlite3_column_blob(stmt::Ptr{Cvoid}, i::Cint)::Ptr{UInt8}
column_bytes(stmt::Ptr{Cvoid}, i::Integer) = Int(@ccall libsqlite3.sqlite3_column_bytes(stmt::Ptr{Cvoid}, i::Cint)::Cint)
function column_text(stmt::Ptr{Cvoid}, i::Integer)
    text = @ccall libsqlite3.sqlite3_column_text(stmt::Ptr{Cvoid}, i::Cint)::Ptr{UInt8}
    return text == C_NULL ? "" : unsafe_string(text, column_bytes(stmt, i))
end

"""
    step!(stmt::Ptr{Cvoid})::Bool

Step the statement `stmt` and return whether it is on a row.

Throw an [`SQLiteError`](@ref) if the step fails.
"""
function step!(stmt::Ptr{Cvoid})
    code = step_statement(stmt)
    code == SQLITE_ROW && return true
    code == SQLITE_DONE || throw(sqlite_error(statement_db(stmt), code))
    return false
end

"""
    query(f, db::Ptr{Cvoid}, sql::String)

Call `f(stmt)` on each row of the query `sql` on the connection `db`.
"""
function query(f, db::Ptr{Cvoid}, sql::String)
    stmt = prepare(db, sql)
    try
        while step!(stmt)
            f(stmt)
        end
    finally
        finalize_statement(stmt)
    end
    return nothing
end

"""
    execute(db::Ptr{Cvoid}, sql::String)

Run the SQL statements `sql` on the connection `db`, which return no rows.
"""
function execute(db::Ptr{Cvoid}, sql::String)
    code = @ccall libsqlite3.sqlite3_exec(db::Ptr{Cvoid}, sql::Cstring, C_NULL::Ptr{Cvoid}, C_NULL::Ptr{Cvoid}, C_NULL::Ptr{Ptr{UInt8}})::Cint
    code == SQLITE_OK || throw(sqlite_error(db, code))
    return nothing
end
