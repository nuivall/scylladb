/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <cctype>
#include <cstdlib>
#include <map>
#include <tuple>
#include <limits>
#include <memory>
#include <seastar/core/app-template.hh>
#include <seastar/core/abort_source.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sim.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/signal.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/byteorder.hh>
#include <seastar/core/future.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/with_timeout.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/when_all.hh>
#include <seastar/net/api.hh>
#include <seastar/net/socket_defs.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/util/defer.hh>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <seastar/util/log.hh>
#include <signal.h>

#include <boost/program_options.hpp>
#include <boost/algorithm/string.hpp>

#include "db/config.hh"
#include "test/perf/perf.hh"
#include "test/lib/random_utils.hh"
#include "utils/random_seed.hh"
#include "transport/server.hh"
#include "transport/response.hh"
#include <atomic>
#include <cstring>
#include <optional>
#include <unordered_map>
#include <set>
#include <stack>
#include <ranges>

namespace perf {
using namespace seastar;
namespace bpo = boost::program_options;
using namespace cql_transport;

// Small hand and AI crafted CQL client that  builds raw
// frames directly and sends over a tcp connection to exercise the full
// CQL binary protocol parsing path without any external driver layers.

struct raw_cql_test_config {
    std::string workload; // read | write | register | connect
    unsigned partitions;  // number of partitions existing / to write
    unsigned duration_in_seconds;
    unsigned operations_per_shard;
    unsigned concurrency_per_connection; // requests per connection
    unsigned connections_per_shard; // connections per shard
    bool continue_after_error;
    uint16_t port = 9042; // native transport port
    std::string username = ""; // optional auth username
    std::string password = ""; // optional auth password
    std::string remote_host = ""; // target host for CQL + REST (empty => in-process server mode)
    bool connection_per_request = false; // create and tear down a connection for every request
    bool use_prepared = true;
    bool create_non_superuser = false;
    unsigned tables = 1;
    std::string json_result_file;
    // CQL consistency level of data reads and writes (protocol code).
    uint16_t consistency = 0x0001; // ONE
    // Keyspace replication factor (0: the default of the server).
    unsigned replication_factor = 0;
    // Read back every populated partition at the end.
    bool verify = false;
    // Hosts to send data operations to, one picked at random per connection
    // (empty: remote_host).
    std::vector<std::string> coordinators;
    // Topology operations to run during the workload: (seconds after it
    // starts, operation, host).
    struct topology_op {
        unsigned at_seconds;
        std::string op;
        std::string host;
    };
    std::vector<topology_op> topology_ops;
    // Appended to CREATE KEYSPACE (e.g. "AND consistency = 'global'").
    std::string keyspace_options;
    // Register workload through LWT: conditional writes, SERIAL reads.
    bool lwt = false;
    // Register workload: plain writes carry a client timestamp that grows
    // with the value, so that skewed coordinator clocks cannot reorder them.
    bool client_timestamps = false;
    // Mixed workload: concurrent workers (0: 3 to 6, decided), and the
    // weights of its operations.
    unsigned workers = 0;
    std::string mix;
    // Mixed workload: maintenance (flush, major compaction, repair) through
    // the REST API of a random server every few seconds.
    bool maintenance = false;
    // Mixed workload: a fiber that keeps reading every register during the
    // workload, checking each like any other read.
    bool sweep = false;
};

} // namespace perf

template <>
struct fmt::formatter<perf::raw_cql_test_config> {
    constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
    auto format(const perf::raw_cql_test_config& c, format_context& ctx) const {
        return fmt::format_to(ctx.out(), "{{workload={}, partitions={}, concurrency={}, connections={}, tables={}, duration={}, ops_per_shard={}{}{}{}{}}}",
            c.workload, c.partitions, c.concurrency_per_connection, c.connections_per_shard, c.tables, c.duration_in_seconds, c.operations_per_shard,
            (c.username.empty() ? "" : ", auth"),
            (c.connection_per_request ? ", connection_per_request" : ""),
            (c.use_prepared ? ", use_prepared" : ""),
            (c.create_non_superuser ? ", create_non_superuser" : ""));
    }
};

namespace perf {

// Basic frame building helpers (CQL v4)
// Binary protocol v4 header is 9 bytes:
//  0: version (request direction bit clear, thus 0x04)
//  1: flags
//  2: stream id (msb)
//  3: stream id (lsb)
//  4: opcode
//  5..8: body length (big endian)
struct frame_builder {
    static constexpr size_t header_size = 9;
    static constexpr size_t initial_capacity = 256;

    int16_t stream_id;
    temporary_buffer<char> body;
    size_t pos = header_size;

    frame_builder(int16_t stream) : stream_id(stream), body(initial_capacity) {}

    // Makes room for n more bytes.
    void reserve(size_t n) {
        if (pos + n > body.size()) {
            temporary_buffer<char> bigger(std::max(body.size() * 2, pos + n));
            std::memcpy(bigger.get_write(), body.get(), pos);
            body = std::move(bigger);
        }
    }
    void write_int(int32_t v) {
        reserve(4);
        write_be<int32_t>(body.get_write() + pos, v);
        pos += 4;
    }
    void write_short(uint16_t v) {
        reserve(2);
        write_be<uint16_t>(body.get_write() + pos, v);
        pos += 2;
    }
    void write_byte(char c) {
        reserve(1);
        body.get_write()[pos++] = c;
    }
    void write_raw(const char* data, size_t len) {
        reserve(len);
        std::memcpy(body.get_write() + pos, data, len);
        pos += len;
    }
    void write_string(std::string_view s) {
        write_short(s.size());
        write_raw(s.data(), s.size());
    }
    void write_long_string(std::string_view s) {
        write_int(s.size());
        write_raw(s.data(), s.size());
    }
    void write_bytes(std::string_view s) {
        write_int(s.size());
        write_raw(s.data(), s.size());
    }
    temporary_buffer<char> finish(cql_binary_opcode op) {
        size_t body_len = pos - header_size;
        auto* p = body.get_write();
        p[0] = 0x04;
        p[1] = 0;
        write_be<int16_t>(p + 2, stream_id);
        p[4] = static_cast<uint8_t>(op);
        write_be<int32_t>(p + 5, body_len);
        body.trim(pos);
        return std::move(body);
    }
};

static sstring make_key(uint64_t seq) {
    sstring b(sstring::initialized_later(), sizeof(seq));
    write_be<uint64_t>(b.begin(), seq);
    return b;
}

static sstring to_hex(std::string_view b) {
    static const char* digits = "0123456789abcdef";
    sstring r;
    r.resize(b.size() * 2);
    for (size_t i = 0; i < b.size(); ++i) {
        uint8_t v = b[i];
        r[2 * i] = digits[(v >> 4) & 0xF];
        r[2 * i + 1] = digits[v & 0xF];
    }
    return r;
}

class raw_cql_connection {
    connected_socket _cs;
    input_stream<char> _in;
    output_stream<char> _out;
    semaphore _connection_sem{1};
    sstring _username;
    sstring _password;
    bool _use_prepared = false;
    uint16_t _consistency = 0x0001;
    std::vector<sstring> _read_stmt_ids;
    std::vector<sstring> _write_stmt_ids;
    // The register workload's statements, when _registers.
    bool _registers = false;
    bool _lwt = false;
    bool _client_timestamps = false;
    std::vector<sstring> _register_write_stmt_ids;
    std::vector<sstring> _register_read_stmt_ids;

    struct frame {
        cql_binary_opcode opcode;
        int16_t stream;
        temporary_buffer<char> payload;
    };

    std::unordered_map<int16_t, promise<frame>> _requests;
    future<> _reader_done = make_ready_future<>();
    bool _reader_stopped = false;
    std::stack<int16_t> _free_streams;
    int16_t _next_new_stream = 0;

public:
    raw_cql_connection(connected_socket cs, sstring username = {}, sstring password = {}, bool use_prepared = false, uint16_t consistency = 0x0001)
        : _cs(std::move(cs)), _in(_cs.input()), _out(_cs.output()), _username(std::move(username)), _password(std::move(password)), _use_prepared(use_prepared), _consistency(consistency) {
        start_reader();
    }

    future<> stop() {
        _reader_stopped = true;
        // Abort the socket's input so the reader fiber's in-flight read returns
        // promptly, then join the reader before closing the streams (closing
        // while a read is outstanding closes the fd from under it).
        try {
            _cs.shutdown_input();
        } catch (...) {
            // ignore
        }
        try {
            co_await std::move(_reader_done);
        } catch (...) {
            // ignore
        }
        try {
            co_await _in.close();
            co_await _out.close();
        } catch (...) {
            // ignore
        }
    }

    void start_reader() {
        _reader_done = reader_loop();
    }

    future<> reader_loop() {
        while (!_reader_stopped) {
            try {
                auto f = co_await read_one_frame_internal();
                if (auto it = _requests.find(f.stream); it != _requests.end()) {
                    it->second.set_value(std::move(f));
                    _requests.erase(it);
                }
            } catch (...) {
                auto ep = std::current_exception();
                for (auto& [id, pr] : _requests) {
                    pr.set_exception(ep);
                }
                _requests.clear();
                _reader_stopped = true;
            }
        }
    }

    struct stream_guard {
        raw_cql_connection* _c = nullptr;
        int16_t _id;
        stream_guard(raw_cql_connection* c, int16_t id) : _c(c), _id(id) {}
        stream_guard(stream_guard&& x) noexcept : _c(x._c), _id(x._id) { x._c = nullptr; }
        ~stream_guard() {
            if (_c) {
                _c->release_stream(_id);
             }
        }
        operator int16_t() const { return _id; }
    };

    void release_stream(int16_t stream) {
        _free_streams.push(stream);
    }

    stream_guard allocate_stream() {
        int16_t s;
        if (!_free_streams.empty()) {
            s = _free_streams.top();
            _free_streams.pop();
        } else {
            s = _next_new_stream++;
            if (_next_new_stream == std::numeric_limits<int16_t>::max()) {
                logger l("abort");
                l.error("stream id collision, aborting");
                abort();
            }
        }
        return stream_guard(this, s);
    }

    future<> send_frame(temporary_buffer<char> buf) {
        auto units = co_await get_units(_connection_sem, 1);
        co_await _out.write(std::move(buf));
        co_await _out.flush();
    }

    future<frame> read_one_frame_internal() {
        static constexpr size_t header_size = 9;
        auto hdr_buf = co_await _in.read_exactly(header_size);
        if (hdr_buf.empty()) {
            throw std::runtime_error("connection closed");
        }
        if (hdr_buf.size() != header_size) {
            throw std::runtime_error("short frame header");
        }
        const char* h = hdr_buf.get();
        uint8_t version = h[0];
        (void)version; // unused currently
        uint8_t flags = h[1]; (void)flags;
        uint16_t stream = read_be<uint16_t>(h + 2);
        auto opcode = static_cast<cql_binary_opcode>(h[4]);
        uint32_t len = read_be<uint32_t>(h + 5);

        // Basic protocol sanity checks to catch framing issues early.
        if ((version & 0x7F) != 0x04) {
            throw std::runtime_error(fmt::format("unexpected protocol version byte 0x{:02x} (expected 0x84/0x04)", version));
        }
        if (len > (32u << 20)) { // 32MB arbitrary safety limit
            throw std::runtime_error(fmt::format("suspiciously large frame body length {} > 32MB (malformed?)", len));
        }
        auto body = co_await _in.read_exactly(len);
        if (body.size() != len) {
            throw std::runtime_error("short frame body");
        }
        co_return frame{opcode, stream, std::move(body)};
    }

    future<frame> execute_request(int16_t stream, temporary_buffer<char> buf) {
        promise<frame> p;
        auto f = p.get_future();
        _requests.emplace(stream, std::move(p));
        try {
            co_await send_frame(std::move(buf));
        } catch (...) {
            _requests.erase(stream);
            throw;
        }
        // As a driver would: a request to a node that crashed or hangs must
        // not hold up the workload (the server's own timeouts are shorter).
        try {
            co_return co_await seastar::with_timeout(std::chrono::steady_clock::now() + std::chrono::seconds(30), std::move(f));
        } catch (seastar::timed_out_error&) {
            // A late reply must not answer a later request on this stream:
            // give up the connection.
            _requests.erase(stream);
            try {
                _cs.shutdown_input();
            } catch (...) {
            }
            throw std::runtime_error("client-side request timeout");
        }
    }

    future<> startup() {
        auto stream = allocate_stream();
        frame_builder fb{stream};
        // STARTUP frame body (v4): <map<string,string>> of options
        // map encodes with a <short n> for number of entries, then n*(<string><string>)
        fb.write_short(1); // one entry
        fb.write_string("CQL_VERSION");
        fb.write_string("3.0.0");

        auto frame = co_await execute_request(stream, fb.finish(cql_binary_opcode::STARTUP));
        auto op = frame.opcode;
        auto payload = std::move(frame.payload);

        // If user supplied credentials we require the server to challenge with AUTHENTICATE.
        if (!_username.empty() && op != cql_binary_opcode::AUTHENTICATE) {
            throw std::runtime_error("--username specified but server did not request authentication (expected AUTHENTICATE frame)");
        }
        if (op == cql_binary_opcode::AUTHENTICATE) {
            // Assume PasswordAuthenticator; send SASL PLAIN (no need to inspect class name).
            frame_builder auth_fb{stream}; // reuse same stream id per protocol spec
            if (_username.empty()) {
                // Send empty bytes (legacy AllowAll / will trigger error if auth required but no creds supplied)
                auth_fb.write_int(0);
            } else {
                // SASL PLAIN: 0x00 username 0x00 password
                std::string plain;
                plain.reserve(2 + _username.size() + _password.size());
                plain.push_back('\0');
                plain.append(_username.c_str(), _username.size());
                plain.push_back('\0');
                plain.append(_password.c_str(), _password.size());
                auth_fb.write_int(plain.size());
                auth_fb.write_raw(plain.data(), plain.size());
            }
            auto res = co_await execute_request(stream, auth_fb.finish(cql_binary_opcode::AUTH_RESPONSE));
            op = res.opcode;
            payload = std::move(res.payload);
        }
        if (op != cql_binary_opcode::READY && op != cql_binary_opcode::AUTH_SUCCESS) {
            // Try to decode ERROR for better diagnostics
            if (op == cql_binary_opcode::ERROR && payload.size() >= 4) {
                int32_t code = read_be<int32_t>(payload.get());
                // message string follows: <string>
                if (payload.size() >= 6) {
                    auto p = payload.get() + 4;
                    uint16_t slen = read_be<uint16_t>(p);
                    p += 2;
                    sstring msg;
                    if (payload.size() >= 6 + slen) {
                        msg = sstring(p, slen);
                    }
                    throw std::runtime_error(fmt::format("expected READY/AUTH_SUCCESS, got ERROR code={} msg='{}'", code, msg));
                }
            }
            throw std::runtime_error(fmt::format("expected READY/AUTH_SUCCESS, got opcode {}", static_cast<int>(op)));
        }
        if (!_username.empty()) {
            // With credentials expect AUTH_SUCCESS explicitly.
            if (op != cql_binary_opcode::AUTH_SUCCESS) {
                throw std::runtime_error("authentication expected AUTH_SUCCESS but got different opcode");
            }
        }
    }

    // ERROR body: [int code][string message].
    static sstring describe_error(const temporary_buffer<char>& payload) {
        if (payload.size() < 6) {
            return "(malformed)";
        }
        auto code = read_be<int32_t>(payload.get());
        auto len = std::min<size_t>(read_be<uint16_t>(payload.get() + 4), payload.size() - 6);
        return fmt::format("0x{:04x} {}", code, std::string_view(payload.get() + 6, len));
    }

    future<> query_simple(std::string_view q) {
        auto stream = allocate_stream();
        frame_builder fb{stream};
        // QUERY frame (v4): <long string><short consistency><byte flags>
        fb.write_long_string(q);
        fb.write_short(_consistency);
        fb.write_byte(0); // flags
        auto f = co_await execute_request(stream, fb.finish(cql_binary_opcode::QUERY));
        if (f.opcode == cql_binary_opcode::ERROR) {
            throw std::runtime_error(format("server returned ERROR to QUERY: {}", std::string_view(f.payload.get(), f.payload.size())));
        }
    }

    future<sstring> prepare_query(std::string_view q) {
        auto stream = allocate_stream();
        frame_builder fb{stream};
        fb.write_long_string(q);
        auto f = co_await execute_request(stream, fb.finish(cql_binary_opcode::PREPARE));
        auto op = f.opcode;
        auto payload = std::move(f.payload);

        if (op != cql_binary_opcode::RESULT) {
            throw std::runtime_error(fmt::format("expected RESULT for PREPARE, got {}", static_cast<int>(op)));
        }
        // RESULT body: [int kind][short id_len][bytes id]...
        if (payload.size() < 4) {
            throw std::runtime_error("short RESULT body");
        }
        int32_t kind = read_be<int32_t>(payload.get());
        if (kind != 0x0004) { // PREPARED
            throw std::runtime_error(fmt::format("expected RESULT kind PREPARED (4), got {}", kind));
        }
        if (payload.size() < 6) {
            throw std::runtime_error("short PREPARED body");
        }
        uint16_t id_len = read_be<uint16_t>(payload.get() + 4);
        if (payload.size() < 6 + id_len) {
            throw std::runtime_error("short PREPARED id");
        }
        sstring id(payload.get() + 6, id_len);
        co_return id;
    }

    // Executes a prepared statement with blob values and returns the RESULT payload.
    future<temporary_buffer<char>> execute_prepared_values(const sstring& id, std::initializer_list<std::string_view> values,
            std::optional<uint16_t> consistency = {}, std::optional<int64_t> timestamp = {}) {
        auto stream = allocate_stream();
        frame_builder fb{stream};
        fb.write_string(id); // [short bytes]
        fb.write_short(consistency.value_or(_consistency));
        // Flags: VALUES (0x01) | SKIP_METADATA (0x02) [| DEFAULT_TIMESTAMP (0x20)]
        fb.write_byte(timestamp ? 0x23 : 0x03);
        fb.write_short(values.size());
        for (auto v : values) {
            // Value is [int len] + bytes.
            fb.write_int(v.size());
            fb.write_raw(v.data(), v.size());
        }
        if (timestamp) {
            // [long] microseconds
            fb.write_int(int32_t(uint64_t(*timestamp) >> 32));
            fb.write_int(int32_t(uint64_t(*timestamp)));
        }

        auto f = co_await execute_request(stream, fb.finish(cql_binary_opcode::EXECUTE));
        if (f.opcode == cql_binary_opcode::ERROR) {
            throw std::runtime_error(fmt::format("server returned ERROR to EXECUTE: {}", describe_error(f.payload)));
        }
        co_return std::move(f.payload);
    }

    // For a ROWS result, the offset of the rows count, or 0 for other results.
    static size_t rows_count_offset(const temporary_buffer<char>& payload) {
        // RESULT: [int kind]; ROWS (2): [int flags][int columns count]
        // [paging state if flags & 0x02] (no column specs: SKIP_METADATA
        // sets flags & 0x04) [int rows count].
        const char* p = payload.get();
        size_t n = payload.size();
        if (n < 4 || read_be<int32_t>(p) != 0x0002) {
            return 0;
        }
        if (n < 12) {
            throw std::runtime_error("short ROWS result");
        }
        int32_t flags = read_be<int32_t>(p + 4);
        size_t off = 12;
        if (flags & 0x0002) {
            if (n < off + 4) {
                throw std::runtime_error("short ROWS paging state");
            }
            int32_t len = read_be<int32_t>(p + off);
            off += 4 + std::max<int32_t>(len, 0);
        }
        if (!(flags & 0x0004) || n < off + 4) {
            throw std::runtime_error("unexpected ROWS metadata");
        }
        return off;
    }

    // Returns the number of rows of a ROWS result, or -1 for other results.
    future<int32_t> execute_prepared(const sstring& id, std::string_view key) {
        auto payload = co_await execute_prepared_values(id, {key});
        auto off = rows_count_offset(payload);
        co_return off ? read_be<int32_t>(payload.get() + off) : -1;
    }

    void set_registers(bool registers, bool lwt, bool client_timestamps) {
        _registers = registers;
        _lwt = lwt;
        _client_timestamps = client_timestamps;
    }

    // Register workload: writes a value to a partition's c0.  Returns false
    // if an LWT write was not applied.
    future<bool> write_register(unsigned table_idx, uint64_t seq, uint64_t value) {
        if (!_lwt) {
            // Above the server's timestamps of the population (2026 in
            // microseconds is below 2^51).
            auto ts = _client_timestamps ? std::optional<int64_t>((int64_t(1) << 52) + int64_t(value)) : std::nullopt;
            co_await execute_prepared_values(_register_write_stmt_ids[table_idx], {make_key(seq), make_key(value)}, std::nullopt, ts);
            co_return true;
        }
        auto payload = co_await execute_prepared_values(_register_write_stmt_ids[table_idx], {make_key(value), make_key(seq)});
        // ROWS with the [applied] boolean first.
        auto off = rows_count_offset(payload);
        if (!off || read_be<int32_t>(payload.get() + off) < 1 || payload.size() < off + 9) {
            throw std::runtime_error("LWT write: no [applied] in the result");
        }
        co_return read_be<int32_t>(payload.get() + off + 4) == 1 && payload[off + 8] != 0;
    }

    // Register workload: reads a partition's c0.  std::nullopt if the
    // partition is missing; 0 if c0 holds no register value (e.g. as written
    // by the population).
    future<std::optional<uint64_t>> read_register(unsigned table_idx, uint64_t seq) {
        // LWT: a SERIAL read, which also completes a write in progress.
        auto payload = co_await execute_prepared_values(_register_read_stmt_ids[table_idx], {make_key(seq)},
                _lwt ? std::optional<uint16_t>(0x0008) : std::nullopt);
        auto off = rows_count_offset(payload);
        if (!off) {
            throw std::runtime_error("register read: not a ROWS result");
        }
        const char* p = payload.get();
        if (read_be<int32_t>(p + off) == 0) {
            co_return std::nullopt;
        }
        // The first row: one [int len][bytes] cell.
        off += 4;
        if (payload.size() < off + 4) {
            throw std::runtime_error("register read: short row");
        }
        auto len = read_be<int32_t>(p + off);
        if (len != sizeof(uint64_t) || payload.size() < off + 4 + len) {
            co_return 0;
        }
        co_return read_be<uint64_t>(p + off + 4);
    }

    future<> prepare_statements(unsigned tables) {
        if (!_use_prepared) {
            co_return;
        }
        for (unsigned i = 0; i < tables; ++i) {
            // With LWT, the population goes through Paxos too: mixing LWT and
            // plain writes of a partition is unsupported, as their timestamps
            // come from different clocks (a plain write may win over a later
            // LWT one when the clocks of the coordinators are skewed).
            _write_stmt_ids.push_back(co_await prepare_query(fmt::format("INSERT INTO ks.cf{}(pk,c0,c1,c2,c3,c4) VALUES (?,0x01,0x02,0x03,0x04,0x05){}",
                    i, _lwt ? " IF NOT EXISTS" : "")));
            _read_stmt_ids.push_back(co_await prepare_query(fmt::format("SELECT * FROM ks.cf{} WHERE pk=?", i)));
            if (_registers) {
                _register_write_stmt_ids.push_back(co_await prepare_query(_lwt
                        ? fmt::format("UPDATE ks.cf{} SET c0=? WHERE pk=? IF EXISTS", i)
                        : fmt::format("INSERT INTO ks.cf{}(pk,c0) VALUES (?,?)", i)));
                _register_read_stmt_ids.push_back(co_await prepare_query(fmt::format("SELECT c0 FROM ks.cf{} WHERE pk=?", i)));
            }
        }
    }

    future<> write_one(unsigned table_idx, uint64_t seq) {
        auto key = make_key(seq);
        if (_use_prepared) {
            co_await execute_prepared(_write_stmt_ids[table_idx], key);
        } else {
            auto key_hex = to_hex(key);
            co_await query_simple(fmt::format("INSERT INTO ks.cf{}(pk,c0,c1,c2,c3,c4) VALUES (0x{},0x01,0x02,0x03,0x04,0x05)", table_idx, key_hex));
        }
    }

    // With prepared statements, returns the number of rows read.
    future<int32_t> read_one(unsigned table_idx, uint64_t seq) {
        auto key = make_key(seq);
        if (_use_prepared) {
            co_return co_await execute_prepared(_read_stmt_ids[table_idx], key);
        } else {
            auto key_hex = to_hex(key);
            co_await query_simple(fmt::format("SELECT * FROM ks.cf{} WHERE pk=0x{}", table_idx, key_hex));
            co_return -1;
        }
    }
};

static future<> ensure_schema(raw_cql_connection& conn, unsigned tables, unsigned replication_factor = 0,
        std::string_view keyspace_options = {}) {
    co_await conn.query_simple(fmt::format("{} {}", replication_factor
            ? fmt::format("CREATE KEYSPACE IF NOT EXISTS ks WITH replication={{'class': 'NetworkTopologyStrategy', 'replication_factor': {}}}", replication_factor)
            : std::string("CREATE KEYSPACE IF NOT EXISTS ks WITH replication={'class': 'NetworkTopologyStrategy'}"),
            keyspace_options));
    for (unsigned i = 0; i < tables; ++i) {
        if (tables > 100 && (i+1) % 100 == 0) {
             std::cout << "Creating schema in progress [" << i+1 << "/" << tables << "]" << std::endl;
        }
        co_await conn.query_simple(fmt::format("CREATE TABLE IF NOT EXISTS ks.cf{} (pk blob primary key, c0 blob, c1 blob, c2 blob, c3 blob, c4 blob)", i));
    }
}

static future<> create_role_with_permissions(raw_cql_connection& conn, std::string_view username, std::string_view password, unsigned tables) {
    co_await conn.query_simple(fmt::format("CREATE ROLE IF NOT EXISTS '{}' WITH PASSWORD = '{}' AND LOGIN = true", username, password));
    for (unsigned i = 0; i < tables; ++i) {
        co_await conn.query_simple(fmt::format("GRANT SELECT ON ks.cf{} TO {}", i, username));
        co_await conn.query_simple(fmt::format("GRANT MODIFY ON ks.cf{} TO {}", i, username));
    }
}

static constexpr std::string_view non_superuser_name = "perf_test_user";
static constexpr std::string_view non_superuser_password = "perf_test_password";

static std::unique_ptr<raw_cql_connection> make_connection(connected_socket cs, const raw_cql_test_config& cfg) {
    sstring username = cfg.create_non_superuser ? sstring(non_superuser_name) : sstring(cfg.username);
    sstring password = cfg.create_non_superuser ? sstring(non_superuser_password) : sstring(cfg.password);
    auto c = std::make_unique<raw_cql_connection>(std::move(cs), username, password, cfg.use_prepared, cfg.consistency);
    const bool mixed = cfg.workload == "mixed";
    const bool strong = cfg.keyspace_options.find("consistency") != std::string::npos;
    // The mixed workload's plain writes and deletes carry client timestamps
    // that grow with the version: a delete and the next write must not tie.
    c->set_registers(cfg.workload == "register" || mixed, cfg.lwt,
            cfg.client_timestamps || (mixed && !cfg.lwt && !strong));
    return c;
}

// The register workload: every partition is a register, written by one
// writer at a time with increasing values, so that the value a read may
// return is known: at least the last acknowledged one, at most the last
// attempted one (a write that failed or timed out may or may not have been
// applied).  Each writer reads back the register after a successful write,
// and the verification reads all registers at the end.  This finds stale
// reads, lost and resurrected writes, which the population check (is the
// partition there?) cannot.  Only meaningful when writes and reads overlap
// in a replica (quorum or all).
struct register_state {
    uint64_t attempted = 0; // the highest value written, acknowledged or not
    uint64_t acked = 0;     // the highest value whose write was acknowledged
    bool busy = false;      // a writer is at it
};
// One per partition of every table (table * partitions + partition), owned
// by shard index % smp::count: only that shard's writers touch it.
static std::vector<register_state> registers;
static std::atomic<uint64_t> stale_reads{0};
// Acknowledged register writes and reads checked against them: a run under
// faults where (almost) nothing was acknowledged proves nothing.
static std::atomic<uint64_t> register_acks{0};
static std::atomic<uint64_t> register_checks{0};

static void check_register(const raw_cql_test_config& cfg, uint64_t idx, const register_state& r,
        std::optional<uint64_t> value, std::string_view when) {
    if (cfg.consistency == 0x0001) {
        return; // ONE: a read need not see a write
    }
    if (!value) {
        // A missing partition is the population check's business.
        return;
    }
    ++register_checks;
    if (*value < r.acked || *value > r.attempted) {
        ++stale_reads;
        fmt::print(std::cerr, "STALE READ: table {} partition {} {}: read {}, acknowledged {}, attempted {}\n",
                idx / cfg.partitions, idx % cfg.partitions, when, *value, r.acked, r.attempted);
    }
}

static future<> do_register_op(raw_cql_connection& c, const raw_cql_test_config& cfg) {
    const uint64_t shards = this_smp_shard_count(), shard = this_shard_id();
    const uint64_t total = registers.size();
    if (total <= shard) {
        co_return;
    }
    const uint64_t owned = (total - shard + shards - 1) / shards;
    uint64_t idx = 0;
    register_state* r = nullptr;
    for (int attempt = 0; attempt < 8 && !r; ++attempt) {
        idx = shard + shards * tests::random::get_int<uint64_t>(owned - 1);
        if (!registers[idx].busy) {
            r = &registers[idx];
        }
    }
    if (!r) {
        co_return;
    }
    r->busy = true;
    auto release = defer([r] noexcept { r->busy = false; });
    const unsigned table = idx / cfg.partitions;
    const uint64_t key = idx % cfg.partitions;
    const auto value = ++r->attempted;
    if (!co_await c.write_register(table, key, value)) {
        // Not applied: the partition is gone, which the population check reports.
        co_return;
    }
    r->acked = value;
    ++register_acks;
    check_register(cfg, idx, *r, co_await c.read_register(table, key), "after its write");
}

// Perform one logical operation (write or read) using an existing connection.
static future<> do_request(raw_cql_connection& c, const raw_cql_test_config& cfg) {
    auto seq = tests::random::get_int<uint64_t>(cfg.partitions - 1);
    static thread_local unsigned table_idx = 0;
    unsigned t = table_idx++ % cfg.tables;
    if (cfg.workload == "write") {
        co_await c.write_one(t, seq);
    } else if (cfg.workload == "register") {
        co_await do_register_op(c, cfg);
    } else {
        co_await c.read_one(t, seq);
    }
}

// The native transport address of a coordinator for data operations.
static socket_address pick_coordinator(const raw_cql_test_config& cfg) {
    const auto& host = cfg.coordinators.empty() ? cfg.remote_host
            : cfg.coordinators[tests::random::get_int<size_t>(cfg.coordinators.size() - 1)];
    return socket_address{net::inet_address{host}, cfg.port};
}

// Create a fresh connection, run a single operation, then let it go out of scope.
static future<> run_one_with_new_connection(const raw_cql_test_config& cfg) {
    connected_socket cs;
    try {
        cs = co_await connect(pick_coordinator(cfg));
    } catch (...) {
        cs = connected_socket();
    }
    if (!cs) {
        // The node may be down: don't spin on it.
        co_await sleep(std::chrono::milliseconds(100));
        throw std::runtime_error("Failed to connect (single attempt)");
    }
    auto c = make_connection(std::move(cs), cfg);
    std::exception_ptr ep;
    try {
        co_await c->startup();
        if (cfg.workload != "connect") {
            co_await c->prepare_statements(cfg.tables);
            co_await do_request(*c, cfg);
        }
    } catch (...) {
        ep = std::current_exception();
    }
    co_await c->stop();
    if (ep) {
        std::rethrow_exception(ep);
    }
}

// Poll the REST API /compaction_manager/compactions until it returns an empty JSON array
// indicating there are no ongoing compactions. Throws on timeout.
static void wait_for_compactions(const raw_cql_test_config& cfg) {
    using namespace std::chrono_literals;
    const unsigned max_attempts = 600; // ~60s
    bool announced = false;
    for (unsigned attempt = 0; attempt < max_attempts; ++attempt) {
        try {
            connected_socket http_cs = connect(socket_address{
                    net::inet_address{cfg.remote_host}, 10000}).get();
            input_stream<char> in = http_cs.input();
            output_stream<char> out = http_cs.output();
            sstring req = seastar::format("GET /compaction_manager/compactions HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", cfg.remote_host);
            out.write(req).get();
            out.flush().get();
            sstring resp;
            while (true) {
                auto buf = in.read().get();
                if (!buf) {
                    break;
                }
                resp.append(buf.get(), buf.size());
            }
            auto pos = resp.find("\r\n\r\n");
            if (pos != sstring::npos) {
                auto body = resp.substr(pos + 4);
                boost::algorithm::trim(body);
                if (body == "[]") {
                    if (attempt) {
                        std::cout << "Compactions drained after " << attempt << " polls" << std::endl;
                    }
                    return;
                } else if (!announced) {
                    std::cout << "Waiting for compactions to end..." << std::endl;
                    announced = true;
                }
            }
        } catch (...) {
            // Ignore and retry
        }
        sleep(100ms).get();
    }
    throw std::runtime_error("Timed out waiting for compactions to drain (endpoint did not return empty JSON array)");
}

// Sends an HTTP request to the REST API of a node; returns the status code
// and the body.
static future<std::pair<int, sstring>> rest_call(sstring host, sstring method, sstring path) {
    auto cs = co_await connect(socket_address{net::inet_address{sstring(host)}, 10000});
    auto in = cs.input();
    auto out = cs.output();
    std::exception_ptr ep;
    sstring resp;
    try {
        co_await out.write(seastar::format("{} {} HTTP/1.1\r\nHost: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", method, path, host));
        co_await out.flush();
        while (auto buf = co_await in.read()) {
            resp.append(buf.get(), buf.size());
        }
    } catch (...) {
        ep = std::current_exception();
    }
    co_await out.close();
    co_await in.close();
    if (ep) {
        std::rethrow_exception(ep);
    }
    // "HTTP/1.1 200 OK"
    auto sp = resp.find(' ');
    int code = sp == sstring::npos ? 0 : std::atoi(resp.c_str() + sp + 1);
    auto body = resp.find("\r\n\r\n");
    co_return std::pair(code, body == sstring::npos ? sstring() : resp.substr(body + 4));
}

// Sends an HTTP request to the REST API of a node and returns the status line.
static future<sstring> rest_request(std::string_view host, std::string_view method, std::string_view path) {
    auto cs = co_await connect(socket_address{net::inet_address{sstring(host)}, 10000});
    auto in = cs.input();
    auto out = cs.output();
    std::exception_ptr ep;
    sstring resp;
    try {
        co_await out.write(seastar::format("{} {} HTTP/1.1\r\nHost: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", method, path, host));
        co_await out.flush();
        while (auto buf = co_await in.read()) {
            resp.append(buf.get(), buf.size());
        }
    } catch (...) {
        ep = std::current_exception();
    }
    co_await out.close();
    co_await in.close();
    if (ep) {
        std::rethrow_exception(ep);
    }
    auto eol = resp.find("\r\n");
    auto body = resp.find("\r\n\r\n");
    co_return resp.substr(0, eol) + (body == sstring::npos ? "" : " " + resp.substr(body + 4, 300));
}

// Runs the topology operations of --topology at their times.  Under faults
// an operation may fail: that is logged, not a test failure (the oracles
// judge the data).
static future<> run_topology_ops(raw_cql_test_config cfg) {
    auto start = std::chrono::steady_clock::now();
    for (auto& t : cfg.topology_ops) {
        co_await sleep(std::max(std::chrono::steady_clock::duration::zero(),
                start + std::chrono::seconds(t.at_seconds) - std::chrono::steady_clock::now()));
        fmt::print("Topology: {} {} starts\n", t.op, t.host);
        try {
            sstring status;
            if (t.op == "decommission") {
                status = co_await rest_request(t.host, "POST", "/storage_service/decommission");
            } else {
                throw std::runtime_error("unknown topology operation");
            }
            fmt::print("Topology: {} {}: {}\n", t.op, t.host, status);
        } catch (...) {
            fmt::print("Topology: {} {} failed: {}\n", t.op, t.host, std::current_exception());
        }
    }
}

// Thread-local connection pool state extracted so that initialization can be performed
// outside of the timed body passed to time_parallel (avoids depressing the first TPS sample).
static thread_local std::vector<std::unique_ptr<raw_cql_connection>> tl_conns;

static future<> prepare_thread_connections(const raw_cql_test_config& cfg) {
    SCYLLA_ASSERT(tl_conns.empty());
    tl_conns.reserve(cfg.connections_per_shard);
    for (unsigned i = 0; i < cfg.connections_per_shard; ++i) {
        connected_socket cs;
        for (int attempt = 0; attempt < 200; ++attempt) {
            try {
                cs = co_await connect(pick_coordinator(cfg));
            } catch (...) {
                cs = connected_socket();
            }
            if (cs) {
                break;
            }
            co_await sleep(std::chrono::milliseconds(25));
        }
        if (!cs) {
            throw std::runtime_error("Failed to connect to native transport port");
        }
        auto c = make_connection(std::move(cs), cfg);
        std::exception_ptr ep;
        try {
            co_await c->startup();
            co_await c->prepare_statements(cfg.tables);
        } catch (...) {
            ep = std::current_exception();
        }
        if (ep) {
            // Drain the reader fiber before c is destroyed; otherwise the
            // in-flight socket read is torn down under the closing fd.
            co_await c->stop();
            std::rethrow_exception(ep);
        }
        tl_conns.push_back(std::move(c));
    }
}

static void prepopulate(const raw_cql_test_config& cfg) {
    try {
        if (cfg.create_non_superuser) {
            connected_socket superuser_cs;
            for (int attempt = 0; attempt < 200; ++attempt) {
                try {
                    superuser_cs = connect(pick_coordinator(cfg)).get();
                } catch (...) {
                    superuser_cs = connected_socket();
                }
                if (superuser_cs) {
                    break;
                }
                sleep(std::chrono::milliseconds(25)).get();
            }
            if (!superuser_cs) {
                throw std::runtime_error("populate phase: failed to connect as superuser");
            }
            raw_cql_connection superuser_conn(std::move(superuser_cs), sstring(cfg.username), sstring(cfg.password), false);
            try {
                superuser_conn.startup().get();
                ensure_schema(superuser_conn, cfg.tables, cfg.replication_factor, cfg.keyspace_options).get();
                create_role_with_permissions(superuser_conn, non_superuser_name, non_superuser_password, cfg.tables).get();
            } catch (...) {
                superuser_conn.stop().get();
                throw;
            }
            superuser_conn.stop().get();
            std::cout << "Created role '" << non_superuser_name << "' with SELECT, MODIFY permissions on all tables" << std::endl;
        }

        // Partitions written so far, over all tables.  With
        // --continue-after-error, a failure (the server restarting, a
        // connection reset: see scripts/determinism) reconnects and goes on
        // from where it stopped.
        uint64_t done = 0;
        for (int round = 0;; ++round) {
            connected_socket cs;
            for (int attempt = 0; attempt < 200; ++attempt) {
                try {
                    cs = connect(pick_coordinator(cfg)).get();
                } catch (...) {
                    cs = connected_socket();
                }
                if (cs) {
                    break;
                }
                sleep(std::chrono::milliseconds(25)).get();
            }
            if (!cs) {
                // The server may be down for a while (simulated crashes).
                if (!cfg.continue_after_error || round == 6000) {
                    throw std::runtime_error("populate phase: failed to connect");
                }
                sleep(std::chrono::milliseconds(100)).get();
                continue;
            }
            auto conn = make_connection(std::move(cs), cfg);
            std::exception_ptr ep;
            try {
                conn->startup().get();
                if (!cfg.create_non_superuser) {
                    ensure_schema(*conn, cfg.tables, cfg.replication_factor, cfg.keyspace_options).get();
                }
                conn->prepare_statements(cfg.tables).get();
                for (; done < uint64_t(cfg.tables) * cfg.partitions; ++done) {
                    conn->write_one(done / cfg.partitions, done % cfg.partitions).get();
                }
            } catch (...) {
                ep = std::current_exception();
            }
            try {
                conn->stop().get();
            } catch (...) {
                if (!ep) {
                    ep = std::current_exception();
                }
            }
            if (!ep) {
                break;
            }
            // Up to 10 minutes: servers may be down for a while.
            if (!cfg.continue_after_error || round == 6000) {
                std::rethrow_exception(ep);
            }
            fmt::print(std::cerr, "Population: {}; reconnecting\n", ep);
            sleep(std::chrono::milliseconds(100)).get();
        }
        std::cout << "Pre-populated " << cfg.partitions << " partitions" << std::endl;
    } catch (...) {
        fmt::print(std::cerr, "Population failed: {}\n", std::current_exception());
        throw;
    }
}

static void wait_for_cql(const raw_cql_test_config& cfg, abort_source& as) {
    for (int attempt = 0; attempt < 3000; ++attempt) {
        as.check();
        try {
            auto cs = connect(pick_coordinator(cfg)).get();
            auto conn = make_connection(std::move(cs), cfg);
            // Always stop the connection (joining its reader fiber) before it is
            // destroyed, even if startup() throws: destroying the connection
            // while the reader still has a socket read in flight closes the fd
            // from under that read, which aborts (EBADF) or corrupts the reactor.
            auto stop_conn = defer([&] () noexcept { conn->stop().get(); });
            conn->startup().get();
            return;
        } catch (...) {
        }
        sleep_abortable(std::chrono::milliseconds(100), as).get();
        if (attempt >= 100 && attempt % 10 == 0) {
            std::cout << format("Retrying connect to cql port (attempt {})", attempt+1) << std::endl;
        }
    }
    throw std::runtime_error("Timed out waiting for cql port to become ready");
}

// Reads back every partition the population wrote (and acknowledged) and
// reports those that a successful read does not return: with writes and
// reads at QUORUM and a durable commit log, that is data loss.  Reads that
// fail are retried on a new connection (servers may be restarting).
static void verify_population(const raw_cql_test_config& cfg) {
    uint64_t total = uint64_t(cfg.tables) * cfg.partitions, missing = 0, failed_reads = 0;
    uint64_t next = 0;
    while (next < total) {
        connected_socket cs;
        try {
            cs = connect(pick_coordinator(cfg)).get();
        } catch (...) {
            ++failed_reads;
            if (failed_reads > 10000) {
                throw std::runtime_error("verify phase: too many failures");
            }
            sleep(std::chrono::milliseconds(100)).get();
            continue;
        }
        auto conn = make_connection(std::move(cs), cfg);
        try {
            conn->startup().get();
            conn->prepare_statements(cfg.tables).get();
            for (; next < total; ++next) {
                int32_t rows;
                if (cfg.workload == "register") {
                    auto value = conn->read_register(next / cfg.partitions, next % cfg.partitions).get();
                    rows = value ? 1 : 0;
                    check_register(cfg, next, registers[next], value, "at the end");
                } else {
                    rows = conn->read_one(next / cfg.partitions, next % cfg.partitions).get();
                }
                if (rows == 0) {
                    ++missing;
                    fmt::print(std::cerr, "DATA LOSS: table {} partition {} is missing\n", next / cfg.partitions, next % cfg.partitions);
                }
            }
        } catch (...) {
            ++failed_reads;
            fmt::print(std::cerr, "Verify: {}; reconnecting\n", std::current_exception());
            if (failed_reads > 10000) {
                conn->stop().get();
                throw std::runtime_error("verify phase: too many failures");
            }
        }
        try {
            conn->stop().get();
        } catch (...) {
        }
        if (next < total) {
            sleep(std::chrono::milliseconds(100)).get();
        }
    }
    fmt::print("Verified {} partitions: {} missing ({} failed reads retried)\n", total, missing, failed_reads);
    if (missing) {
        throw std::runtime_error(fmt::format("DATA LOSS: {} of {} acknowledged partitions are missing", missing, total));
    }
    if (stale_reads) {
        throw std::runtime_error(fmt::format("STALE READ: {} reads returned a value never written last", stale_reads.load()));
    }
}


// ---- The mixed workload -----------------------------------------------------
//
// Realistic traffic for a simulated cluster: a few concurrent workers (3 to 6),
// each on its own connection to a random coordinator, pausing a decided time
// between operations, so that requests are always in flight, at different
// stages.  Each operation and key is drawn from the simulation's decisions
// (utils::random_seed() seeds the engine), so mutating those decisions
// mutates the API traffic too, as Zest mutates the bytes a generator draws.
//
// Every operation has an oracle that holds under concurrency, faults and
// timeouts.  Each partition of ks.cf0 is a register owned by one worker,
// which writes it with increasing versions (a version is either a value or a
// delete); any worker may read any register.  A read must return a version
// at least the last one acknowledged before it started, and at most the last
// one attempted before it ended; a missing row (or, with LWT, a null value)
// must be a delete among those.  Counters: a read is between the sums of the
// acknowledged and of the attempted increments.

struct mixed_key {
    uint64_t attempted = 0;
    uint64_t acked = 0;
    std::set<uint64_t> deletes;
};

struct mixed_counter {
    int64_t attempted = 0;
    int64_t acked = 0;
};

// What a read of a register returned.
struct mixed_observed {
    enum { missing, null, value } kind;
    uint64_t version = 0;
};

static std::string_view observed_kind(const mixed_observed& o) {
    return o.kind == mixed_observed::missing ? "no row" : o.kind == mixed_observed::null ? "null" : "a value";
}

static std::vector<std::vector<std::optional<sstring>>> parse_rows(const temporary_buffer<char>& payload, unsigned columns) {
    std::vector<std::vector<std::optional<sstring>>> rows;
    auto off = raw_cql_connection::rows_count_offset(payload);
    if (!off) {
        throw std::runtime_error("not a ROWS result");
    }
    const char* p = payload.get();
    auto n = read_be<int32_t>(p + off);
    off += 4;
    for (int32_t r = 0; r < n; ++r) {
        auto& row = rows.emplace_back();
        for (unsigned c = 0; c < columns; ++c) {
            if (payload.size() < off + 4) {
                throw std::runtime_error("short row");
            }
            auto len = read_be<int32_t>(p + off);
            off += 4;
            if (len < 0) {
                row.emplace_back(std::nullopt);
            } else {
                if (payload.size() < off + len) {
                    throw std::runtime_error("short cell");
                }
                row.emplace_back(sstring(p + off, len));
                off += len;
            }
        }
    }
    return rows;
}

static mixed_observed observe(const std::optional<sstring>& c0) {
    if (!c0) {
        return {mixed_observed::null};
    }
    // The population's value is not a version: version 0.
    return {mixed_observed::value, c0->size() == 8 ? read_be<uint64_t>(c0->data()) : 0};
}

static bool lwt_applied(const temporary_buffer<char>& payload) {
    auto off = raw_cql_connection::rows_count_offset(payload);
    if (!off || read_be<int32_t>(payload.get() + off) < 1 || payload.size() < off + 9) {
        throw std::runtime_error("LWT: no [applied] in the result");
    }
    return read_be<int32_t>(payload.get() + off + 4) == 1 && payload[off + 8] != 0;
}

class mixed_workload {
    const raw_cql_test_config& _cfg;
    const bool _lwt;
    const bool _strong;
    const bool _plain;
    unsigned _workers = 0;
    std::vector<mixed_key> _keys;
    std::vector<mixed_counter> _counters;
    bool _counters_on = true;
    unsigned _schema_changes = 0;
    std::chrono::steady_clock::time_point _deadline;
    // Operation weights, in the order of op.
    enum op { write, read, del, batch, scan, counter_write, counter_read, schema, op_count };
    static constexpr const char* op_names[op_count] = {"write", "read", "delete", "batch", "scan", "counter_write",
            "counter_read", "schema"};
    // Per mille: schema changes are rare.
    std::array<unsigned, op_count> _weights = {350, 300, 50, 80, 70, 60, 40, 1};
    std::array<uint64_t, op_count> _done{};
    uint64_t _errors = 0;
    // Errors by kind (the message without its digits), to tell what failed.
    std::map<std::string, uint64_t> _error_kinds;

    // Statements re-prepared after the server dropped them (on schema
    // changes), as a driver does: not errors.
    uint64_t _reprepares = 0;

    void note_error(const char* what, std::exception_ptr ep) {
        auto msg = fmt::format("{}: {}", what, ep);
        if (msg.find("No prepared statement with ID") != std::string::npos) {
            ++_reprepares;
            return;
        }
        ++_errors;
        std::string kind;
        for (char c : msg) {
            if (!std::isdigit(static_cast<unsigned char>(c))) {
                kind += c;
            }
        }
        kind.resize(std::min<size_t>(kind.size(), 200));
        ++_error_kinds[kind];
    }
    uint64_t _acks = 0;
    uint64_t _checks = 0;
    uint64_t _sweeps = 0;
    // Maintenance operations done and failed, by name.
    std::map<std::string, std::pair<uint64_t, uint64_t>> _maintenance;

    struct conn {
        std::unique_ptr<raw_cql_connection> c;
        sstring read, del, scan, counter_write, counter_read;
        socket_address coordinator;
    };
    // MIXED_TRACE=1: one line per counter operation, for debugging.
    const bool _trace = std::getenv("MIXED_TRACE") != nullptr;

    void trace(conn& k, unsigned w, std::string_view what) const {
        if (_trace) {
            fmt::print("TRACE {} w{} {} {}\n", std::chrono::steady_clock::now().time_since_epoch().count(), w,
                    k.coordinator, what);
        }
    }

public:
    explicit mixed_workload(const raw_cql_test_config& cfg)
        : _cfg(cfg)
        , _lwt(cfg.lwt)
        , _strong(cfg.keyspace_options.find("consistency") != std::string::npos)
        , _plain(!_lwt && !_strong)
        , _keys(cfg.partitions)
        , _counters(64) {
        if (!cfg.mix.empty()) {
            auto& names = op_names;
            std::vector<std::string> items;
            boost::split(items, cfg.mix, boost::is_any_of(","));
            for (auto& item : items) {
                auto eq = item.find('=');
                auto it = std::find(std::begin(names), std::end(names), item.substr(0, eq));
                if (eq == std::string::npos || it == std::end(names)) {
                    throw std::invalid_argument(fmt::format("bad --mix item {}", item));
                }
                _weights[it - std::begin(names)] = std::stoul(item.substr(eq + 1));
            }
        }
        if (!_plain) {
            // Conditional batches must be single-partition; strongly
            // consistent tables take no client timestamps.
            _weights[batch] = 0;
        }
        if (_strong) {
            _weights[scan] = 0;
        }
    }

    future<> run() {
        _workers = _cfg.workers ? _cfg.workers : 3 + tests::random::get_int<unsigned>(3);
        co_await setup();
        _deadline = std::chrono::steady_clock::now() + std::chrono::seconds(_cfg.duration_in_seconds);
        // The workers, then (by index) the sweeper and maintenance.
        co_await parallel_for_each(std::views::iota(0u, _workers + 2), [this] (unsigned w) {
            if (w == _workers) {
                return _cfg.sweep ? sweeper() : make_ready_future<>();
            }
            if (w == _workers + 1) {
                return _cfg.maintenance ? maintenance() : make_ready_future<>();
            }
            return worker(w);
        });
        report();
        co_await verify();
    }

private:
    future<conn> connect_one() {
        auto addr = pick_coordinator(_cfg);
        auto cs = co_await connect(addr);
        conn k{make_connection(std::move(cs), _cfg)};
        k.coordinator = addr;
        std::exception_ptr ep;
        try {
            co_await k.c->startup();
            co_await k.c->prepare_statements(_cfg.tables);
            k.read = co_await k.c->prepare_query("SELECT c0 FROM ks.cf0 WHERE pk = ?");
            k.del = co_await k.c->prepare_query(_lwt ? "UPDATE ks.cf0 SET c0 = null WHERE pk = ? IF EXISTS"
                    : "DELETE FROM ks.cf0 WHERE pk = ?");
            if (_weights[scan]) {
                k.scan = co_await k.c->prepare_query("SELECT pk, c0 FROM ks.cf0 WHERE token(pk) >= ? LIMIT ?");
            }
            if (_counters_on) {
                k.counter_write = co_await k.c->prepare_query("UPDATE ks.counters SET c = c + ? WHERE pk = ?");
                k.counter_read = co_await k.c->prepare_query("SELECT c FROM ks.counters WHERE pk = ?");
            }
        } catch (...) {
            ep = std::current_exception();
        }
        if (ep) {
            co_await k.c->stop();
            std::rethrow_exception(ep);
        }
        co_return k;
    }

    future<> setup() {
        for (int attempt = 0;; ++attempt) {
            try {
                auto k = co_await connect_one_basic();
                std::exception_ptr ep;
                try {
                    co_await k->query_simple("CREATE TABLE IF NOT EXISTS ks.counters (pk blob PRIMARY KEY, c counter)");
                } catch (...) {
                    ep = std::current_exception();
                }
                co_await k->stop();
                if (ep) {
                    // E.g. not on strongly consistent tables.
                    fmt::print("Mixed: no counters: {}\n", ep);
                    _counters_on = false;
                    _weights[counter_write] = _weights[counter_read] = 0;
                }
                co_return;
            } catch (...) {
                if (attempt > 600) {
                    throw;
                }
            }
            co_await sleep(std::chrono::milliseconds(100));
        }
    }

    future<std::unique_ptr<raw_cql_connection>> connect_one_basic() {
        auto cs = co_await connect(pick_coordinator(_cfg));
        auto c = make_connection(std::move(cs), _cfg);
        std::exception_ptr ep;
        try {
            co_await c->startup();
        } catch (...) {
            ep = std::current_exception();
        }
        if (ep) {
            co_await c->stop();
            std::rethrow_exception(ep);
        }
        co_return c;
    }

    op pick() {
        unsigned total = 0;
        for (auto w : _weights) {
            total += w;
        }
        auto r = tests::random::get_int<unsigned>(total - 1);
        for (unsigned i = 0; i < op_count; ++i) {
            if (r < _weights[i]) {
                return op(i);
            }
            r -= _weights[i];
        }
        return write;
    }

    // A register this worker owns (partition % workers == worker).
    uint64_t own_key(unsigned w) {
        auto n = (_keys.size() - w + _workers - 1) / _workers;
        return w + _workers * tests::random::get_int<uint64_t>(n - 1);
    }

    std::optional<int64_t> client_ts(uint64_t version) const {
        return _plain ? std::optional<int64_t>((int64_t(1) << 52) + int64_t(version)) : std::nullopt;
    }

    void check(uint64_t idx, const mixed_observed& o, uint64_t lo, uint64_t hi, std::string_view when) {
        auto& k = _keys[idx];
        ++_checks;
        bool ok;
        if (o.kind == mixed_observed::value) {
            ok = lo <= o.version && o.version <= hi && !k.deletes.contains(o.version);
        } else {
            auto it = k.deletes.lower_bound(lo);
            ok = it != k.deletes.end() && *it <= hi;
        }
        if (!ok) {
            ++stale_reads;
            fmt::print(std::cerr, "STALE READ: table 0 partition {} {}: read {} {}, acknowledged {}, attempted {}, deletes {}\n",
                    idx, when, observed_kind(o), o.version, lo, hi, k.deletes);
        }
    }

    future<mixed_observed> read_key(conn& k, uint64_t idx) {
        auto payload = co_await k.c->execute_prepared_values(k.read, {make_key(idx)},
                _lwt ? std::optional<uint16_t>(0x0008) : std::nullopt);
        auto rows = parse_rows(payload, 1);
        co_return rows.empty() ? mixed_observed{mixed_observed::missing} : observe(rows[0][0]);
    }

    future<> do_op(conn& k, unsigned w, op o) {
        switch (o) {
        case write: {
            auto idx = own_key(w);
            auto& key = _keys[idx];
            auto v = ++key.attempted;
            if (co_await k.c->write_register(0, idx, v)) {
                key.acked = v;
                ++_acks;
            }
            break;
        }
        case del: {
            auto idx = own_key(w);
            auto& key = _keys[idx];
            auto v = ++key.attempted;
            key.deletes.insert(v);
            if (_lwt) {
                if (!lwt_applied(co_await k.c->execute_prepared_values(k.del, {make_key(idx)}))) {
                    break;
                }
            } else if (_plain) {
                // The timestamp as the plain writes pass theirs (the protocol's
                // default timestamp): USING TIMESTAMP that far ahead is rejected
                // (restrict_future_timestamp).
                co_await k.c->execute_prepared_values(k.del, {make_key(idx)}, std::nullopt, client_ts(v));
            } else {
                co_await k.c->execute_prepared_values(k.del, {make_key(idx)});
            }
            key.acked = v;
            ++_acks;
            break;
        }
        case batch: {
            // Two of this worker's registers in one batch.
            auto a = own_key(w), b = own_key(w);
            if (a == b) {
                co_return co_await do_op(k, w, write);
            }
            auto va = ++_keys[a].attempted, vb = ++_keys[b].attempted;
            co_await k.c->query_simple(fmt::format("BEGIN {}BATCH "
                    "INSERT INTO ks.cf0 (pk, c0) VALUES (0x{}, 0x{}) USING TIMESTAMP {}; "
                    "INSERT INTO ks.cf0 (pk, c0) VALUES (0x{}, 0x{}) USING TIMESTAMP {}; APPLY BATCH",
                    tests::random::get_int<unsigned>(1) ? "" : "UNLOGGED ",
                    to_hex(make_key(a)), to_hex(make_key(va)), *client_ts(va),
                    to_hex(make_key(b)), to_hex(make_key(vb)), *client_ts(vb)));
            _keys[a].acked = va;
            _keys[b].acked = vb;
            _acks += 2;
            break;
        }
        case read: {
            auto idx = tests::random::get_int<uint64_t>(_keys.size() - 1);
            auto lo = _keys[idx].acked;
            auto obs = co_await read_key(k, idx);
            check(idx, obs, lo, _keys[idx].attempted, "in a read");
            break;
        }
        case scan: {
            std::vector<uint64_t> lo(_keys.size());
            for (size_t i = 0; i < _keys.size(); ++i) {
                lo[i] = _keys[i].acked;
            }
            int64_t token = int64_t(tests::random::get_int<uint64_t>(std::numeric_limits<uint64_t>::max()));
            int32_t limit = 1 + tests::random::get_int<int32_t>(49);
            sstring tok(sstring::initialized_later(), 8), lim(sstring::initialized_later(), 4);
            write_be<int64_t>(tok.begin(), token);
            write_be<int32_t>(lim.begin(), limit);
            auto rows = parse_rows(co_await k.c->execute_prepared_values(k.scan, {tok, lim}), 2);
            for (auto& row : rows) {
                if (!row[0] || row[0]->size() != 8) {
                    continue;
                }
                auto idx = read_be<uint64_t>(row[0]->data());
                if (idx < _keys.size()) {
                    check(idx, observe(row[1]), lo[idx], _keys[idx].attempted, "in a range scan");
                }
            }
            break;
        }
        case counter_write: {
            auto n = (_counters.size() - w + _workers - 1) / _workers;
            auto idx = w + _workers * tests::random::get_int<uint64_t>(n - 1);
            int64_t delta = 1 + tests::random::get_int<int64_t>(4);
            _counters[idx].attempted += delta;
            sstring d(sstring::initialized_later(), 8);
            write_be<int64_t>(d.begin(), delta);
            trace(k, w, fmt::format("counter {} +{} starts", idx, delta));
            try {
                co_await k.c->execute_prepared_values(k.counter_write, {d, make_key(idx)}, std::optional<uint16_t>(0x0004));
            } catch (...) {
                trace(k, w, fmt::format("counter {} +{} failed: {}", idx, delta, std::current_exception()));
                throw;
            }
            _counters[idx].acked += delta;
            trace(k, w, fmt::format("counter {} +{} acked, sum {}", idx, delta, _counters[idx].acked));
            break;
        }
        case counter_read: {
            auto idx = tests::random::get_int<uint64_t>(_counters.size() - 1);
            auto lo = _counters[idx].acked;
            auto rows = parse_rows(co_await k.c->execute_prepared_values(k.counter_read, {make_key(idx)},
                    std::optional<uint16_t>(0x0004)), 1);
            int64_t v = rows.empty() || !rows[0][0] || rows[0][0]->size() != 8 ? 0 : read_be<int64_t>(rows[0][0]->data());
            auto hi = _counters[idx].attempted;
            trace(k, w, fmt::format("counter {} read {} (acked at start {}, attempted {})", idx, v, lo, hi));
            ++_checks;
            if (v < lo || v > hi) {
                ++stale_reads;
                fmt::print(std::cerr, "STALE READ: counter {}: read {}, acknowledged sum {}, attempted sum {}\n", idx, v, lo, hi);
            }
            break;
        }
        case schema:
            // A schema change under traffic.
            co_await k.c->query_simple(fmt::format("ALTER TABLE ks.cf0 ADD x{} blob", _schema_changes++));
            break;
        case op_count:
            break;
        }
    }

    future<> worker(unsigned w) {
        std::optional<conn> k;
        while (std::chrono::steady_clock::now() < _deadline) {
            if (!k) {
                std::exception_ptr failed;
                try {
                    k = co_await connect_one();
                } catch (...) {
                    failed = std::current_exception();
                }
                if (failed) {
                    note_error("connect", failed);
                    co_await sleep(std::chrono::milliseconds(50 + tests::random::get_int<unsigned>(50)));
                    continue;
                }
            }
            auto o = pick();
            std::exception_ptr ep;
            try {
                co_await do_op(*k, w, o);
                ++_done[o];
            } catch (...) {
                ep = std::current_exception();
            }
            if (ep) {
                // The connection may be broken: start over on another one.
                note_error(op_names[o], ep);
                co_await k->c->stop();
                k.reset();
                co_await sleep(std::chrono::milliseconds(20 + tests::random::get_int<unsigned>(80)));
                continue;
            }
            // A decided pause, so that the workers drift apart.
            co_await sleep(std::chrono::microseconds(tests::random::get_int<unsigned>(3000)));
        }
        if (k) {
            co_await k->c->stop();
        }
    }

    // Reads every register over and over while the workload runs: what any
    // read checks, for every partition, again and again (flushes,
    // compactions, repairs and topology changes happen in between).
    future<> sweeper() {
        std::optional<conn> k;
        uint64_t next = 0;
        while (std::chrono::steady_clock::now() < _deadline) {
            if (!k) {
                std::exception_ptr failed;
                try {
                    k = co_await connect_one();
                } catch (...) {
                    failed = std::current_exception();
                }
                if (failed) {
                    note_error("connect", failed);
                    co_await sleep(std::chrono::milliseconds(50 + tests::random::get_int<unsigned>(50)));
                    continue;
                }
            }
            std::exception_ptr ep;
            try {
                auto lo = _keys[next].acked;
                auto obs = co_await read_key(*k, next);
                check(next, obs, lo, _keys[next].attempted, "in a sweep");
            } catch (...) {
                ep = std::current_exception();
            }
            if (ep) {
                note_error("sweep", ep);
                co_await k->c->stop();
                k.reset();
                co_await sleep(std::chrono::milliseconds(20 + tests::random::get_int<unsigned>(80)));
                continue;
            }
            if (++next == _keys.size()) {
                next = 0;
                ++_sweeps;
            }
            co_await sleep(std::chrono::microseconds(tests::random::get_int<unsigned>(1000)));
        }
        if (k) {
            co_await k->c->stop();
        }
    }

    // One maintenance operation (0: flush, 1: major compaction, 2: repair);
    // the final status code and body.  Static: it may outlive the workload.
    static future<std::pair<int, sstring>> maintenance_op(sstring host, unsigned o, bool tablets) {
        if (o == 0) {
            co_return co_await rest_call(host, "POST", "/storage_service/keyspace_flush/ks");
        }
        if (o == 1) {
            co_return co_await rest_call(host, "POST", "/storage_service/keyspace_compaction/ks");
        }
        if (tablets) {
            co_return co_await rest_call(host, "POST",
                    "/storage_service/tablets/repair?ks=ks&table=cf0&tokens=all&await_completion=true");
        }
        auto [code, body] = co_await rest_call(host, "POST", "/storage_service/repair_async/ks");
        if (code != 200) {
            co_return std::pair(code, body);
        }
        auto id = body;
        boost::algorithm::trim(id);
        // Waits up to 60 s per poll.
        do {
            std::tie(code, body) = co_await rest_call(host, "GET",
                    seastar::format("/storage_service/repair_status/?id={}&timeout=60", id));
        } while (code == 200 && body.find("RUNNING") != sstring::npos);
        co_return std::pair(code == 200 && body.find("SUCCESSFUL") == sstring::npos ? 0 : code, body);
    }

    // Maintenance under traffic, as an operator would run it: every 2 to 10
    // virtual seconds a flush, a major compaction or a repair of the
    // keyspace on a random server.  An operation that fails (e.g. a repair
    // across a node that stalls) is reported, not an error of the workload:
    // the oracles judge the data.
    future<> maintenance() {
        const bool tablets = _cfg.keyspace_options.find("tablets") != std::string::npos;
        std::vector<std::string> hosts = _cfg.coordinators;
        if (hosts.empty()) {
            hosts.push_back(_cfg.remote_host);
        }
        static constexpr const char* names[] = {"flush", "compaction", "repair"};
        while (true) {
            co_await sleep(std::chrono::milliseconds(2000 + tests::random::get_int<unsigned>(8000)));
            if (std::chrono::steady_clock::now() >= _deadline) {
                break;
            }
            sstring host = hosts[tests::random::get_int<size_t>(hosts.size() - 1)];
            // No repair of strongly consistent tablets: it aborts the
            // replicas (on_internal_error "unexpected transition stage
            // repair of a strongly consistent tablet"), found here.
            auto o = tests::random::get_int<unsigned>(_strong ? 1 : 2);
            std::exception_ptr ep;
            int code = 0;
            sstring body;
            try {
                // A server that stalls or leaves must not hold up the end
                // of the workload: give up waiting (the request goes on).
                auto limit = std::min(std::chrono::steady_clock::now() + std::chrono::seconds(300),
                        _deadline + std::chrono::seconds(30));
                std::tie(code, body) = co_await with_timeout(limit, maintenance_op(host, o, tablets));
            } catch (...) {
                ep = std::current_exception();
            }
            auto& [done, failed] = _maintenance[names[o]];
            if (!ep && code == 200) {
                ++done;
                fmt::print("Maintenance: {} on {}\n", names[o], host);
            } else {
                ++failed;
                fmt::print("Maintenance: {} on {} failed: {}\n", names[o], host,
                        ep ? fmt::format("{}", ep) : fmt::format("{} {}", code, body.substr(0, 200)));
            }
        }
    }

    void report() {
        fmt::print("Mixed: {} workers; writes {}, reads {}, deletes {}, batches {}, scans {}, counter writes {},"
                " counter reads {}, schema changes {}; {} errors\n", _workers, _done[write], _done[read], _done[del],
                _done[batch], _done[scan], _done[counter_write], _done[counter_read], _done[schema], _errors);
        fmt::print("Register: {} writes acknowledged, {} reads checked during the workload\n", _acks, _checks);
        fmt::print("Re-prepared: {} times\n", _reprepares);
        if (_cfg.sweep) {
            fmt::print("Sweeps: {} of all registers\n", _sweeps);
        }
        for (auto& [name, n] : _maintenance) {
            fmt::print("Maintenance done: {} {}, {} failed\n", name, n.first, n.second);
        }
        for (auto& [kind, n] : _error_kinds) {
            fmt::print("Errors: {} x {}\n", n, kind);
        }
    }

    // Reads every register and counter at the end.
    future<> verify() {
        uint64_t next = 0, failures = 0, missing = 0;
        size_t next_counter = 0;
        while (next < _keys.size() || (_counters_on && next_counter < _counters.size())) {
            std::optional<conn> k;
            try {
                k = co_await connect_one();
                for (; next < _keys.size(); ++next) {
                    auto& key = _keys[next];
                    auto obs = co_await read_key(*k, next);
                    if (obs.kind != mixed_observed::value && key.deletes.empty()) {
                        ++missing;
                        fmt::print(std::cerr, "DATA LOSS: table 0 partition {} is missing (acknowledged version {})\n", next, key.acked);
                    } else {
                        check(next, obs, key.acked, key.attempted, "at the end");
                    }
                }
                for (; _counters_on && next_counter < _counters.size(); ++next_counter) {
                    auto& c = _counters[next_counter];
                    auto rows = parse_rows(co_await k->c->execute_prepared_values(k->counter_read, {make_key(next_counter)},
                            std::optional<uint16_t>(0x0004)), 1);
                    int64_t v = rows.empty() || !rows[0][0] || rows[0][0]->size() != 8 ? 0 : read_be<int64_t>(rows[0][0]->data());
                    ++_checks;
                    if (v < c.acked || v > c.attempted) {
                        ++stale_reads;
                        fmt::print(std::cerr, "STALE READ: counter {} at the end: read {}, acknowledged sum {}, attempted sum {}\n",
                                next_counter, v, c.acked, c.attempted);
                    }
                }
            } catch (...) {
                if (++failures > 10000) {
                    throw std::runtime_error("verify phase: too many failures");
                }
            }
            if (k) {
                co_await k->c->stop();
            }
            if (next < _keys.size() || (_counters_on && next_counter < _counters.size())) {
                co_await sleep(std::chrono::milliseconds(100));
            }
        }
        fmt::print("Verified {} partitions: {} missing ({} failed reads retried)\n", _keys.size(), missing, failures);
        if (missing) {
            throw std::runtime_error(fmt::format("DATA LOSS: {} acknowledged partitions are missing", missing));
        }
        if (stale_reads) {
            throw std::runtime_error(fmt::format("STALE READ: {} reads returned a value never written last", stale_reads.load()));
        }
    }
};

static void workload_main(const raw_cql_test_config& cfg, sharded<abort_source>* as) {
    fmt::print("Running test with config: {}\n", cfg);
    auto cleanup = defer([] noexcept {
        // Cleanup thread-local connections to avoid destruction issues at exit
        smp::invoke_on_all([] noexcept {
            return parallel_for_each(tl_conns, [](std::unique_ptr<raw_cql_connection>& c) {
                    return c->stop();
            }).then([] {
                tl_conns.clear();
            });
        }).get();
    });
    wait_for_cql(cfg, as->local());
    if (seastar::sim::active()) {
        // Keys follow the simulation's seed, not the engine's default one.
        smp::invoke_on_all([] {
            seastar::testing::local_random_engine.seed(utils::random_seed());
        }).get();
    }
    if (cfg.workload != "connect") {
        prepopulate(cfg);
    }
    // Every partition is populated: a register reading 0.
    registers.assign(uint64_t(cfg.tables) * cfg.partitions, register_state{});
    try {
        wait_for_compactions(cfg);
    } catch (...) {
        fmt::print(std::cerr, "Compaction wait failed: {}\n", std::current_exception());
        throw;
    }
    if (!cfg.connection_per_request && cfg.workload != "connect") {
        // Warm up: establish all per-thread connections before measurement.
        try {
            auto shared_cfg = make_lw_shared<raw_cql_test_config>(cfg);
            smp::invoke_on_all([shared_cfg] {
                return prepare_thread_connections(*shared_cfg);
            }).get();
        } catch (...) {
            fmt::print(std::cerr, "Connection preparation failed: {}\n", std::current_exception());
            throw;
        }
    }
    auto topology = run_topology_ops(cfg);
    if (cfg.workload == "mixed") {
        mixed_workload(cfg).run().get();
        topology.get();
        return;
    }
    auto results = time_parallel([cfg, as] () -> future<> {
        as->local().check();
        if (cfg.connection_per_request || cfg.workload == "connect") {
            co_await run_one_with_new_connection(cfg);
        } else {
            static thread_local size_t idx = 0;
            // Round-robin over thread-local connections
            auto& c = *tl_conns[idx++ % tl_conns.size()];
            co_await do_request(c, cfg);
        }
    }, cfg.concurrency_per_connection * cfg.connections_per_shard, cfg.duration_in_seconds, cfg.operations_per_shard, !cfg.continue_after_error);
    topology.get();
    aggregated_perf_results agg(results);
    std::cout << agg << std::endl;
    if (cfg.workload == "register") {
        fmt::print("Register: {} writes acknowledged, {} reads checked during the workload\n",
                register_acks.load(), register_checks.load());
    }
    if (cfg.verify && cfg.workload != "connect") {
        verify_population(cfg);
    } else if (stale_reads) {
        throw std::runtime_error(fmt::format("STALE READ: {} reads returned a value never written last", stale_reads.load()));
    }
    if (!cfg.json_result_file.empty()) {
        Json::Value params;
        params["workload"] = cfg.workload;
        params["partitions"] = cfg.partitions;
        params["tables"] = cfg.tables;
        params["duration"] = cfg.duration_in_seconds;
        params["operations_per_shard"] = cfg.operations_per_shard;
        params["concurrency_per_connection"] = cfg.concurrency_per_connection;
        params["connections_per_shard"] = cfg.connections_per_shard;
        params["username"] = cfg.username;
        params["remote_host"] = cfg.remote_host;
        params["connection_per_request"] = cfg.connection_per_request;
        params["use_prepared"] = cfg.use_prepared;
        params["create_non_superuser"] = cfg.create_non_superuser;
        params["cpus"] = this_smp_shard_count();

        perf::write_json_result(cfg.json_result_file, agg, params, cfg.workload);
    }
}

// Returns a function which launches a performance workload that
// talks to the embedded server over the native CQL protocol using
// handcrafted CQL binary frames (no driver). Similar to perf_alternator
// (runs inside the server process) and perf_simple_query (similar workload types), but
// exercises the full networking + protocol parsing path.
//
// Example usage:
// ./build/release/scylla perf-cql-raw --workdir /tmp/scylla-workdir --smp 1 --cpus 0 --developer-mode 1 --workload read 2> /dev/null
std::function<int(int, char**)> perf_cql_raw(std::function<int(int, char**)> scylla_main, std::function<future<>(lw_shared_ptr<db::config>, sharded<abort_source>& as)>* after_init_func) {
    return [=](int ac, char** av) -> int {
        raw_cql_test_config c;
        bpo::options_description opts_desc;
        opts_desc.add_options()
            ("workload", bpo::value<std::string>()->default_value("read"), "workload type: read|write|register|mixed|connect (register: see register_state; mixed: see mixed_workload)")
            ("partitions", bpo::value<unsigned>()->default_value(10000), "number of partitions")
            ("tables", bpo::value<unsigned>()->default_value(1), "number of tables")
            ("duration", bpo::value<unsigned>()->default_value(5), "test duration seconds")
            ("operations-per-shard", bpo::value<unsigned>()->default_value(0), "fixed op count per shard")
            ("concurrency-per-shard", bpo::value<unsigned>()->default_value(10), "concurrent requests per connection")
            ("connections-per-shard", bpo::value<unsigned>()->default_value(100), "connections per shard")
            ("continue-after-error", bpo::value<bool>()->default_value(false), "continue after error")
            ("username", bpo::value<std::string>()->default_value(""), "authentication username (used as superuser when create-non-superuser is set)")
            ("password", bpo::value<std::string>()->default_value(""), "authentication password (used as superuser when create-non-superuser is set)")
            ("create-non-superuser", bpo::value<bool>()->default_value(false), "create a non-superuser role using username/password as superuser credentials")
            ("remote-host", bpo::value<std::string>()->default_value(""), "remote host to connect to, leave empty to run in-process server")
            ("connection-per-request", bpo::value<bool>()->default_value(false), "create a fresh connection for every request")
            ("use-prepared", bpo::value<bool>()->default_value(true), "use prepared statements")
            ("json-result", bpo::value<std::string>()->default_value(""), "file to write json results to")
            ("startup-delay", bpo::value<unsigned>()->default_value(0), "with --remote-host, seconds to wait before connecting (e.g. for the cluster to boot in a simulation)")
            ("consistency", bpo::value<std::string>()->default_value("one"), "consistency level of data reads and writes: one, quorum or all")
            ("replication-factor", bpo::value<unsigned>()->default_value(0), "replication factor of the keyspace (0: the server's default)")
            ("verify", bpo::value<bool>()->default_value(false), "at the end, read back every populated partition and fail if one is missing")
            ("topology", bpo::value<std::string>()->default_value(""), "topology operations during the workload, as seconds:operation:host,... (operations: decommission)")
            ("keyspace-options", bpo::value<std::string>()->default_value(""), "appended to CREATE KEYSPACE, e.g. \"AND consistency = 'global'\"")
            ("lwt", bpo::value<bool>()->default_value(false), "register workload: write with LWT (UPDATE ... IF EXISTS) and read at SERIAL")
            ("maintenance", bpo::value<bool>()->default_value(false), "mixed workload: flush, major compaction or repair on a random server every 2 to 10 seconds")
            ("sweep", bpo::value<bool>()->default_value(false), "mixed workload: a fiber reads every register again and again during the workload")
            ("workers", bpo::value<unsigned>()->default_value(0), "mixed workload: concurrent workers (0: 3 to 6, decided)")
            ("mix", bpo::value<std::string>()->default_value(""), "mixed workload: operation weights, as op=weight,... (write, read, delete, batch, scan, counter_write, counter_read, schema)")
            ("client-timestamps", bpo::value<bool>()->default_value(false), "register workload: plain writes carry client timestamps, increasing per register (for skewed server clocks)")
            ("coordinators", bpo::value<std::string>()->default_value(""), "with --remote-host, comma-separated hosts to send data operations to, one picked at random per connection (default: the remote host)");
        bpo::variables_map vm;
        bpo::store(bpo::command_line_parser(ac,av).options(opts_desc).allow_unregistered().run(), vm);

        c.workload = vm["workload"].as<std::string>();
        c.partitions = vm["partitions"].as<unsigned>();
        c.tables = vm["tables"].as<unsigned>();
        c.duration_in_seconds = vm["duration"].as<unsigned>();
        c.operations_per_shard = vm["operations-per-shard"].as<unsigned>();
        c.concurrency_per_connection = vm["concurrency-per-shard"].as<unsigned>();
        c.connections_per_shard = vm["connections-per-shard"].as<unsigned>();
        c.continue_after_error = vm["continue-after-error"].as<bool>();
        c.username = vm["username"].as<std::string>();
        c.password = vm["password"].as<std::string>();
        c.create_non_superuser = vm["create-non-superuser"].as<bool>();
        c.remote_host = vm["remote-host"].as<std::string>();
        c.connection_per_request = vm["connection-per-request"].as<bool>();
        c.use_prepared = vm["use-prepared"].as<bool>();
        c.json_result_file = vm["json-result"].as<std::string>();
        c.replication_factor = vm["replication-factor"].as<unsigned>();
        c.verify = vm["verify"].as<bool>();
        c.keyspace_options = vm["keyspace-options"].as<std::string>();
        c.lwt = vm["lwt"].as<bool>();
        c.maintenance = vm["maintenance"].as<bool>();
        c.sweep = vm["sweep"].as<bool>();
        c.client_timestamps = vm["client-timestamps"].as<bool>();
        c.workers = vm["workers"].as<unsigned>();
        c.mix = vm["mix"].as<std::string>();
        if (auto ops = vm["topology"].as<std::string>(); !ops.empty()) {
            std::vector<std::string> items;
            boost::split(items, ops, boost::is_any_of(","));
            for (auto& item : items) {
                std::vector<std::string> parts;
                boost::split(parts, item, boost::is_any_of(":"));
                if (parts.size() != 3) {
                    std::cerr << "Bad --topology item " << item << ": expected seconds:operation:host\n";
                    return 1;
                }
                c.topology_ops.push_back({unsigned(std::stoul(parts[0])), parts[1], parts[2]});
            }
        }
        if (auto hosts = vm["coordinators"].as<std::string>(); !hosts.empty()) {
            boost::split(c.coordinators, hosts, boost::is_any_of(","));
        }
        if (auto cl = vm["consistency"].as<std::string>(); cl == "one") {
            c.consistency = 0x0001;
        } else if (cl == "quorum") {
            c.consistency = 0x0004;
        } else if (cl == "all") {
            c.consistency = 0x0005;
        } else {
            std::cerr << "Unknown --consistency " << cl << ": expected one, quorum or all\n";
            return 1;
        }
        auto startup_delay = std::chrono::seconds(vm["startup-delay"].as<unsigned>());

        if (!c.username.empty() && c.password.empty()) {
            std::cerr << "--username specified without --password" << std::endl;
            return 1;
        }
        if (c.create_non_superuser && (c.username.empty() || c.password.empty())) {
            std::cerr << "--create-non-superuser requires both --username and --password" << std::endl;
            return 1;
        }
        if (c.workload != "read" && c.workload != "write" && c.workload != "register" && c.workload != "mixed" && c.workload != "connect") {
            std::cerr << "Unknown workload: " << c.workload << "\n"; return 1;
        }
        if ((c.workload == "register" || c.workload == "mixed") && !c.use_prepared) {
            std::cerr << "--workload register needs --use-prepared 1\n";
            return 1;
        }

        // Remove test options to not disturb scylla main app
        for (auto& opt : opts_desc.options()) {
            auto name = opt->canonical_display_name(bpo::command_line_style::allow_long);
            std::tie(ac, av) = cut_arg(ac, av, name);
        }

        if (!c.remote_host.empty()) {
            // if remote-host provided (non-empty) we run standalone
            c.port = 9042; // TODO: make configurable
            app_template app;
            return app.run(ac, av, [c = std::move(c), startup_delay] () -> future<> {
                // Copied into the coroutine frame: the lambda may not outlive
                // its first suspension.
                auto cfg = c;
                auto delay = startup_delay;
                co_await seastar::sleep(delay);
                co_await run_standalone([cfg = std::move(cfg)] (sharded<abort_source>* as) {
                    workload_main(cfg, as);
                });
            });
        }

        *after_init_func = [c](lw_shared_ptr<db::config> cfg, sharded<abort_source>& as) mutable {
            c.port = cfg->native_transport_port();
            c.remote_host = cfg->api_address();
            // run workload in background-ish
            return seastar::async([c, &as]() {
                try {
                    workload_main(c, &as);
                } catch (...) {
                    fmt::print(std::cerr, "Perf test failed: {}\n", std::current_exception());
                    raise(SIGKILL); // abnormal shutdown to signal test failure
                }
                raise(SIGINT); // normal shutdown request after test completion
            });
        };
        return scylla_main(ac, av);
    };
}

} // namespace perf
