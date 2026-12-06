#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <variant>
#include <vector>

#include "ftr_writer.h"

namespace {
constexpr size_t batch = 4096;

enum class Position { begin, record, end };
struct Stream {
    uint64_t id;
    std::string_view name, kind;
};
struct Generator {
    uint64_t id, stream;
    std::string_view name;
};
struct Begin {
    uint64_t id, generator, tick;
};
struct Attribute {
    uint64_t id;
    Position phase;
    std::string_view name;
    std::variant<uint64_t, std::string_view> value;
};
struct Relation {
    std::string_view name;
    uint64_t source, sink;
};
struct End {
    uint64_t id, tick;
};
using Event = std::variant<Stream, Generator, Begin, Attribute, Relation, End>;

uint64_t peak_rss_kib() {
    std::ifstream status("/proc/self/status");
    for (std::string line; std::getline(status, line);) {
        if (line.compare(0, 6, "VmHWM:") == 0) {
            return std::stoull(line.substr(6));
        }
    }
    throw std::runtime_error("VmHWM is missing");
}

template <typename T = uint64_t>
T number(std::string_view field) {
    T value;
    const auto end = field.data() + field.size();
    const auto result = std::from_chars(field.data(), end, value);
    if (result.ec != std::errc{} || result.ptr != end) {
        throw std::invalid_argument("invalid decimal field");
    }
    return value;
}

bool read_line(std::istream& input, std::string& line) {
    if (!std::getline(input, line)) {
        if (input.bad() || !input.eof()) {
            throw std::runtime_error("cannot read journal");
        }
        return false;
    }
    if (line.find('\0') != std::string::npos) {
        throw std::invalid_argument("NUL is unsupported by the MINRES dictionary");
    }
    return true;
}

Position position(std::string_view field) {
    if (field == "begin") {
        return Position::begin;
    }
    if (field == "record") {
        return Position::record;
    }
    if (field == "end") {
        return Position::end;
    }
    throw std::invalid_argument("unknown attribute phase");
}

Event parse(std::string_view line) {
    std::array<std::string_view, 7> fields;
    size_t size = 0;
    for (;;) {
        if (size == fields.size()) {
            throw std::invalid_argument("too many event fields");
        }
        const auto tab = line.find('\t');
        fields[size++] = line.substr(0, tab);
        if (tab == std::string_view::npos) {
            break;
        }
        line.remove_prefix(tab + 1);
    }
    const auto& [tag, a, b, c, d, e, f] = fields;
    if (tag == "stream" && size == 4) {
        return Stream{number(a), b, c};
    }
    if (tag == "generator" && size == 4) {
        return Generator{number(a), number(b), c};
    }
    if (tag == "begin" && size == 4) {
        return Begin{number(a), number(b), number(c)};
    }
    if (tag == "attribute" && size == 7) {
        // The writer APIs accept the call order and phase, with no attribute tick.
        number(b);
        const auto phase = position(c);
        if (e == "uint") {
            return Attribute{number(a), phase, d, number(f)};
        }
        if (e == "text") {
            return Attribute{number(a), phase, d, f};
        }
        throw std::invalid_argument("unknown attribute type");
    }
    if (tag == "relation" && size == 5) {
        // The writer APIs store only the directed endpoints and name.
        number(a);
        return Relation{b, number(c), number(d)};
    }
    if (tag == "end" && size == 3) {
        return End{number(a), number(b)};
    }
    throw std::invalid_argument("invalid journal event");
}

template <bool Compressed>
class Replay {
    using Writer = ftr::ftr_writer<Compressed>;
    std::unordered_set<uint64_t> streams;
    std::unordered_map<uint64_t, unsigned> generators;
    std::unordered_map<uint64_t, unsigned> transactions;

    static ftr::event_type phase(Position position) {
        switch (position) {
        case Position::begin: return ftr::event_type::BEGIN;
        case Position::record: return ftr::event_type::RECORD;
        case Position::end: return ftr::event_type::END;
        }
        throw std::logic_error("invalid position");
    }

    void apply(Writer& writer, Stream event) {
        if (event.id > std::numeric_limits<unsigned>::max()) {
            throw std::invalid_argument("stream ID exceeds MINRES relation endpoint width");
        }
        if (!streams.insert(event.id).second) {
            throw std::invalid_argument("duplicate stream ID");
        }
        writer.writeStream(event.id, std::string(event.name), std::string(event.kind));
    }

    void apply(Writer& writer, Generator event) {
        if (streams.count(event.stream) == 0) {
            throw std::invalid_argument("unknown generator stream");
        }
        if (!generators.emplace(event.id, static_cast<unsigned>(event.stream)).second) {
            throw std::invalid_argument("duplicate generator ID");
        }
        writer.writeGenerator(event.id, std::string(event.name), event.stream);
    }

    void apply(Writer& writer, Begin event) {
        const auto stream = generators.at(event.generator);
        if (!transactions.emplace(event.id, stream).second) {
            throw std::invalid_argument("duplicate transaction ID");
        }
        writer.startTransaction(event.id, event.generator, stream, event.tick);
    }

    void apply(Writer& writer, Attribute event) {
        // The capture provides an open ID for each attribute and end event.
        const auto pos = phase(event.phase);
        const std::string name(event.name);
        if (const auto* value = std::get_if<uint64_t>(&event.value)) {
            writer.writeAttribute(event.id, pos, name, ftr::data_type::UNSIGNED, *value);
        } else {
            const std::string text(std::get<std::string_view>(event.value));
            writer.writeAttribute(event.id, pos, name, ftr::data_type::STRING, text);
        }
    }

    void apply(Writer& writer, Relation event) {
        const auto source = transactions.at(event.source);
        const auto sink = transactions.at(event.sink);
        // The native API takes the sink first and writes the source first.
        writer.writeRelation(std::string(event.name), sink, event.sink, source, event.source);
    }

    void apply(Writer& writer, End event) {
        if (transactions.erase(event.id) != 1) {
            throw std::invalid_argument("unknown end transaction");
        }
        writer.endTransaction(event.id, event.tick);
    }

public:
    void run(const char* journal, const char* output) {
        using Clock = std::chrono::steady_clock;
        std::ifstream input(journal, std::ios::binary);
        std::string info;
        if (!read_line(input, info) || info.compare(0, 5, "info\t") != 0) {
            throw std::invalid_argument("expected info row");
        }
        const auto exponent = number<int8_t>(std::string_view(info).substr(5));
        std::vector<std::string> lines(batch);
        std::vector<Event> events;
        events.reserve(batch);
        size_t first_line = 2;

        auto started = Clock::now();
        Clock::duration elapsed;
        {
            Writer writer(output);
            writer.cw.enc.ofs.exceptions(std::ios::failbit | std::ios::badbit);
            writer.writeInfo(exponent);
            elapsed = Clock::now() - started;
            for (;;) {
                events.clear();
                for (auto& line : lines) {
                    if (!read_line(input, line)) {
                        break;
                    }
                    try {
                        events.push_back(parse(line));
                    } catch (const std::invalid_argument& error) {
                        throw std::invalid_argument("line " + std::to_string(first_line + events.size()) +
                                                    ": " + error.what());
                    }
                }
                if (events.empty()) {
                    break;
                }
                first_line += events.size();

                started = Clock::now();
                for (const auto& event : events) {
                    std::visit([&](const auto& value) { apply(writer, value); }, event);
                }
                elapsed += Clock::now() - started;
            }
            started = Clock::now();
            if (!transactions.empty()) {
                throw std::invalid_argument("transactions are still open");
            }
        } // Flush remaining chunks and close the output.
        elapsed += Clock::now() - started;
        std::cout << std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count() << ' '
                  << peak_rss_kib() << '\n';
    }
};
} // namespace

int main(int argc, char** argv) {
    try {
        if (argc != 4) {
            throw std::invalid_argument("expected plain|lz4 JOURNAL OUTPUT");
        }
        const std::string_view codec = argv[1];
        if (codec == "plain") {
            Replay<false>().run(argv[2], argv[3]);
        } else if (codec == "lz4") {
            Replay<true>().run(argv[2], argv[3]);
        } else {
            throw std::invalid_argument("unknown codec");
        }
    } catch (const std::exception& error) {
        std::cerr << "minres: " << error.what() << '\n';
        return 1;
    }
}
