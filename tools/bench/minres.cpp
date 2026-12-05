#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>

#include "ftr_writer.h"

namespace {
constexpr uint64_t streams = 8;
constexpr uint64_t batch = 4096;

uint64_t stream(uint64_t index) { return index % streams + 1; }

enum class Scenario { dpi, edges, convert };

uint64_t peak_rss_kib() {
    std::ifstream status("/proc/self/status");
    for (std::string line; std::getline(status, line);) {
        if (line.compare(0, 6, "VmHWM:") == 0) {
            return std::stoull(line.substr(6));
        }
    }
    throw std::runtime_error("VmHWM is missing");
}

template <bool Compressed>
void attributes(ftr::ftr_writer<Compressed>& writer, uint64_t index, uint64_t address) {
    using ftr::data_type;
    using ftr::event_type;
    const auto id = index + 1;
    writer.writeAttribute(id, event_type::BEGIN, "addr", data_type::UNSIGNED, address);
    writer.writeAttribute(id, event_type::RECORD, "stamp", data_type::TIME, index * 10 + 3);
    writer.writeAttribute(id, event_type::RECORD, "data", data_type::UNSIGNED, address << 11);
    writer.writeAttribute(id, event_type::END, "response", data_type::UNSIGNED, index % 4);
}

template <bool Compressed>
void write(Scenario scenario, const char* input_path, const char* output_path, uint64_t count) {
    using Clock = std::chrono::steady_clock;
    const auto edge_step = (count / 2 + 15) / 16;
    std::ifstream input(input_path, std::ios::binary);
    input.exceptions(std::ios::failbit | std::ios::badbit);
    std::array<char, batch * 8> bytes;
    std::array<uint64_t, batch> addresses;
    std::array<std::string, streams> names;
    for (uint64_t s = 1; s <= streams; ++s) {
        names[s - 1] = "bus." + std::to_string(s);
    }
    const std::string kind = "bus";
    const std::string generator = "request";
    const std::string path = output_path;
    auto started = Clock::now();
    Clock::duration elapsed;
    {
        ftr::ftr_writer<Compressed> writer(path);
        writer.cw.enc.ofs.exceptions(std::ios::failbit | std::ios::badbit);
        writer.writeInfo(-9);
        for (uint64_t s = 1; s <= streams; ++s) {
            writer.writeStream(s, names[s - 1], kind);
            writer.writeGenerator(s, generator, s);
        }
        elapsed = Clock::now() - started;
        auto begin = [&](uint64_t index) {
            writer.startTransaction(index + 1, stream(index), stream(index), index * 10);
        };
        auto end = [&](uint64_t index) {
            writer.endTransaction(index + 1, index * 10 + 15);
        };
        for (uint64_t first = 0; first < count; first += batch) {
            const auto size = std::min(batch, count - first);
            input.read(bytes.data(), static_cast<std::streamsize>(size * 8));
            for (uint64_t row = 0; row < size; ++row) {
                uint64_t address = 0;
                for (unsigned byte = 0; byte < 8; ++byte) {
                    address |= uint64_t(static_cast<unsigned char>(bytes[row * 8 + byte])) << (8 * byte);
                }
                addresses[row] = address;
            }
            started = Clock::now();
            for (uint64_t row = 0; row < size; row += 2) {
                const auto a = first + row;
                const auto b = a + 1;
                if (scenario == Scenario::convert) {
                    for (auto index : {a, b}) {
                        begin(index);
                        attributes(writer, index, addresses[index - first]);
                        end(index);
                    }
                } else {
                    begin(a);
                    // The previous pair's second end falls between these begins.
                    if (a != 0) {
                        end(a - 1);
                    }
                    begin(b);
                    attributes(writer, a, addresses[row]);
                    attributes(writer, b, addresses[row + 1]);
                    if (scenario == Scenario::edges && (a / 2) % edge_step == 0) {
                        writer.writeRelation("responds", stream(b), b + 1, stream(a), a + 1);
                    }
                    end(a);
                }
            }
            elapsed += Clock::now() - started;
        }
        started = Clock::now();
        if (scenario != Scenario::convert) {
            end(count - 1);
        }
    } // Flush the remaining blocks and close the output.
    elapsed += Clock::now() - started;
    std::cout << std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count() << ' '
              << peak_rss_kib() << '\n';
}
} // namespace

int main(int argc, char** argv) {
    if (argc != 6) {
        throw std::invalid_argument("expected dpi|dpi-relations|convert plain|lz4 ROWS FTR COUNT");
    }
    const std::string name = argv[1];
    Scenario scenario;
    if (name == "dpi") {
        scenario = Scenario::dpi;
    } else if (name == "dpi-relations") {
        scenario = Scenario::edges;
    } else if (name == "convert") {
        scenario = Scenario::convert;
    } else {
        throw std::invalid_argument("unknown scenario");
    }
    const auto count = std::stoull(argv[5]);
    if (count < streams || count % streams != 0) {
        throw std::invalid_argument("invalid row count");
    }
    const std::string codec = argv[2];
    if (codec == "plain") {
        write<false>(scenario, argv[3], argv[4], count);
    } else if (codec == "lz4") {
        write<true>(scenario, argv[3], argv[4], count);
    } else {
        throw std::invalid_argument("unknown codec");
    }
}
