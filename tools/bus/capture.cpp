#include "lwtr/lwtr.h"

#include <cmath>
#include <cstdint>
#include <fstream>
#include <locale>
#include <stdexcept>
#include <string_view>

namespace bus_capture {
namespace {
std::ofstream journal;

std::string_view text(std::string_view field) {
    if(field.find_first_of("\t\r\n") != std::string_view::npos ||
       field.find('\0') != std::string_view::npos)
        throw std::runtime_error("invalid text field in capture");
    return field;
}

void attribute(uint64_t id, uint64_t tick, const char* phase, const std::string& name, const lwtr::value& value) {
    auto emit = [&](const char* type, auto data) {
        journal << "attribute\t" << id << '\t' << tick << '\t' << phase << '\t'
                << text(name.empty() ? "unnamed" : name) << '\t' << type << '\t' << data << '\n';
    };

    switch(value.index()) {
    case 0: // LWTR no_data
        break;
    case 1:
        emit("text", text(nonstd::get<1>(value)));
        break;
    case 2: {
        const char* data = nonstd::get<2>(value);
        if(!data)
            throw std::runtime_error("null string attribute in capture");
        emit("text", text(data));
        break;
    }
    case 5:
        emit("uint", nonstd::get<5>(value));
        break;
    case 10:
        for(const auto& [field, data] : nonstd::get<10>(value))
            attribute(id, tick, phase, name.empty() ? field : name + "." + field, data);
        break;
    default:
        throw std::runtime_error("unsupported LWTR attribute type in capture");
    }
}

bool recording(const lwtr::tx_handle& tx) {
    const auto* db = tx.get_tx_fiber().get_tx_db();
    return db && db->get_recording();
}
} // namespace

void open(const char* path) {
    journal.exceptions(std::ios::failbit | std::ios::badbit);
    journal.imbue(std::locale::classic());
    journal.open(path, std::ios::binary);
    auto seconds_per_tick = sc_core::sc_get_time_resolution().to_seconds();
    journal << "info\t" << std::lround(std::log10(seconds_per_tick)) << '\n';

    lwtr::tx_fiber::register_class_cb([](const lwtr::tx_fiber& stream, lwtr::callback_reason reason) {
        if(reason == lwtr::CREATE)
            journal << "stream\t" << stream.get_id() << '\t' << text(stream.get_name()) << '\t'
                    << text(stream.get_fiber_kind()) << '\n';
    });
    lwtr::tx_generator_base::register_class_cb([](const lwtr::tx_generator_base& generator, lwtr::callback_reason reason) {
        if(reason == lwtr::CREATE)
            journal << "generator\t" << generator.get_id() << '\t' << generator.get_tx_fiber().get_id()
                    << '\t' << text(generator.get_name()) << '\n';
    });
    lwtr::tx_handle::register_class_cb([](const lwtr::tx_handle& tx, lwtr::callback_reason reason, const lwtr::value& value) {
        if(!recording(tx))
            return;
        const auto& generator = tx.get_tx_generator_base();
        if(reason == lwtr::BEGIN) {
            auto tick = tx.get_begin_sc_time().value();
            journal << "begin\t" << tx.get_id() << '\t' << generator.get_id() << '\t' << tick << '\n';
            const auto& name = generator.get_begin_attribute_name();
            if(!name.empty())
                attribute(tx.get_id(), tick, "begin", name, value);
        } else if(reason == lwtr::END) {
            auto tick = tx.get_end_sc_time().value();
            const auto& name = generator.get_end_attribute_name();
            if(!name.empty())
                attribute(tx.get_id(), tick, "end", name, value);
            journal << "end\t" << tx.get_id() << '\t' << tick << '\n';
        }
    });
    lwtr::tx_handle::register_record_attribute_cb([](const lwtr::tx_handle& tx, const char* name, const lwtr::value& value) {
        if(recording(tx))
            attribute(tx.get_id(), sc_core::sc_time_stamp().value(), "record", name ? name : "", value);
    });
    // The FTR writer takes the sink first and writes the source first.
    lwtr::tx_handle::register_relation_cb([](const lwtr::tx_handle& sink, const lwtr::tx_handle& source,
                                            lwtr::tx_relation_handle relation) {
        if(recording(sink))
            journal << "relation\t" << sc_core::sc_time_stamp().value() << '\t'
                    << text(sink.get_tx_fiber().get_tx_db()->get_relation_name(relation)) << '\t'
                    << source.get_id() << '\t' << sink.get_id() << '\n';
    });
}

void close() { journal.close(); }
} // namespace bus_capture
