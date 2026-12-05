#include "ftr_writer.h"

template <bool Compressed> void emit(const char* path) {
    using ftr::data_type;
    using ftr::event_type;

    ftr::ftr_writer<Compressed> out(path);
    out.writeInfo(-12);
    out.writeStream(3, "soc.bus", "AXI");
    out.writeStream(6, "soc.dma", "DMA");
    out.writeGenerator(7, "read", 3);
    out.writeGenerator(8, "move", 6);
    out.startTransaction(10, 7, 3, 5);
    out.startTransaction(11, 8, 6, 8);
    out.writeAttribute(10, event_type::BEGIN, "flag", data_type::BOOLEAN, true);
    out.writeAttribute(10, event_type::RECORD, "signed", data_type::INTEGER, int64_t(-7));
    out.writeAttribute(10, event_type::RECORD, "exact", data_type::FLOATING_POINT_NUMBER, 0.1);
    out.writeAttribute(11, event_type::END, "addr", data_type::UNSIGNED, uint64_t(0x8000000000000001));
    out.writeRelation("precedes", 6, 11, 3, 10);
    out.endTransaction(11, 18);
    out.endTransaction(10, 20);
}

int main() {
    emit<false>("minres-plain.ftr");
    emit<true>("minres-lz4.ftr");
}
