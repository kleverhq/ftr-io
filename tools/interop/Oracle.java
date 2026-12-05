package com.minres.scviewer.database.ftr;

import com.minres.scviewer.database.IWaveformDb;
import java.io.File;
import java.util.Arrays;
import java.util.stream.Collectors;

public class Oracle {
    private static void row(Object... columns) {
        System.out.println(Arrays.stream(columns).map(Object::toString)
                .collect(Collectors.joining("\t")));
    }

    public static void main(String[] args) throws Exception {
        var loader = new FtrDbLoader();
        try {
            loader.load(new File(args[0]));
            row("scale", IWaveformDb.databaseTimeScale, loader.time_scale_factor);
            for (var stream : loader.txStreams.values()) {
                row("stream", stream.getId(), stream.getName(), stream.getKind());
                var chunks = stream.getChunks();
                for (int block = 0; block < chunks.size(); block++) {
                    loader.parseTx(stream, block, chunks.get(block));
                }
            }
            for (var generator : loader.txGenerators.values()) {
                row("gen", generator.getId(), generator.getName(), generator.stream.getId());
            }
            for (var tx : loader.transactions.values()) {
                row("tx", tx.id, tx.generatorId, tx.beginTime, tx.endTime, tx.streamId);
                for (var attr : tx.getAttributes(loader)) {
                    row("attr", tx.id, 7 + attr.getType().ordinal(), attr.getName(),
                            attr.getDataType().ordinal(), attr.getValue());
                }
            }
            for (var edge : loader.relationsOut.values()) {
                row("edge", edge.relationType.getName(), edge.source, edge.target,
                        edge.source_fiber, edge.target_fiber);
            }
        } finally {
            loader.dispose();
        }
    }
}
