/*
 * Copyright (c) 2026 Beestream Ltd.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package vxspike;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.column.impl.ColumnReadStoreImpl;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.io.api.Converter;
import org.apache.parquet.io.api.GroupConverter;
import org.apache.parquet.io.api.PrimitiveConverter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;

/**
 * Reads lineitem columns from the Parquet files of one table directory, one (row group, column) at a
 * time, so decoding spreads over many threads. Values go straight into the caller's sinks (TornadoVM
 * off-heap arrays) at the row group's offset in the batch.
 */
public final class Lineitem {
    /** One row group of one file: row count, and per column the chunk's {start, compressed size}. */
    public record RowGroup(Path file, int index, int rows, Map<String, long[]> chunks, boolean snappy) {
    }

    /** Open files, shared by all decode threads (positional reads are thread-safe), like an engine's file handle cache. */
    private static final Map<Path, FileChannel> CHANNELS = new ConcurrentHashMap<>();
    private static final ThreadLocal<PageDecoder> DECODER = ThreadLocal.withInitial(PageDecoder::new);

    static FileChannel channel(Path f) {
        return CHANNELS.computeIfAbsent(f, p -> {
            try {
                return FileChannel.open(p, StandardOpenOption.READ);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
    }

    /** Decodes column {@code name} of {@code rg} from its pages into {@code ints} or {@code doubles} (row-group relative). */
    public static void decodeDirect(RowGroup rg, String name, PageDecoder.Type type, int[] ints, double[] doubles) throws IOException {
        decodeDirect(rg, name, type, ints, doubles, null);
    }

    /** As above, with {@code code} mapping string values to ints for {@link PageDecoder.Type#STRING}. */
    public static void decodeDirect(RowGroup rg, String name, PageDecoder.Type type, int[] ints, double[] doubles,
            java.util.function.ToIntFunction<String> code) throws IOException {
        long[] c = rg.chunks().get(name);
        if (c == null) {
            throw new IllegalArgumentException("no column " + name + " in " + rg.file());
        }
        PageDecoder dec = DECODER.get();
        dec.code = code;
        dec.decode(channel(rg.file()), c[0], Math.toIntExact(c[1]), rg.snappy(), type, rg.rows(), ints, doubles);
    }

    /** Receives decoded values of one column: {@code put(row, value)} with rows relative to the batch. */
    public interface Sink {
        void put(int row, ColumnReader r);
    }

    private Lineitem() {
    }

    public static List<RowGroup> rowGroups(Path table) throws IOException {
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(table, "*.parquet")) {
            ds.forEach(files::add);
        }
        files.sort(null);
        List<RowGroup> out = new ArrayList<>();
        for (Path f : files) {
            try (ParquetFileReader r = ParquetFileReader.open(new LocalInputFile(f), ParquetReadOptions.builder().build())) {
                List<BlockMetaData> blocks = r.getRowGroups();
                for (int i = 0; i < blocks.size(); i++) {
                    Map<String, long[]> chunks = new HashMap<>();
                    boolean snappy = false;
                    for (ColumnChunkMetaData cc : blocks.get(i).getColumns()) {
                        chunks.put(cc.getPath().toDotString(), new long[] { cc.getStartingPos(), cc.getTotalSize() });
                        if (cc.getCodec() == CompressionCodecName.SNAPPY) {
                            snappy = true;
                        } else if (cc.getCodec() != CompressionCodecName.UNCOMPRESSED) {
                            throw new UnsupportedOperationException("codec " + cc.getCodec());
                        }
                    }
                    out.add(new RowGroup(f, i, Math.toIntExact(blocks.get(i).getRowCount()), chunks, snappy));
                }
            }
        }
        return out;
    }

    /** Decodes column {@code name} of row group {@code rg} into {@code sink}, starting at batch row {@code offset}. */
    public static void decode(RowGroup rg, String name, int offset, Sink sink) throws IOException {
        try (ParquetFileReader r = ParquetFileReader.open(new LocalInputFile(rg.file()), ParquetReadOptions.builder().build())) {
            MessageType full = r.getFileMetaData().getSchema();
            Type field = full.getType(name);
            MessageType proj = new MessageType(full.getName(), field);
            r.setRequestedSchema(proj);
            PageReadStore pages = r.readRowGroup(rg.index());
            ColumnDescriptor desc = proj.getColumns().get(0);
            ColumnReadStoreImpl store = new ColumnReadStoreImpl(pages, new AnyGroup(), proj, r.getFileMetaData().getCreatedBy());
            ColumnReader cr = store.getColumnReader(desc);
            int max = desc.getMaxDefinitionLevel();
            long n = cr.getTotalValueCount();
            for (int i = 0; i < n; i++) {
                if (cr.getCurrentDefinitionLevel() != max) {
                    throw new IllegalStateException("null in " + name + " of " + rg);
                }
                sink.put(offset + i, cr);
                cr.consume();
            }
        }
    }

    /** First byte of a string value, for one-character TPC-H flags. */
    public static int firstByte(ColumnReader r) {
        Binary b = r.getBinary();
        return b.length() == 0 ? 0 : b.getBytesUnsafe()[0];
    }

    /** Converter tree that accepts any column; only the column readers' getters are used. */
    private static final class AnyGroup extends GroupConverter {
        @Override
        public Converter getConverter(int fieldIndex) {
            return new PrimitiveConverter() {
            };
        }

        @Override
        public void start() {
        }

        @Override
        public void end() {
        }
    }
}
