/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.processor.state;

import org.opensearch.dataprepper.processor.state.ProcessorState;
import org.mapdb.BTreeMap;
import org.mapdb.DBMaker;
import org.mapdb.Serializer;
import org.mapdb.serializer.SerializerByteArray;

import java.io.File;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

public class MapDbProcessorState<V> implements ProcessorState<byte[], V> {


    private static class SignedByteArraySerializer extends SerializerByteArray {
        @Override
        public int compare(byte[] o1, byte[] o2) {
            final int length = Math.max(o1.length, o2.length);
            for (int position = 0; position < length; position++) {
                final int comparison = Integer.compare(byteAt(o1, position, length), byteAt(o2, position, length));
                if (comparison != 0) {
                    return comparison;
                }
            }
            return Integer.compare(o1.length, o2.length);
        }

        private static int byteAt(final byte[] key, final int position, final int length) {
            final int offset = length - key.length;
            final int unsignedValue = position < offset
                    ? (key.length > 0 && key[0] < 0 ? 0xFF : 0x00)
                    : key[position - offset] & 0xFF;
            return position == 0 ? (byte) unsignedValue : unsignedValue;
        }
    }

    private static final SignedByteArraySerializer SIGNED_BYTE_ARRAY_SERIALIZER = new SignedByteArraySerializer();

    private static BigInteger numericValueOf(final byte[] key) {
        return key.length == 0 ? BigInteger.ZERO : new BigInteger(key);
    }

    private final BTreeMap<byte[], V> map;
    private final File dbFile;

    public MapDbProcessorState(final File dbPath, final String dbName, final int concurrencyScale) {
        // TODO: Cleanup references to file-based map
        this.dbFile = new File(String.join("/", dbPath.getPath(), dbName));
        map =
                (BTreeMap<byte[], V>) DBMaker.heapDB()
                        .executorEnable()
                        .closeOnJvmShutdown()
                        .concurrencyScale(concurrencyScale)
                        .make()
                        .treeMap(dbName)
                        .counterEnable() //Treemap doesnt keep:q size counter by default
                        .keySerializer(SIGNED_BYTE_ARRAY_SERIALIZER)
                        .valueSerializer(Serializer.JAVA).createOrOpen();
    }

    @Override
    public void put(byte[] key, V value) {
        map.put(key, value);
    }

    public void putAll(final Map<byte[], V> data) {
        map.putAll(data);
    }

    @Override
    public V get(byte[] key) {
        return map.get(key);
    }

    @Override
    public Map<byte[], V> getAll() {
        return map;
    }

    @Override
    public <R> List<R> iterate(BiFunction<byte[], V, R> fn) {
        final List<R> returnList = new ArrayList<>();
        map.entryIterator().forEachRemaining(
                entry -> returnList.add(fn.apply(entry.getKey(), entry.getValue()))
        );
        return returnList;
    }

    public <R> List<R> iterate(BiFunction<byte[], V, R> fn, final int segments, final int index) {
        if (map.isEmpty()) {
            return Collections.EMPTY_LIST;
        }
        final KeyRange iterationEndpoints = getIterationEndpoints(segments, index);
        final List<R> returnList = new ArrayList<>();
        map.entryIterator(iterationEndpoints.low, true, iterationEndpoints.high, false).forEachRemaining(
                entry -> returnList.add(fn.apply(entry.getKey(), entry.getValue()))
        );
        return returnList;
    }

    public Iterator<Map.Entry<byte[], V>> getIterator(final int segments, final int index) {
        final KeyRange iterationEndpoints = getIterationEndpoints(segments, index);
        return map.entryIterator(iterationEndpoints.low, true, iterationEndpoints.high, false);
    }

    /**
     * Gets iteration endpoints by taking the lowest and highest key and splitting the keyrange into segments.
     * These endpoints are an approximation of segments, and segments are guaranteed to cover the entire key range,
     * but there is no guarantee that all segments contain an equal number of elements.
     *
     * @param segments Number of segments
     * @param index    Index to find segment endpoints for
     * @return KeyRange containing the two endpoints
     */
    private KeyRange getIterationEndpoints(final int segments, final int index) {
        final byte[] firstKey = map.firstKey();
        final BigInteger lowEnd = numericValueOf(firstKey);
        final BigInteger highEnd = numericValueOf(map.lastKey());
        final BigInteger step = highEnd.subtract(lowEnd).divide(BigInteger.valueOf(segments));
        final byte[] lowIndex = index == 0 ?
                firstKey :
                lowEnd.add(step.multiply(BigInteger.valueOf(index))).toByteArray();
        final byte[] highIndex =
                index == segments - 1 ?
                        highEnd.add(new BigInteger("1")).toByteArray() :
                        lowEnd.add(step.multiply(new BigInteger(String.valueOf(index + 1)))).toByteArray();
        return new KeyRange(lowIndex, highIndex);
    }

    @Override
    public long size() {
        return map.size();
    }


    @Override
    public long sizeInBytes() {
        return dbFile.length();
    }

    @Override
    public void clear() {
        map.clear();
    }

    @Override
    public void delete() {
        map.close();
    }

    private static class KeyRange {
        public byte[] low;
        public byte[] high;

        public KeyRange(byte[] low, byte[] high) {
            this.low = low;
            this.high = high;
        }
    }

}
