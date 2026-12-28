/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.processor.state;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.function.BiFunction;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MapDbProcessorStateTest extends ProcessorStateTest {

    @TempDir
    File temporaryFile;

    @BeforeEach
    public void setProcessorState() {
        this.processorState = new MapDbProcessorState<>(temporaryFile, "testDb", 16);
    }

    @ParameterizedTest
    @CsvSource({"198e989f6d0b6520,004a5b25092e8e6b", "3bcc93bd64e8c387,704f7231a3dc727f"})
    void iterate_single_segment_returns_every_key(final String firstKey, final String secondKey) {
        processorState.put(bytesOf(firstKey), new DataClass(firstKey, 1));
        processorState.put(bytesOf(secondKey), new DataClass(secondKey, 2));

        final List<String> values = processorState.iterate((key, value) -> value.stringVal, 1, 0);

        assertThat(values, containsInAnyOrder(firstKey, secondKey));
    }

    @Test
    void put_keeps_keys_with_the_same_numeric_value_and_different_lengths_apart() {
        processorState.put(bytesOf("0000000000000001"), new DataClass("short", 1));
        processorState.put(bytesOf("00000000000000000000000000000001"), new DataClass("long", 2));
        processorState.put(new byte[0], new DataClass("empty", 3));

        assertThat(processorState.size(), equalTo(3L));
        assertThat(processorState.get(bytesOf("0000000000000001")).stringVal, equalTo("short"));
        assertThat(processorState.get(bytesOf("00000000000000000000000000000001")).stringVal, equalTo("long"));
    }

    @Test
    void iterate_segments_return_keys_with_the_same_numeric_value_exactly_once() {
        processorState.put(bytesOf("01"), new DataClass("one-byte", 1));
        processorState.put(bytesOf("0001"), new DataClass("two-bytes", 2));
        processorState.put(bytesOf("40"), new DataClass("middle", 3));
        processorState.put(bytesOf("7f"), new DataClass("last", 4));

        final List<String> values = new ArrayList<>(processorState.iterate((key, value) -> value.stringVal, 2, 0));
        values.addAll(processorState.iterate((key, value) -> value.stringVal, 2, 1));

        assertThat(values, containsInAnyOrder("one-byte", "two-bytes", "middle", "last"));
    }

    @Test
    void iterate_segments_return_an_empty_key_exactly_once() {
        processorState.put(new byte[0], new DataClass("empty", 1));
        processorState.put(bytesOf("00"), new DataClass("zero", 2));
        processorState.put(bytesOf("7f"), new DataClass("last", 3));

        final List<String> values = new ArrayList<>(processorState.iterate((key, value) -> value.stringVal, 2, 0));
        values.addAll(processorState.iterate((key, value) -> value.stringVal, 2, 1));

        assertThat(values, containsInAnyOrder("empty", "zero", "last"));
    }

    @Test
    void iterate_returns_keys_in_signed_numeric_order_then_by_length() {
        final List<String> keysInOrder = List.of("ff00", "80", "ff", "ffff", "", "00", "0000", "7f", "00ff", "0100");
        final List<String> shuffledKeys = new ArrayList<>(keysInOrder);
        Collections.reverse(shuffledKeys);
        shuffledKeys.forEach(key -> processorState.put(bytesOf(key), new DataClass(key, 1)));

        final List<String> values = processorState.iterate((key, value) -> value.stringVal);

        assertThat(values, contains(keysInOrder.toArray()));
    }

    private static byte[] bytesOf(final String hex) {
        final byte[] bytes = new byte[hex.length() / 2];
        for (int index = 0; index < bytes.length; index++) {
            bytes[index] = (byte) Integer.parseInt(hex.substring(index * 2, index * 2 + 2), 16);
        }
        return bytes;
    }

    @Test
    void testIterateSegment() throws IOException {
        final byte[] key1 = new byte[]{-64, 0, -64, 0};
        final byte[] key2 = new byte[]{0};
        final byte[] key3 = new byte[]{64, 64, 64, 64};
        final byte[] key4 = new byte[]{126, 126, 126, 126};

        final DataClass data1 = new DataClass(UUID.randomUUID().toString(), random.nextInt());
        final DataClass data2 = new DataClass(UUID.randomUUID().toString(), random.nextInt());
        final DataClass data3 = new DataClass(UUID.randomUUID().toString(), random.nextInt());
        final DataClass data4 = new DataClass(UUID.randomUUID().toString(), random.nextInt());

        processorState.put(key3, data3);
        processorState.put(key4, data4);
        processorState.put(key1, data1);
        processorState.put(key2, data2);

        final List<String> values = processorState.iterate(new BiFunction<byte[], DataClass, String>() {
            @Override
            public String apply(byte[] bytes, DataClass s) {
                return s.stringVal;
            }
        }, 2, 0);

        final List<String> values2 = processorState.iterate(new BiFunction<byte[], DataClass, String>() {
            @Override
            public String apply(byte[] bytes, DataClass s) {
                return s.stringVal;
            }
        }, 2, 1);

        assertEquals(2, values.size());
        assertEquals(2, values2.size());
        assertTrue(values.containsAll(Arrays.asList(
                data1.stringVal,
                data2.stringVal
        )));
        assertTrue(values2.containsAll(Arrays.asList(
                data3.stringVal,
                data4.stringVal
        )));
    }

}
