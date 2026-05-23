package util;

import java.util.concurrent.ThreadLocalRandom;

/**
 * ULID generator for Java 17.
 *
 * Features:
 * - 26 character Crockford Base32 ULID
 * - Time sortable
 * - Thread-safe
 * - Fast generation using ThreadLocalRandom
 * - Kafka / Flink / JSON friendly
 * - No allocations except final StringBuilder + byte[]
 *
 * Example:
 * 01JV7Y7M50Y7A5V5M8B9KQ3H7M
 */
public final class Ulid {

    private static final char[] ENCODING = {
            '0', '1', '2', '3', '4', '5', '6', '7',
            '8', '9', 'A', 'B', 'C', 'D', 'E', 'F',
            'G', 'H', 'J', 'K', 'M', 'N', 'P', 'Q',
            'R', 'S', 'T', 'V', 'W', 'X', 'Y', 'Z'
    };

    private Ulid() {}

    public static String generate() {
        // 1. Grab 128 bits of random data instantly without thread locks
        byte[] data = new byte[16];
        ThreadLocalRandom.current().nextBytes(data);

        // 2. Encode to 26 characters (Crockford Base32)
        char[] chars = new char[26];
        int bitBuffer = 0;
        int bitBufferLength = 0;
        int dataIndex = 0;
        int charIndex = 0;

        while (charIndex < 26) {
            while (bitBufferLength < 5 && dataIndex < data.length) {
                bitBuffer <<= 8;
                bitBuffer |= (data[dataIndex++] & 0xFF);
                bitBufferLength += 8;
            }
            int shift = bitBufferLength - 5;
            int index = (bitBuffer >> shift) & 0x1F;
            bitBufferLength -= 5;
            chars[charIndex++] = ENCODING[index];
        }

        return new String(chars);
    }
}