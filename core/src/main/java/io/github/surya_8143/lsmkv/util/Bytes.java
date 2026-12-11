package io.github.surya_8143.lsmkv.util;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Comparator;

/**
 * Helpers for byte-array keys and values.
 *
 * <p>Keys are ordered <em>unsigned lexicographically</em>: bytes are compared as values 0-255, and
 * a prefix sorts before every key that extends it. Java's {@code byte} is signed, so a naive
 * comparison would put {@code 0x80} (-128) before {@code 0x7F} (127). Unsigned order matches
 * {@code memcmp} in C, which is what LevelDB and RocksDB use, and it makes big-endian integer keys
 * sort numerically.
 */
public final class Bytes {

    /** A shared zero-length array. Zero-length arrays have no elements to mutate, so sharing is safe. */
    public static final byte[] EMPTY = new byte[0];

    /** Unsigned lexicographic order, the key order used everywhere in the store. */
    public static final Comparator<byte[]> COMPARATOR = Bytes::compare;

    private static final char[] HEX_DIGITS = "0123456789abcdef".toCharArray();

    private Bytes() {}

    /**
     * Compares two arrays unsigned-lexicographically.
     *
     * @return a negative number, zero or a positive number as {@code a} is less than, equal to or
     *     greater than {@code b}
     */
    public static int compare(byte[] a, byte[] b) {
        return Arrays.compareUnsigned(a, b);
    }

    /** Returns the bytes as lowercase hexadecimal, two digits per byte, with no prefix. */
    public static String hex(byte[] bytes) {
        char[] out = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            int b = bytes[i] & 0xFF;
            out[2 * i] = HEX_DIGITS[b >>> 4];
            out[2 * i + 1] = HEX_DIGITS[b & 0x0F];
        }
        return new String(out);
    }

    /** Encodes a string as UTF-8. */
    public static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** Decodes UTF-8 bytes into a string; malformed input becomes U+FFFD. */
    public static String string(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /**
     * Renders bytes for people to read: printable ASCII in double quotes, anything else as
     * {@code 0x}-prefixed hex. Used in {@code toString} methods, error messages and dump tools.
     */
    public static String describe(byte[] bytes) {
        for (byte b : bytes) {
            if (b < 0x20 || b > 0x7E || b == '"' || b == '\\') {
                return "0x" + hex(bytes);
            }
        }
        return '"' + new String(bytes, StandardCharsets.US_ASCII) + '"';
    }
}
