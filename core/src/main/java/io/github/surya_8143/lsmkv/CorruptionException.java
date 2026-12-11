package io.github.surya_8143.lsmkv;

import java.io.IOException;
import java.io.Serial;

/**
 * Thrown when stored or encoded data fails validation: a checksum mismatch, a truncated or
 * malformed record, or a value outside its allowed range.
 *
 * <p>It extends {@link IOException} because corruption is discovered while reading files, so it
 * travels through the same {@code throws IOException} paths as other I/O failures. Callers that
 * care can catch it separately: corruption means the data is wrong, not merely unavailable.
 */
public final class CorruptionException extends IOException {

    @Serial
    private static final long serialVersionUID = 1L;

    /** Creates an exception with the given detail message. */
    public CorruptionException(String message) {
        super(message);
    }

    /** Creates an exception with the given detail message and cause. */
    public CorruptionException(String message, Throwable cause) {
        super(message, cause);
    }
}
