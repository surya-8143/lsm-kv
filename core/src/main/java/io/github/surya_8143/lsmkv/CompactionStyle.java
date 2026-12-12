package io.github.surya_8143.lsmkv;

/**
 * How the store merges its tables in the background. The two styles sit at different points of the
 * read / write / space amplification trade-off.
 */
public enum CompactionStyle {

    /**
     * LevelDB style: levels 1 and deeper are each one sorted, non-overlapping run with a size budget
     * 10× the previous level's. Data is rewritten once per level it passes through (higher write
     * amplification), but a point read checks at most one table per level and little space is wasted.
     */
    LEVELED,

    /**
     * Universal (size-tiered) style: every table is a sorted run on level 0, and runs of similar size
     * are merged together. Data is rewritten less often (lower write amplification), at the cost of
     * more runs to check per read and more space held by shadowed versions until a merge reaches them.
     * Choose it when the store is created: switching an existing leveled store leaves its deeper
     * levels as they are.
     */
    UNIVERSAL
}
