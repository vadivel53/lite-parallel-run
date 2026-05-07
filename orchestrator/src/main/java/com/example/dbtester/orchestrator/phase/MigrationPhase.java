package com.example.dbtester.orchestrator.phase;

/**
 * Migration phases. The phase determines which clusters receive writes and which serve reads.
 *
 *  Phase                | Writes                   | Reads                   | Notes
 *  ---------------------+--------------------------+-------------------------+--------------------------------
 *  DUAL_WRITE           | Cassandra (SoT) + YB     | Cassandra only          | YB write failure is logged, not fatal
 *  BACKFILL             | (paused or continued)    | Cassandra only          | Bulk copy Cassandra -> YB w/ checkpoints
 *  DUAL_READ_VERIFY     | Cassandra (SoT) + YB     | Both, compared          | Cassandra response is what the "user" sees
 *  SWITCH_READS         | Cassandra (SoT) + YB     | YB primary, Cass shadow | Validates YB serving traffic; rollback safe
 *  YB_ONLY              | YB only                  | YB only                 | Cassandra decommissioned
 */
public enum MigrationPhase {

    DUAL_WRITE(true,  true,  Source.CASSANDRA, Source.NONE),
    BACKFILL(false, false, Source.CASSANDRA, Source.NONE),
    DUAL_READ_VERIFY(true,  true,  Source.CASSANDRA, Source.YUGABYTE),
    SWITCH_READS(true,  true,  Source.YUGABYTE, Source.CASSANDRA),
    YB_ONLY(false, true,  Source.YUGABYTE, Source.NONE);

    public enum Source { CASSANDRA, YUGABYTE, NONE }

    private final boolean writeCassandra;
    private final boolean writeYugabyte;
    private final Source primaryRead;
    private final Source shadowRead;

    MigrationPhase(boolean writeCassandra, boolean writeYugabyte,
                   Source primaryRead, Source shadowRead) {
        this.writeCassandra = writeCassandra;
        this.writeYugabyte = writeYugabyte;
        this.primaryRead = primaryRead;
        this.shadowRead = shadowRead;
    }

    public boolean writesCassandra() { return writeCassandra; }
    public boolean writesYugabyte()  { return writeYugabyte; }
    public Source primaryRead()      { return primaryRead; }
    public Source shadowRead()       { return shadowRead; }

    /** True when the phase requires comparison of read results. */
    public boolean comparesReads() {
        return shadowRead != Source.NONE;
    }
}
