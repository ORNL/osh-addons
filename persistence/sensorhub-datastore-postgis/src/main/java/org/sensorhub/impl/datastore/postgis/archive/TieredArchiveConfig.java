package org.sensorhub.impl.datastore.postgis.archive;

import org.sensorhub.api.config.DisplayInfo;

import javax.validation.constraints.Max;
import javax.validation.constraints.Min;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Configuration for OSCAR's immutable Parquet observation tier.
 *
 * <p>OSCAR 4.0 uses {@link StorageMode#PARQUET_PRIMARY} exclusively: observations
 * commit durably to short-lived PostgreSQL staging partitions first, then
 * completed UTC windows are exported to ZSTD Parquet, parity-verified, and
 * retired by whole-partition drop.</p>
 */
public class TieredArchiveConfig {
    /**
     * Controls when an allowlisted immutable observation becomes eligible for
     * Parquet. {@link #PARQUET_PRIMARY} is the sole active mode in OSCAR 4.0;
     * {@link #HOT_RETENTION} is retained only as a deprecated enum constant so
     * pre-4.0 JSON configurations deserialize cleanly and fail closed in
     * {@link #validate()}.
     */
    public enum StorageMode {
        @Deprecated
        HOT_RETENTION,
        PARQUET_PRIMARY
    }

    /**
     * DuckDB needs room for the staged table, sort keys, compression buffers,
     * and the Parquet writer at the same time.  Limiting source payload to one
     * eighth of the session cap keeps those structures bounded without raising
     * the native-memory budget on small installations.
     */
    private static final long EXPORT_MEMORY_SAFETY_DIVISOR = 8L;
    private static final long BYTES_PER_MEBIBYTE = 1024L * 1024L;

    @DisplayInfo(label = "Enable cold archive")
    public boolean enabled = true;

    @DisplayInfo(label = "Observation storage mode",
            desc = "PARQUET_PRIMARY stages allowlisted immutable outputs in short-lived PostgreSQL partitions " +
                    "for rapid Parquet export; HOT_RETENTION was retired in OSCAR 4.0")
    public StorageMode storageMode = StorageMode.PARQUET_PRIMARY;

    @DisplayInfo(label = "Archive root", desc = "Durable path mounted outside the PostgreSQL volume")
    public String rootDirectory = "/var/lib/oscar/archive";

    @Deprecated
    @Min(1)
    @DisplayInfo(label = "Hot retention (days)")
    public int hotRetentionDays = 30;

    @Min(1)
    @DisplayInfo(label = "Parquet-primary archive delay (minutes)",
            desc = "Safety delay after a UTC staging window closes before its immutable rows are eligible for export")
    public int parquetPrimaryArchiveDelayMinutes = 5;

    @Min(1)
    @Max(60)
    @DisplayInfo(label = "Immutable staging window (minutes)",
            desc = "UTC-aligned Parquet-primary window; must divide one day evenly and cannot exceed one hour")
    public int immutableStageWindowMinutes = 30;

    @Min(0)
    @Max(15)
    @DisplayInfo(label = "Maximum future detector-clock skew (minutes)",
            desc = "Rejects immutable detector observations farther ahead of the PostgreSQL receipt clock; " +
                    "this prevents a bad detector clock from defeating bounded staging")
    public int maximumFuturePhenomenonSkewMinutes = 5;

    @Min(1)
    @DisplayInfo(label = "Parquet-primary worker interval (minutes)",
            desc = "How often completed immutable staging windows are exported, verified, and retired")
    public int parquetPrimaryIntervalMinutes = 1;

    @Min(1)
    @DisplayInfo(label = "Maximum staging partitions retired per cycle",
            desc = "Bounds whole-partition PostgreSQL reclamation work in one archive cycle")
    public int maximumStagePartitionsPerCycle = 8;

    @Deprecated
    @Min(1)
    @DisplayInfo(label = "Archive interval (minutes)")
    public int intervalMinutes = 60;

    @Min(1)
    @DisplayInfo(label = "Maximum generations per cycle",
            desc = "Bounds catch-up work while allowing an installation with a backlog to archive more than one window per interval")
    public int maximumGenerationsPerCycle = 2;

    @Min(1)
    @DisplayInfo(label = "Maximum parity verifications per cycle",
            desc = "Independent bound on generations reread from Parquet and PostgreSQL before new exports start")
    public int maximumVerificationsPerCycle = 2;

    @Deprecated
    @Min(1)
    @DisplayInfo(label = "Maximum hot-generation deletions per cycle",
            desc = "Deprecated pre-4.0 HOT_RETENTION setting; inert in OSCAR 4.0 PARQUET_PRIMARY")
    public int maximumDeletionsPerCycle = 10;

    @Min(1)
    @DisplayInfo(label = "Maximum archive cycle duration (minutes)",
            desc = "Stops starting new generations after this duration; an in-progress generation is allowed to finish safely")
    public int maximumCycleMinutes = 15;

    @Min(1000)
    @DisplayInfo(label = "Maximum rows per generation")
    public int maximumRowsPerGeneration = 2_000_000;

    @Min(1)
    @DisplayInfo(label = "Maximum uncompressed generation bytes",
            desc = "Operator cap for JSON and row payload admitted to one archive generation; " +
                    "the runtime also applies a conservative cap derived from DuckDB memory")
    public long maximumUncompressedBytesPerGeneration = 2L * 1024 * 1024 * 1024;

    @Min(16)
    @DisplayInfo(label = "DuckDB memory limit (MiB)",
            desc = "Per archive export, verification, or cold-query connection; larger work spills to the bounded temporary directory")
    public int duckDbMemoryLimitMegabytes = 256;

    @Min(1)
    @Max(64)
    @DisplayInfo(label = "DuckDB threads",
            desc = "Maximum worker threads used by each archive export, verification, or cold-query connection")
    public int duckDbThreads = 2;

    @Min(16)
    @DisplayInfo(label = "DuckDB temporary limit (MiB)",
            desc = "Maximum spill space used by one archive operation")
    public long duckDbMaximumTemporaryMegabytes = 4096;

    @Min(1)
    @Max(32)
    @DisplayInfo(label = "Maximum concurrent DuckDB sessions",
            desc = "Process-wide admission limit shared by archive exports, verification, deletion, and cold queries")
    public int duckDbMaximumConcurrentSessions = 2;

    @Min(1)
    @Max(300)
    @DisplayInfo(label = "DuckDB admission timeout (seconds)",
            desc = "Maximum time an archive operation waits for process-wide DuckDB capacity before failing busy")
    public int duckDbSessionAcquireTimeoutSeconds = 30;

    @DisplayInfo(label = "DuckDB temporary directory",
            desc = "Private writable parent for per-operation spill directories; do not place it inside the immutable archive tree")
    public String duckDbTemporaryDirectory = "/var/lib/oscar/duckdb-tmp";

    @Deprecated
    @Min(1)
    @DisplayInfo(label = "Delete transaction size")
    public int deleteBatchSize = 5_000;

    @Deprecated
    @Min(1)
    @DisplayInfo(label = "Rollback grace (days)")
    public int rollbackGraceDays = 7;

    @DisplayInfo(label = "Retire verified PostgreSQL source",
            desc = "PARQUET_PRIMARY drops verified staging partitions after parity confirmation")
    public boolean deleteHotAfterArchive = true;

    @DisplayInfo(label = "Require parity receipt (mandatory)",
            desc = "Safety invariant: false is rejected; source retirement always requires successful parity")
    public boolean requireParityReceipt = true;

    @Min(1)
    @Max(22)
    @DisplayInfo(label = "ZSTD compression level")
    public int zstdCompressionLevel = 6;

    @Min(0)
    @DisplayInfo(label = "Compaction unlink grace (minutes)",
            desc = "Safety delay after superseding source generations before unlinking files so online backups stay consistent")
    public int compactionUnlinkGraceMinutes = 15;

    @DisplayInfo(label = "Enable telemetry storage pressure",
            desc = "Retire oldest unheld RAW_TELEMETRY Parquet generations when archive filesystem usage exceeds configured thresholds; operational event profiles are never retired")
    public boolean telemetryPressureEnabled = true;

    @Min(1)
    @Max(99)
    @DisplayInfo(label = "Telemetry pressure trigger (%)",
            desc = "Archive filesystem usage percentage that starts retiring oldest unheld RAW_TELEMETRY generations older than the minimum retention window")
    public int telemetryPressureTriggerUsagePercent = 85;

    @Min(0)
    @Max(98)
    @DisplayInfo(label = "Telemetry pressure target (%)",
            desc = "Target archive filesystem usage percentage to reach when retiring oldest unheld RAW_TELEMETRY generations")
    public int telemetryPressureTargetUsagePercent = 80;

    @Min(0)
    @DisplayInfo(label = "Telemetry pressure min retention (days)",
            desc = "Minimum days of 1 Hz RAW_TELEMETRY always retained during standard storage pressure")
    public int telemetryPressureMinimumRetentionDays = 365;

    @Min(1)
    @Max(99)
    @DisplayInfo(label = "Telemetry critical pressure trigger (%)",
            desc = "Critical archive filesystem usage percentage that lowers the RAW_TELEMETRY age floor to prevent disk exhaustion")
    public int telemetryPressureCriticalUsagePercent = 92;

    @Min(0)
    @DisplayInfo(label = "Telemetry critical min retention (days)",
            desc = "Minimum days of 1 Hz RAW_TELEMETRY preserved even under critical disk-exhaustion pressure")
    public int telemetryPressureCriticalMinimumRetentionDays = 30;

    @Min(1)
    @Max(500)
    @DisplayInfo(label = "Max telemetry retirements per cycle",
            desc = "Maximum RAW_TELEMETRY generations scheduled for deletion during one storage-pressure cycle")
    public int maximumTelemetryPressureRetirementsPerCycle = 24;

    public static final String PROFILE_RAW_GATED = "RAW_GATED";
    public static final String PROFILE_RAW_EVENTS = "RAW_EVENTS";
    public static final String PROFILE_RAW_TELEMETRY = "RAW_TELEMETRY";
    public static final String PROFILE_DAILY_EVENTS = "DAILY_EVENTS";
    /** Read-only compatibility profile for pre-split archives; new telemetry is written once as {@link #PROFILE_RAW_TELEMETRY}. */
    public static final String PROFILE_DAILY_TELEMETRY = "DAILY_TELEMETRY";
    public static final String PROFILE_MONTHLY_EVENTS = "MONTHLY_EVENTS";

    /**
     * Searchable operational, evidentiary, and summary streams (~1.3% of total
     * rows) exported directly to {@link #PROFILE_RAW_EVENTS} and compacted into
     * {@link #PROFILE_DAILY_EVENTS} and {@link #PROFILE_MONTHLY_EVENTS}.
     *
     * <p>High-rate {@code 1 Hz} detector and serial status streams (including
     * {@code dailyFile}, {@code connectionStatus}, {@code occupancyStatus},
     * {@code gammaCounts}, {@code gammaThreshold}, and {@code neutronCounts})
     * are deliberately excluded so they are written once into
     * {@link #PROFILE_RAW_TELEMETRY} with zero write amplification.</p>
     *
     * <p>Read-side catalog planning in {@code OscarTieredObsStore} prunes
     * pure event-stream queries to {@link #EVENT_QUERY_PROFILES} via
     * {@code oscar_archive_generation_time_idx} once a stream is confirmed to
     * have no historical rows in {@link #PROFILE_RAW_TELEMETRY} or
     * {@link #PROFILE_DAILY_TELEMETRY}.</p>
     */
    public static final Set<String> EVENT_OUTPUT_NAMES = Set.of(
            "occupancy", "alarm", "adjudication", "report", "vehicleOcr",
            "emlAnalysis", "tamper", "siteStatistics", "nationalSummary");

    /**
     * Catalog profiles that can contain {@link #EVENT_OUTPUT_NAMES} streams
     * (including legacy pre-split {@link #PROFILE_RAW_GATED} generations).
     * Pruning pure event queries to this set avoids scanning up to
     * {@code 175,200+} {@link #PROFILE_RAW_TELEMETRY} rows over a 10-year
     * retention window.
     */
    public static final Set<String> EVENT_QUERY_PROFILES = Set.of(
            PROFILE_RAW_GATED,
            PROFILE_RAW_EVENTS,
            PROFILE_DAILY_EVENTS,
            PROFILE_MONTHLY_EVENTS);

    public static final int DEFAULT_COMPACTION_PART_MAX_ROWS = 1_000_000;

    public static boolean isEventOutputName(String outputName) {
        return outputName != null && EVENT_OUTPUT_NAMES.contains(outputName);
    }

    public static boolean isProjectedEventProfile(String profile) {
        return PROFILE_RAW_EVENTS.equals(profile)
                || PROFILE_DAILY_EVENTS.equals(profile)
                || PROFILE_MONTHLY_EVENTS.equals(profile);
    }

    public static boolean isV2ArchiveProfile(String profile) {
        return PROFILE_RAW_EVENTS.equals(profile)
                || PROFILE_RAW_TELEMETRY.equals(profile)
                || PROFILE_DAILY_EVENTS.equals(profile)
                || PROFILE_DAILY_TELEMETRY.equals(profile)
                || PROFILE_MONTHLY_EVENTS.equals(profile);
    }

    private static final List<String> LEGACY_DEFAULT_OUTPUT_NAMES = List.of(
            "gammaCounts", "gammaThreshold", "neutronCounts", "setupGamma", "setupNeutron");

    private static final List<String> PREVIOUS_DEFAULT_OUTPUT_NAMES = List.of(
            "gammaCounts", "gammaThreshold", "neutronCounts", "setupGamma", "setupNeutron",
            "speed", "backgroundReport", "foregroundReport", "status",
            "emlContextual", "emlScanContextual", "emlAnalysis");

    private static final List<String> PREVIOUS_21_DEFAULT_OUTPUT_NAMES = List.of(
            "gammaCounts", "gammaThreshold", "neutronCounts", "setupGamma", "setupNeutron",
            "speed", "backgroundReport", "foregroundReport", "status",
            "emlContextual", "emlScanContextual", "emlAnalysis",
            "dailyFile", "connectionStatus", "occupancyStatus", "tamper",
            "occupancy", "adjudication", "report", "siteStatistics", "nationalSummary");

    private static final List<String> PREVIOUS_22_DEFAULT_OUTPUT_NAMES = List.of(
            "gammaCounts", "gammaThreshold", "neutronCounts", "setupGamma", "setupNeutron",
            "speed", "backgroundReport", "foregroundReport", "status",
            "emlContextual", "emlScanContextual", "emlAnalysis",
            "dailyFile", "connectionStatus", "occupancyStatus", "tamper",
            "occupancy", "adjudication", "report", "siteStatistics", "nationalSummary",
            "vehicleOcr");

    private static final List<String> PREVIOUS_26_DEFAULT_OUTPUT_NAMES = List.of(
            "gammaCounts", "gammaThreshold", "neutronCounts", "setupGamma", "setupNeutron",
            "speed", "backgroundReport", "foregroundReport", "status",
            "emlContextual", "emlScanContextual", "emlAnalysis",
            "dailyFile", "connectionStatus", "occupancyStatus", "tamper",
            "occupancy", "adjudication", "report", "siteStatistics", "nationalSummary",
            "vehicleOcr",
            "location", "alarm",
            "KromekDetectorRadiometricsV1Report", "KromekSerialRadiometricStatusReport");

    private static final List<String> DEFAULT_OUTPUT_NAMES = List.of(
            "gammaCounts", "gammaThreshold", "neutronCounts", "setupGamma", "setupNeutron",
            "speed", "backgroundReport", "foregroundReport", "status",
            "emlContextual", "emlScanContextual", "emlAnalysis",
            "connectionStatus", "occupancyStatus", "tamper",
            "occupancy", "adjudication", "report", "siteStatistics", "nationalSummary",
            "vehicleOcr",
            "location", "alarm",
            "KromekDetectorRadiometricsV1Report", "KromekSerialRadiometricStatusReport");

    private static final List<String> DEFAULT_LIVE_ONLY_OUTPUT_NAMES = List.of("dailyFile");

    @DisplayInfo(label = "Archive output names", desc = "Only high-volume raw/rollup streams are cold-tiered by default")
    public List<String> outputNames = new ArrayList<>(DEFAULT_OUTPUT_NAMES);

    @DisplayInfo(label = "Live-Only Output Names",
            desc = "Observation output names published live on the EventBus/MQTT without PostgreSQL or Parquet persistence")
    public List<String> liveOnlyOutputNames = null;

    public boolean hasLiveOnlyOutputs() {
        return liveOnlyOutputNames != null && !liveOnlyOutputNames.isEmpty();
    }

    public boolean isLiveOnlyOutput(String outputName) {
        return outputName != null && liveOnlyOutputNames != null && liveOnlyOutputNames.contains(outputName);
    }

    public Set<String> liveOnlyOutputNameSet() {
        return liveOnlyOutputNames == null || liveOnlyOutputNames.isEmpty()
                ? Set.of()
                : Set.copyOf(liveOnlyOutputNames);
    }

    /**
     * Returns the actual source-payload budget for one Parquet generation.
     *
     * <p>The configured generation cap remains an operator-controlled upper
     * bound, but it cannot admit a batch grossly larger than the memory budget
     * of the DuckDB session that must stage, sort, and encode it.  This also
     * makes upgraded installations with the former 2 GiB generation setting
     * safe without rewriting their persisted configuration.</p>
     */
    public long effectiveMaximumUncompressedBytesPerGeneration() {
        long duckDbMemoryBytes = Math.multiplyExact(
                (long) duckDbMemoryLimitMegabytes, BYTES_PER_MEBIBYTE);
        long memorySafePayloadBytes = Math.max(1L,
                duckDbMemoryBytes / EXPORT_MEMORY_SAFETY_DIVISOR);
        return Math.min(maximumUncompressedBytesPerGeneration, memorySafePayloadBytes);
    }

    /**
     * Source-payload rollover limit for direct {@link #PROFILE_RAW_TELEMETRY}
     * exports written via file-backed DuckDB + {@code DuckDBAppender}.
     *
     * <p>With a 256 MiB DuckDB memory cap this allows up to 128 MiB of
     * uncompressed JSON (~8-10 MiB ZSTD Parquet) per generation, keeping a full
     * 30-minute 50-lane telemetry window (~48 MiB uncompressed / ~3.6 MiB
     * compressed) in one single Parquet V2 file while still honoring smaller
     * operator or test caps.</p>
     */
    public long effectiveTelemetryExportUncompressedBytes() {
        long duckDbMemoryBytes = Math.multiplyExact(
                (long) duckDbMemoryLimitMegabytes, BYTES_PER_MEBIBYTE);
        long spillSafePayloadBytes = Math.max(1L, duckDbMemoryBytes / 2L);
        return Math.min(maximumUncompressedBytesPerGeneration, spillSafePayloadBytes);
    }

    /**
     * Source-payload rollover limit for chunk-spilled {@link #PROFILE_DAILY_EVENTS}
     * and {@link #PROFILE_MONTHLY_EVENTS} compaction parts.
     *
     * <p>With a 256 MiB DuckDB memory cap this caps each compacted event part
     * at 192 MiB uncompressed (~16-32 MiB ZSTD Parquet) and
     * {@link #effectiveCompactionPartMaxRows()} rows so high-volume days or
     * months automatically roll into two or more right-sized, independently
     * defragmentable Parquet V2 files with disjoint time windows.</p>
     */
    public long effectiveCompactionPartUncompressedBytes() {
        long duckDbMemoryBytes = Math.multiplyExact(
                (long) duckDbMemoryLimitMegabytes, BYTES_PER_MEBIBYTE);
        long spillSafePayloadBytes = Math.max(1L, (duckDbMemoryBytes * 3L) / 4L);
        return Math.min(maximumUncompressedBytesPerGeneration, spillSafePayloadBytes);
    }

    /**
     * Maximum row count admitted into one compacted {@link #PROFILE_DAILY_EVENTS}
     * or {@link #PROFILE_MONTHLY_EVENTS} part before rolling over at the next
     * phenomenon-time boundary.
     */
    public long effectiveCompactionPartMaxRows() {
        return Math.min((long) maximumRowsPerGeneration, (long) DEFAULT_COMPACTION_PART_MAX_ROWS);
    }

    public boolean isParquetPrimary() {
        return storageMode == StorageMode.PARQUET_PRIMARY;
    }

    /**
     * Returns the exclusive archive cutoff while preserving completed UTC
     * staging windows. PostgreSQL remains the durable landing layer until
     * manifest-last activation, exact parity, and verified whole-child retirement.
     */
    public Instant archiveCutoff(Instant now) {
        if (now == null)
            throw new IllegalArgumentException("Archive clock value is required");
        if (storageMode == StorageMode.HOT_RETENTION)
            throw new IllegalArgumentException(
                    "HOT_RETENTION storageMode was retired in OSCAR 4.0; configure PARQUET_PRIMARY instead");
        return utcWindowStart(
                now.minus(parquetPrimaryArchiveDelayMinutes, ChronoUnit.MINUTES),
                immutableStageWindowMinutes);
    }

    /** Floors an instant to a stable UTC-aligned window boundary. */
    public static Instant utcWindowStart(Instant instant, int windowMinutes) {
        if (instant == null)
            throw new IllegalArgumentException("Archive window instant is required");
        if (windowMinutes < 1 || windowMinutes > 60 || 1440 % windowMinutes != 0)
            throw new IllegalArgumentException(
                    "Archive window minutes must be between 1 and 60 and divide 1440 evenly");
        long windowSeconds = Math.multiplyExact((long) windowMinutes, 60L);
        return Instant.ofEpochSecond(Math.multiplyExact(
                Math.floorDiv(instant.getEpochSecond(), windowSeconds), windowSeconds));
    }

    /** Rejects unsafe compatibility settings that cannot weaken invariants. */
    public void validate() {
        if (storageMode == null)
            throw new IllegalArgumentException("storageMode is required");
        if (storageMode == StorageMode.HOT_RETENTION)
            throw new IllegalArgumentException(
                    "HOT_RETENTION storageMode was retired in OSCAR 4.0; configure PARQUET_PRIMARY instead");
        if (outputNames != null && (outputNames.equals(LEGACY_DEFAULT_OUTPUT_NAMES) ||
                outputNames.equals(PREVIOUS_DEFAULT_OUTPUT_NAMES) ||
                outputNames.equals(PREVIOUS_21_DEFAULT_OUTPUT_NAMES) ||
                outputNames.equals(PREVIOUS_22_DEFAULT_OUTPUT_NAMES) ||
                outputNames.equals(PREVIOUS_26_DEFAULT_OUTPUT_NAMES))) {
            outputNames = new ArrayList<>(DEFAULT_OUTPUT_NAMES);
            if (liveOnlyOutputNames == null || liveOnlyOutputNames.isEmpty())
                liveOnlyOutputNames = new ArrayList<>(DEFAULT_LIVE_ONLY_OUTPUT_NAMES);
        } else if (liveOnlyOutputNames == null && outputNames != null && outputNames.equals(DEFAULT_OUTPUT_NAMES)) {
            liveOnlyOutputNames = new ArrayList<>(DEFAULT_LIVE_ONLY_OUTPUT_NAMES);
        }
        if (liveOnlyOutputNames != null) {
            if (liveOnlyOutputNames.stream().anyMatch(name -> name == null || name.isBlank()))
                throw new IllegalArgumentException("Live-only output names must be non-blank");
            if (new HashSet<>(liveOnlyOutputNames).size() != liveOnlyOutputNames.size())
                throw new IllegalArgumentException("Live-only output names must be unique");
            if (outputNames != null) {
                Set<String> persisted = new HashSet<>(outputNames);
                for (String liveOnly : liveOnlyOutputNames) {
                    if (persisted.contains(liveOnly))
                        throw new IllegalArgumentException(
                                "Output name '" + liveOnly + "' cannot appear in both outputNames and liveOnlyOutputNames");
                }
            }
        }
        if (!requireParityReceipt)
            throw new IllegalArgumentException(
                    "requireParityReceipt is a mandatory safety invariant and cannot be disabled");
        if (!enabled)
            return;
        if (!deleteHotAfterArchive)
            throw new IllegalArgumentException(
                    "PARQUET_PRIMARY requires deleteHotAfterArchive so PostgreSQL remains a bounded staging tier");
        if (parquetPrimaryArchiveDelayMinutes < 1)
            throw new IllegalArgumentException("parquetPrimaryArchiveDelayMinutes must be positive");
        if (immutableStageWindowMinutes < 1 || immutableStageWindowMinutes > 60 ||
                1440 % immutableStageWindowMinutes != 0)
            throw new IllegalArgumentException(
                    "immutableStageWindowMinutes must be between 1 and 60 and divide 1440 evenly");
        if (maximumFuturePhenomenonSkewMinutes < 0 ||
                maximumFuturePhenomenonSkewMinutes > 15)
            throw new IllegalArgumentException(
                    "maximumFuturePhenomenonSkewMinutes must be between 0 and 15");
        if (parquetPrimaryIntervalMinutes < 1)
            throw new IllegalArgumentException("parquetPrimaryIntervalMinutes must be positive");
        if (immutableStageWindowMinutes +
                parquetPrimaryArchiveDelayMinutes + parquetPrimaryIntervalMinutes +
                maximumFuturePhenomenonSkewMinutes > 60)
            throw new IllegalArgumentException(
                    "PARQUET_PRIMARY staging window, archive delay, worker interval, and " +
                            "maximum future clock skew must total no more than 60 minutes");
        if (maximumStagePartitionsPerCycle < 1)
            throw new IllegalArgumentException("maximumStagePartitionsPerCycle must be positive");
        if (maximumGenerationsPerCycle < 1)
            throw new IllegalArgumentException("maximumGenerationsPerCycle must be positive");
        if (maximumVerificationsPerCycle < 1)
            throw new IllegalArgumentException("maximumVerificationsPerCycle must be positive");
        if (maximumVerificationsPerCycle < maximumGenerationsPerCycle)
            throw new IllegalArgumentException(
                    "PARQUET_PRIMARY requires maximumVerificationsPerCycle to be at least " +
                            "maximumGenerationsPerCycle so parity backlog cannot grow by configuration");
        if (outputNames == null || outputNames.isEmpty())
            throw new IllegalArgumentException("At least one immutable archive output name is required");
        if (outputNames.stream().anyMatch(name -> name == null || name.isBlank()))
            throw new IllegalArgumentException("Archive output names must be non-blank");
        if (new HashSet<>(outputNames).size() != outputNames.size())
            throw new IllegalArgumentException("Archive output names must be unique");
        if (compactionUnlinkGraceMinutes < 0)
            throw new IllegalArgumentException("compactionUnlinkGraceMinutes must not be negative");
        if (telemetryPressureTriggerUsagePercent < 1 || telemetryPressureTriggerUsagePercent > 99)
            throw new IllegalArgumentException("telemetryPressureTriggerUsagePercent must be between 1 and 99");
        if (telemetryPressureTargetUsagePercent < 0 ||
                telemetryPressureTargetUsagePercent >= telemetryPressureTriggerUsagePercent)
            throw new IllegalArgumentException(
                    "telemetryPressureTargetUsagePercent must be non-negative and less than telemetryPressureTriggerUsagePercent");
        if (telemetryPressureCriticalUsagePercent < telemetryPressureTriggerUsagePercent ||
                telemetryPressureCriticalUsagePercent > 99)
            throw new IllegalArgumentException(
                    "telemetryPressureCriticalUsagePercent must be between telemetryPressureTriggerUsagePercent and 99");
        if (telemetryPressureMinimumRetentionDays < 0)
            throw new IllegalArgumentException("telemetryPressureMinimumRetentionDays must not be negative");
        if (telemetryPressureCriticalMinimumRetentionDays < 0 ||
                telemetryPressureCriticalMinimumRetentionDays > telemetryPressureMinimumRetentionDays)
            throw new IllegalArgumentException(
                    "telemetryPressureCriticalMinimumRetentionDays must be between 0 and telemetryPressureMinimumRetentionDays");
        if (maximumTelemetryPressureRetirementsPerCycle < 1 ||
                maximumTelemetryPressureRetirementsPerCycle > 500)
            throw new IllegalArgumentException(
                    "maximumTelemetryPressureRetirementsPerCycle must be between 1 and 500");
        if (maximumRowsPerGeneration < 1)
            throw new IllegalArgumentException("maximumRowsPerGeneration must be positive");
        if (maximumUncompressedBytesPerGeneration < 1)
            throw new IllegalArgumentException("maximumUncompressedBytesPerGeneration must be positive");
        if (duckDbMemoryLimitMegabytes < 16)
            throw new IllegalArgumentException("duckDbMemoryLimitMegabytes must be at least 16 MiB");
        if (effectiveMaximumUncompressedBytesPerGeneration() < 1)
            throw new IllegalArgumentException("Effective archive generation byte limit must be positive");
        if (duckDbThreads < 1 || duckDbThreads > 64)
            throw new IllegalArgumentException("duckDbThreads must be between 1 and 64");
        if (duckDbMaximumTemporaryMegabytes < 16)
            throw new IllegalArgumentException("duckDbMaximumTemporaryMegabytes must be at least 16 MiB");
        if (duckDbMaximumConcurrentSessions < 1 || duckDbMaximumConcurrentSessions > 32)
            throw new IllegalArgumentException(
                    "duckDbMaximumConcurrentSessions must be between 1 and 32");
        if (duckDbSessionAcquireTimeoutSeconds < 1 || duckDbSessionAcquireTimeoutSeconds > 300)
            throw new IllegalArgumentException(
                    "duckDbSessionAcquireTimeoutSeconds must be between 1 and 300");
        if (duckDbTemporaryDirectory == null || duckDbTemporaryDirectory.isBlank())
            throw new IllegalArgumentException("duckDbTemporaryDirectory is required");
        if (rootDirectory == null || rootDirectory.isBlank())
            throw new IllegalArgumentException("rootDirectory is required");
        final Path archiveRoot;
        final Path temporaryRoot;
        final Path persistedStateRoot;
        try {
            archiveRoot = Path.of(rootDirectory).toAbsolutePath().normalize();
            temporaryRoot = Path.of(duckDbTemporaryDirectory).toAbsolutePath().normalize();
            persistedStateRoot = Path.of("/var/lib/oscar").toAbsolutePath().normalize();
        } catch (InvalidPathException error) {
            throw new IllegalArgumentException("Archive and DuckDB temporary paths must be valid", error);
        }
        Path reservedStateTemporaryRoot = persistedStateRoot.resolve("duckdb-tmp");
        if (temporaryRoot.startsWith(persistedStateRoot) &&
                !temporaryRoot.equals(reservedStateTemporaryRoot))
            throw new IllegalArgumentException(
                    "DuckDB scratch inside /var/lib/oscar must use /var/lib/oscar/duckdb-tmp so backups exclude it");
        if (archiveRoot.equals(temporaryRoot) || archiveRoot.startsWith(temporaryRoot) ||
                temporaryRoot.startsWith(archiveRoot))
            throw new IllegalArgumentException(
                    "DuckDB temporary directory and immutable archive root must be disjoint");
    }
}
