package org.sensorhub.impl.datastore.postgis.archive;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.duckdb.DuckDBAppender;
import org.duckdb.DuckDBConnection;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileStore;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.sql.ResultSet;
import java.sql.SQLTransientException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Event-only multi-tier Parquet V2 compaction, settled-overlay folding,
 * monthly consolidation, periodic per-part defragmentation, reader-pin-safe
 * superseded generation cleanup, and stale unregistered {@code .partial}
 * hygiene.
 *
 * <p>High-rate {@code 1 Hz} telemetry streams are written once directly into
 * {@code RAW_TELEMETRY} by {@link ArchiveExporter} and are never rewritten here.
 * This manager compacts only the compact (~1.3% of total rows) operational
 * event tier ({@code RAW_EVENTS} -&gt; {@code DAILY_EVENTS} -&gt;
 * {@code MONTHLY_EVENTS}) with explicit rollover size/row limits, chunk-spilled
 * streaming writes, and strictly disjoint sub-window bounds across multi-part
 * rollovers.</p>
 */
public final class ArchiveCompactionManager {
    private static final Logger LOG = LoggerFactory.getLogger(ArchiveCompactionManager.class);

    public static final int DEFAULT_MAX_UTC_DAYS_PER_CYCLE = 4;
    public static final int DEFAULT_MAX_MONTHLY_JOBS_PER_CYCLE = 1;
    // INVARIANT (ORNL/osh-addons #24, #25, #53):
    // Keep DAILY_EVENTS defrag at 24h / 128 overlays so active operational adjudications
    // fold promptly, but keep MONTHLY_EVENTS defrag strictly bounded (>= 256 overlays and
    // >= 72h / 7d settled age). Lowering monthly defrag to 64 overlays at 24h caused
    // ~2,750x write amplification (rewriting a 176,000-row / 31,000-locator monthly
    // Parquet file twice in 2.5h) and spiked oscar_event_locator dead tuples from ~50k
    // to ~578k. Do NOT tighten autovacuum_vacuum_scale_factor on oscar_event_locator to
    // mask monthly defrag churn; keep monthly rewrites bounded here instead.
    public static final int DEFAULT_MAX_DAILY_DEFRAG_JOBS_PER_CYCLE = 2;
    public static final int DAILY_DEFRAG_OVERLAY_THRESHOLD = 128;
    public static final int MONTHLY_DEFRAG_OVERLAY_THRESHOLD = 256;
    public static final Duration DAILY_DEFRAG_OVERLAY_SETTLED_AGE = Duration.ofHours(24);
    public static final Duration MONTHLY_DEFRAG_OVERLAY_SETTLED_AGE = Duration.ofDays(7);
    public static final int DEFAULT_MAX_SOURCE_FILES_PER_CYCLE = 512;
    public static final long DEFAULT_MAX_SOURCE_BYTES_PER_CYCLE = 512L * 1024L * 1024L;
    public static final long MIN_COMPACTION_FREE_BYTES = 256L * 1024L * 1024L;
    public static final long MAX_REQUIRED_HEADROOM_BYTES = 2L * 1024L * 1024L * 1024L;
    private static final int MAX_ERROR_SUMMARY_LENGTH = 240;

    private static final int DAILY_EVENTS_ROW_GROUP_SIZE = 8_192;
    private static final int MONTHLY_EVENTS_ROW_GROUP_SIZE = 16_384;
    private static final long MAX_COMPACTION_CYCLE_NANOS = TimeUnit.SECONDS.toNanos(40);
    private static final int SOURCE_READ_CHUNK_ROWS = 50_000;
    private static final Duration STALE_PARTIAL_MIN_AGE = Duration.ofHours(2);
    public static final Duration DEFAULT_FULL_PARTIAL_SWEEP_INTERVAL = Duration.ofDays(7);
    public static final int MAX_TRACKED_DIRTY_DATES = 512;
    private static final Pattern ARCHIVE_PARTIAL_FILE_PATTERN = Pattern.compile(
            "^generation-([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})" +
                    "\\.(?:parquet|schemas\\.json\\.gz|manifest\\.json)\\.partial.*$");

    private final ArchiveCatalog catalog;
    private final ParquetArchiveReader archiveReader;
    private final TieredArchiveConfig config;
    private final int idScope;
    private final String observationTable;
    private final String dataStreamTable;
    private final Path root;
    private final Consumer<Collection<UUID>> retiredGenerationHook;
    private volatile boolean lastJobDeferredBusy;
    private volatile boolean lastJobDeferredLowDisk;
    private volatile Instant lastFullPartialSweepAt;
    private volatile Duration fullPartialSweepInterval = DEFAULT_FULL_PARTIAL_SWEEP_INTERVAL;
    private final java.util.concurrent.atomic.AtomicLong fullPartialSweepCount = new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicLong targetedPartialSweepCount = new java.util.concurrent.atomic.AtomicLong();
    private final Object dirtyDatesLock = new Object();
    private final java.util.concurrent.atomic.AtomicLong dirtyDateSequence = new java.util.concurrent.atomic.AtomicLong();
    private final LinkedHashMap<LocalDate, Long> dirtyDates = new LinkedHashMap<>(64, 0.75f, true);
    private volatile java.util.function.LongSupplier freeSpaceProbe;
    private final Object healthLock = new Object();
    private int consecutiveFailures;
    private long totalFailures;
    private long totalCyclesSucceeded;
    private Instant lastSuccessAt;
    private Instant lastFailureAt;
    private String lastErrorSummary;
    private long pendingUncompactedEventFiles = -1L;
    private boolean deferredLowDisk;
    private long lastObservedFreeBytes = -1L;
    private long lastRequiredHeadroomBytes = MIN_COMPACTION_FREE_BYTES;

    public record CompactionHealthSnapshot(
            int consecutiveFailures,
            long totalFailures,
            long totalCyclesSucceeded,
            Instant lastSuccessAt,
            Instant lastFailureAt,
            String lastErrorSummary,
            long pendingUncompactedEventFiles,
            boolean deferredLowDisk,
            long lastObservedFreeBytes,
            long requiredHeadroomBytes) {
        public Map<String, Object> toMap() {
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("available", true);
            out.put("consecutiveFailures", consecutiveFailures);
            out.put("totalFailures", totalFailures);
            out.put("totalCyclesSucceeded", totalCyclesSucceeded);
            out.put("lastSuccessAt", lastSuccessAt != null ? lastSuccessAt.toString() : null);
            out.put("lastFailureAt", lastFailureAt != null ? lastFailureAt.toString() : null);
            out.put("lastErrorSummary", lastErrorSummary);
            out.put("pendingUncompactedEventFiles", pendingUncompactedEventFiles >= 0L ? pendingUncompactedEventFiles : null);
            out.put("deferredLowDisk", deferredLowDisk);
            out.put("lastObservedFreeBytes", lastObservedFreeBytes >= 0L ? lastObservedFreeBytes : null);
            out.put("requiredHeadroomBytes", requiredHeadroomBytes);
            return out;
        }
    }

    public record CompactionCycleSummary(
            int daysCompacted,
            int monthsConsolidated,
            int monthlyGenerationsDefragmented,
            int deletingGenerationsDrained,
            int dailyGenerationsDefragmented) {
        public CompactionCycleSummary(
                int daysCompacted,
                int monthsConsolidated,
                int monthlyGenerationsDefragmented,
                int deletingGenerationsDrained) {
            this(daysCompacted, monthsConsolidated, monthlyGenerationsDefragmented, deletingGenerationsDrained, 0);
        }
    }

    public record TelemetryPressureResult(
            int usagePercent,
            boolean critical,
            int generationsRetired,
            long queuedBytes) {}

    public ArchiveCompactionManager(
            ArchiveCatalog catalog,
            ParquetArchiveReader archiveReader,
            TieredArchiveConfig config,
            int idScope,
            String observationTable,
            String dataStreamTable,
            Consumer<Collection<UUID>> retiredGenerationHook) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.archiveReader = Objects.requireNonNull(archiveReader, "archiveReader");
        this.config = Objects.requireNonNull(config, "config");
        this.idScope = idScope;
        this.observationTable = ArchiveExporter.safeIdentifier(observationTable);
        this.dataStreamTable = ArchiveExporter.safeIdentifier(dataStreamTable);
        this.root = Path.of(config.rootDirectory).toAbsolutePath().normalize();
        this.retiredGenerationHook = retiredGenerationHook;
    }

    public static boolean hasInteractiveDuckDbWaiters() {
        return DuckDbResourcePolicy.hasInteractiveWaiters();
    }

    public CompactionHealthSnapshot getHealthSnapshot() {
        synchronized (healthLock) {
            return new CompactionHealthSnapshot(
                    consecutiveFailures,
                    totalFailures,
                    totalCyclesSucceeded,
                    lastSuccessAt,
                    lastFailureAt,
                    lastErrorSummary,
                    pendingUncompactedEventFiles,
                    deferredLowDisk,
                    lastObservedFreeBytes,
                    lastRequiredHeadroomBytes);
        }
    }

    void setFreeSpaceProbeForTesting(java.util.function.LongSupplier probe) {
        this.freeSpaceProbe = probe;
    }

    static long computeRequiredHeadroomBytes(long sourceBytes) {
        long safeSource = Math.max(0L, sourceBytes);
        long doubled = safeSource > (Long.MAX_VALUE / 2L) ? MAX_REQUIRED_HEADROOM_BYTES : safeSource * 2L;
        return Math.max(MIN_COMPACTION_FREE_BYTES, Math.min(MAX_REQUIRED_HEADROOM_BYTES, doubled));
    }

    private long probeAvailableCompactionBytes() {
        java.util.function.LongSupplier custom = this.freeSpaceProbe;
        if (custom != null) {
            return Math.max(0L, custom.getAsLong());
        }
        long minUsable = Long.MAX_VALUE;
        try {
            if (Files.exists(root)) {
                FileStore archiveStore = Files.getFileStore(root);
                minUsable = Math.min(minUsable, Math.max(0L, archiveStore.getUsableSpace()));
            }
        } catch (IOException | RuntimeException ignored) {
        }
        try {
            Path scratchBase = (config.duckDbTemporaryDirectory != null && !config.duckDbTemporaryDirectory.isBlank())
                    ? Path.of(config.duckDbTemporaryDirectory).toAbsolutePath().normalize()
                    : root.resolve(".duckdb-tmp");
            Path probeTarget = Files.exists(scratchBase) ? scratchBase : scratchBase.getParent();
            if (probeTarget != null && Files.exists(probeTarget)) {
                FileStore scratchStore = Files.getFileStore(probeTarget);
                minUsable = Math.min(minUsable, Math.max(0L, scratchStore.getUsableSpace()));
            }
        } catch (IOException | RuntimeException ignored) {
        }
        return minUsable == Long.MAX_VALUE ? -1L : minUsable;
    }

    private long estimateSourceBytes(List<ArchiveGeneration> sources) {
        long total = 0L;
        for (ArchiveGeneration src : sources) {
            if (src == null || src.objectPath() == null) {
                continue;
            }
            try {
                Path candidate = root.resolve(src.objectPath().normalize()).normalize();
                if (Files.isRegularFile(candidate, LinkOption.NOFOLLOW_LINKS)) {
                    total += Math.max(0L, Files.size(candidate));
                    continue;
                }
            } catch (IOException | RuntimeException ignored) {
            }
            total += Math.max(0L, src.rowCount()) * 256L;
        }
        return total;
    }

    private boolean hasSufficientDiskHeadroom(List<ArchiveGeneration> sources, Instant jobWindowStart, Instant jobWindowEnd) {
        long sourceBytes = estimateSourceBytes(sources);
        long required = computeRequiredHeadroomBytes(sourceBytes);
        long freeBytes = probeAvailableCompactionBytes();
        synchronized (healthLock) {
            lastObservedFreeBytes = freeBytes;
            lastRequiredHeadroomBytes = required;
        }
        if (freeBytes >= 0L && freeBytes < required) {
            lastJobDeferredLowDisk = true;
            String summary = "Compaction deferred: low free disk headroom (" +
                    (freeBytes / (1024L * 1024L)) + " MiB free < " +
                    (required / (1024L * 1024L)) + " MiB required)";
            synchronized (healthLock) {
                deferredLowDisk = true;
                lastErrorSummary = summary;
            }
            LOG.warn("{} for compaction window [{}, {})", summary, jobWindowStart, jobWindowEnd);
            return false;
        }
        return true;
    }

    private void recordCycleSuccess(Instant now) {
        long pending = -1L;
        try {
            pending = catalog.countPendingUncompactedEventGenerations();
        } catch (RuntimeException ignored) {
        }
        synchronized (healthLock) {
            consecutiveFailures = 0;
            totalCyclesSucceeded++;
            lastSuccessAt = now;
            if (pending >= 0L) {
                pendingUncompactedEventFiles = pending;
            }
            if (!lastJobDeferredLowDisk) {
                deferredLowDisk = false;
                lastErrorSummary = null;
            }
        }
    }

    void recordCycleFailure(Throwable error, Instant now) {
        String summary = sanitizeErrorSummary(error);
        synchronized (healthLock) {
            consecutiveFailures++;
            totalFailures++;
            lastFailureAt = now;
            lastErrorSummary = summary;
        }
    }

    static String sanitizeErrorSummary(Throwable error) {
        if (error == null) {
            return "Unknown compaction error";
        }
        Throwable rootCause = error;
        int depth = 0;
        while (rootCause.getCause() != null && rootCause.getCause() != rootCause && depth++ < 8) {
            rootCause = rootCause.getCause();
        }
        String rawMsg = rootCause.getMessage();
        String combined = rootCause.getClass().getSimpleName() +
                (rawMsg != null && !rawMsg.isBlank() ? ": " + rawMsg : "");
        String singleLine = combined.replace('\r', ' ').replace('\n', ' ').replaceAll("\\s+", " ").trim();
        if (singleLine.length() > MAX_ERROR_SUMMARY_LENGTH) {
            return singleLine.substring(0, MAX_ERROR_SUMMARY_LENGTH - 3) + "...";
        }
        return singleLine;
    }

    public CompactionCycleSummary runCompactionCycle(Instant now) {
        return runCompactionCycle(
                now,
                DEFAULT_MAX_UTC_DAYS_PER_CYCLE,
                DEFAULT_MAX_MONTHLY_JOBS_PER_CYCLE);
    }

    public CompactionCycleSummary runCompactionCycle(
            Instant now, int maxUtcDays, int maxMonthlyJobs) {
        Objects.requireNonNull(now, "now");
        long cycleStartNanos = System.nanoTime();
        lastJobDeferredBusy = false;
        lastJobDeferredLowDisk = false;
        try {
            int drainedBefore = drainDeletingGenerations(now);
            int daysCompacted = 0;
            int dailyDefragmented = 0;
            int monthsConsolidated = 0;
            int defragmented = 0;
            int sourceFilesProcessed = 0;
            long sourceBytesProcessed = 0L;

            if (maxUtcDays > 0) {
                List<ArchiveCatalog.CompactionWindowCandidate> eligibleDays =
                        catalog.findEligibleUtcDaysForCompaction(now, observationTable, maxUtcDays);
                for (ArchiveCatalog.CompactionWindowCandidate day : eligibleDays) {
                    if (daysCompacted > 0 &&
                            (DuckDbResourcePolicy.hasInteractiveWaiters() ||
                             System.nanoTime() - cycleStartNanos >= MAX_COMPACTION_CYCLE_NANOS ||
                             sourceFilesProcessed >= DEFAULT_MAX_SOURCE_FILES_PER_CYCLE ||
                             sourceBytesProcessed >= DEFAULT_MAX_SOURCE_BYTES_PER_CYCLE))
                        break;
                    if (compactUtcDay(day, now)) {
                        daysCompacted++;
                        sourceFilesProcessed += day.sourceGenerations().size();
                        sourceBytesProcessed += estimateSourceBytes(day.sourceGenerations());
                    } else if (lastJobDeferredBusy || lastJobDeferredLowDisk) {
                        break;
                    }
                }
                int remainingDailyDefragBudget = Math.min(
                        DEFAULT_MAX_DAILY_DEFRAG_JOBS_PER_CYCLE,
                        Math.max(0, maxUtcDays - daysCompacted));
                if (!lastJobDeferredBusy &&
                        !lastJobDeferredLowDisk &&
                        remainingDailyDefragBudget > 0 &&
                        !DuckDbResourcePolicy.hasInteractiveWaiters() &&
                        System.nanoTime() - cycleStartNanos < MAX_COMPACTION_CYCLE_NANOS) {
                    List<ArchiveCatalog.CompactionWindowCandidate> dailyDefragCandidates =
                            catalog.findEligibleDailyGenerationsForDefrag(
                                    now, observationTable, DAILY_DEFRAG_OVERLAY_THRESHOLD, remainingDailyDefragBudget);
                    for (ArchiveCatalog.CompactionWindowCandidate candidate : dailyDefragCandidates) {
                        if (dailyDefragmented > 0 &&
                                (DuckDbResourcePolicy.hasInteractiveWaiters() ||
                                 System.nanoTime() - cycleStartNanos >= MAX_COMPACTION_CYCLE_NANOS))
                            break;
                        if (defragmentDailyGeneration(candidate, now))
                            dailyDefragmented++;
                        else if (lastJobDeferredBusy || lastJobDeferredLowDisk)
                            break;
                    }
                }
            }

            if (!lastJobDeferredBusy &&
                    !lastJobDeferredLowDisk &&
                    maxMonthlyJobs > 0 &&
                    !DuckDbResourcePolicy.hasInteractiveWaiters()) {
                List<ArchiveCatalog.CompactionWindowCandidate> eligibleMonths =
                        catalog.findEligibleUtcMonthsForConsolidation(now, observationTable, maxMonthlyJobs);
                for (ArchiveCatalog.CompactionWindowCandidate month : eligibleMonths) {
                    if (monthsConsolidated > 0 && DuckDbResourcePolicy.hasInteractiveWaiters())
                        break;
                    if (consolidateUtcMonth(month, now))
                        monthsConsolidated++;
                    else if (lastJobDeferredBusy || lastJobDeferredLowDisk)
                        break;
                }
                int remainingMonthlyBudget = maxMonthlyJobs - monthsConsolidated;
                if (!lastJobDeferredBusy &&
                        !lastJobDeferredLowDisk &&
                        remainingMonthlyBudget > 0 &&
                        !DuckDbResourcePolicy.hasInteractiveWaiters()) {
                    List<ArchiveCatalog.CompactionWindowCandidate> defragCandidates =
                            catalog.findEligibleMonthlyGenerationsForDefrag(
                                    now, observationTable, MONTHLY_DEFRAG_OVERLAY_THRESHOLD, remainingMonthlyBudget);
                    for (ArchiveCatalog.CompactionWindowCandidate candidate : defragCandidates) {
                        if (defragmented > 0 && DuckDbResourcePolicy.hasInteractiveWaiters())
                            break;
                        if (defragmentMonthlyGeneration(candidate, now))
                            defragmented++;
                        else if (lastJobDeferredBusy || lastJobDeferredLowDisk)
                            break;
                    }
                }
            }

            int drainedAfter = drainDeletingGenerations(now);
            recordCycleSuccess(now);
            return new CompactionCycleSummary(
                    daysCompacted,
                    monthsConsolidated,
                    defragmented,
                    drainedBefore + drainedAfter,
                    dailyDefragmented);
        } catch (RuntimeException | Error err) {
            recordCycleFailure(err, now);
            throw err;
        }
    }

    public boolean compactUtcDay(ArchiveCatalog.CompactionWindowCandidate dayCandidate, Instant now) {
        List<ArchiveGeneration> sources = dayCandidate.sourceGenerations();
        if (sources.isEmpty())
            return false;
        if (!hasSufficientDiskHeadroom(sources, dayCandidate.windowStart(), dayCandidate.windowEnd()))
            return false;
        List<UUID> sourceIds = sources.stream().map(ArchiveGeneration::id).toList();
        ArchiveCatalog.CompactionSchemaCatalog schemaCatalog =
                catalog.loadCompactionSchemas(sourceIds, dataStreamTable);
        Instant settledOverlayCutoff = now.minus(2, ChronoUnit.HOURS);
        Map<Long, ArchiveCatalog.FoldedOverlayCandidate> settledOverlays =
                catalog.loadSettledOverlaysForFolding(
                        sourceIds, settledOverlayCutoff, dayCandidate.windowStart(), dayCandidate.windowEnd());
        Set<Long> preReferencedIds = catalog.loadReferencedObservationIdsOnGenerations(sourceIds);

        LocalDate partitionDate = dayCandidate.windowStart().atZone(ZoneOffset.UTC).toLocalDate();
        List<ProfileTargetSpec> specs = List.of(new ProfileTargetSpec(
                TieredArchiveConfig.PROFILE_DAILY_EVENTS,
                null,
                partitionDate,
                true,
                DAILY_EVENTS_ROW_GROUP_SIZE));
        return executeCompactionJob(
                dayCandidate.windowStart(),
                dayCandidate.windowEnd(),
                sources,
                schemaCatalog,
                settledOverlays,
                preReferencedIds,
                specs,
                now);
    }

    public boolean defragmentDailyGeneration(ArchiveCatalog.CompactionWindowCandidate candidate, Instant now) {
        List<ArchiveGeneration> sources = candidate.sourceGenerations();
        if (sources.isEmpty())
            return false;
        if (!hasSufficientDiskHeadroom(sources, candidate.windowStart(), candidate.windowEnd()))
            return false;
        List<UUID> sourceIds = sources.stream().map(ArchiveGeneration::id).toList();
        ArchiveCatalog.CompactionSchemaCatalog schemaCatalog =
                catalog.loadCompactionSchemas(sourceIds, dataStreamTable);
        Instant settledOverlayCutoff = now.minus(DAILY_DEFRAG_OVERLAY_SETTLED_AGE);
        Map<Long, ArchiveCatalog.FoldedOverlayCandidate> settledOverlays =
                catalog.loadSettledOverlaysForFolding(
                        sourceIds, settledOverlayCutoff, candidate.windowStart(), candidate.windowEnd());
        Set<Long> preReferencedIds = catalog.loadReferencedObservationIdsOnGenerations(sourceIds);

        LocalDate partitionDate = candidate.windowStart().atZone(ZoneOffset.UTC).toLocalDate();
        List<ProfileTargetSpec> specs = List.of(new ProfileTargetSpec(
                TieredArchiveConfig.PROFILE_DAILY_EVENTS,
                null,
                partitionDate,
                true,
                DAILY_EVENTS_ROW_GROUP_SIZE));
        return executeCompactionJob(
                candidate.windowStart(),
                candidate.windowEnd(),
                sources,
                schemaCatalog,
                settledOverlays,
                preReferencedIds,
                specs,
                now);
    }

    public boolean consolidateUtcMonth(ArchiveCatalog.CompactionWindowCandidate monthCandidate, Instant now) {
        return consolidateOrDefragMonthly(monthCandidate, now, DAILY_DEFRAG_OVERLAY_SETTLED_AGE);
    }

    public boolean defragmentMonthlyGeneration(ArchiveCatalog.CompactionWindowCandidate candidate, Instant now) {
        return consolidateOrDefragMonthly(candidate, now, MONTHLY_DEFRAG_OVERLAY_SETTLED_AGE);
    }

    private boolean consolidateOrDefragMonthly(
            ArchiveCatalog.CompactionWindowCandidate candidate, Instant now, Duration overlaySettledAge) {
        List<ArchiveGeneration> sources = candidate.sourceGenerations();
        if (sources.isEmpty())
            return false;
        if (!hasSufficientDiskHeadroom(sources, candidate.windowStart(), candidate.windowEnd()))
            return false;
        List<UUID> sourceIds = sources.stream().map(ArchiveGeneration::id).toList();
        ArchiveCatalog.CompactionSchemaCatalog schemaCatalog =
                catalog.loadCompactionSchemas(sourceIds, dataStreamTable);
        Instant settledOverlayCutoff = now.minus(overlaySettledAge);
        Map<Long, ArchiveCatalog.FoldedOverlayCandidate> settledOverlays =
                catalog.loadSettledOverlaysForFolding(
                        sourceIds, settledOverlayCutoff, candidate.windowStart(), candidate.windowEnd());
        Set<Long> preReferencedIds = catalog.loadReferencedObservationIdsOnGenerations(sourceIds);

        LocalDate monthFirstDate = candidate.windowStart().atZone(ZoneOffset.UTC).toLocalDate().withDayOfMonth(1);
        List<ProfileTargetSpec> specs = List.of(new ProfileTargetSpec(
                TieredArchiveConfig.PROFILE_MONTHLY_EVENTS,
                null,
                monthFirstDate,
                true,
                MONTHLY_EVENTS_ROW_GROUP_SIZE));
        return executeCompactionJob(
                candidate.windowStart(),
                candidate.windowEnd(),
                sources,
                schemaCatalog,
                settledOverlays,
                preReferencedIds,
                specs,
                now);
    }

    private record ProfileTargetSpec(
            String targetProfile,
            Set<Long> allowedStreamIds,
            LocalDate directoryDate,
            boolean projectedEventColumns,
            int rowGroupSize) {}

    private record StagedRow(
            int idScope,
            long id,
            int dataStreamScope,
            long dataStreamId,
            Integer foiScope,
            Long foiId,
            Instant phenomenonTime,
            Instant resultTime,
            String resultJson) {}

    private static final class PendingPart {
        final UUID generationId;
        final String targetProfile;
        final Path directory;
        final Path relativeParquet;
        final Path partialParquet;
        final Path finalParquet;
        final Path relativeSchemas;
        final Path partialSchemas;
        final Path finalSchemas;
        final Path relativeManifest;
        final Path partialManifest;
        final Path finalManifest;
        final List<Path> createdFiles;
        final String parquetSha256;
        final long parquetBytes;
        final long rowCount;
        final long minId;
        final long maxId;
        final Instant minPhenomenonTime;
        final Instant maxPhenomenonTime;
        final Instant minResultTime;
        final Instant maxResultTime;
        final Map<Long, ArchiveStreamStatsAccumulator> streamAccumulators;
        final Map<Long, ArchiveCatalog.StreamLatestCandidate> latestByStream;
        final Map<String, Long> eventLocators;
        final Map<Long, PendingRowOwner> referencedRowOwners;
        Instant assignedWindowStart;
        Instant assignedWindowEnd;

        PendingPart(
                UUID generationId,
                String targetProfile,
                Path directory,
                Path relativeParquet,
                Path partialParquet,
                Path finalParquet,
                Path relativeSchemas,
                Path partialSchemas,
                Path finalSchemas,
                Path relativeManifest,
                Path partialManifest,
                Path finalManifest,
                List<Path> createdFiles,
                String parquetSha256,
                long parquetBytes,
                PartAccumulator acc) {
            this.generationId = generationId;
            this.targetProfile = targetProfile;
            this.directory = directory;
            this.relativeParquet = relativeParquet;
            this.partialParquet = partialParquet;
            this.finalParquet = finalParquet;
            this.relativeSchemas = relativeSchemas;
            this.partialSchemas = partialSchemas;
            this.finalSchemas = finalSchemas;
            this.relativeManifest = relativeManifest;
            this.partialManifest = partialManifest;
            this.finalManifest = finalManifest;
            this.createdFiles = createdFiles;
            this.parquetSha256 = parquetSha256;
            this.parquetBytes = parquetBytes;
            this.rowCount = acc.rowCount;
            this.minId = acc.minId;
            this.maxId = acc.maxId;
            this.minPhenomenonTime = acc.minPhenomenonTime;
            this.maxPhenomenonTime = acc.maxPhenomenonTime;
            this.minResultTime = acc.minResultTime;
            this.maxResultTime = acc.maxResultTime;
            this.streamAccumulators = acc.streamAccumulators;
            this.latestByStream = acc.latestByStream;
            this.eventLocators = acc.eventLocators;
            this.referencedRowOwners = acc.referencedRowOwners;
        }
    }

    private record PendingRowOwner(long dataStreamId, Long foiId, int summaryMask) {}

    private record PublishedFileBundle(
            ArchiveCatalog.CompactedGenerationActivation activation,
            Path directory,
            Path partialParquet,
            Path finalParquet,
            Path partialSchemas,
            Path finalSchemas,
            Path partialManifest,
            Path finalManifest,
            List<Path> createdFiles) {
        void promotePartialsToFinal() throws Exception {
            ArchiveExporter.atomicMove(partialParquet, finalParquet);
            ArchiveExporter.atomicMove(partialSchemas, finalSchemas);
            ArchiveExporter.atomicMove(partialManifest, finalManifest);
            ArchiveExporter.forceDirectory(directory);
        }
    }

    private boolean executeCompactionJob(
            Instant jobWindowStart,
            Instant jobWindowEnd,
            List<ArchiveGeneration> sources,
            ArchiveCatalog.CompactionSchemaCatalog schemaCatalog,
            Map<Long, ArchiveCatalog.FoldedOverlayCandidate> settledOverlays,
            Set<Long> preReferencedIds,
            List<ProfileTargetSpec> profileSpecs,
            Instant now) {
        List<UUID> sourceIds = sources.stream().map(ArchiveGeneration::id).toList();
        if (!hasSufficientDiskHeadroom(sources, jobWindowStart, jobWindowEnd)) {
            return false;
        }
        List<Path> publishedFilesToRollback = new ArrayList<>();
        List<PublishedFileBundle> allBundles = new ArrayList<>();
        boolean swapAttempted = false;
        boolean swapCommitted = false;

        try {
            List<ArchiveCatalog.CompactedGenerationActivation> allActivations = new ArrayList<>();
            Map<Long, ArchiveCatalog.CompactedRowOwner> rowOwners = new HashMap<>();
            long totalExpectedRowsAcrossAllProfiles = 0L;
            long totalWrittenRowsAcrossAllProfiles = 0L;

            try (ParquetArchiveReader.PinnedGenerations ignored = archiveReader.pinGenerations(sourceIds)) {
                for (ArchiveGeneration src : sources) {
                    archiveReader.verifyGenerationObject(src);
                    totalExpectedRowsAcrossAllProfiles = Math.addExact(
                            totalExpectedRowsAcrossAllProfiles, src.rowCount());
                }

                Set<Long> trackOwnerIds = new HashSet<>(preReferencedIds);
                trackOwnerIds.addAll(settledOverlays.keySet());
                Map<Long, ArchiveCatalog.SchemaSnapshot> resolvedSchemas = new HashMap<>(
                        schemaCatalog != null && schemaCatalog.schemasByStreamId() != null
                                ? schemaCatalog.schemasByStreamId()
                                : Map.of());

                for (ProfileTargetSpec spec : profileSpecs) {
                    ProfileBuildResult built = buildAndVerifyProfileParts(
                            jobWindowStart,
                            jobWindowEnd,
                            sources,
                            schemaCatalog,
                            resolvedSchemas,
                            settledOverlays,
                            trackOwnerIds,
                            spec,
                            publishedFilesToRollback);
                    totalWrittenRowsAcrossAllProfiles = Math.addExact(
                            totalWrittenRowsAcrossAllProfiles, built.totalRows());
                    allBundles.addAll(built.bundles());
                    allActivations.addAll(built.activations());
                    rowOwners.putAll(built.rowOwners());
                }
            }

            if (totalWrittenRowsAcrossAllProfiles != totalExpectedRowsAcrossAllProfiles ||
                    allActivations.isEmpty()) {
                throw new IllegalStateException("Compaction row count mismatch: expected " +
                        totalExpectedRowsAcrossAllProfiles + " rows across source generations but produced " +
                        totalWrittenRowsAcrossAllProfiles);
            }

            for (PublishedFileBundle bundle : allBundles) {
                bundle.promotePartialsToFinal();
            }

            List<ArchiveGeneration> targetGens = allActivations.stream()
                    .map(ArchiveCatalog.CompactedGenerationActivation::generation)
                    .toList();
            ArchiveCatalog.MissingCompactedRowResolver missingResolver = missingIds ->
                    resolveMissingRowOwnersFromTargets(targetGens, missingIds);

            swapAttempted = true;
            swapCommitted = catalog.activateCompactionSwap(
                    sourceIds,
                    allActivations,
                    settledOverlays,
                    rowOwners,
                    missingResolver,
                    observationTable,
                    now);
            if (!swapCommitted) {
                deletePathsQuietly(publishedFilesToRollback);
                return false;
            }

            notifyRetiredGenerations(sources);
            return true;
        } catch (RuntimeException | Error err) {
            if (!swapCommitted && !anyTargetRegisteredOrUncertain(swapAttempted, allBundles, err))
                deletePathsQuietly(publishedFilesToRollback);
            if (!swapAttempted && isTransientDuckDbBusy(err)) {
                lastJobDeferredBusy = true;
                LOG.info("Deferring archive compaction for window [{}, {}) while DuckDB sessions are busy: {}",
                        jobWindowStart, jobWindowEnd, err.getMessage());
                return false;
            }
            throw err;
        } catch (Exception checked) {
            if (!swapCommitted && !anyTargetRegisteredOrUncertain(swapAttempted, allBundles, checked))
                deletePathsQuietly(publishedFilesToRollback);
            if (!swapAttempted && isTransientDuckDbBusy(checked)) {
                lastJobDeferredBusy = true;
                LOG.info("Deferring archive compaction for window [{}, {}) while DuckDB sessions are busy: {}",
                        jobWindowStart, jobWindowEnd, checked.getMessage());
                return false;
            }
            throw new IllegalStateException("Archive compaction failed for window [" +
                    jobWindowStart + ", " + jobWindowEnd + ")", checked);
        }
    }

    private static boolean isTransientDuckDbBusy(Throwable error) {
        Throwable cursor = error;
        int depth = 0;
        while (cursor != null && depth++ < 8) {
            if (cursor instanceof SQLTransientException)
                return true;
            cursor = cursor.getCause();
        }
        return false;
    }

    private boolean anyTargetRegisteredOrUncertain(
            boolean swapAttempted, List<PublishedFileBundle> bundles, Throwable parentError) {
        if (!swapAttempted || bundles.isEmpty())
            return false;
        try {
            for (PublishedFileBundle bundle : bundles) {
                if (catalog.isGenerationRegistered(bundle.activation().generation().id()))
                    return true;
            }
            return false;
        } catch (Throwable checkErr) {
            parentError.addSuppressed(checkErr);
            return true;
        }
    }

    private record ProfileBuildResult(
            long totalRows,
            List<PublishedFileBundle> bundles,
            List<ArchiveCatalog.CompactedGenerationActivation> activations,
            Map<Long, ArchiveCatalog.CompactedRowOwner> rowOwners) {}

    private ProfileBuildResult buildAndVerifyProfileParts(
            Instant jobWindowStart,
            Instant jobWindowEnd,
            List<ArchiveGeneration> sources,
            ArchiveCatalog.CompactionSchemaCatalog schemaCatalog,
            Map<Long, ArchiveCatalog.SchemaSnapshot> resolvedSchemas,
            Map<Long, ArchiveCatalog.FoldedOverlayCandidate> settledOverlays,
            Set<Long> trackOwnerIds,
            ProfileTargetSpec spec,
            List<Path> publishedFilesToRollback) throws Exception {
        if (spec.allowedStreamIds() != null && spec.allowedStreamIds().isEmpty()) {
            return new ProfileBuildResult(0L, List.of(), List.of(), Map.of());
        }
        long maxBytesPerPart = config.effectiveCompactionPartUncompressedBytes();
        long maxRowsPerPart = config.effectiveCompactionPartMaxRows();
        long hardCapRowsPerPart = Math.multiplyExact(maxRowsPerPart, 2L);
        long hardCapBytesPerPart = Math.multiplyExact(maxBytesPerPart, 2L);

        MultisetRowDigest sourceDigest = new MultisetRowDigest();
        LongIdTracker sourceIdsSeen = new LongIdTracker();
        long sourceProfileRows = 0L;
        List<PendingPart> pendingParts = new ArrayList<>();
        PartAccumulator currentPart = new PartAccumulator();
        List<StagedRow> currentChunkBuffer = new ArrayList<>();
        List<Path> spilledChunkFiles = new ArrayList<>();
        int spillChunkSequence = 0;

        String streamFilterClause = null;
        if (spec.allowedStreamIds() != null) {
            streamFilterClause = spec.allowedStreamIds().stream()
                    .sorted()
                    .map(String::valueOf)
                    .collect(Collectors.joining(","));
        }

        List<ArchiveGeneration> filteredSources = new ArrayList<>(sources.size());
        for (ArchiveGeneration src : sources) {
            if (spec.allowedStreamIds() != null && schemaCatalog.streamIdsByGeneration() != null) {
                Set<Long> genStreams = schemaCatalog.streamIdsByGeneration().get(src.id());
                if (genStreams != null && !genStreams.isEmpty() &&
                        Collections.disjoint(genStreams, spec.allowedStreamIds())) {
                    continue;
                }
            }
            filteredSources.add(src);
        }
        List<List<ArchiveGeneration>> sourceClusters = clusterOverlappingSources(filteredSources);

        Path realRoot = root.toRealPath();
        try (DuckDbResourcePolicy.ScratchDirectory scratchDir =
                     DuckDbResourcePolicy.openScratchDirectory(config, "compaction-stage")) {
            for (int cIdx = 0; cIdx < sourceClusters.size(); cIdx++) {
                List<ArchiveGeneration> cluster = sourceClusters.get(cIdx);
                long offsetInCluster = 0L;
                boolean clusterExhausted = false;

                while (!clusterExhausted) {
                    List<StagedRow> chunkRows = new ArrayList<>();
                    boolean stoppedOnChunkBytes = false;

                    // Short-lived read session per source chunk so activeBackgroundCount never
                    // exceeds 1 and foreground interactive queries never wait behind compaction.
                    try (DuckDbResourcePolicy.Session readSession =
                                 DuckDbResourcePolicy.open(config, "archive-compaction")) {
                        Path opDir = readSession.operationDirectory();
                        List<Path> stagedFiles = new ArrayList<>(cluster.size());
                        List<Path> temporaryStagedFiles = new ArrayList<>();
                        try {
                            for (int fIdx = 0; fIdx < cluster.size(); fIdx++) {
                                ArchiveGeneration src = cluster.get(fIdx);
                                Path srcFile = realRoot.resolve(src.objectPath().normalize()).normalize();
                                Path normalizedSrcFile = srcFile.toAbsolutePath().normalize();
                                Path staged = ArchiveExporter.stageIfNeeded(
                                        normalizedSrcFile, opDir,
                                        "src-" + cIdx + "-" + fIdx + "-" + offsetInCluster + "-" + src.id() + ".parquet");
                                stagedFiles.add(staged);
                                if (!staged.equals(normalizedSrcFile)) {
                                    temporaryStagedFiles.add(staged);
                                }
                            }
                            StringBuilder readSql = new StringBuilder(
                                    "SELECT id_scope, id_value, datastream_scope, datastream_id, " +
                                            "foi_scope, foi_id, phenomenon_time, result_time, result_json " +
                                            "FROM read_parquet(");
                            if (stagedFiles.size() == 1) {
                                readSql.append('\'').append(ArchiveExporter.sqlLiteral(stagedFiles.get(0).toString())).append('\'');
                            } else {
                                readSql.append('[');
                                for (int fIdx = 0; fIdx < stagedFiles.size(); fIdx++) {
                                    if (fIdx > 0)
                                        readSql.append(',');
                                    readSql.append('\'').append(ArchiveExporter.sqlLiteral(stagedFiles.get(fIdx).toString())).append('\'');
                                }
                                readSql.append(']');
                            }
                            readSql.append(", union_by_name=true)");
                            if (streamFilterClause != null) {
                                readSql.append(" WHERE datastream_id IN (").append(streamFilterClause).append(')');
                            }
                            readSql.append(" ORDER BY phenomenon_time ASC NULLS FIRST, result_time ASC NULLS FIRST, id_value ASC")
                                    .append(" LIMIT ").append(SOURCE_READ_CHUNK_ROWS)
                                    .append(" OFFSET ").append(offsetInCluster);

                            long chunkBytes = 0L;
                            long rowsReadThisPass = 0L;
                            try (Statement readStmt = readSession.connection().createStatement();
                                 ResultSet rs = readStmt.executeQuery(readSql.toString())) {
                                while (rs.next()) {
                                    int rowIdScope = rs.getInt(1);
                                    long obsId = rs.getLong(2);
                                    int dsScope = rs.getInt(3);
                                    long dsId = rs.getLong(4);
                                    Integer foiScope = rs.getObject(5, Integer.class);
                                    Long foiId = rs.getObject(6, Long.class);
                                    Instant phenTime = UtcJdbcTime.getDuckDbInstant(rs, 7);
                                    Instant resTime = UtcJdbcTime.getDuckDbInstant(rs, 8);
                                    String resultJson = rs.getString(9);
                                    chunkRows.add(new StagedRow(
                                            rowIdScope, obsId, dsScope, dsId, foiScope, foiId, phenTime, resTime, resultJson));
                                    rowsReadThisPass++;
                                    chunkBytes = Math.addExact(
                                            chunkBytes, ArchiveExporter.estimateUncompressedRowBytes(resultJson));
                                    if (chunkBytes >= maxBytesPerPart && rowsReadThisPass < SOURCE_READ_CHUNK_ROWS) {
                                        stoppedOnChunkBytes = true;
                                        break;
                                    }
                                }
                            }
                            offsetInCluster += rowsReadThisPass;
                            if (!stoppedOnChunkBytes && rowsReadThisPass < SOURCE_READ_CHUNK_ROWS) {
                                clusterExhausted = true;
                            }
                        } finally {
                            for (Path staged : temporaryStagedFiles) {
                                Files.deleteIfExists(staged);
                            }
                        }
                    }

                    for (StagedRow raw : chunkRows) {
                        int rowIdScope = raw.idScope();
                        long obsId = raw.id();
                        int dsScope = raw.dataStreamScope();
                        long dsId = raw.dataStreamId();
                        Integer foiScope = raw.foiScope();
                        Long foiId = raw.foiId();
                        Instant phenTime = raw.phenomenonTime();
                        Instant resTime = raw.resultTime();
                        String resultJson = raw.resultJson();

                        ArchiveCatalog.FoldedOverlayCandidate folded = settledOverlays.get(obsId);
                        if (folded != null) {
                            dsId = folded.dataStreamId();
                            foiId = folded.foiId();
                            foiScope = foiId == null ? null : rowIdScope;
                            phenTime = folded.phenomenonTime();
                            resTime = folded.resultTime();
                            resultJson = folded.resultJson();
                        }

                        long estBytes = ArchiveExporter.estimateUncompressedRowBytes(resultJson);
                        boolean wouldExceed = currentPart.rowCount > 0 &&
                                (currentPart.rowCount + 1 > maxRowsPerPart ||
                                 currentPart.estimatedBytes + estBytes > maxBytesPerPart);
                        boolean timestampBoundary = currentPart.maxPhenomenonTime != null &&
                                phenTime != null &&
                                phenTime.isAfter(currentPart.maxPhenomenonTime);
                        boolean hardCapReached = currentPart.rowCount >= hardCapRowsPerPart ||
                                currentPart.estimatedBytes + estBytes > hardCapBytesPerPart;

                        if (wouldExceed && (timestampBoundary || hardCapReached)) {
                            PendingPart written = finalizeAndStagePart(
                                    currentChunkBuffer,
                                    spilledChunkFiles,
                                    scratchDir.path(),
                                    spillChunkSequence++,
                                    spec,
                                    currentPart,
                                    publishedFilesToRollback);
                            pendingParts.add(written);
                            deletePathsQuietly(spilledChunkFiles);
                            spilledChunkFiles.clear();
                            currentChunkBuffer.clear();
                            currentPart = new PartAccumulator();
                        }

                        StagedRow effective = new StagedRow(
                                rowIdScope, obsId, dsScope, dsId, foiScope, foiId, phenTime, resTime, resultJson);
                        currentChunkBuffer.add(effective);

                        byte[] rowSha = computeSingleRowSha256(
                                obsId, dsId, foiId, phenTime, resTime, resultJson);
                        sourceDigest.observe(rowSha);
                        sourceIdsSeen.add(obsId);

                        currentPart.observe(effective, estBytes, trackOwnerIds.contains(obsId));
                        sourceProfileRows++;

                        if (currentChunkBuffer.size() >= SOURCE_READ_CHUNK_ROWS) {
                            Path spilled = spillChunkToScratchParquet(
                                    currentChunkBuffer, spec.projectedEventColumns(),
                                    scratchDir.path(), spillChunkSequence++);
                            spilledChunkFiles.add(spilled);
                            currentChunkBuffer.clear();
                        }
                    }
                }
            }

            if (currentPart.rowCount > 0) {
                PendingPart written = finalizeAndStagePart(
                        currentChunkBuffer,
                        spilledChunkFiles,
                        scratchDir.path(),
                        spillChunkSequence,
                        spec,
                        currentPart,
                        publishedFilesToRollback);
                pendingParts.add(written);
                deletePathsQuietly(spilledChunkFiles);
                spilledChunkFiles.clear();
                currentChunkBuffer.clear();
            }
        }

        if (sourceProfileRows == 0L) {
            return new ProfileBuildResult(0L, List.of(), List.of(), Map.of());
        }

        sourceIdsSeen.verifyNoDuplicates();
        String expectedHexDigest = sourceDigest.finishHex();
        assignPartWindows(pendingParts, jobWindowStart, jobWindowEnd);

        resolveMissingSchemas(pendingParts, resolvedSchemas);

        List<PublishedFileBundle> bundles = new ArrayList<>(pendingParts.size());
        for (PendingPart part : pendingParts) {
            bundles.add(publishPartMetadataFiles(part, spec, resolvedSchemas, expectedHexDigest));
        }

        verifyPublishedPartsParity(
                bundles,
                spec,
                sourceProfileRows,
                expectedHexDigest);

        List<ArchiveCatalog.CompactedGenerationActivation> activations = new ArrayList<>(bundles.size());
        Map<Long, ArchiveCatalog.CompactedRowOwner> owners = new HashMap<>();
        for (int i = 0; i < pendingParts.size(); i++) {
            PendingPart part = pendingParts.get(i);
            ArchiveCatalog.CompactedGenerationActivation act = bundles.get(i).activation();
            activations.add(act);
            for (Map.Entry<Long, PendingRowOwner> e : part.referencedRowOwners.entrySet()) {
                PendingRowOwner p = e.getValue();
                owners.put(e.getKey(), new ArchiveCatalog.CompactedRowOwner(
                        act.generation().id(),
                        act.generation().sha256(),
                        act.generation().profile(),
                        p.dataStreamId(),
                        p.foiId(),
                        p.summaryMask()));
            }
        }
        return new ProfileBuildResult(sourceProfileRows, bundles, activations, owners);
    }

    /**
     * Groups overlapping source generations into sorted read clusters so
     * multi-part same-window inputs emit rows in globally non-decreasing
     * {@code phenomenon_time} order and rolled-over output parts receive
     * strictly disjoint {@code [window_start, window_end)} intervals.
     */
    static List<List<ArchiveGeneration>> clusterOverlappingSources(List<ArchiveGeneration> sources) {
        if (sources == null || sources.isEmpty())
            return List.of();
        List<ArchiveGeneration> sorted = new ArrayList<>(sources);
        sorted.sort(Comparator.comparing(ArchiveGeneration::start)
                .thenComparing(ArchiveGeneration::end)
                .thenComparing(g -> g.id().toString()));
        List<List<ArchiveGeneration>> clusters = new ArrayList<>();
        List<ArchiveGeneration> current = new ArrayList<>();
        Instant currentEnd = null;
        for (ArchiveGeneration gen : sorted) {
            if (current.isEmpty()) {
                current.add(gen);
                currentEnd = gen.end();
            } else if (gen.start().isBefore(currentEnd)) {
                current.add(gen);
                if (gen.end().isAfter(currentEnd))
                    currentEnd = gen.end();
            } else {
                clusters.add(current);
                current = new ArrayList<>();
                current.add(gen);
                currentEnd = gen.end();
            }
        }
        if (!current.isEmpty())
            clusters.add(current);
        return clusters;
    }

    private Path spillChunkToScratchParquet(
            List<StagedRow> chunkRows,
            boolean projected,
            Path scratchDir,
            int chunkSeq) throws Exception {
        Path chunkFile = scratchDir.resolve(String.format("chunk-%06d.parquet", chunkSeq)).normalize();
        if (!chunkFile.getParent().equals(scratchDir.normalize()))
            throw new IllegalStateException("Spill chunk path escaped scratch directory");
        try (DuckDbResourcePolicy.Session session =
                     DuckDbResourcePolicy.open(config, "archive-compaction")) {
            createCompactionPartTable(session.connection(), projected);
            appendStagedRowsNative(session.connection(), chunkRows, projected);
            try (Statement stmt = session.connection().createStatement()) {
                stmt.execute("COPY compaction_part TO '" + ArchiveExporter.sqlLiteral(chunkFile.toString()) +
                        "' (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 1)");
            }
        }
        return chunkFile;
    }

    private PendingPart finalizeAndStagePart(
            List<StagedRow> trailingBuffer,
            List<Path> spilledChunkFiles,
            Path scratchDir,
            int nextChunkSeq,
            ProfileTargetSpec spec,
            PartAccumulator acc,
            List<Path> rollbackPaths) throws Exception {
        if (spilledChunkFiles.isEmpty()) {
            return writeAndStagePartialParquet(trailingBuffer, null, spec, acc, rollbackPaths);
        }
        List<Path> allChunks = new ArrayList<>(spilledChunkFiles);
        if (!trailingBuffer.isEmpty()) {
            allChunks.add(spillChunkToScratchParquet(
                    trailingBuffer, spec.projectedEventColumns(), scratchDir, nextChunkSeq));
        }
        try {
            return writeAndStagePartialParquet(null, allChunks, spec, acc, rollbackPaths);
        } finally {
            if (allChunks.size() > spilledChunkFiles.size()) {
                Files.deleteIfExists(allChunks.get(allChunks.size() - 1));
            }
        }
    }

    private static void assignPartWindows(
            List<PendingPart> parts, Instant jobWindowStart, Instant jobWindowEnd) {
        if (parts.isEmpty())
            return;
        if (parts.size() == 1) {
            parts.get(0).assignedWindowStart = jobWindowStart;
            parts.get(0).assignedWindowEnd = jobWindowEnd;
            return;
        }
        boolean strictlyIncreasingCuts = true;
        Instant prevCut = jobWindowStart;
        for (int i = 0; i < parts.size() - 1; i++) {
            Instant prevMax = parts.get(i).maxPhenomenonTime;
            Instant nextMin = parts.get(i + 1).minPhenomenonTime;
            if (prevMax == null || nextMin == null || !prevMax.isBefore(nextMin) ||
                    !nextMin.isAfter(prevCut) || !nextMin.isBefore(jobWindowEnd)) {
                strictlyIncreasingCuts = false;
                break;
            }
            prevCut = nextMin;
        }
        if (!strictlyIncreasingCuts) {
            for (PendingPart part : parts) {
                part.assignedWindowStart = jobWindowStart;
                part.assignedWindowEnd = jobWindowEnd;
            }
            return;
        }
        Instant cursor = jobWindowStart;
        for (int i = 0; i < parts.size(); i++) {
            PendingPart part = parts.get(i);
            part.assignedWindowStart = cursor;
            if (i == parts.size() - 1) {
                part.assignedWindowEnd = jobWindowEnd;
            } else {
                Instant cut = parts.get(i + 1).minPhenomenonTime;
                part.assignedWindowEnd = cut;
                cursor = cut;
            }
        }
    }

    private PendingPart writeAndStagePartialParquet(
            List<StagedRow> inMemoryRows,
            List<Path> spilledChunks,
            ProfileTargetSpec spec,
            PartAccumulator acc,
            List<Path> rollbackPaths) throws Exception {
        markDirtyDate(spec.directoryDate());
        Path directory = root.resolve("datasets/observations/date=" + spec.directoryDate())
                .resolve("profile=" + ArchiveExporter.safePathComponent(spec.targetProfile()));
        ArchivePathPolicy.prepareDirectory(root, directory);

        UUID genId = UUID.randomUUID();
        Path relativeParquet = root.relativize(directory.resolve("generation-" + genId + ".parquet"));
        Path finalParquet = root.resolve(relativeParquet);
        Path partialParquet = finalParquet.resolveSibling(finalParquet.getFileName() + ".partial");

        Path relativeSchemas = root.relativize(directory.resolve("generation-" + genId + ".schemas.json.gz"));
        Path finalSchemas = root.resolve(relativeSchemas);
        Path partialSchemas = finalSchemas.resolveSibling(finalSchemas.getFileName() + ".partial");

        Path relativeManifest = root.relativize(directory.resolve("generation-" + genId + ".manifest.json"));
        Path finalManifest = root.resolve(relativeManifest);
        Path partialManifest = finalManifest.resolveSibling(finalManifest.getFileName() + ".partial");

        ArchivePathPolicy.prepareWriteTarget(root, partialParquet);
        ArchivePathPolicy.prepareWriteTarget(root, partialSchemas);
        ArchivePathPolicy.prepareWriteTarget(root, partialManifest);
        ArchivePathPolicy.prepareWriteTarget(root, finalParquet);
        ArchivePathPolicy.prepareWriteTarget(root, finalSchemas);
        ArchivePathPolicy.prepareWriteTarget(root, finalManifest);

        List<Path> created = List.of(
                finalManifest, finalSchemas, finalParquet,
                partialManifest, partialSchemas, partialParquet);
        rollbackPaths.addAll(created);

        // Dedicated short-lived file-backed DuckDB session per bounded part so native
        // BufferManager spills cleanly within memory_limit and releases 100% of memory on close.
        try (DuckDbResourcePolicy.Session writeSession =
                     DuckDbResourcePolicy.openFileBacked(config, "archive-compaction")) {
            Path opDir = writeSession.operationDirectory();
            boolean stageWriteFor9p = ParquetArchiveReader.isPathOn9pMount(directory);
            Path writeTarget;
            if (stageWriteFor9p) {
                writeTarget = opDir.resolve("part-" + genId + ".parquet").normalize();
                if (!writeTarget.getParent().equals(opDir.normalize()))
                    throw new IllegalStateException("Compaction temporary Parquet path escaped operation directory");
            } else {
                Files.deleteIfExists(partialParquet);
                writeTarget = partialParquet;
            }

            boolean projected = spec.projectedEventColumns();
            String sourceRelation;
            if (spilledChunks != null && !spilledChunks.isEmpty()) {
                StringBuilder filesExpr = new StringBuilder("read_parquet([");
                for (int i = 0; i < spilledChunks.size(); i++) {
                    if (i > 0)
                        filesExpr.append(',');
                    filesExpr.append('\'')
                            .append(ArchiveExporter.sqlLiteral(spilledChunks.get(i).toString()))
                            .append('\'');
                }
                filesExpr.append("])");
                sourceRelation = filesExpr.toString();
            } else {
                createCompactionPartTable(writeSession.connection(), projected);
                appendStagedRowsNative(writeSession.connection(), inMemoryRows, projected);
                sourceRelation = "compaction_part";
            }

            String copySql = buildV2CopySql(spec, writeTarget, sourceRelation);
            // DuckDB 1.5.x parallel Parquet V2 + Bloom-filter writers double per-thread
            // ZSTD/sort/Bloom buffers and can exhaust a 256 MB memory_limit on full
            // 50-lane daily/monthly event parts; single-threaded execution completes in
            // ~1.4 s using ~5 MiB resident memory and zero spill.
            try (Statement stmt = writeSession.connection().createStatement()) {
                stmt.execute("SET threads=1");
                stmt.execute("SET parquet_metadata_cache=false");
                stmt.execute(copySql);
            }

            if (stageWriteFor9p) {
                Files.deleteIfExists(partialParquet);
                ArchiveExporter.copyBounded(writeTarget, partialParquet);
                Files.deleteIfExists(writeTarget);
            }
        }

        ArchiveExporter.forceFile(partialParquet);
        String parquetSha256 = ArchiveExporter.sha256(partialParquet);
        long parquetBytes = Files.size(partialParquet);

        return new PendingPart(
                genId,
                spec.targetProfile(),
                directory,
                relativeParquet,
                partialParquet,
                finalParquet,
                relativeSchemas,
                partialSchemas,
                finalSchemas,
                relativeManifest,
                partialManifest,
                finalManifest,
                created,
                parquetSha256,
                parquetBytes,
                acc);
    }

    private static void createCompactionPartTable(
            java.sql.Connection duckConn, boolean projected) throws Exception {
        try (Statement ddl = duckConn.createStatement()) {
            if (projected) {
                ddl.execute("CREATE TABLE compaction_part (" +
                        "id_scope INTEGER NOT NULL, id_value BIGINT NOT NULL, " +
                        "datastream_scope INTEGER NOT NULL, datastream_id BIGINT NOT NULL, " +
                        "foi_scope INTEGER, foi_id BIGINT, " +
                        "phenomenon_time TIMESTAMP, result_time TIMESTAMP, result_json VARCHAR, " +
                        "ocr_norm VARCHAR, occ_obs_id VARCHAR, event_id VARCHAR, " +
                        "adj_code INTEGER, adj_count INTEGER, " +
                        "gamma_alarm BOOLEAN, neutron_alarm BOOLEAN, " +
                        "max_gamma DOUBLE, max_neutron DOUBLE)");
            } else {
                ddl.execute("CREATE TABLE compaction_part (" +
                        "id_scope INTEGER NOT NULL, id_value BIGINT NOT NULL, " +
                        "datastream_scope INTEGER NOT NULL, datastream_id BIGINT NOT NULL, " +
                        "foi_scope INTEGER, foi_id BIGINT, " +
                        "phenomenon_time TIMESTAMP, result_time TIMESTAMP, result_json VARCHAR)");
            }
        }
    }

    private void resolveMissingSchemas(
            List<PendingPart> pendingParts,
            Map<Long, ArchiveCatalog.SchemaSnapshot> resolvedSchemas) {
        Set<Long> missingIds = null;
        for (PendingPart part : pendingParts) {
            for (Long dsId : part.streamAccumulators.keySet()) {
                if (resolvedSchemas.get(dsId) == null) {
                    if (missingIds == null)
                        missingIds = new LinkedHashSet<>();
                    missingIds.add(dsId);
                }
            }
        }
        if (missingIds == null || missingIds.isEmpty())
            return;
        Map<Long, ArchiveCatalog.SchemaSnapshot> fallbackSchemas =
                catalog.loadDataStreamSchemasByIds(missingIds, dataStreamTable);
        if (!fallbackSchemas.isEmpty()) {
            resolvedSchemas.putAll(fallbackSchemas);
            LOG.info("Resolved {} of {} missing compaction datastream schema(s) via {} fallback",
                    fallbackSchemas.size(), missingIds.size(), dataStreamTable);
        }
    }

    private PublishedFileBundle publishPartMetadataFiles(
            PendingPart part,
            ProfileTargetSpec spec,
            Map<Long, ArchiveCatalog.SchemaSnapshot> resolvedSchemas,
            String aggregateDigestHex) throws Exception {
        List<ArchiveCatalog.SchemaSnapshot> partSchemas = part.streamAccumulators.keySet().stream()
                .sorted()
                .map(dsId -> {
                    ArchiveCatalog.SchemaSnapshot s = resolvedSchemas.get(dsId);
                    if (s == null)
                        throw new IllegalStateException("Missing datastream schema for stream " + dsId);
                    return s;
                })
                .toList();

        Files.deleteIfExists(part.partialSchemas);
        ArchiveExporter.writeSchemaSnapshot(part.partialSchemas, partSchemas);
        ArchiveExporter.forceFile(part.partialSchemas);
        String schemaSha256 = ArchiveExporter.sha256(part.partialSchemas);
        long schemaBytes = Files.size(part.partialSchemas);

        ArchiveGeneration generation = new ArchiveGeneration(
                part.generationId,
                part.targetProfile,
                part.assignedWindowStart,
                part.assignedWindowEnd,
                part.relativeParquet,
                part.parquetSha256,
                part.rowCount,
                part.minId,
                part.maxId,
                "SEALED",
                true,
                part.maxResultTime,
                part.minResultTime);

        List<String> manifestCols = spec.projectedEventColumns()
                ? ArchiveExporter.V2_EVENT_MANIFEST_COLUMNS
                : ArchiveExporter.V1_MANIFEST_COLUMNS;
        Files.deleteIfExists(part.partialManifest);
        ArchiveExporter.writeManifest(
                part.partialManifest,
                idScope,
                2,
                manifestCols,
                generation,
                part.parquetBytes,
                partSchemas,
                part.relativeSchemas,
                schemaSha256,
                schemaBytes);
        ArchiveExporter.forceFile(part.partialManifest);
        String manifestSha256 = ArchiveExporter.sha256(part.partialManifest);
        long manifestBytes = Files.size(part.partialManifest);

        Map<Long, ArchiveCatalog.StreamSummaryCounters> summaries = new HashMap<>(part.streamAccumulators.size() * 2);
        for (Map.Entry<Long, ArchiveStreamStatsAccumulator> entry : part.streamAccumulators.entrySet()) {
            summaries.put(entry.getKey(), entry.getValue().finish());
        }
        List<ArchiveCatalog.EventLocatorCandidate> locators = part.eventLocators.entrySet().stream()
                .map(e -> new ArchiveCatalog.EventLocatorCandidate(e.getKey(), e.getValue()))
                .toList();

        String parityDetail = "Compacted Parquet V2 parity verified sha256=" + aggregateDigestHex;
        ArchiveCatalog.CompactedGenerationActivation activation =
                new ArchiveCatalog.CompactedGenerationActivation(
                        generation,
                        part.relativeManifest,
                        part.parquetBytes,
                        manifestSha256,
                        manifestBytes,
                        part.relativeSchemas,
                        schemaSha256,
                        schemaBytes,
                        partSchemas,
                        summaries,
                        List.copyOf(part.latestByStream.values()),
                        locators,
                        parityDetail);
        return new PublishedFileBundle(
                activation,
                part.directory,
                part.partialParquet,
                part.finalParquet,
                part.partialSchemas,
                part.finalSchemas,
                part.partialManifest,
                part.finalManifest,
                part.createdFiles);
    }

    private void verifyPublishedPartsParity(
            List<PublishedFileBundle> bundles,
            ProfileTargetSpec spec,
            long expectedTotalRows,
            String expectedAggregateDigest) throws Exception {
        MultisetRowDigest targetDigest = new MultisetRowDigest();
        LongIdTracker targetIdsSeen = new LongIdTracker();
        long actualRows = 0L;

        for (int i = 0; i < bundles.size(); i++) {
            PublishedFileBundle bundle = bundles.get(i);
            ArchiveGeneration gen = bundle.activation().generation();
            Path diskParquet = bundle.partialParquet();
            String diskSha = ArchiveExporter.sha256(diskParquet);
            if (!gen.sha256().equals(diskSha)) {
                throw new IOException("Compacted Parquet SHA-256 mismatch on " + diskParquet);
            }

            try (DuckDbResourcePolicy.Session verifySession =
                         DuckDbResourcePolicy.open(config, "compaction-verify")) {
                Path opDir = verifySession.operationDirectory();
                Path normalizedDiskParquet = diskParquet.toAbsolutePath().normalize();
                Path localVerify = ArchiveExporter.stageIfNeeded(
                        normalizedDiskParquet, opDir, "verify-" + i + "-" + gen.id() + ".parquet");
                try {
                    if (spec.projectedEventColumns()) {
                        verifyProjectedColumnsPresent(verifySession.connection(), localVerify);
                    }
                    String sql = "SELECT id_value, datastream_id, foi_id, phenomenon_time, result_time, " +
                            "result_json, archive_version, profile FROM read_parquet('" +
                            ArchiveExporter.sqlLiteral(localVerify.toString()) + "')";
                    long partRows = 0L;
                    long partMinId = Long.MAX_VALUE;
                    long partMaxId = Long.MIN_VALUE;
                    try (Statement read = verifySession.connection().createStatement();
                         ResultSet rs = read.executeQuery(sql)) {
                        while (rs.next()) {
                            long obsId = rs.getLong(1);
                            long dsId = rs.getLong(2);
                            Long foiId = rs.getObject(3, Long.class);
                            Instant phenTime = UtcJdbcTime.getDuckDbInstant(rs, 4);
                            Instant resTime = UtcJdbcTime.getDuckDbInstant(rs, 5);
                            String resultJson = rs.getString(6);
                            int archiveVersion = rs.getInt(7);
                            String profile = rs.getString(8);
                            if (archiveVersion != 2 || !gen.profile().equals(profile)) {
                                throw new IOException("Compacted Parquet archive_version/profile mismatch on " + gen.id());
                            }
                            byte[] rowSha = computeSingleRowSha256(
                                    obsId, dsId, foiId, phenTime, resTime, resultJson);
                            targetDigest.observe(rowSha);
                            targetIdsSeen.add(obsId);
                            partRows++;
                            partMinId = Math.min(partMinId, obsId);
                            partMaxId = Math.max(partMaxId, obsId);
                        }
                    }
                    if (partRows != gen.rowCount() || partMinId != gen.minimumId() || partMaxId != gen.maximumId()) {
                        throw new IOException("Compacted Parquet count/min/max mismatch on " + gen.id());
                    }
                    actualRows = Math.addExact(actualRows, partRows);
                } finally {
                    if (!localVerify.equals(normalizedDiskParquet)) {
                        Files.deleteIfExists(localVerify);
                    }
                }
            }
        }

        targetIdsSeen.verifyNoDuplicates();
        if (actualRows != expectedTotalRows) {
            throw new IOException("Compacted Parquet total row mismatch: expected " +
                    expectedTotalRows + " actual " + actualRows);
        }
        String actualDigest = targetDigest.finishHex();
        if (!expectedAggregateDigest.equals(actualDigest)) {
            throw new IOException("Compacted Parquet SHA-256 row-digest parity mismatch: expected " +
                    expectedAggregateDigest + " actual " + actualDigest);
        }
    }

    private static void verifyProjectedColumnsPresent(
            java.sql.Connection duckConn, Path localParquet) throws Exception {
        Set<String> cols = new HashSet<>();
        String sql = "SELECT name FROM parquet_schema('" +
                ArchiveExporter.sqlLiteral(localParquet.toString()) + "')";
        try (Statement stmt = duckConn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                cols.add(rs.getString(1));
            }
        }
        List<String> required = List.of(
                "ocr_norm", "occ_obs_id", "event_id", "adj_code", "adj_count",
                "gamma_alarm", "neutron_alarm", "max_gamma", "max_neutron");
        if (!cols.containsAll(required)) {
            throw new IOException("Compacted V2 event Parquet is missing projected columns: " + cols);
        }
    }

    private String buildV2CopySql(ProfileTargetSpec spec, Path tempOut, String sourceRelation) {
        String profileLit = ArchiveExporter.sqlLiteral(spec.targetProfile());
        if (spec.projectedEventColumns()) {
            // Projected scalar columns are pre-extracted once in Java before insertion
            // so DuckDB never instantiates 29 per-expression 8 MiB yyjson arenas during ORDER BY.
            return "COPY (" +
                    "SELECT id_scope, id_value, datastream_scope, datastream_id, " +
                    "foi_scope, foi_id, phenomenon_time, result_time, result_json, " +
                    "2 AS archive_version, '" + profileLit + "' AS profile, " +
                    "ocr_norm, occ_obs_id, event_id, adj_code, adj_count, " +
                    "gamma_alarm, neutron_alarm, max_gamma, max_neutron " +
                    "FROM " + sourceRelation + " " +
                    "ORDER BY datastream_id, phenomenon_time, result_time, id_value" +
                    ") TO '" + ArchiveExporter.sqlLiteral(tempOut.toString()) + "' (" +
                    "FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION ZSTD, " +
                    "COMPRESSION_LEVEL " + config.zstdCompressionLevel + ", " +
                    "ROW_GROUP_SIZE " + spec.rowGroupSize() + ", " +
                    "BLOOM_FILTER_FALSE_POSITIVE_RATIO 0.01)";
        }
        return "COPY (" +
                "SELECT id_scope, id_value, datastream_scope, datastream_id, " +
                "foi_scope, foi_id, phenomenon_time, result_time, result_json, " +
                "2 AS archive_version, '" + profileLit + "' AS profile " +
                "FROM " + sourceRelation + " " +
                "ORDER BY datastream_id, phenomenon_time, result_time, id_value" +
                ") TO '" + ArchiveExporter.sqlLiteral(tempOut.toString()) + "' (" +
                "FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION ZSTD, " +
                "COMPRESSION_LEVEL " + config.zstdCompressionLevel + ", " +
                "ROW_GROUP_SIZE " + spec.rowGroupSize() + ")";
    }

    private static void appendStagedRowsNative(
            java.sql.Connection duckConn, List<StagedRow> rows, boolean projected) throws Exception {
        if (rows == null || rows.isEmpty())
            return;
        DuckDBConnection nativeConn = duckConn.unwrap(DuckDBConnection.class);
        try (DuckDBAppender appender = nativeConn.createAppender(
                DuckDBConnection.DEFAULT_SCHEMA, "compaction_part")) {
            for (StagedRow row : rows) {
                appender.beginRow();
                appender.append(row.idScope());
                appender.append(row.id());
                appender.append(row.dataStreamScope());
                appender.append(row.dataStreamId());
                if (row.foiId() == null) {
                    appender.appendNull();
                    appender.appendNull();
                } else {
                    appender.append(row.foiScope() != null ? row.foiScope() : row.idScope());
                    appender.append(row.foiId().longValue());
                }
                if (row.phenomenonTime() == null)
                    appender.appendNull();
                else
                    appender.append(LocalDateTime.ofInstant(row.phenomenonTime(), ZoneOffset.UTC));
                if (row.resultTime() == null)
                    appender.appendNull();
                else
                    appender.append(LocalDateTime.ofInstant(row.resultTime(), ZoneOffset.UTC));
                appender.append(row.resultJson());
                if (projected) {
                    ProjectedEventColumns ev = ProjectedEventColumns.extract(row.resultJson());
                    appender.append(ev.ocrNorm());
                    appender.append(ev.occObsId());
                    appender.append(ev.eventId());
                    appender.append(ev.adjCode());
                    appender.append(ev.adjCount());
                    appender.append(ev.gammaAlarm());
                    appender.append(ev.neutronAlarm());
                    appender.append(ev.maxGamma());
                    appender.append(ev.maxNeutron());
                }
                appender.endRow();
            }
        }
    }

    /**
     * Order-independent 576-bit homomorphic multiset digest (MSet-Add-Hash +
     * MSet-XOR-Hash over 256-bit per-row SHA-256 digests) requiring 72 bytes of
     * JVM memory instead of DuckDB temporary hash tables.
     */
    private static final class MultisetRowDigest {
        private long count;
        private long sum0;
        private long sum1;
        private long sum2;
        private long sum3;
        private long xor0;
        private long xor1;
        private long xor2;
        private long xor3;

        void observe(byte[] sha256) {
            long w0 = readLongBE(sha256, 0);
            long w1 = readLongBE(sha256, 8);
            long w2 = readLongBE(sha256, 16);
            long w3 = readLongBE(sha256, 24);
            count++;
            sum0 += w0;
            sum1 += w1;
            sum2 += w2;
            sum3 += w3;
            xor0 ^= w0;
            xor1 ^= w1;
            xor2 ^= w2;
            xor3 ^= w3;
        }

        String finishHex() throws Exception {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            ByteBuffer buf = ByteBuffer.allocate(72);
            buf.putLong(count);
            buf.putLong(sum0);
            buf.putLong(sum1);
            buf.putLong(sum2);
            buf.putLong(sum3);
            buf.putLong(xor0);
            buf.putLong(xor1);
            buf.putLong(xor2);
            buf.putLong(xor3);
            return HexFormat.of().formatHex(md.digest(buf.array()));
        }

        private static long readLongBE(byte[] b, int off) {
            return ((long) b[off] << 56)
                    | (((long) b[off + 1] & 0xFFL) << 48)
                    | (((long) b[off + 2] & 0xFFL) << 40)
                    | (((long) b[off + 3] & 0xFFL) << 32)
                    | (((long) b[off + 4] & 0xFFL) << 24)
                    | (((long) b[off + 5] & 0xFFL) << 16)
                    | (((long) b[off + 6] & 0xFFL) << 8)
                    | ((long) b[off + 7] & 0xFFL);
        }
    }

    private static final class LongIdTracker {
        private long[] ids = new long[1024];
        private int size;

        void add(long id) {
            if (size == ids.length) {
                ids = Arrays.copyOf(ids, Math.multiplyExact(ids.length, 2));
            }
            ids[size++] = id;
        }

        void verifyNoDuplicates() {
            if (size <= 1)
                return;
            Arrays.sort(ids, 0, size);
            for (int i = 1; i < size; i++) {
                if (ids[i] == ids[i - 1]) {
                    throw new IllegalStateException(
                            "Duplicate observation ID detected during compaction parity: " + ids[i]);
                }
            }
        }
    }

    private static byte[] computeSingleRowSha256(
            long id,
            long dataStreamId,
            Long foiId,
            Instant phenomenonTime,
            Instant resultTime,
            String resultJson) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        ByteBuffer header = ByteBuffer.allocate(8 + 8 + 1 + 8 + 1 + 8 + 4 + 1 + 8 + 4);
        header.putLong(id);
        header.putLong(dataStreamId);
        if (foiId == null) {
            header.put((byte) 0);
            header.putLong(0L);
        } else {
            header.put((byte) 1);
            header.putLong(foiId);
        }
        if (phenomenonTime == null) {
            header.put((byte) 0);
            header.putLong(0L);
            header.putInt(0);
        } else {
            header.put((byte) 1);
            header.putLong(phenomenonTime.getEpochSecond());
            header.putInt(phenomenonTime.getNano());
        }
        if (resultTime == null) {
            header.put((byte) 0);
            header.putLong(0L);
            header.putInt(0);
        } else {
            header.put((byte) 1);
            header.putLong(resultTime.getEpochSecond());
            header.putInt(resultTime.getNano());
        }
        digest.update(header.array());
        if (resultJson != null) {
            byte[] utf8 = resultJson.getBytes(StandardCharsets.UTF_8);
            ByteBuffer len = ByteBuffer.allocate(4);
            len.putInt(utf8.length);
            digest.update(len.array());
            digest.update(utf8);
        } else {
            ByteBuffer len = ByteBuffer.allocate(4);
            len.putInt(-1);
            digest.update(len.array());
        }
        return digest.digest();
    }

    private Map<Long, ArchiveCatalog.CompactedRowOwner> resolveMissingRowOwnersFromTargets(
            List<ArchiveGeneration> targetGens, Set<Long> missingIds) throws Exception {
        if (missingIds == null || missingIds.isEmpty() || targetGens.isEmpty())
            return Map.of();
        Map<Long, ArchiveCatalog.CompactedRowOwner> resolved = new HashMap<>(missingIds.size() * 2);
        try (DuckDbResourcePolicy.Session duckSession = DuckDbResourcePolicy.open(config, "compaction-verify")) {
            Path opDir = duckSession.operationDirectory();
            String idList = missingIds.stream().sorted().map(String::valueOf).collect(Collectors.joining(","));
            for (int i = 0; i < targetGens.size(); i++) {
                ArchiveGeneration gen = targetGens.get(i);
                if (missingIds.stream().noneMatch(id -> id >= gen.minimumId() && id <= gen.maximumId()))
                    continue;
                Path targetParquet = root.resolve(gen.objectPath()).toAbsolutePath().normalize();
                Path staged = ArchiveExporter.stageIfNeeded(
                        targetParquet, opDir, "resolve-" + i + ".parquet");
                try (Statement stmt = duckSession.connection().createStatement();
                     ResultSet rs = stmt.executeQuery(
                             "SELECT id_value, datastream_id, foi_id, result_json FROM read_parquet('" +
                                     ArchiveExporter.sqlLiteral(staged.toString()) +
                                     "', union_by_name=true) WHERE id_value IN (" + idList + ")")) {
                    while (rs.next()) {
                        long obsId = rs.getLong(1);
                        long dsId = rs.getLong(2);
                        Long foiId = rs.getObject(3, Long.class);
                        String json = rs.getString(4);
                        resolved.put(obsId, new ArchiveCatalog.CompactedRowOwner(
                                gen.id(),
                                gen.sha256(),
                                gen.profile(),
                                dsId,
                                foiId,
                                JsonCqlEvaluator.computeSummaryMask(json)));
                    }
                } finally {
                    if (!staged.equals(targetParquet)) {
                        Files.deleteIfExists(staged);
                    }
                }
            }
        }
        return resolved;
    }

    public int drainDeletingGenerations(Instant now) {
        return drainDeletingGenerations(now, true);
    }

    /**
     * Unlinks eligible {@code DELETING} archive generations whose grace window
     * has expired and removes stale unregistered {@code .partial} files.
     *
     * <p>Latency-sensitive startup paths pass {@code allowFullPartialSweep = false}
     * so boot drains {@code DELETING} generations and sweeps only {@code today},
     * {@code yesterday}, and cycle-touched parent directories without blocking on
     * a multi-year full-tree walk; the next background lifecycle tick with
     * {@code allowFullPartialSweep = true} then runs the initial full-tree
     * reconciliation sweep asynchronously.</p>
     */
    public int drainDeletingGenerations(Instant now, boolean allowFullPartialSweep) {
        Objects.requireNonNull(now, "now");
        Instant unlinkCutoff = now.minus(Duration.ofMinutes(Math.max(0, config.compactionUnlinkGraceMinutes)));
        List<ArchiveCatalog.DeletingGenerationRecord> candidates =
                catalog.listDrainableDeletingGenerations(unlinkCutoff);

        int finalized = 0;
        List<UUID> retiredIds = new ArrayList<>();
        Set<Path> allParentDirs = new LinkedHashSet<>();
        for (ArchiveCatalog.DeletingGenerationRecord rec : candidates) {
            if (archiveReader.activePinCount(rec.generationId()) > 0)
                continue;

            archiveReader.invalidateGenerations(
                    rec.objectRelativePaths(),
                    rec.sha256() != null ? List.of(rec.sha256()) : List.of());

            // Unlink physical files BEFORE deleting DELETING catalog rows so filesystem audit stays 100% clean.
            boolean allUnlinked = true;
            for (Path rel : rec.objectRelativePaths()) {
                try {
                    Path target = resolveSafeRegularDeleteTarget(rel);
                    if (target != null) {
                        if (target.getParent() != null)
                            allParentDirs.add(target.getParent());
                        LocalDate unlinkedDate = extractDatePartitionFromPath(target);
                        if (unlinkedDate != null)
                            markDirtyDate(unlinkedDate);
                        Files.deleteIfExists(target);
                    }
                } catch (IOException | RuntimeException ioError) {
                    allUnlinked = false;
                }
            }
            if (!allUnlinked)
                continue;

            if (catalog.finalizeDeletedGeneration(rec.generationId(), rec.jobId(), now)) {
                retiredIds.add(rec.generationId());
                finalized++;
            }
        }
        sweepStaleUnregisteredPartials(now, allParentDirs, false, allowFullPartialSweep);
        if (!allParentDirs.isEmpty()) {
            pruneEmptyProfileAndDateDirectories(allParentDirs);
        }
        if (!retiredIds.isEmpty() && retiredGenerationHook != null) {
            retiredGenerationHook.accept(retiredIds);
        }
        return finalized;
    }

    /**
     * Checks archive filesystem usage against configured telemetry storage-pressure
     * thresholds and transitions the oldest unheld {@code RAW_TELEMETRY} /
     * {@code DAILY_TELEMETRY} generations beyond the active retention floor into
     * {@code DELETING}. Operational event profiles and held observations are never
     * retired.
     */
    public TelemetryPressureResult enforceTelemetryStoragePressure(Instant now) {
        Objects.requireNonNull(now, "now");
        if (!config.telemetryPressureEnabled)
            return new TelemetryPressureResult(0, false, 0, 0L);
        try {
            if (!Files.isDirectory(root))
                return new TelemetryPressureResult(0, false, 0, 0L);
            FileStore fileStore = Files.getFileStore(root);
            return enforceTelemetryStoragePressure(now, fileStore.getTotalSpace(), fileStore.getUsableSpace());
        } catch (IOException | RuntimeException error) {
            LOG.warn("Archive telemetry storage-pressure check failed for {}: {}", root, error.getMessage());
            return new TelemetryPressureResult(0, false, 0, 0L);
        }
    }

    public TelemetryPressureResult enforceTelemetryStoragePressure(
            Instant now, long totalBytes, long usableBytes) {
        Objects.requireNonNull(now, "now");
        long safeTotal = Math.max(0L, totalBytes);
        long safeUsable = Math.max(0L, Math.min(safeTotal, usableBytes));
        long usedBytes = Math.max(0L, safeTotal - safeUsable);
        int percentUsed = safeTotal == 0L ? 0 : (int) Math.ceil((usedBytes * 100.0d) / safeTotal);
        if (!config.telemetryPressureEnabled || percentUsed < config.telemetryPressureTriggerUsagePercent)
            return new TelemetryPressureResult(percentUsed, false, 0, 0L);

        boolean critical = percentUsed >= config.telemetryPressureCriticalUsagePercent;
        int minRetentionDays = critical
                ? config.telemetryPressureCriticalMinimumRetentionDays
                : config.telemetryPressureMinimumRetentionDays;
        long targetBytes = (long) Math.floor(safeTotal * (config.telemetryPressureTargetUsagePercent / 100.0d));
        long rawBytesToFree = Math.max(0L, usedBytes - targetBytes);
        long pendingDeletingBytes = catalog.sumDeletingArchiveBytes();
        long remainingBytesToFree = rawBytesToFree - pendingDeletingBytes;
        if (remainingBytesToFree <= 0L)
            return new TelemetryPressureResult(percentUsed, critical, 0, 0L);

        Instant cutoff = now.minus(minRetentionDays, ChronoUnit.DAYS);
        ArchiveCatalog.TelemetryPressureRetirementResult retired =
                catalog.retireOldestUnheldTelemetryGenerationsForPressure(
                        cutoff,
                        remainingBytesToFree,
                        config.maximumTelemetryPressureRetirementsPerCycle,
                        now);
        if (retired.generationsRetired() > 0) {
            LOG.warn("Archive filesystem usage is {}% ({}); queued {} oldest unheld RAW_TELEMETRY generation(s) " +
                            "({} bytes, older than {} day(s)) for deletion while preserving all event profiles and holds",
                    percentUsed,
                    critical ? "CRITICAL" : "PRESSURE",
                    retired.generationsRetired(),
                    retired.queuedBytes(),
                    minRetentionDays);
        } else if (critical) {
            LOG.error("Archive filesystem usage is {}% (CRITICAL) with no unheld RAW_TELEMETRY generations older " +
                            "than {} day(s) eligible for retirement; operational event profiles and active holds remain protected",
                    percentUsed, minRetentionDays);
        }
        return new TelemetryPressureResult(
                percentUsed, critical, retired.generationsRetired(), retired.queuedBytes());
    }

    public void setFullPartialSweepInterval(Duration interval) {
        this.fullPartialSweepInterval = Objects.requireNonNull(interval, "interval");
    }

    /**
     * Records a UTC archive date partition touched by an active export,
     * compaction, or generation unlink so routine targeted partial sweeps clean
     * any orphaned {@code .partial} files in that partition without walking the
     * entire multi-year archive tree.
     */
    public void markDirtyDate(LocalDate utcDate) {
        if (utcDate == null)
            return;
        long token = dirtyDateSequence.incrementAndGet();
        synchronized (dirtyDatesLock) {
            dirtyDates.put(utcDate, token);
            while (dirtyDates.size() > MAX_TRACKED_DIRTY_DATES) {
                var eldest = dirtyDates.entrySet().iterator();
                if (eldest.hasNext()) {
                    eldest.next();
                    eldest.remove();
                } else {
                    break;
                }
            }
        }
    }

    public void markDirtyDate(Instant timestamp) {
        if (timestamp == null)
            return;
        markDirtyDate(LocalDate.ofInstant(timestamp, ZoneOffset.UTC));
    }

    Set<LocalDate> getTrackedDirtyDatesForTesting() {
        synchronized (dirtyDatesLock) {
            return Set.copyOf(dirtyDates.keySet());
        }
    }

    private Map<LocalDate, Long> snapshotDirtyDates() {
        synchronized (dirtyDatesLock) {
            if (dirtyDates.isEmpty())
                return Map.of();
            return new LinkedHashMap<>(dirtyDates);
        }
    }

    private void clearDirtyDateIfUnchanged(LocalDate date, long expectedToken) {
        if (date == null)
            return;
        synchronized (dirtyDatesLock) {
            Long current = dirtyDates.get(date);
            if (current != null && current.longValue() == expectedToken) {
                dirtyDates.remove(date);
            }
        }
    }

    private static LocalDate extractDatePartitionFromPath(Path path) {
        if (path == null)
            return null;
        for (Path component : path) {
            String name = component.toString();
            if (name.startsWith("date=") && name.length() == 15) {
                try {
                    return LocalDate.parse(name.substring(5));
                } catch (RuntimeException ignored) {
                }
            }
        }
        return null;
    }

    public Instant getLastFullPartialSweepAt() {
        return lastFullPartialSweepAt;
    }

    long getFullPartialSweepCountForTesting() {
        return fullPartialSweepCount.get();
    }

    long getTargetedPartialSweepCountForTesting() {
        return targetedPartialSweepCount.get();
    }

    private boolean shouldRunFullPartialSweep(Instant now) {
        Instant last = lastFullPartialSweepAt;
        if (last == null)
            return true;
        Duration interval = fullPartialSweepInterval;
        if (interval == null || interval.isZero() || interval.isNegative())
            return true;
        return now.isBefore(last) || !Duration.between(last, now).minus(interval).isNegative();
    }

    /**
     * Sweeps stale (&gt;= 2 hours old) unregistered {@code .partial} files left
     * behind by an interrupted export or compaction attempt so online
     * {@code oscar.sh archive verify} reconciliation remains self-healing.
     */
    int sweepStaleUnregisteredPartials(Instant now, Set<Path> touchedProfileDirs) {
        return sweepStaleUnregisteredPartials(now, touchedProfileDirs, true, true);
    }

    int sweepStaleUnregisteredPartials(Instant now, Set<Path> touchedProfileDirs, boolean forceFullTree) {
        return sweepStaleUnregisteredPartials(now, touchedProfileDirs, forceFullTree, true);
    }

    int sweepStaleUnregisteredPartials(
            Instant now, Set<Path> touchedProfileDirs, boolean forceFullTree, boolean allowFullSweep) {
        Path observationsDir = root.resolve("datasets/observations").normalize();
        if (!Files.exists(observationsDir, LinkOption.NOFOLLOW_LINKS) || Files.isSymbolicLink(observationsDir))
            return 0;
        if (catalog.hasActiveExportingJobs())
            return 0;

        Instant staleCutoff = now.minus(STALE_PARTIAL_MIN_AGE);
        int removed = 0;
        Map<UUID, Boolean> registrationCache = new HashMap<>();
        Map<LocalDate, Long> dirtySnapshot = snapshotDirtyDates();
        Set<LocalDate> datesWithRemainingPartials = new HashSet<>();
        try {
            Path realRoot = root.toRealPath();
            Path realObsDir = observationsDir.toRealPath();
            if (!realObsDir.startsWith(realRoot))
                return 0;
            final int[] removedCount = {0};
            SimpleFileVisitor<Path> visitor = new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
                    if (attrs.isSymbolicLink())
                        return FileVisitResult.SKIP_SUBTREE;
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
                    if (attrs.isSymbolicLink() || !attrs.isRegularFile())
                        return FileVisitResult.CONTINUE;
                    Path fileNamePath = file.getFileName();
                    if (fileNamePath == null)
                        return FileVisitResult.CONTINUE;
                    String fileName = fileNamePath.toString();
                    Matcher m = ARCHIVE_PARTIAL_FILE_PATTERN.matcher(fileName);
                    if (!m.matches())
                        return FileVisitResult.CONTINUE;
                    if (attrs.lastModifiedTime().toInstant().isAfter(staleCutoff)) {
                        LocalDate fileDate = extractDatePartitionFromPath(file);
                        if (fileDate != null)
                            datesWithRemainingPartials.add(fileDate);
                        return FileVisitResult.CONTINUE;
                    }
                    UUID genId = UUID.fromString(m.group(1));
                    boolean registered = registrationCache.computeIfAbsent(genId, id -> {
                        try {
                            return catalog.isGenerationRegistered(id);
                        } catch (RuntimeException ignored) {
                            return true; // fail closed when catalog check fails
                        }
                    });
                    if (registered) {
                        LocalDate fileDate = extractDatePartitionFromPath(file);
                        if (fileDate != null)
                            datesWithRemainingPartials.add(fileDate);
                        return FileVisitResult.CONTINUE;
                    }
                    try {
                        if (Files.deleteIfExists(file)) {
                            removedCount[0]++;
                            if (touchedProfileDirs != null && file.getParent() != null)
                                touchedProfileDirs.add(file.getParent());
                        }
                    } catch (IOException | RuntimeException ignored) {
                        LocalDate fileDate = extractDatePartitionFromPath(file);
                        if (fileDate != null)
                            datesWithRemainingPartials.add(fileDate);
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path file, IOException exc) {
                    return FileVisitResult.CONTINUE;
                }
            };

            if (forceFullTree || (allowFullSweep && shouldRunFullPartialSweep(now))) {
                Files.walkFileTree(realObsDir, Collections.emptySet(), 3, visitor);
                lastFullPartialSweepAt = now;
                fullPartialSweepCount.incrementAndGet();
                for (Map.Entry<LocalDate, Long> dirtyEntry : dirtySnapshot.entrySet()) {
                    if (!datesWithRemainingPartials.contains(dirtyEntry.getKey())) {
                        clearDirtyDateIfUnchanged(dirtyEntry.getKey(), dirtyEntry.getValue());
                    }
                }
            } else {
                // Startup and routine lifecycle ticks sweep only today's and yesterday's UTC
                // date partitions, any dirty dates touched by exports/compactions/unlinks, and
                // any profile directories touched by unlinked generations in this cycle,
                // avoiding a 3,652-directory full-tree walk across WSL 2 9p outside the
                // weekly reconciliation window.
                targetedPartialSweepCount.incrementAndGet();
                LocalDate today = LocalDate.ofInstant(now, ZoneOffset.UTC);
                LocalDate yesterday = today.minusDays(1);
                Set<LocalDate> targetDates = new LinkedHashSet<>(2 + dirtySnapshot.size());
                targetDates.add(today);
                targetDates.add(yesterday);
                targetDates.addAll(dirtySnapshot.keySet());
                List<Path> sweptDateDirs = new ArrayList<>(targetDates.size());
                for (LocalDate date : targetDates) {
                    Path dateDir = realObsDir.resolve("date=" + date);
                    if (Files.isDirectory(dateDir, LinkOption.NOFOLLOW_LINKS) && !Files.isSymbolicLink(dateDir)) {
                        Path realDateDir = dateDir.toRealPath();
                        if (realDateDir.startsWith(realObsDir) && !realDateDir.equals(realObsDir)) {
                            Files.walkFileTree(realDateDir, Collections.emptySet(), 2, visitor);
                            sweptDateDirs.add(realDateDir);
                        }
                    }
                    Long dirtyToken = dirtySnapshot.get(date);
                    if (dirtyToken != null && !datesWithRemainingPartials.contains(date)) {
                        clearDirtyDateIfUnchanged(date, dirtyToken);
                    }
                }
                if (touchedProfileDirs != null && !touchedProfileDirs.isEmpty()) {
                    Set<Path> initialTouched = new LinkedHashSet<>(touchedProfileDirs);
                    for (Path touched : initialTouched) {
                        if (touched == null
                                || !Files.isDirectory(touched, LinkOption.NOFOLLOW_LINKS)
                                || Files.isSymbolicLink(touched)) {
                            continue;
                        }
                        Path realTouched = touched.toRealPath();
                        if (!realTouched.startsWith(realObsDir) || realTouched.equals(realObsDir))
                            continue;
                        boolean alreadyCovered = false;
                        for (Path sweptDate : sweptDateDirs) {
                            if (realTouched.startsWith(sweptDate)) {
                                alreadyCovered = true;
                                break;
                            }
                        }
                        if (!alreadyCovered) {
                            Files.walkFileTree(realTouched, Collections.emptySet(), 1, visitor);
                        }
                    }
                }
            }
            removed = removedCount[0];
        } catch (IOException | RuntimeException ignored) {
        }
        if (removed > 0) {
            LOG.info("Removed {} stale unregistered archive .partial file(s) older than {}",
                    removed, STALE_PARTIAL_MIN_AGE);
        }
        return removed;
    }

    private void notifyRetiredGenerations(List<ArchiveGeneration> sources) {
        List<Path> paths = sources.stream().map(ArchiveGeneration::objectPath).toList();
        List<String> shas = sources.stream().map(ArchiveGeneration::sha256).filter(Objects::nonNull).toList();
        archiveReader.invalidateGenerations(paths, shas);
        if (retiredGenerationHook != null) {
            retiredGenerationHook.accept(sources.stream().map(ArchiveGeneration::id).toList());
        }
    }

    Path resolveSafeRegularDeleteTarget(Path relative) throws IOException {
        if (relative == null || relative.isAbsolute())
            return null;
        Path realRoot = root.toRealPath();
        Path normalized = realRoot.resolve(relative).normalize();
        if (!normalized.startsWith(realRoot) || normalized.equals(realRoot))
            throw new IOException("Refusing to unlink path outside archive root: " + relative);
        Path current = realRoot;
        for (Path part : realRoot.relativize(normalized)) {
            current = current.resolve(part);
            if (!Files.exists(current, LinkOption.NOFOLLOW_LINKS))
                return normalized;
            BasicFileAttributes partAttrs = Files.readAttributes(
                    current, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (partAttrs.isSymbolicLink())
                throw new IOException("Refusing to traverse symbolic link under archive root: " + current);
        }
        BasicFileAttributes attrs = Files.readAttributes(
                normalized, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (attrs.isSymbolicLink() || !attrs.isRegularFile())
            throw new IOException("Refusing to unlink non-regular archive entry: " + normalized);
        Path parent = normalized.getParent();
        if (parent == null || !parent.toRealPath().startsWith(realRoot))
            throw new IOException("Refusing to unlink path resolving outside archive root: " + normalized);
        return normalized;
    }

    private void pruneEmptyProfileAndDateDirectories(Set<Path> profileDirs) {
        Path observationsDir = root.resolve("datasets/observations").normalize();
        for (Path profileDir : profileDirs) {
            if (profileDir == null)
                continue;
            Path normProfile = profileDir.toAbsolutePath().normalize();
            if (!normProfile.startsWith(observationsDir) || normProfile.equals(observationsDir))
                continue;
            String name = normProfile.getFileName() != null ? normProfile.getFileName().toString() : "";
            if (name.startsWith("profile=")) {
                deleteDirectoryIfEmpty(normProfile);
                Path dateDir = normProfile.getParent();
                if (dateDir != null && !dateDir.equals(observationsDir) &&
                        dateDir.getFileName() != null &&
                        dateDir.getFileName().toString().startsWith("date=")) {
                    deleteDirectoryIfEmpty(dateDir);
                }
            }
        }
    }

    private static void deleteDirectoryIfEmpty(Path dir) {
        try {
            if (!Files.exists(dir, LinkOption.NOFOLLOW_LINKS) || Files.isSymbolicLink(dir))
                return;
            // Use direct rmdir (Files.deleteIfExists) without opening a DirectoryStream so
            // Windows WSL 2 9p mounts never allocate readdir handles on non-empty directories.
            Files.deleteIfExists(dir);
        } catch (DirectoryNotEmptyException ignored) {
        } catch (IOException | RuntimeException ignored) {
        }
    }

    private static void deletePathsQuietly(List<Path> paths) {
        for (Path p : paths) {
            try {
                if (p != null && !Files.isSymbolicLink(p))
                    Files.deleteIfExists(p);
            } catch (IOException ignored) {
            }
        }
    }

    private static final class PartAccumulator {
        long rowCount;
        long estimatedBytes;
        long minId = Long.MAX_VALUE;
        long maxId = Long.MIN_VALUE;
        Instant minPhenomenonTime;
        Instant maxPhenomenonTime;
        Instant lastPhenomenonTime;
        Instant minResultTime;
        Instant maxResultTime;
        final Map<Long, ArchiveStreamStatsAccumulator> streamAccumulators = new HashMap<>();
        final Map<Long, ArchiveCatalog.StreamLatestCandidate> latestByStream = new HashMap<>();
        final Map<String, Long> eventLocators = new HashMap<>();
        final Map<Long, PendingRowOwner> referencedRowOwners = new HashMap<>();

        void observe(StagedRow row, long estBytes, boolean trackOwner) {
            rowCount++;
            estimatedBytes = Math.addExact(estimatedBytes, estBytes);
            minId = Math.min(minId, row.id());
            maxId = Math.max(maxId, row.id());
            lastPhenomenonTime = row.phenomenonTime();
            if (row.phenomenonTime() != null) {
                if (minPhenomenonTime == null || row.phenomenonTime().isBefore(minPhenomenonTime))
                    minPhenomenonTime = row.phenomenonTime();
                if (maxPhenomenonTime == null || row.phenomenonTime().isAfter(maxPhenomenonTime))
                    maxPhenomenonTime = row.phenomenonTime();
            }
            Instant effectiveResult = row.resultTime() != null ? row.resultTime() : row.phenomenonTime();
            if (effectiveResult != null) {
                if (minResultTime == null || effectiveResult.isBefore(minResultTime))
                    minResultTime = effectiveResult;
                if (maxResultTime == null || effectiveResult.isAfter(maxResultTime))
                    maxResultTime = effectiveResult;
            }

            ArchiveStreamStatsAccumulator streamStats = streamAccumulators.computeIfAbsent(
                    row.dataStreamId(), ignored -> new ArchiveStreamStatsAccumulator());
            int mask = streamStats.observeRow(row.id(), row.resultJson(), eventLocators, true);
            if (trackOwner) {
                referencedRowOwners.put(row.id(), new PendingRowOwner(row.dataStreamId(), row.foiId(), mask));
            }

            latestByStream.merge(
                    row.dataStreamId(),
                    new ArchiveCatalog.StreamLatestCandidate(
                            row.dataStreamId(),
                            row.id(),
                            row.foiId(),
                            row.phenomenonTime(),
                            row.resultTime(),
                            row.resultJson()),
                    ArchiveStreamStatsAccumulator::pickNewerLatest);
        }
    }
}
