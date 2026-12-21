package org.sensorhub.impl.datastore.postgis.archive;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.archive.ParquetDuckDbQueryBuilder.ParquetQueryPlan;
import org.sensorhub.impl.datastore.postgis.archive.ParquetObjectAuthorizer.AuthorizedObjects;
import org.sensorhub.impl.datastore.postgis.archive.ParquetObjectAuthorizer.VerificationStamp;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;
import org.sensorhub.impl.datastore.postgis.connection.ConnectionManager;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * Reads only catalog-authorized Parquet objects and validates each object before
 * first use. Coordinates {@link ParquetLocalStageCache},
 * {@link ParquetObjectAuthorizer}, {@link ParquetClusterPlanner},
 * {@link ParquetDuckDbQueryBuilder}, {@link ParquetCqlCountEngine}, and
 * {@link ParquetStreamCursors}.
 */
public final class ParquetArchiveReader {
    static final long MIN_LOCAL_9P_CACHE_MAX_BYTES = ParquetLocalStageCache.MIN_LOCAL_9P_CACHE_MAX_BYTES;
    static final long MAX_LOCAL_9P_CACHE_MAX_BYTES = ParquetLocalStageCache.MAX_LOCAL_9P_CACHE_MAX_BYTES;
    static final long LOW_DISK_FLOOR_LOCAL_9P_CACHE_BYTES = ParquetLocalStageCache.LOW_DISK_FLOOR_LOCAL_9P_CACHE_BYTES;
    static final long LOW_DISK_THRESHOLD_BYTES = ParquetLocalStageCache.LOW_DISK_THRESHOLD_BYTES;
    static final String PROP_LOCAL_9P_CACHE_MAX_BYTES = ParquetLocalStageCache.PROP_LOCAL_9P_CACHE_MAX_BYTES;
    static final String ENV_LOCAL_9P_CACHE_MAX_BYTES = ParquetLocalStageCache.ENV_LOCAL_9P_CACHE_MAX_BYTES;

    public static final int WIDE_RAW_TELEMETRY_GENERATION_THRESHOLD =
            ParquetClusterPlanner.WIDE_RAW_TELEMETRY_GENERATION_THRESHOLD;
    static final int BOUNDARY_CQL_COUNT_INTERACTIVE_THRESHOLD =
            ParquetClusterPlanner.BOUNDARY_CQL_COUNT_INTERACTIVE_THRESHOLD;
    static final int BOUNDARY_CQL_ID_COUNT_INTERACTIVE_MAX_IDS =
            ParquetClusterPlanner.BOUNDARY_CQL_ID_COUNT_INTERACTIVE_MAX_IDS;

    private static final long MAX_VERIFIED_OBJECT_CACHE_ENTRIES = 65_536L;
    private static final long MAX_RESULT_TIME_CACHE_ENTRIES = 65_536L;

    /**
     * Per-generation base row and alarm/adjudication summary counters used to prune
     * zero-match generations in memory before opening a DuckDB session.
     *
     * <p>Negative values ({@code -1L}) for extended counters indicate that the
     * caller constructed a minimal summary without those fields; pruning logic
     * treats negative counters as unknown and fails open conservatively.</p>
     */
    public record GenerationSummary(
            boolean populated,
            long rowCount,
            long gammaAlarmCount,
            long neutronAlarmCount,
            long gammaNeutronAlarmCount,
            long gammaTrueCount,
            long neutronTrueCount,
            boolean splitAdjudicationPopulated,
            long nonAlarmOccupancyCount,
            long anyAlarmCount,
            long adjudicatedAlarmCount,
            long unadjudicatedAlarmCount,
            long adjudicatedGammaAlarmCount,
            long adjudicatedNeutronAlarmCount,
            long adjudicatedGammaNeutronAlarmCount,
            long unadjudicatedGammaAlarmCount,
            long unadjudicatedNeutronAlarmCount,
            long unadjudicatedGammaNeutronAlarmCount) {

        public GenerationSummary(
                boolean populated,
                long rowCount,
                long gammaAlarmCount,
                long neutronAlarmCount,
                long gammaNeutronAlarmCount,
                long gammaTrueCount,
                long neutronTrueCount) {
            this(populated, rowCount, gammaAlarmCount, neutronAlarmCount, gammaNeutronAlarmCount,
                    gammaTrueCount, neutronTrueCount,
                    false, -1L, -1L, -1L, -1L, -1L, -1L, -1L, -1L, -1L, -1L);
        }

        public GenerationSummary(long rowCount, long gammaAlarmCount, long neutronAlarmCount) {
            this(true, rowCount, gammaAlarmCount, neutronAlarmCount, 0L,
                    Math.max(0L, gammaAlarmCount), Math.max(0L, neutronAlarmCount));
        }

        public GenerationSummary(
                long rowCount,
                long gammaAlarmCount,
                long neutronAlarmCount,
                long gammaNeutronAlarmCount) {
            this(true, rowCount, gammaAlarmCount, neutronAlarmCount, gammaNeutronAlarmCount,
                    saturateNonNegativeAdd(gammaAlarmCount, gammaNeutronAlarmCount),
                    saturateNonNegativeAdd(neutronAlarmCount, gammaNeutronAlarmCount));
        }

        private static long saturateNonNegativeAdd(long a, long b) {
            long x = Math.max(0L, a);
            long y = Math.max(0L, b);
            long sum = x + y;
            return sum < 0L ? Long.MAX_VALUE : sum;
        }
    }

    public static final class PinnedGenerations implements AutoCloseable {
        private final ParquetArchiveReader owner;
        private final List<UUID> pinnedIds;
        private final AtomicBoolean closed = new AtomicBoolean();

        private PinnedGenerations(ParquetArchiveReader owner, List<UUID> pinnedIds) {
            this.owner = owner;
            this.pinnedIds = pinnedIds;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true) && !pinnedIds.isEmpty()) {
                owner.unpinGenerations(pinnedIds);
            }
        }
    }

    record ClusterStep(
            List<ArchiveGeneration> generations,
            Instant sliceStartInclusive,
            Instant sliceEndExclusive,
            boolean includeNullPhenomenon) {}

    @FunctionalInterface
    interface DirectReadFaultInjector {
        void beforeDirectRead(Set<String> filenames) throws SQLException;
    }

    public record ArchivedRow(ArchiveGeneration generation, ArchivedObservation observation) {}

    public record ArchivedMetadataRow(ArchiveGeneration generation, int idScope, long id,
                                      int dataStreamScope, long dataStreamId,
                                      Integer foiScope, Long foiId, Instant phenomenonTime,
                                      Instant resultTime, String profile) {}

    private final Path root;
    private final TieredArchiveConfig config;
    private final Cache<Path, VerificationStamp> verifiedObjectsCache = CacheBuilder.newBuilder()
            .maximumSize(MAX_VERIFIED_OBJECT_CACHE_ENTRIES)
            .build();
    private final Cache<String, Optional<Instant>> maxResultTimeCache = CacheBuilder.newBuilder()
            .maximumSize(MAX_RESULT_TIME_CACHE_ENTRIES)
            .build();
    private final Map<String, Optional<Instant>> maxResultTimeBySha256 = maxResultTimeCache.asMap();
    private final AtomicInteger maxBatchFileCountSeen = new AtomicInteger();
    private final ConcurrentHashMap<UUID, AtomicInteger> activeGenerationPins = new ConcurrentHashMap<>();

    private final ParquetObjectAuthorizer authorizer;
    private final ParquetCqlCountEngine cqlCountEngine;
    private final ParquetStreamCursors streamCursors;

    public ParquetArchiveReader(Path root) {
        this(root, defaultConfig(root));
    }

    public ParquetArchiveReader(Path root, TieredArchiveConfig config) {
        this.root = root.toAbsolutePath().normalize();
        this.config = Objects.requireNonNull(config, "config");
        this.authorizer = new ParquetObjectAuthorizer(this.root, this.config, verifiedObjectsCache.asMap());
        this.cqlCountEngine = new ParquetCqlCountEngine(
                this.config, this.authorizer, this::pinGenerationsFor, this::recordBatchFileCount);
        this.streamCursors = new ParquetStreamCursors(
                this.config, this.authorizer, this.cqlCountEngine,
                this::pinGenerationsFor, this::generationsPotentiallyNewerThanResultTime,
                this::recordBatchFileCount);
    }

    private static TieredArchiveConfig defaultConfig(Path root) {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.rootDirectory = root.toAbsolutePath().normalize().toString();
        Path normalizedRoot = root.toAbsolutePath().normalize();
        config.duckDbTemporaryDirectory = normalizedRoot.resolveSibling(
                normalizedRoot.getFileName() + ".duckdb-test-tmp").toString();
        return config;
    }

    /**
     * Eagerly initializes the configured private DuckDB scratch root and process
     * lease so fresh deployments expose bounded scratch hygiene immediately at
     * startup and reclaim any prior crash-era operation directories.
     */
    public void prepareScratchRoot() throws IOException {
        DuckDbResourcePolicy.prepareTemporaryRoot(config);
    }

    public PinnedGenerations pinGenerations(Collection<UUID> generationIds) {
        if (generationIds == null || generationIds.isEmpty())
            return new PinnedGenerations(this, List.of());
        List<UUID> unique = generationIds.stream()
                .filter(Objects::nonNull)
                .distinct()
                .toList();
        for (UUID id : unique) {
            activeGenerationPins.compute(id, (k, count) -> {
                if (count == null)
                    return new AtomicInteger(1);
                count.incrementAndGet();
                return count;
            });
        }
        return new PinnedGenerations(this, unique);
    }

    private PinnedGenerations pinGenerationsFor(Collection<ArchiveGeneration> generations) {
        if (generations == null || generations.isEmpty())
            return new PinnedGenerations(this, List.of());
        List<UUID> ids = new ArrayList<>(generations.size());
        for (ArchiveGeneration gen : generations) {
            if (gen != null && gen.id() != null)
                ids.add(gen.id());
        }
        return pinGenerations(ids);
    }

    public void unpinGenerations(Collection<UUID> generationIds) {
        if (generationIds == null || generationIds.isEmpty())
            return;
        Set<UUID> unique = new LinkedHashSet<>(generationIds);
        for (UUID id : unique) {
            if (id == null)
                continue;
            activeGenerationPins.computeIfPresent(id, (k, count) ->
                    count.decrementAndGet() <= 0 ? null : count);
        }
    }

    public int activePinCount(UUID generationId) {
        if (generationId == null)
            return 0;
        AtomicInteger counter = activeGenerationPins.get(generationId);
        return counter == null ? 0 : Math.max(0, counter.get());
    }

    public boolean hasActivePins(Collection<UUID> generationIds) {
        if (generationIds == null || generationIds.isEmpty())
            return false;
        for (UUID id : generationIds) {
            if (activePinCount(id) > 0)
                return true;
        }
        return false;
    }

    public void invalidateGenerations(Collection<Path> relativeObjectPaths, Collection<String> sha256s) {
        authorizer.invalidateObjects(relativeObjectPaths, sha256s);
        if (sha256s != null && !sha256s.isEmpty()) {
            for (String sha : sha256s) {
                if (sha != null)
                    maxResultTimeBySha256.remove(sha);
            }
        }
    }

    public void verifyGenerationObject(ArchiveGeneration generation) {
        Objects.requireNonNull(generation, "generation");
        try (PinnedGenerations ignored = pinGenerations(List.of(generation.id()))) {
            authorizer.verifyGenerationObjectUnpinned(generation);
        }
    }

    public List<ArchivedRow> read(ArchiveGeneration generation, ObsFilter filter,
                                  Set<Long> allowedDataStreams, Set<Long> allowedFois) {
        return read(List.of(generation), filter, allowedDataStreams, allowedFois, Long.MAX_VALUE);
    }

    /** Executes one DuckDB query over an explicit catalog-authorized file list. */
    public List<ArchivedRow> read(List<ArchiveGeneration> generations, ObsFilter filter,
                                  Set<Long> allowedDataStreams, Set<Long> allowedFois, long limit) {
        try (Stream<ArchivedRow> rows = stream(generations, filter, allowedDataStreams, allowedFois, limit)) {
            return rows.toList();
        }
    }

    /**
     * Lazily streams one globally ordered DuckDB result set over the explicit,
     * catalog-authorized object list. The cursor closes at exhaustion and is
     * also attached to {@link Stream#close()} for short-circuiting callers.
     */
    public Stream<ArchivedRow> stream(List<ArchiveGeneration> generations, ObsFilter filter,
                                      Set<Long> allowedDataStreams, Set<Long> allowedFois, long limit) {
        return stream(generations, filter, allowedDataStreams, allowedFois, limit, null);
    }

    public Stream<ArchivedRow> stream(List<ArchiveGeneration> generations, ObsFilter filter,
                                      Set<Long> allowedDataStreams, Set<Long> allowedFois, long limit,
                                      Function<Collection<UUID>, Set<Long>> mutatedIdsByClusterLookup) {
        long hint = filter != null ? Math.min(limit, filter.getLimit()) : limit;
        return stream(generations, filter, allowedDataStreams, allowedFois, limit,
                mutatedIdsByClusterLookup, hint, null, null, false, null);
    }

    public Stream<ArchivedRow> stream(List<ArchiveGeneration> generations, ObsFilter filter,
                                      Set<Long> allowedDataStreams, Set<Long> allowedFois, long limit,
                                      Function<Collection<UUID>, Set<Long>> mutatedIdsByClusterLookup,
                                      long callerHintLimit,
                                      Instant sliceStartInclusive,
                                      Instant sliceEndExclusive,
                                      boolean includeNullPhenomenon,
                                      String operationNameOverride) {
        return streamCursors.stream(generations, filter, allowedDataStreams, allowedFois, limit,
                mutatedIdsByClusterLookup, callerHintLimit,
                sliceStartInclusive, sliceEndExclusive, includeNullPhenomenon, operationNameOverride);
    }

    /** Visible for health metrics and resource-lifecycle regression tests. */
    public int getOpenCursorCount() {
        return streamCursors.getOpenCursorCount();
    }

    /**
     * Returns only those generations whose maximum {@code result_time} is at
     * least {@code minResultTime}, using catalog-persisted {@code max_result_time}
     * (or cached Parquet metadata per immutable generation SHA-256 for legacy
     * generations) so hot-satisfied {@code resultTime=latest} queries avoid
     * scanning historical Parquet payloads.
     */
    public List<ArchiveGeneration> generationsPotentiallyNewerThanResultTime(
            List<ArchiveGeneration> generations, Instant minResultTime) {
        if (generations.isEmpty() || minResultTime == null)
            return generations;
        List<ArchiveGeneration> uncached = new ArrayList<>();
        for (ArchiveGeneration generation : generations) {
            if (generation.maxResultTime() != null) {
                maxResultTimeBySha256.putIfAbsent(
                        generation.sha256(), Optional.of(generation.maxResultTime()));
            } else if (!maxResultTimeBySha256.containsKey(generation.sha256())) {
                uncached.add(generation);
            }
        }
        for (int offset = 0; offset < uncached.size(); offset += ParquetClusterPlanner.MAX_RESULT_TIME_METADATA_BATCH) {
            int end = Math.min(uncached.size(), offset + ParquetClusterPlanner.MAX_RESULT_TIME_METADATA_BATCH);
            populateMaxResultTimes(uncached.subList(offset, end));
        }
        return generations.stream()
                .filter(generation -> {
                    Instant catalogMax = generation.maxResultTime();
                    if (catalogMax != null)
                        return !catalogMax.isBefore(minResultTime);
                    return maxResultTimeBySha256
                            .getOrDefault(generation.sha256(), Optional.empty())
                            .map(maxResult -> !maxResult.isBefore(minResultTime))
                            .orElse(false);
                })
                .toList();
    }

    public Optional<Instant> cachedMaxResultTime(ArchiveGeneration generation) {
        if (generation == null)
            return Optional.empty();
        if (generation.maxResultTime() != null)
            return Optional.of(generation.maxResultTime());
        return maxResultTimeBySha256.getOrDefault(generation.sha256(), Optional.empty());
    }

    private void populateMaxResultTimes(List<ArchiveGeneration> uncached) {
        try (PinnedGenerations ignored = pinGenerationsFor(uncached)) {
            AuthorizedObjects objects = authorizer.authorize(uncached);
            if (objects.byFilename().isEmpty())
                return;
            Map<String, Optional<Instant>> discovered = new HashMap<>();
            try {
                ParquetDuckDbQueryBuilder.executeWithPreStageAndSession(
                        config, authorizer, objects, "metadata-max-result", null, discovered::clear,
                        (duckSession, activeObjects, directRead) -> {
                            executeMaxResultTimesQuery(duckSession, activeObjects, directRead, discovered);
                            return null;
                        });
            } catch (Exception e) {
                throw new IllegalStateException("Cannot inspect max result_time from " + uncached.size() +
                        " archive generation(s)", e);
            }
            for (ArchiveGeneration generation : uncached) {
                maxResultTimeBySha256.putIfAbsent(
                        generation.sha256(),
                        discovered.getOrDefault(generation.sha256(), Optional.empty()));
            }
        }
    }

    private void executeMaxResultTimesQuery(DuckDbResourcePolicy.Session duckSession,
                                            AuthorizedObjects objects,
                                            boolean directRead,
                                            Map<String, Optional<Instant>> discovered) throws Exception {
        if (directRead)
            authorizer.maybeInjectDirectReadFault(objects);
        recordBatchFileCount(objects.byFilename().size());
        String sql = ParquetDuckDbQueryBuilder.maxResultTimesSql(objects);
        try (PreparedStatement statement = ConnectionManager.trackCancellableStatement(
                     duckSession.connection().prepareStatement(sql), "DuckDB max result time metadata query");
             ResultSet result = statement.executeQuery()) {
            while (ParquetDuckDbQueryBuilder.nextCancellable(result)) {
                ArchiveGeneration generation = ParquetObjectAuthorizer.generationForFilename(objects, result.getString(1));
                Instant maxResult = UtcJdbcTime.getDuckDbInstant(result, 2);
                discovered.put(generation.sha256(), Optional.ofNullable(maxResult));
            }
        }
    }

    /**
     * Streams only archive metadata. No observation result JSON is read or
     * decoded, which keeps count/statistics scans bounded by Parquet metadata
     * columns rather than payload size.
     */
    public void forEachMetadata(List<ArchiveGeneration> generations, ObsFilter filter,
                                Set<Long> allowedDataStreams, Set<Long> allowedFois,
                                long limit, Consumer<ArchivedMetadataRow> consumer) {
        if (filter.getCQLFilter() != null || filter.getValuePredicate() != null ||
                filter.getPhenomenonLocation() != null)
            throw new IllegalArgumentException("Payload and spatial predicates require full observation decoding");
        try (PinnedGenerations ignored = pinGenerationsFor(generations)) {
            boolean latestSelection = (filter.getPhenomenonTime() != null && filter.getPhenomenonTime().isLatestTime()) ||
                    (filter.getResultTime() != null && filter.getResultTime().isLatestTime());
            if (!latestSelection && limit == Long.MAX_VALUE &&
                    generations.size() > ParquetClusterPlanner.MAX_RESULT_TIME_METADATA_BATCH) {
                for (List<ArchiveGeneration> batch : ParquetClusterPlanner.batchWindowClusters(
                        generations, ParquetClusterPlanner.MAX_RESULT_TIME_METADATA_BATCH))
                    forEachMetadataSingleBatch(batch, filter, allowedDataStreams, allowedFois, Long.MAX_VALUE, consumer);
                return;
            }
            forEachMetadataSingleBatch(generations, filter, allowedDataStreams, allowedFois, limit, consumer);
        }
    }

    private void forEachMetadataSingleBatch(List<ArchiveGeneration> generations, ObsFilter filter,
                                            Set<Long> allowedDataStreams, Set<Long> allowedFois,
                                            long limit, Consumer<ArchivedMetadataRow> consumer) {
        AuthorizedObjects objects = authorizer.authorize(generations);
        if (objects.byFilename().isEmpty())
            return;
        Function<AuthorizedObjects, ParquetQueryPlan> planFactory = auth -> ParquetDuckDbQueryBuilder.queryPlan(
                auth, filter, allowedDataStreams, allowedFois, false, true, limit,
                limit != Long.MAX_VALUE);
        boolean[] emittedAny = {false};
        try {
            ParquetDuckDbQueryBuilder.executeWithPreStageAndSession(
                    config, authorizer, objects, "metadata-query", () -> !emittedAny[0], null,
                    (duckSession, activeObjects, directRead) -> {
                        executeForEachMetadataPlan(
                                duckSession, planFactory.apply(activeObjects), activeObjects,
                                directRead, consumer, emittedAny);
                        return null;
                    });
        } catch (Exception e) {
            throw new IllegalStateException("Cannot scan metadata from " + generations.size() +
                    " archive generation(s)", e);
        }
    }

    private void executeForEachMetadataPlan(DuckDbResourcePolicy.Session duckSession,
                                            ParquetQueryPlan plan,
                                            AuthorizedObjects objects,
                                            boolean directRead,
                                            Consumer<ArchivedMetadataRow> consumer,
                                            boolean[] emittedAny) throws Exception {
        if (directRead)
            authorizer.maybeInjectDirectReadFault(objects);
        try (PreparedStatement statement = ConnectionManager.trackCancellableStatement(
                     duckSession.connection().prepareStatement(plan.sql()), "DuckDB metadata query")) {
            ParquetDuckDbQueryBuilder.bind(statement, plan.parameters());
            try (ResultSet result = statement.executeQuery()) {
                while (ParquetDuckDbQueryBuilder.nextCancellable(result)) {
                    ArchivedMetadataRow row = ParquetDuckDbQueryBuilder.decodeArchivedMetadataRow(result, objects);
                    emittedAny[0] = true;
                    consumer.accept(row);
                }
            }
        }
    }

    /** Counts structured matches entirely inside DuckDB without materializing payloads. */
    public long count(List<ArchiveGeneration> generations, ObsFilter filter,
                      Set<Long> allowedDataStreams, Set<Long> allowedFois) {
        if (filter.getCQLFilter() != null || filter.getValuePredicate() != null ||
                filter.getPhenomenonLocation() != null)
            throw new IllegalArgumentException("Payload and spatial predicates require full observation decoding");
        if (generations.isEmpty() ||
                (allowedDataStreams != null && allowedDataStreams.isEmpty()) ||
                (allowedFois != null && allowedFois.isEmpty()))
            return 0;
        try (PinnedGenerations ignored = pinGenerationsFor(generations)) {
            boolean latestSelection = (filter.getPhenomenonTime() != null && filter.getPhenomenonTime().isLatestTime()) ||
                    (filter.getResultTime() != null && filter.getResultTime().isLatestTime());
            if (!latestSelection && generations.size() > ParquetClusterPlanner.MAX_RESULT_TIME_METADATA_BATCH) {
                long total = 0;
                for (List<ArchiveGeneration> batch : ParquetClusterPlanner.batchWindowClusters(
                        generations, ParquetClusterPlanner.MAX_RESULT_TIME_METADATA_BATCH)) {
                    total += countSingleBatch(batch, filter, allowedDataStreams, allowedFois);
                    if (filter.getLimit() != Long.MAX_VALUE && total >= filter.getLimit())
                        return filter.getLimit();
                }
                return total;
            }
            return countSingleBatch(generations, filter, allowedDataStreams, allowedFois);
        }
    }

    private long countSingleBatch(List<ArchiveGeneration> generations, ObsFilter filter,
                                  Set<Long> allowedDataStreams, Set<Long> allowedFois) {
        AuthorizedObjects objects = authorizer.authorize(generations);
        if (objects.byFilename().isEmpty())
            return 0;
        ObsFilter unbounded = ObsFilter.Builder.from(filter).withLimit(Long.MAX_VALUE).build();
        Function<AuthorizedObjects, ParquetQueryPlan> planFactory = auth -> ParquetDuckDbQueryBuilder.queryPlan(
                auth, unbounded, allowedDataStreams, allowedFois, false, true, Long.MAX_VALUE, false);
        try {
            return ParquetDuckDbQueryBuilder.executeWithPreStageAndSession(
                    config, authorizer, objects, "cold-count", null, null,
                    (duckSession, activeObjects, directRead) -> executeCountPlan(
                            duckSession, planFactory.apply(activeObjects), activeObjects, filter, directRead));
        } catch (Exception e) {
            throw new IllegalStateException("Cannot count " + generations.size() + " archive generation(s)", e);
        }
    }

    private long executeCountPlan(DuckDbResourcePolicy.Session duckSession,
                                  ParquetQueryPlan plan,
                                  AuthorizedObjects objects,
                                  ObsFilter filter,
                                  boolean directRead) throws Exception {
        if (directRead)
            authorizer.maybeInjectDirectReadFault(objects);
        try (PreparedStatement statement = ConnectionManager.trackCancellableStatement(
                     duckSession.connection().prepareStatement(
                             "SELECT count(*) FROM (" + plan.sql() + ") archive_matches"),
                     "DuckDB cold count")) {
            ParquetDuckDbQueryBuilder.bind(statement, plan.parameters());
            try (ResultSet result = statement.executeQuery()) {
                long count = ParquetDuckDbQueryBuilder.nextCancellable(result) ? result.getLong(1) : 0;
                return filter.getLimit() == Long.MAX_VALUE ? count : Math.min(count, filter.getLimit());
            }
        }
    }

    /**
     * Counts how many specific observation IDs in {@code targetIds} also match
     * the structured {@code filter} inside {@code generations}, used to subtract
     * sparse overlaid/tombstoned base rows from a metadata-only cold count.
     */
    public long countMatchingIds(List<ArchiveGeneration> generations, int idScope,
                                 Set<Long> targetIds, ObsFilter filter,
                                 Set<Long> allowedDataStreams, Set<Long> allowedFois) {
        if (generations.isEmpty() || targetIds == null || targetIds.isEmpty() ||
                (allowedDataStreams != null && allowedDataStreams.isEmpty()) ||
                (allowedFois != null && allowedFois.isEmpty()))
            return 0;
        List<Long> effectiveIds;
        if (filter.getInternalIDs() != null && !filter.getInternalIDs().isEmpty()) {
            effectiveIds = filter.getInternalIDs().stream()
                    .filter(id -> id.getScope() == idScope && targetIds.contains(id.getIdAsLong()))
                    .map(BigId::getIdAsLong)
                    .sorted()
                    .toList();
            if (effectiveIds.isEmpty())
                return 0;
        } else {
            effectiveIds = targetIds.stream().sorted().toList();
        }

        long total = 0;
        final int idBatchSize = 1_000;
        for (int offset = 0; offset < effectiveIds.size(); offset += idBatchSize) {
            List<BigId> chunk = effectiveIds.subList(offset, Math.min(effectiveIds.size(), offset + idBatchSize))
                    .stream()
                    .map(id -> BigId.fromLong(idScope, id))
                    .toList();
            ObsFilter chunkFilter = ObsFilter.Builder.from(filter)
                    .withInternalIDs(chunk)
                    .withLimit(Long.MAX_VALUE)
                    .build();
            total = Math.addExact(total, count(generations, chunkFilter, allowedDataStreams, allowedFois));
        }
        return total;
    }

    /**
     * Counts cold archive observations matching structured + CQL predicates
     * without constructing SWE {@code DataBlock} instances or sorting rows.
     */
    public long countCql(List<ArchiveGeneration> generations, ObsFilter filter,
                         Set<Long> allowedDataStreams, Set<Long> allowedFois,
                         Set<Long> excludedIds) {
        return countCql(generations, filter, allowedDataStreams, allowedFois, excludedIds, null, null);
    }

    public long countCql(List<ArchiveGeneration> generations, ObsFilter filter,
                         Set<Long> allowedDataStreams, Set<Long> allowedFois,
                         Set<Long> excludedIds,
                         Map<UUID, GenerationSummary> summariesByGeneration) {
        return countCql(generations, filter, allowedDataStreams, allowedFois,
                excludedIds, null, summariesByGeneration);
    }

    public long countCql(List<ArchiveGeneration> generations, ObsFilter filter,
                         Set<Long> allowedDataStreams, Set<Long> allowedFois,
                         Set<Long> excludedIds,
                         Map<UUID, Set<Long>> excludedIdsByGeneration,
                         Map<UUID, GenerationSummary> summariesByGeneration) {
        return cqlCountEngine.countCql(generations, filter, allowedDataStreams, allowedFois,
                excludedIds, excludedIdsByGeneration, summariesByGeneration);
    }

    /**
     * Counts base cold archive observations for an explicit per-generation ID
     * set that match structured + CQL predicates, returning per-generation
     * counts in batched DuckDB scans with {@code id_value} min/max pruning.
     */
    public Map<UUID, Long> countMatchingIdsCqlByGeneration(
            List<ArchiveGeneration> generations,
            Map<UUID, Set<Long>> targetIdsByGeneration,
            ObsFilter filter,
            Set<Long> allowedDataStreams,
            Set<Long> allowedFois) {
        return cqlCountEngine.countMatchingIdsCqlByGeneration(
                generations, targetIdsByGeneration, filter, allowedDataStreams, allowedFois);
    }

    // -------------------------------------------------------------------------
    // Preserved reflection contracts for unit tests
    // -------------------------------------------------------------------------

    @SuppressWarnings("unused")
    private AuthorizedObjects authorize(List<ArchiveGeneration> generations) {
        return authorizer.authorize(generations);
    }

    @SuppressWarnings("unused")
    private ParquetQueryPlan queryPlan(AuthorizedObjects objects, ObsFilter filter,
                                       Set<Long> allowedDataStreams, Set<Long> allowedFois,
                                       boolean includeResult, boolean applyLatest, long limit,
                                       boolean ordered) {
        return ParquetDuckDbQueryBuilder.queryPlan(
                objects, filter, allowedDataStreams, allowedFois,
                includeResult, applyLatest, limit, ordered);
    }

    // -------------------------------------------------------------------------
    // Preserved static helpers & testing accessors
    // -------------------------------------------------------------------------

    private void recordBatchFileCount(int fileCount) {
        if (fileCount <= 0)
            return;
        maxBatchFileCountSeen.accumulateAndGet(fileCount, Math::max);
    }

    public long authorizeColdStatCountForTesting() {
        return authorizer.authorizeColdStatCountForTesting();
    }

    public void resetAuthorizeColdStatCountForTesting() {
        authorizer.resetAuthorizeColdStatCountForTesting();
    }

    public int maxBatchFileCountSeenForTesting() {
        return maxBatchFileCountSeen.get();
    }

    public void resetMaxBatchFileCountSeenForTesting() {
        maxBatchFileCountSeen.set(0);
    }

    public long wideTelemetrySessionOpensForTesting() {
        return streamCursors.wideTelemetrySessionOpensForTesting();
    }

    public void resetWideTelemetrySessionOpensForTesting() {
        streamCursors.resetWideTelemetrySessionOpensForTesting();
    }

    public void setLocalStageCacheForTestingPublic(Path cacheDir, long maxBytes, boolean resetOnOpen)
            throws IOException {
        authorizer.setLocalStageCacheForTesting(cacheDir, maxBytes, resetOnOpen);
    }

    void setDirectReadFaultInjectorForTesting(DirectReadFaultInjector injector) {
        authorizer.setDirectReadFaultInjectorForTesting(injector);
    }

    public void setForceProactiveLocalStagingForTesting(Boolean force) {
        authorizer.setForceProactiveLocalStagingForTesting(force);
    }

    void setLocalStageCacheForTesting(Path cacheDir, long maxBytes) throws IOException {
        authorizer.setLocalStageCacheForTesting(cacheDir, maxBytes, true);
    }

    void setPersistentLocalStageCacheForTesting(Path cacheDir, long maxBytes) throws IOException {
        authorizer.setLocalStageCacheForTesting(cacheDir, maxBytes, false);
    }

    long localStageCacheCopyCountForTesting() {
        return authorizer.localStageCacheCopyCountForTesting();
    }

    long localStageCachePinHitCountForTesting() {
        return authorizer.localStageCachePinHitCountForTesting();
    }

    long localStageCacheTrackedBytesForTesting() {
        return authorizer.localStageCacheTrackedBytesForTesting();
    }

    public long cqlCountDuckDbSessionOpensForTesting() {
        return cqlCountEngine.cqlCountDuckDbSessionOpensForTesting();
    }

    public long cqlCountCacheHitsForTesting() {
        return cqlCountEngine.cqlCountCacheHitsForTesting();
    }

    public long cqlCountBaseReuseHitsForTesting() {
        return cqlCountEngine.cqlCountBaseReuseHitsForTesting();
    }

    public long cqlCountZeroMatchPrunedGenerationsForTesting() {
        return cqlCountEngine.cqlCountZeroMatchPrunedGenerationsForTesting();
    }

    public long cqlCountScannedGenerationsForTesting() {
        return cqlCountEngine.cqlCountScannedGenerationsForTesting();
    }

    static boolean is9pFileSystemType(String fsType) {
        return ParquetLocalStageCache.is9pFileSystemType(fsType);
    }

    static boolean isVolatileMemoryFileSystemType(String fsType) {
        return ParquetLocalStageCache.isVolatileMemoryFileSystemType(fsType);
    }

    static List<Path> candidateLocal9pCacheDirectories(TieredArchiveConfig cfg) {
        return ParquetLocalStageCache.candidateLocal9pCacheDirectories(cfg);
    }

    static long resolveLocal9pCacheMaxBytes(Path cacheDir, Path archiveRoot) {
        return ParquetLocalStageCache.resolveLocal9pCacheMaxBytes(cacheDir, archiveRoot);
    }

    public static long computeLocal9pCacheMaxBytes(long minUsableBytes, String explicitOverride) {
        return ParquetLocalStageCache.computeLocal9pCacheMaxBytes(minUsableBytes, explicitOverride);
    }

    static boolean isPathOn9pMount(Path path) {
        return ParquetLocalStageCache.isPathOn9pMount(path);
    }

    static JsonCqlEvaluator.ProjectedColumnMode resolveProjectedColumnMode(
            Collection<ArchiveGeneration> generations) {
        return ParquetClusterPlanner.resolveProjectedColumnMode(generations);
    }

    static List<ClusterStep> sliceWideCluster(
            List<ArchiveGeneration> cluster,
            ObsFilter filter,
            boolean descending,
            long callerHintLimit) {
        return ParquetClusterPlanner.sliceWideCluster(cluster, filter, descending, callerHintLimit);
    }

    static String cqlCountOperationName(int uncachedGenerationCount) {
        return ParquetClusterPlanner.cqlCountOperationName(uncachedGenerationCount);
    }

    static String cqlIdCountOperationName(int generationCount, int targetIdCount) {
        return ParquetClusterPlanner.cqlIdCountOperationName(generationCount, targetIdCount);
    }

    static String queryOperationName(ObsFilter filter, Collection<ArchiveGeneration> generations) {
        return ParquetClusterPlanner.queryOperationName(filter, generations);
    }

    static String resolveOperationName(
            ObsFilter filter, Collection<ArchiveGeneration> generations, String operationNameOverride) {
        return ParquetClusterPlanner.resolveOperationName(filter, generations, operationNameOverride);
    }

    public static String computeExcludedIdsDigest(Collection<Long> excludedIds) {
        return ParquetCqlCountEngine.computeExcludedIdsDigest(excludedIds);
    }

    static String computeSortedExcludedIdsDigest(NavigableSet<Long> sortedExcludedIds) {
        return ParquetCqlCountEngine.computeSortedExcludedIdsDigest(sortedExcludedIds);
    }

    static boolean isDuckDbOutOfMemoryError(Throwable error) {
        return ParquetDuckDbQueryBuilder.isDuckDbOutOfMemoryError(error);
    }

    static boolean isTransientReadMemoryError(Throwable error) {
        return ParquetDuckDbQueryBuilder.isTransientReadMemoryError(error);
    }
}
