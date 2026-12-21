package org.sensorhub.impl.datastore.postgis.store.obs;

import org.sensorhub.api.common.BigId;
import org.sensorhub.api.data.IObsData;
import org.sensorhub.api.datastore.obs.IObsStore;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.api.datastore.obs.ObsStats;
import org.sensorhub.api.datastore.obs.ObsStatsQuery;
import org.sensorhub.api.feature.FeatureId;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveCatalog;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveGeneration;
import org.sensorhub.impl.datastore.postgis.archive.ImmutableObservationStageManager;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader;
import org.sensorhub.impl.datastore.postgis.archive.TieredArchiveConfig;
import org.sensorhub.impl.datastore.postgis.archive.UtcJdbcTime;
import org.sensorhub.impl.datastore.postgis.builder.ParameterizedQuery;
import org.sensorhub.impl.datastore.postgis.builder.QueryBuilderObsStore;
import org.vast.util.TimeExtent;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Coordinates order-independent metadata scanning and bounded-heap histogram /
 * statistics aggregation across PostgreSQL hot storage and Parquet cold
 * generations for {@link OscarTieredObsStore}.
 */
final class TieredMetadataStatsCoordinator {

    private final String tableName;
    private final int idScope;
    private final TieredArchiveConfig archiveConfig;
    private final ArchiveCatalog archiveCatalog;
    private final ParquetArchiveReader archiveReader;
    private final Supplier<Connection> connectionProvider;
    private final QueryBuilderObsStore queryBuilder;
    private final Supplier<ImmutableObservationStageManager> immutableStageSupplier;
    private final TieredQuerySupport querySupport;
    private final Function<ObsFilter, Stream<Map.Entry<BigId, IObsData>>> selectEntriesFn;
    private final Supplier<ObsFilter> selectAllFilterSupplier;

    TieredMetadataStatsCoordinator(
            String tableName,
            int idScope,
            TieredArchiveConfig archiveConfig,
            ArchiveCatalog archiveCatalog,
            ParquetArchiveReader archiveReader,
            Supplier<Connection> connectionProvider,
            QueryBuilderObsStore queryBuilder,
            Supplier<ImmutableObservationStageManager> immutableStageSupplier,
            TieredQuerySupport querySupport,
            Function<ObsFilter, Stream<Map.Entry<BigId, IObsData>>> selectEntriesFn,
            Supplier<ObsFilter> selectAllFilterSupplier) {
        this.tableName = tableName;
        this.idScope = idScope;
        this.archiveConfig = archiveConfig;
        this.archiveCatalog = archiveCatalog;
        this.archiveReader = archiveReader;
        this.connectionProvider = connectionProvider;
        this.queryBuilder = queryBuilder;
        this.immutableStageSupplier = immutableStageSupplier;
        this.querySupport = querySupport;
        this.selectEntriesFn = selectEntriesFn;
        this.selectAllFilterSupplier = selectAllFilterSupplier;
    }

    static boolean supportsMetadataScan(ObsFilter filter) {
        return filter.getCQLFilter() == null && filter.getValuePredicate() == null &&
                filter.getPhenomenonLocation() == null && filter.getLimit() == Long.MAX_VALUE &&
                (filter.getPhenomenonTime() == null ||
                        (!filter.getPhenomenonTime().isLatestTime() && !filter.getPhenomenonTime().isCurrentTime())) &&
                (filter.getResultTime() == null ||
                        (!filter.getResultTime().isLatestTime() && !filter.getResultTime().isCurrentTime()));
    }

    private MetadataScanPlan prepareMetadataScan(ObsFilter filter) {
        TieredQuerySupport.ResolvedRelatedFilter related = querySupport.resolveRelatedFilter(filter);
        if (!related.matches())
            return new MetadataScanPlan(filter, related.dataStreams(), related.fois(), List.of(), false);
        ObsFilter resolvedFilter = related.filter();
        if (querySupport.isAllMutableOnlyDataStreams(related.dataStreams()))
            return new MetadataScanPlan(resolvedFilter, related.dataStreams(), related.fois(), List.of(), true);
        TieredQuerySupport.ArchiveBounds bounds = TieredQuerySupport.archiveBounds(resolvedFilter);
        Instant minResultTime = TieredQuerySupport.minResultTimeBound(resolvedFilter);
        Instant maxResultTime = TieredQuerySupport.maxResultTimeBound(resolvedFilter);
        Long oneId = resolvedFilter.getInternalIDs() != null && resolvedFilter.getInternalIDs().size() == 1
                ? resolvedFilter.getInternalIDs().first().getIdAsLong() : null;
        Long minId = resolvedFilter.getInternalIDs() != null && resolvedFilter.getInternalIDs().size() > 1
                ? resolvedFilter.getInternalIDs().first().getIdAsLong() : null;
        Long maxId = resolvedFilter.getInternalIDs() != null && resolvedFilter.getInternalIDs().size() > 1
                ? resolvedFilter.getInternalIDs().last().getIdAsLong() : null;
        Set<String> allowedProfiles = querySupport.resolveAllowedProfilesForDataStreams(related.dataStreams());
        List<ArchiveGeneration> candidates = querySupport.pruneAndBackfillLegacyResultTimeCandidates(
                archiveCatalog.candidates(
                        bounds.start(), bounds.end(), oneId, minId, maxId,
                        related.dataStreams(), minResultTime, maxResultTime, allowedProfiles),
                minResultTime);
        return new MetadataScanPlan(resolvedFilter, related.dataStreams(), related.fois(), candidates, true);
    }

    /**
     * Emits the logical hot/cold union as signed metadata contributions.
     * Positive/negative pairs remove the intentional grace overlap without
     * retaining millions of IDs. Sparse overlays/tombstones are then applied
     * as a correction layer. includeRange is false for rows whose base time
     * was superseded, so reported min/max ranges remain exact.
     */
    private void scanMetadata(MetadataScanPlan plan, MetadataVisitor visitor) {
        if (!plan.matches())
            return;
        boolean parentTableOnly = querySupport.isAllMutableOnlyDataStreams(plan.dataStreams());
        scanHotMetadata(plan.filter(), parentTableOnly, hot -> {
            visitor.visit(hot.metadata(), 1, true);
            if (hot.coldOverlap())
                visitor.visit(hot.metadata(), -1, false);
        });

        archiveReader.forEachMetadata(plan.candidates(), plan.filter(), plan.dataStreams(), plan.fois(),
                Long.MAX_VALUE, row -> {
                    ObservationMetadata metadata = fromArchived(row);
                    visitor.visit(metadata, 1, true);
                });
    }

    private void scanHotMetadata(ObsFilter filter, boolean parentTableOnly, Consumer<HotMetadata> consumer) {
        ObsFilter unbounded = ObsFilter.Builder.from(filter).withLimit(Long.MAX_VALUE).build();
        Set<IObsStore.ObsField> fields = Set.of(
                IObsStore.ObsField.DATASTREAM_ID,
                IObsStore.ObsField.FOI_ID,
                IObsStore.ObsField.PHENOMENON_TIME,
                IObsStore.ObsField.RESULT_TIME);
        // Metadata aggregation is order-independent. Avoid forcing PostgreSQL
        // to sort the complete hot relation before the streaming aggregate, and
        // project tableoid/archivegenerationid directly in the single table scan
        // instead of self-joining the partitioned obs hierarchy back onto itself.
        boolean useStageOwnership = immutableStageSupplier.get() != null && !parentTableOnly;
        String markerColumn = useStageOwnership
                ? "tableoid"
                : "archivegenerationid";
        ParameterizedQuery selected = queryBuilder.createParameterizedUnorderedSelectEntriesQuery(
                unbounded, fields, parentTableOnly, markerColumn);
        String escapedTable = tableName.replace("'", "''");
        String ownership = useStageOwnership
                ? "owner.generation_id"
                : "matched.archivegenerationid";
        String stageOwnership = useStageOwnership
                ? " LEFT JOIN (SELECT child_table, to_regclass(child_table) AS child_oid " +
                "FROM oscar_obs_stage_partition WHERE store_key='" + escapedTable + "' " +
                "AND id_scope=" + idScope + ") stage ON stage.child_oid=matched.tableoid " +
                "LEFT JOIN oscar_obs_stage_owner owner ON owner.store_key='" + escapedTable + "' " +
                "AND owner.id_scope=" + idScope + " AND owner.child_table=stage.child_table " +
                "AND owner.observation_id=matched.id"
                : "";
        String sql = "SELECT matched.id, matched.datastreamid, matched.foiid, matched.phenomenontime, " +
                "matched.resulttime, EXISTS (SELECT 1 FROM oscar_archive_generation generation " +
                "WHERE generation.id=" + ownership + " " +
                "AND generation.store_key='" + escapedTable + "' " +
                "AND generation.id_scope=" + idScope + " " +
                "AND generation.state IN ('ACTIVE','SEALED')) AS cold_overlap " +
                "FROM (" + selected.sql() + ") matched" +
                stageOwnership;
        try (Connection connection = connectionProvider.get()) {
            connection.setReadOnly(true);
            connection.setAutoCommit(false); // PostgreSQL cursor fetch requires a transaction
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                selected.bind(statement);
                statement.setFetchSize(PostgisObsStoreImpl.STREAM_FETCH_SIZE);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        Long foi = result.getObject(3, Long.class);
                        Instant phenomenon = UtcJdbcTime.getInstant(result, 4);
                        Instant resultTime = UtcJdbcTime.getInstant(result, 5);
                        consumer.accept(new HotMetadata(new ObservationMetadata(
                                result.getLong(1), idScope, result.getLong(2),
                                foi == null ? null : idScope, foi,
                                phenomenon,
                                resultTime), result.getBoolean(6)));
                    }
                }
            }
            connection.rollback();
        } catch (Exception e) {
            throw new IllegalStateException("Cannot scan hot observation metadata", e);
        }
    }

    private static ObservationMetadata fromArchived(ParquetArchiveReader.ArchivedMetadataRow row) {
        return new ObservationMetadata(row.id(), row.dataStreamScope(), row.dataStreamId(),
                row.foiScope(), row.foiId(), row.phenomenonTime(), row.resultTime());
    }

    Stream<ObsStats> getStatistics(ObsStatsQuery query) {
        ObsFilter filter = query.getObsFilter() == null ? selectAllFilterSupplier.get() : query.getObsFilter();
        StatsAccumulator accumulator = new StatsAccumulator(idScope, query, filter);

        if (archiveConfig.enabled && supportsMetadataScan(filter) &&
                !archiveCatalog.hasObservationMutations()) {
            MetadataScanPlan plan = prepareMetadataScan(filter);
            scanMetadata(plan, accumulator::accept);
            accumulator.prepareHistogram();
            if (query.getHistogramBinSize() != null)
                scanMetadata(plan, accumulator::acceptHistogram);
        } else {
            // Arbitrary value/spatial predicates and latest/current selection
            // require normal OSH observation semantics. Reduce each payload
            // immediately rather than retaining an unbounded cold result set.
            try (Stream<Map.Entry<BigId, IObsData>> entries = selectEntriesFn.apply(filter)) {
                entries.map(entry -> fromObservation(entry.getKey(), entry.getValue()))
                        .forEach(metadata -> accumulator.accept(metadata, 1, true));
            }
            accumulator.prepareHistogram();
            if (query.getHistogramBinSize() != null) {
                // A histogram needs the first pass's exact range. Re-read the
                // lazy union for the second pass; this trades bounded I/O for
                // bounded heap instead of retaining every observation.
                try (Stream<Map.Entry<BigId, IObsData>> entries = selectEntriesFn.apply(filter)) {
                    entries.map(entry -> fromObservation(entry.getKey(), entry.getValue()))
                            .forEach(metadata -> accumulator.acceptHistogram(metadata, 1, false));
                }
            }
        }
        return accumulator.results().stream().limit(query.getLimit());
    }

    private static ObservationMetadata fromObservation(BigId id, IObsData observation) {
        return new ObservationMetadata(id.getIdAsLong(), observation.getDataStreamID().getScope(),
                observation.getDataStreamID().getIdAsLong(),
                observation.hasFoi() ? observation.getFoiID().getScope() : null,
                observation.hasFoi() ? observation.getFoiID().getIdAsLong() : null,
                observation.getPhenomenonTime(), observation.getResultTime());
    }

    static final class StatsAccumulator {
        private static final int MAX_HISTOGRAM_BINS = 5_000_000;

        private final int idScope;
        private final ObsStatsQuery query;
        private final ObsFilter filter;
        private final Map<StatsKey, StatsBucket> buckets = new HashMap<>();
        private long histogramSeconds;

        StatsAccumulator(int idScope, ObsStatsQuery query, ObsFilter filter) {
            this.idScope = idScope;
            this.query = query;
            this.filter = filter;
        }

        void accept(ObservationMetadata metadata, long delta, boolean includeRange) {
            StatsKey key = new StatsKey(metadata.dataStreamId(),
                    query.isAggregateFois() ? null : metadata.foiId());
            StatsBucket bucket = buckets.computeIfAbsent(key,
                    ignored -> new StatsBucket(metadata.dataStreamScope(), metadata.foiScope()));
            bucket.count = Math.addExact(bucket.count, delta);
            if (includeRange)
                bucket.includeRange(metadata.phenomenonTime(), metadata.resultTime());
        }

        void prepareHistogram() {
            buckets.entrySet().removeIf(entry -> {
                if (entry.getValue().count < 0)
                    throw new IllegalStateException("Negative tiered statistics count for " + entry.getKey());
                return entry.getValue().count == 0;
            });
            Duration size = query.getHistogramBinSize();
            if (size == null)
                return;
            histogramSeconds = size.getSeconds();
            if (histogramSeconds <= 0)
                throw new IllegalArgumentException("Observation histogram bin size must be at least one second");

            Instant requestedStart = boundedMinimum(filter);
            Instant requestedEnd = boundedMaximum(filter);
            long totalBins = 0;
            for (StatsBucket bucket : buckets.values()) {
                if (bucket.minimumPhenomenon == null)
                    continue;
                bucket.histogramOrigin = requestedStart != null ? requestedStart : bucket.minimumPhenomenon;
                Instant end = requestedEnd != null ? requestedEnd : bucket.maximumPhenomenon;
                if (end.isBefore(bucket.histogramOrigin))
                    continue;
                Duration span = Duration.between(bucket.histogramOrigin, end);
                double spanSeconds = span.getSeconds() + span.getNano() / 1_000_000_000.0;
                long bins = Math.max(1L, (long) Math.ceil(spanSeconds / histogramSeconds));
                if (bins > MAX_HISTOGRAM_BINS)
                    throw new IllegalArgumentException("Observation histogram would require " + bins +
                            " bins; choose a larger bin size");
                totalBins = Math.addExact(totalBins, bins);
                if (totalBins > MAX_HISTOGRAM_BINS)
                    throw new IllegalArgumentException("Observation histograms would require " + totalBins +
                            " total bins; narrow the query or choose a larger bin size");
                bucket.histogram = new long[(int) bins];
            }
        }

        void acceptHistogram(ObservationMetadata metadata, long delta, boolean ignored) {
            StatsKey key = new StatsKey(metadata.dataStreamId(),
                    query.isAggregateFois() ? null : metadata.foiId());
            StatsBucket bucket = buckets.get(key);
            if (bucket == null || bucket.histogram == null || metadata.phenomenonTime() == null)
                return;
            long seconds = Duration.between(bucket.histogramOrigin, metadata.phenomenonTime()).getSeconds();
            if (seconds < 0)
                return;
            long index = seconds / histogramSeconds;
            if (index >= bucket.histogram.length)
                index = bucket.histogram.length - 1L; // inclusive upper query bound
            bucket.histogram[(int) index] = Math.addExact(bucket.histogram[(int) index], delta);
        }

        List<ObsStats> results() {
            List<Map.Entry<StatsKey, StatsBucket>> ordered = buckets.entrySet().stream()
                    .sorted(Comparator.comparingLong((Map.Entry<StatsKey, StatsBucket> entry) ->
                                    entry.getKey().dataStreamId())
                            .thenComparing(entry -> entry.getKey().foiId(),
                                    Comparator.nullsFirst(Comparator.naturalOrder())))
                    .toList();
            List<ObsStats> results = new ArrayList<>(ordered.size());
            for (Map.Entry<StatsKey, StatsBucket> entry : ordered) {
                StatsKey key = entry.getKey();
                StatsBucket bucket = entry.getValue();
                ObsStats.Builder builder = new ObsStats.Builder()
                        .withDataStreamID(BigId.fromLong(bucket.dataStreamScope, key.dataStreamId()))
                        .withTotalObsCount(bucket.count);
                if (!query.isAggregateFois()) {
                    FeatureId foi = key.foiId() == null ? FeatureId.NULL_FEATURE :
                            new FeatureId(BigId.fromLong(
                                    bucket.foiScope == null ? idScope : bucket.foiScope, key.foiId()),
                                    "urn:foi:unknown");
                    builder.withFoiID(foi);
                }
                if (bucket.minimumPhenomenon != null)
                    builder.withPhenomenonTimeRange(timeExtent(bucket.minimumPhenomenon, bucket.maximumPhenomenon));
                if (bucket.minimumResult != null)
                    builder.withResultTimeRange(timeExtent(bucket.minimumResult, bucket.maximumResult));
                if (bucket.minimumPhenomenon == null && bucket.minimumResult == null)
                    throw new IllegalStateException("Observation statistics row has no time value");
                if (bucket.histogram != null) {
                    int[] histogram = new int[bucket.histogram.length];
                    for (int i = 0; i < histogram.length; i++) {
                        if (bucket.histogram[i] < 0)
                            throw new IllegalStateException("Negative tiered observation histogram count");
                        histogram[i] = (int) Math.min(Integer.MAX_VALUE, bucket.histogram[i]);
                    }
                    builder.withObsCountByTime(histogram);
                }
                results.add(builder.build());
            }
            return results;
        }

        private Instant boundedMinimum(ObsFilter filter) {
            if (filter.getPhenomenonTime() == null)
                return null;
            Instant minimum = filter.getPhenomenonTime().getMin();
            return minimum == null || Instant.MIN.equals(minimum) ? null : minimum;
        }

        private Instant boundedMaximum(ObsFilter filter) {
            if (filter.getPhenomenonTime() == null)
                return null;
            Instant maximum = filter.getPhenomenonTime().getMax();
            return maximum == null || Instant.MAX.equals(maximum) ? null : maximum;
        }
    }

    private static final class StatsBucket {
        final int dataStreamScope;
        final Integer foiScope;
        long count;
        Instant minimumPhenomenon;
        Instant maximumPhenomenon;
        Instant minimumResult;
        Instant maximumResult;
        Instant histogramOrigin;
        long[] histogram;

        StatsBucket(int dataStreamScope, Integer foiScope) {
            this.dataStreamScope = dataStreamScope;
            this.foiScope = foiScope;
        }

        void includeRange(Instant phenomenon, Instant result) {
            if (phenomenon != null) {
                if (minimumPhenomenon == null || phenomenon.isBefore(minimumPhenomenon))
                    minimumPhenomenon = phenomenon;
                if (maximumPhenomenon == null || phenomenon.isAfter(maximumPhenomenon))
                    maximumPhenomenon = phenomenon;
            }
            if (result != null) {
                if (minimumResult == null || result.isBefore(minimumResult))
                    minimumResult = result;
                if (maximumResult == null || result.isAfter(maximumResult))
                    maximumResult = result;
            }
        }
    }

    private static TimeExtent timeExtent(Instant minimum, Instant maximum) {
        return minimum.equals(maximum) ? TimeExtent.instant(minimum) : TimeExtent.period(minimum, maximum);
    }

    @FunctionalInterface
    private interface MetadataVisitor {
        void visit(ObservationMetadata metadata, long delta, boolean includeRange);
    }

    private record HotMetadata(ObservationMetadata metadata, boolean coldOverlap) {}

    record ObservationMetadata(long id, int dataStreamScope, long dataStreamId,
                               Integer foiScope, Long foiId, Instant phenomenonTime,
                               Instant resultTime) {}

    private record StatsKey(long dataStreamId, Long foiId) {}

    private record MetadataScanPlan(ObsFilter filter, Set<Long> dataStreams, Set<Long> fois,
                                    List<ArchiveGeneration> candidates, boolean matches) {}
}
