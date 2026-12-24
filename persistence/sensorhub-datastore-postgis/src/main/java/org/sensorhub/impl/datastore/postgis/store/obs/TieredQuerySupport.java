package org.sensorhub.impl.datastore.postgis.store.obs;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import net.opengis.swe.v20.DataBlock;
import net.opengis.swe.v20.DataComponent;
import org.geotools.api.filter.Filter;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.data.IDataStreamInfo;
import org.sensorhub.api.data.IObsData;
import org.sensorhub.api.data.ObsData;
import org.sensorhub.api.datastore.SpatialFilter;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.feature.FoiFilter;
import org.sensorhub.api.datastore.feature.IFoiStore;
import org.sensorhub.api.datastore.obs.DataStreamFilter;
import org.sensorhub.api.datastore.obs.DataStreamKey;
import org.sensorhub.api.datastore.obs.IDataStreamStore;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveCatalog;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveGeneration;
import org.sensorhub.impl.datastore.postgis.archive.ArchivedObservation;
import org.sensorhub.impl.datastore.postgis.archive.ImmutableObservationStageManager;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader;
import org.sensorhub.impl.datastore.postgis.archive.SpatialEnvelopeExtractor;
import org.sensorhub.impl.datastore.postgis.archive.TieredArchiveConfig;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;
import org.sensorhub.impl.datastore.postgis.utils.SerializerUtils;

import java.io.IOException;
import java.sql.Connection;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Shared substrate for tiered observation queries and mutations: datastream
 * classification/schema caches, relational filter resolution, temporal/spatial
 * candidate pruning, profile routing, and lazy archived payload decoding.
 */
final class TieredQuerySupport {
    static final Instant MIN_ARCHIVE_TIME = Instant.parse("1000-01-01T00:00:00Z");
    static final Instant MAX_ARCHIVE_TIME = Instant.parse("3000-01-01T00:00:00Z");
    private static final GeometryFactory WGS84_GEOMETRY_FACTORY = new GeometryFactory();

    private final int idScope;
    private final TieredArchiveConfig archiveConfig;
    private final ArchiveCatalog archiveCatalog;
    private final ParquetArchiveReader archiveReader;
    private final Supplier<IDataStreamStore> dataStreamStoreSupplier;
    private final Supplier<IFoiStore> foiStoreSupplier;
    private final Supplier<ImmutableObservationStageManager> immutableStageSupplier;
    private final Function<BigId, IDataStreamInfo> baseDataStreamInfoLookup;

    private final Cache<String, IDataStreamInfo> decodedOverlaySchemas = CacheBuilder.newBuilder()
            .maximumSize(1024)
            .expireAfterAccess(30, TimeUnit.MINUTES)
            .build();
    private final Cache<String, String> generationStreamSchemaHashes = CacheBuilder.newBuilder()
            .maximumSize(65_536)
            .expireAfterAccess(30, TimeUnit.MINUTES)
            .build();
    private final AtomicLong decodedArchivedResultCount = new AtomicLong();
    private final Cache<Long, CachedOverlaySchema> liveOverlaySchemas = CacheBuilder.newBuilder()
            .maximumSize(2048)
            .expireAfterAccess(30, TimeUnit.MINUTES)
            .build();
    private final Map<Long, Boolean> immutableDataStreamCache = new ConcurrentHashMap<>();
    private final Map<Long, Boolean> liveOnlyDataStreams = new ConcurrentHashMap<>();
    private final Map<Long, Boolean> eventOnlyProfileStreamCache = new ConcurrentHashMap<>();
    private final Map<Long, Boolean> occupancyDataStreamCache = new ConcurrentHashMap<>();
    private final AtomicLong dataStreamCacheVersion = new AtomicLong();
    private volatile List<DataStreamSchemaSnapshot> cachedDataStreamSchemas;
    private final ThreadLocal<Map<Long, IDataStreamInfo>> pinnedDataStreamSchemas =
            new ThreadLocal<>();

    TieredQuerySupport(
            int idScope,
            TieredArchiveConfig archiveConfig,
            ArchiveCatalog archiveCatalog,
            ParquetArchiveReader archiveReader,
            Supplier<IDataStreamStore> dataStreamStoreSupplier,
            Supplier<IFoiStore> foiStoreSupplier,
            Supplier<ImmutableObservationStageManager> immutableStageSupplier,
            Function<BigId, IDataStreamInfo> baseDataStreamInfoLookup) {
        this.idScope = idScope;
        this.archiveConfig = archiveConfig;
        this.archiveCatalog = archiveCatalog;
        this.archiveReader = archiveReader;
        this.dataStreamStoreSupplier = dataStreamStoreSupplier;
        this.foiStoreSupplier = foiStoreSupplier;
        this.immutableStageSupplier = immutableStageSupplier;
        this.baseDataStreamInfoLookup = baseDataStreamInfoLookup;
    }

    record ArchiveBounds(Instant start, Instant end) {}

    record ResolvedRelatedFilter(ObsFilter filter, Set<Long> dataStreams,
                                 Set<Long> fois, boolean matches) {}

    record DataStreamSchemaSnapshot(
            long id,
            String outputName,
            DataComponent recordStructure) {}

    record CachedOverlaySchema(
            IDataStreamInfo sourceRef, String schemaJson, String schemaSha256) {}

    record OverlayPayload(ArchivedObservation observation, String schemaJson, String schemaSha256) {}

    void invalidateRetiredGenerations(Set<UUID> retiredSet) {
        generationStreamSchemaHashes.asMap().keySet().removeIf(key -> {
            int sep = key.indexOf(':');
            if (sep <= 0)
                return false;
            try {
                return retiredSet.contains(UUID.fromString(key.substring(0, sep)));
            } catch (IllegalArgumentException ignored) {
                return false;
            }
        });
    }

    void evictDataStreamCaches(long dataStreamId) {
        liveOnlyDataStreams.remove(dataStreamId);
        immutableDataStreamCache.remove(dataStreamId);
        eventOnlyProfileStreamCache.remove(dataStreamId);
        occupancyDataStreamCache.remove(dataStreamId);
        liveOverlaySchemas.invalidate(dataStreamId);
        dataStreamCacheVersion.incrementAndGet();
        cachedDataStreamSchemas = null;
    }

    void clearDataStreamCaches() {
        liveOnlyDataStreams.clear();
        immutableDataStreamCache.clear();
        eventOnlyProfileStreamCache.clear();
        occupancyDataStreamCache.clear();
        liveOverlaySchemas.invalidateAll();
        dataStreamCacheVersion.incrementAndGet();
        cachedDataStreamSchemas = null;
    }

    long getDecodedArchivedResultCountForTesting() {
        return decodedArchivedResultCount.get();
    }

    boolean isLiveOnlyDataStream(BigId dataStreamId) {
        if (dataStreamId == null || !archiveConfig.hasLiveOnlyOutputs())
            return false;
        long streamId = dataStreamId.getIdAsLong();
        Boolean cached = liveOnlyDataStreams.get(streamId);
        if (cached != null)
            return cached;
        IDataStreamInfo info = getDataStreamInfo(dataStreamId);
        if (info == null)
            return false;
        boolean liveOnly = archiveConfig.isLiveOnlyOutput(info.getOutputName());
        liveOnlyDataStreams.putIfAbsent(streamId, liveOnly);
        return liveOnly;
    }

    boolean isOccupancyDataStream(long dataStreamId) {
        Boolean occupancy = occupancyDataStreamCache.get(dataStreamId);
        if (occupancy == null) {
            IDataStreamInfo info = getDataStreamInfo(BigId.fromLong(idScope, dataStreamId));
            if (info == null)
                return false;
            occupancy = "occupancy".equals(info.getOutputName());
            occupancyDataStreamCache.putIfAbsent(dataStreamId, occupancy);
        }
        return occupancy;
    }

    boolean isImmutableDataStream(long dataStreamId) {
        Boolean immutable = immutableDataStreamCache.get(dataStreamId);
        if (immutable == null) {
            IDataStreamInfo info = getDataStreamInfo(BigId.fromLong(idScope, dataStreamId));
            if (info == null)
                return false;
            immutable = archiveConfig.outputNames.contains(info.getOutputName());
            immutableDataStreamCache.putIfAbsent(dataStreamId, immutable);
        }
        return immutable;
    }

    boolean isImmutableDataStreamStrict(long dataStreamId) {
        Boolean immutable = immutableDataStreamCache.get(dataStreamId);
        if (immutable == null) {
            IDataStreamInfo info = getDataStreamInfo(BigId.fromLong(idScope, dataStreamId));
            if (info == null)
                throw new IllegalStateException(
                        "Cannot classify unknown datastream " + dataStreamId);
            immutable = archiveConfig.outputNames.contains(info.getOutputName());
            immutableDataStreamCache.putIfAbsent(dataStreamId, immutable);
        }
        return immutable;
    }

    boolean isAllMutableOnlyDataStreams(Set<Long> dataStreams) {
        if (immutableStageSupplier.get() == null || dataStreams == null || dataStreams.isEmpty())
            return false;
        for (Long dsId : dataStreams) {
            if (isLiveOnlyDataStream(BigId.fromLong(idScope, dsId)))
                return false;
            Boolean immutable = immutableDataStreamCache.get(dsId);
            if (immutable == null) {
                IDataStreamInfo info = getDataStreamInfo(BigId.fromLong(idScope, dsId));
                if (info == null)
                    return false;
                immutable = archiveConfig.outputNames.contains(info.getOutputName());
                immutableDataStreamCache.putIfAbsent(dsId, immutable);
            }
            if (immutable)
                return false;
        }
        return true;
    }

    /**
     * Pins metadata already loaded by a coordinated datastream removal. Hot
     * observation decoding can then proceed while that metadata store's sole
     * connection remains occupied by the outer hold-barrier transaction.
     */
    <T> T withPinnedDataStreamSchema(long dataStreamId, IDataStreamInfo schema,
                                     Supplier<T> operation) {
        if (schema == null)
            return operation.get();
        Map<Long, IDataStreamInfo> pinned = pinnedDataStreamSchemas.get();
        if (pinned == null) {
            pinned = new HashMap<>();
            pinnedDataStreamSchemas.set(pinned);
        }
        IDataStreamInfo previous = pinned.put(dataStreamId, schema);
        try {
            return operation.get();
        } finally {
            if (previous == null)
                pinned.remove(dataStreamId);
            else
                pinned.put(dataStreamId, previous);
            if (pinned.isEmpty())
                pinnedDataStreamSchemas.remove();
        }
    }

    IDataStreamInfo getDataStreamInfo(BigId dataStreamId) {
        if (dataStreamId == null)
            return null;
        Map<Long, IDataStreamInfo> schemas = pinnedDataStreamSchemas.get();
        IDataStreamInfo pinned = schemas == null ? null :
                schemas.get(dataStreamId.getIdAsLong());
        return pinned != null ? pinned : baseDataStreamInfoLookup.apply(dataStreamId);
    }

    /**
     * Restricts catalog scans to {@link TieredArchiveConfig#EVENT_QUERY_PROFILES}
     * via {@code oscar_archive_generation_time_idx} when every requested
     * datastream is an {@link TieredArchiveConfig#EVENT_OUTPUT_NAMES} output
     * and has no legacy {@code RAW_TELEMETRY}/{@code DAILY_TELEMETRY} generations.
     */
    Set<String> resolveAllowedProfilesForDataStreams(Set<Long> dataStreams) {
        if (!archiveConfig.enabled || dataStreams == null || dataStreams.isEmpty())
            return null;
        List<Long> uncachedEventStreams = null;
        for (Long dsId : dataStreams) {
            Boolean eventOnly = eventOnlyProfileStreamCache.get(dsId);
            if (Boolean.FALSE.equals(eventOnly))
                return null;
            if (eventOnly == null) {
                IDataStreamInfo info = getDataStreamInfo(BigId.fromLong(idScope, dsId));
                if (info == null)
                    return null;
                if (!TieredArchiveConfig.isEventOutputName(info.getOutputName())) {
                    eventOnlyProfileStreamCache.putIfAbsent(dsId, Boolean.FALSE);
                    return null;
                }
                if (uncachedEventStreams == null)
                    uncachedEventStreams = new ArrayList<>();
                uncachedEventStreams.add(dsId);
            }
        }
        if (uncachedEventStreams != null) {
            Set<Long> inTelemetry = archiveCatalog.dataStreamsWithTelemetryProfiles(uncachedEventStreams);
            boolean allEventOnly = true;
            for (Long dsId : uncachedEventStreams) {
                boolean isEventOnly = !inTelemetry.contains(dsId);
                eventOnlyProfileStreamCache.putIfAbsent(dsId, isEventOnly);
                if (!isEventOnly)
                    allEventOnly = false;
            }
            if (!allEventOnly)
                return null;
        }
        return TieredArchiveConfig.EVENT_QUERY_PROFILES;
    }

    private List<DataStreamSchemaSnapshot> loadDataStreamSchemas() {
        IDataStreamStore dataStreamStore = dataStreamStoreSupplier.get();
        if (dataStreamStore == null || pinnedDataStreamSchemas.get() != null)
            return null;
        boolean cacheable = dataStreamStore instanceof PostgisDataStreamStoreImpl;
        long versionBefore = cacheable ? dataStreamCacheVersion.get() : 0L;
        if (cacheable) {
            List<DataStreamSchemaSnapshot> cached = cachedDataStreamSchemas;
            if (cached != null)
                return cached;
        }
        List<DataStreamSchemaSnapshot> loaded = new ArrayList<>();
        try (Stream<Map.Entry<DataStreamKey, IDataStreamInfo>> stream =
                     dataStreamStore.selectEntries(new DataStreamFilter.Builder().build())) {
            Iterator<Map.Entry<DataStreamKey, IDataStreamInfo>> it = stream.iterator();
            while (it.hasNext()) {
                Map.Entry<DataStreamKey, IDataStreamInfo> entry = it.next();
                if (entry == null)
                    return null;
                DataStreamKey key = entry.getKey();
                IDataStreamInfo info = entry.getValue();
                if (key == null || key.getInternalID() == null || info == null)
                    return null;
                if (key.getInternalID().getScope() != idScope)
                    continue;
                loaded.add(new DataStreamSchemaSnapshot(
                        key.getInternalID().getIdAsLong(),
                        info.getOutputName(),
                        info.getRecordStructure()));
            }
        }
        List<DataStreamSchemaSnapshot> snapshot = List.copyOf(loaded);
        if (cacheable && !snapshot.isEmpty() && dataStreamCacheVersion.get() == versionBefore) {
            cachedDataStreamSchemas = snapshot;
        }
        return snapshot;
    }

    /**
     * Resolves the allowed cold-archive profiles for a tiered query. When
     * explicit {@code dataStreams} are provided, delegates directly to
     * {@link #resolveAllowedProfilesForDataStreams(Set)}. When the query omits
     * {@code dataStreams} but supplies a CQL filter (such as unscoped
     * {@code gammaAlarm = true OR neutronAlarm = true} counts or searches),
     * inspects registered datastream schemas to determine whether the predicate
     * can only match {@link TieredArchiveConfig#EVENT_OUTPUT_NAMES} streams; if
     * so, routes those inferred datastreams through
     * {@link #resolveAllowedProfilesForDataStreams(Set)} so any stream with
     * legacy {@code RAW_TELEMETRY}/{@code DAILY_TELEMETRY} generations fails
     * open to {@code null} (all profiles).
     */
    Set<String> resolveAllowedProfilesForQuery(Set<Long> dataStreams, Filter cqlFilter) {
        if (!archiveConfig.enabled)
            return null;
        if (dataStreams != null && !dataStreams.isEmpty())
            return resolveAllowedProfilesForDataStreams(dataStreams);
        if (cqlFilter == null ||
                cqlFilter == Filter.INCLUDE ||
                cqlFilter == Filter.EXCLUDE)
            return null;
        if (dataStreamStoreSupplier.get() == null)
            return null;
        // Fail open immediately when the predicate can match a schemaless/empty
        // JSON object (e.g. NOT(...), property = null, PropertyIsNotEqualTo).
        if (JsonCqlEvaluator.canMatchPropertySchema(cqlFilter, path -> false))
            return null;
        List<DataStreamSchemaSnapshot> allStreams = loadDataStreamSchemas();
        if (allStreams == null || allStreams.isEmpty())
            return null;
        Set<Long> inferredEventStreams = new HashSet<>();
        for (DataStreamSchemaSnapshot stream : allStreams) {
            if (stream.recordStructure() == null)
                return null;
            if (JsonCqlEvaluator.canMatchRecordSchema(cqlFilter, stream.recordStructure())) {
                if (!TieredArchiveConfig.isEventOutputName(stream.outputName()))
                    return null;
                inferredEventStreams.add(stream.id());
            }
        }
        if (inferredEventStreams.isEmpty())
            return null;
        return resolveAllowedProfilesForDataStreams(inferredEventStreams);
    }

    Set<Long> resolveDataStreams(DataStreamFilter filter) {
        if (filter == null)
            return null;
        // DataStreamFilter's contract makes internal IDs an exact selector:
        // no other filter option is allowed alongside them. Resolve that form
        // without borrowing the datastream pool. This is important when a
        // datastream deletion deliberately keeps its metadata transaction and
        // retention-hold barrier open while removing its observations; a
        // second borrow from the same one-connection pool would deadlock.
        if (filter.getInternalIDs() != null) {
            return filter.getInternalIDs().stream()
                    .filter(id -> id.getScope() == idScope)
                    .map(BigId::getIdAsLong)
                    .collect(Collectors.toCollection(HashSet::new));
        }
        try (Stream<DataStreamKey> keys = dataStreamStoreSupplier.get().selectKeys(filter)) {
            return keys.map(key -> key.getInternalID().getIdAsLong())
                    .collect(Collectors.toCollection(HashSet::new));
        }
    }

    Set<Long> resolveFois(FoiFilter filter) {
        if (filter == null)
            return null;
        // Exact FOI IDs are already fully resolved and do not require a
        // linked metadata store. Preserve the conventional zero representation
        // of BigId.NONE used for observations with a SQL NULL FOI.
        if (hasOnlyInternalFoiIds(filter)) {
            return filter.getInternalIDs().stream()
                    .filter(id -> BigId.NONE.equals(id) || id.getScope() == idScope)
                    .map(id -> BigId.NONE.equals(id) ? 0L : id.getIdAsLong())
                    .collect(Collectors.toCollection(HashSet::new));
        }
        IFoiStore foiStore = foiStoreSupplier.get();
        if (foiStore == null)
            throw new IllegalStateException("Cannot evaluate FOI filter before an FOI store is linked");
        Set<Long> ids;
        try (Stream<? extends BigId> keys = foiStore.selectKeys(filter).map(key -> key.getInternalID())) {
            ids = keys.map(BigId::getIdAsLong).collect(Collectors.toCollection(HashSet::new));
        }
        if (filter.getInternalIDs() != null && filter.getInternalIDs().contains(BigId.NONE))
            ids.add(0L); // reader interprets zero as SQL NULL as well
        return ids;
    }

    static boolean hasOnlyInternalFoiIds(FoiFilter filter) {
        return filter.getInternalIDs() != null && !filter.getInternalIDs().isEmpty() &&
                filter.getUniqueIDs() == null && filter.getValidTime() == null &&
                filter.getLocationFilter() == null && filter.getFullTextFilter() == null &&
                filter.getValuePredicate() == null && !filter.includeMembers() &&
                filter.getParentFilter() == null && filter.getObservationFilter() == null &&
                filter.getSampledFeatureFilter() == null;
    }

    /**
     * Resolves relational selectors once and replaces them with exact scoped
     * IDs before querying observations. Besides avoiding repeated metadata
     * joins, this preserves the semantics of current/latest version selectors
     * and prevents multiple temporal versions of a related row from
     * multiplying an observation count.
     */
    ResolvedRelatedFilter resolveRelatedFilter(ObsFilter filter) {
        Set<Long> dataStreams = resolveDataStreams(filter.getDataStreamFilter());
        if (dataStreams == null && TieredStreamCombinators.hasLatestSelection(filter)
                && dataStreamStoreSupplier.get() != null) {
            Set<Long> allStreams = resolveDataStreams(new DataStreamFilter.Builder().build());
            if (allStreams != null && !allStreams.isEmpty())
                dataStreams = allStreams;
        }
        Set<Long> fois = resolveFois(filter.getFoiFilter());
        if ((dataStreams != null && dataStreams.isEmpty()) ||
                (fois != null && fois.isEmpty())) {
            return new ResolvedRelatedFilter(filter, dataStreams, fois, false);
        }

        ObsFilter.Builder builder = ObsFilter.Builder.from(filter);
        if (dataStreams != null) {
            builder.withDataStreams(dataStreams.stream()
                    .sorted()
                    .map(id -> BigId.fromLong(idScope, id))
                    .toList());
        }
        if (fois != null) {
            builder.withFois(fois.stream()
                    .sorted()
                    .map(id -> id == 0L ? BigId.NONE : BigId.fromLong(idScope, id))
                    .toList());
        }
        return new ResolvedRelatedFilter(builder.build(), dataStreams, fois, true);
    }

    static ArchiveBounds archiveBounds(ObsFilter filter) {
        return archiveBounds(filter, null);
    }

    static ArchiveBounds archiveBounds(ObsFilter filter, Instant hotBoundaryTime) {
        Instant start = MIN_ARCHIVE_TIME;
        Instant end = MAX_ARCHIVE_TIME;
        if (filter.getPhenomenonTime() != null && !filter.getPhenomenonTime().isLatestTime()) {
            Instant minimum = filter.getPhenomenonTime().getMin();
            Instant maximum = filter.getPhenomenonTime().getMax();
            if (minimum != null && !Instant.MIN.equals(minimum))
                start = minimum;
            if (maximum != null && !Instant.MAX.equals(maximum))
                end = maximum.plusNanos(1);
        }
        if (filter.getCQLFilter() != null) {
            Optional<JsonCqlEvaluator.CqlTimeBounds> cqlBounds =
                    JsonCqlEvaluator.extractCqlPhenomenonTimeBounds(filter.getCQLFilter());
            if (cqlBounds.isPresent()) {
                Instant cqlMin = cqlBounds.get().minPhenomenonTime();
                Instant cqlMax = cqlBounds.get().maxPhenomenonTime();
                if (cqlMin != null && cqlMin.isAfter(start))
                    start = cqlMin;
                if (cqlMax != null) {
                    Instant cqlEnd = cqlMax.isBefore(MAX_ARCHIVE_TIME.minusSeconds(1))
                            ? cqlMax.plusNanos(1) : MAX_ARCHIVE_TIME;
                    if (cqlEnd.isBefore(end))
                        end = cqlEnd;
                }
            }
        }
        if (hotBoundaryTime != null) {
            boolean descending = filter.getPhenomenonTime() != null &&
                    filter.getPhenomenonTime().descendingOrder();
            if (descending) {
                if (hotBoundaryTime.isAfter(start))
                    start = hotBoundaryTime;
            } else {
                Instant boundaryEnd = hotBoundaryTime.isBefore(MAX_ARCHIVE_TIME.minusSeconds(1))
                        ? hotBoundaryTime.plusNanos(1) : MAX_ARCHIVE_TIME;
                if (boundaryEnd.isBefore(end))
                    end = boundaryEnd;
            }
        }
        return new ArchiveBounds(start, end);
    }

    static Instant minResultTimeBound(ObsFilter filter) {
        if (filter == null || filter.getResultTime() == null || filter.getResultTime().isLatestTime())
            return null;
        Instant minimum = filter.getResultTime().getMin();
        if (minimum == null || Instant.MIN.equals(minimum))
            return null;
        return minimum;
    }

    static Instant maxResultTimeBound(ObsFilter filter) {
        if (filter == null || filter.getResultTime() == null || filter.getResultTime().isLatestTime())
            return null;
        if (filter.getResultTime().isCurrentTime())
            return Instant.now();
        Instant maximum = filter.getResultTime().getMax();
        if (maximum == null || Instant.MAX.equals(maximum))
            return null;
        return maximum;
    }

    ArchiveCatalog.SpatialPruneResult pruneSpatialCandidatesAndStreams(
            List<ArchiveGeneration> candidates,
            Set<Long> dataStreams,
            ObsFilter filter) {
        if (candidates == null || candidates.isEmpty() || filter == null)
            return new ArchiveCatalog.SpatialPruneResult(candidates == null ? List.of() : candidates, dataStreams);
        List<ArchiveGeneration> currentGens = candidates;
        Set<Long> currentStreams = dataStreams;

        SpatialFilter spatial = filter.getPhenomenonLocation();
        if (spatial != null) {
            SpatialFilter.SpatialOp op = spatial.getOperator();
            Geometry roi = spatial.getRoi();
            Envelope env = (roi != null && !roi.isEmpty()) ? roi.getEnvelopeInternal() : null;
            if (op != SpatialFilter.SpatialOp.DISJOINT && op != SpatialFilter.SpatialOp.WITHIN_DISTANCE
                    && env != null && !env.isNull()) {
                double minLon = env.getMinX();
                double maxLon = env.getMaxX();
                double minLat = env.getMinY();
                double maxLat = env.getMaxY();
                if (Double.isFinite(minLat) && Double.isFinite(maxLat)
                        && Double.isFinite(minLon) && Double.isFinite(maxLon)
                        && minLat >= -90.0 && maxLat <= 90.0 && minLat <= maxLat
                        && minLon >= -180.0 && maxLon <= 180.0 && minLon <= maxLon) {
                    ArchiveCatalog.SpatialPruneResult pruned =
                            archiveCatalog.pruneDisjointSpatialGenerationsAndStreams(
                                    currentGens, currentStreams, minLat, maxLat, minLon, maxLon, true);
                    currentGens = pruned.generations();
                    currentStreams = pruned.matchedDataStreams();
                    if (currentGens.isEmpty())
                        return new ArchiveCatalog.SpatialPruneResult(List.of(), Set.of());
                }
            }
        }

        if (filter.getCQLFilter() != null) {
            JsonCqlEvaluator.CqlSpatialBounds cqlBounds =
                    JsonCqlEvaluator.extractSpatialBounds(filter.getCQLFilter()).orElse(null);
            if (cqlBounds != null) {
                if (cqlBounds.isUnsatisfiable())
                    return new ArchiveCatalog.SpatialPruneResult(List.of(), Set.of());
                if (!cqlBounds.includesNullIsland()) {
                    ArchiveCatalog.SpatialPruneResult pruned =
                            archiveCatalog.pruneDisjointSpatialGenerationsAndStreams(
                                    currentGens, currentStreams,
                                    cqlBounds.minLat(), cqlBounds.maxLat(),
                                    cqlBounds.minLon(), cqlBounds.maxLon(), false);
                    currentGens = pruned.generations();
                    currentStreams = pruned.matchedDataStreams();
                    if (currentGens.isEmpty())
                        return new ArchiveCatalog.SpatialPruneResult(List.of(), Set.of());
                }
            }
        }

        return new ArchiveCatalog.SpatialPruneResult(currentGens, currentStreams);
    }

    List<ArchiveGeneration> pruneAndBackfillLegacyResultTimeCandidates(
            List<ArchiveGeneration> candidates, Instant minResultTime) {
        if (minResultTime == null || candidates.isEmpty())
            return candidates;
        boolean hasNullMaxResultTime = false;
        for (ArchiveGeneration generation : candidates) {
            if (generation.maxResultTime() == null) {
                hasNullMaxResultTime = true;
                break;
            }
        }
        if (!hasNullMaxResultTime)
            return candidates;
        List<ArchiveGeneration> filtered = archiveReader.generationsPotentiallyNewerThanResultTime(
                candidates, minResultTime);
        for (ArchiveGeneration generation : candidates) {
            if (generation.maxResultTime() == null) {
                archiveReader.cachedMaxResultTime(generation).ifPresent(
                        discovered -> archiveCatalog.backfillMaxResultTime(generation.id(), discovered));
            }
        }
        return filtered;
    }

    void preloadGenerationSchemas(List<ArchiveGeneration> candidates, Set<Long> dataStreams) {
        if (candidates.isEmpty() || candidates.size() > 64)
            return;
        if (dataStreams == null && candidates.size() > 8)
            return;
        List<UUID> missingGenIds = new ArrayList<>();
        for (ArchiveGeneration gen : candidates) {
            if (dataStreams != null && !dataStreams.isEmpty()) {
                boolean anyMissing = false;
                for (Long dsId : dataStreams) {
                    String key = gen.id() + ":" + dsId;
                    String hash = generationStreamSchemaHashes.getIfPresent(key);
                    if (hash == null || decodedOverlaySchemas.getIfPresent(hash) == null) {
                        anyMissing = true;
                        break;
                    }
                }
                if (anyMissing)
                    missingGenIds.add(gen.id());
            } else {
                missingGenIds.add(gen.id());
            }
        }
        if (missingGenIds.isEmpty())
            return;
        Set<String> alreadyDecoded = Set.copyOf(decodedOverlaySchemas.asMap().keySet());
        List<ArchiveCatalog.GenerationStreamSchemaRef> refs =
                archiveCatalog.loadSchemaReferences(missingGenIds, dataStreams, alreadyDecoded);
        for (ArchiveCatalog.GenerationStreamSchemaRef ref : refs) {
            IDataStreamInfo decoded = decodedOverlaySchemas.getIfPresent(ref.schemaSha256());
            if (decoded == null && ref.schemaJson() != null) {
                try {
                    decoded = SerializerUtils.readIDataStreamInfoFromJson(ref.schemaJson());
                    decodedOverlaySchemas.put(ref.schemaSha256(), decoded);
                } catch (IOException e) {
                    throw new IllegalStateException("Cannot decode archived datastream schema", e);
                }
            }
            if (decoded != null) {
                generationStreamSchemaHashes.put(
                        ref.generationId() + ":" + ref.dataStreamId(), ref.schemaSha256());
            }
        }
    }

    boolean matchesObservation(ObsFilter filter, Set<Long> dataStreams, Set<Long> fois,
                               long id, String resultJson, IObsData observation) {
        return matchesObservationWithoutCqlIfPrechecked(
                filter, dataStreams, fois, id, resultJson, observation, false);
    }

    boolean matchesObservationWithoutCqlIfPrechecked(
            ObsFilter filter, Set<Long> dataStreams, Set<Long> fois,
            long id, String resultJson, IObsData observation, boolean cqlAlreadyVerified) {
        if (filter.getInternalIDs() != null &&
                !filter.getInternalIDs().contains(BigId.fromLong(idScope, id)))
            return false;
        if (dataStreams != null && !dataStreams.contains(observation.getDataStreamID().getIdAsLong()))
            return false;
        if (fois != null) {
            long foi = observation.hasFoi() ? observation.getFoiID().getIdAsLong() : 0L;
            if (!fois.contains(foi))
                return false;
        }
        if (!filter.test(observation))
            return false;
        if (!cqlAlreadyVerified && !JsonCqlEvaluator.matches(filter.getCQLFilter(), resultJson))
            return false;
        return true;
    }

    static boolean matchesTemporal(TemporalFilter filter, Instant value) {
        if (filter == null || filter.isLatestTime())
            return true;
        return value != null && filter.getRange().contains(value);
    }

    static Geometry extractArchivedPhenomenonLocation(String resultJson) {
        SpatialEnvelopeExtractor.SpatialPoint point = SpatialEnvelopeExtractor.extractPoint(resultJson);
        if (point == null)
            return null;
        Coordinate coord = point.alt() != null
                ? new Coordinate(point.lon(), point.lat(), point.alt())
                : new Coordinate(point.lon(), point.lat());
        return WGS84_GEOMETRY_FACTORY.createPoint(coord);
    }

    IObsData toLazyObservation(UUID generationId, String overlaySchemaJson,
                               ArchivedObservation archived) {
        return new LazyArchivedObsData(
                archived,
                () -> decodeArchivedResult(null, generationId, overlaySchemaJson, archived));
    }

    IObsData toObservation(UUID generationId, String overlaySchemaJson,
                           ArchivedObservation archived) {
        return toObservation(null, generationId, overlaySchemaJson, archived);
    }

    IObsData toObservation(Connection transaction, UUID generationId,
                           String overlaySchemaJson, ArchivedObservation archived) {
        BigId dataStreamId = BigId.fromLong(archived.dataStreamScope(), archived.dataStreamId());
        DataBlock result = decodeArchivedResult(transaction, generationId, overlaySchemaJson, archived);
        ObsData.Builder builder = new ObsData.Builder().withDataStream(dataStreamId).withResult(result);
        if (archived.foiId() != null)
            builder.withFoi(BigId.fromLong(archived.foiScope(), archived.foiId()));
        if (archived.phenomenonTime() != null)
            builder.withPhenomenonTime(archived.phenomenonTime());
        if (archived.resultTime() != null)
            builder.withResultTime(archived.resultTime());
        Geometry phenomenonLocation = extractArchivedPhenomenonLocation(archived.resultJson());
        if (phenomenonLocation != null)
            builder.withPhenomenonLocation(phenomenonLocation);
        return builder.build();
    }

    DataBlock decodeArchivedResult(Connection transaction, UUID generationId,
                                   String overlaySchemaJson, ArchivedObservation archived) {
        IDataStreamInfo schema = resolveArchivedSchema(transaction, generationId, overlaySchemaJson, archived);
        if (schema.getRecordStructure() == null)
            throw new IllegalStateException("Archived datastream schema has no record structure for datastream "
                    + archived.dataStreamId());
        decodedArchivedResultCount.incrementAndGet();
        return SerializerUtils.readDataBlockFromJson(schema.getRecordStructure(), archived.resultJson());
    }

    IDataStreamInfo resolveArchivedSchema(Connection transaction, UUID generationId,
                                          String overlaySchemaJson, ArchivedObservation archived) {
        boolean overlay = "OVERLAY".equals(archived.profile());
        IDataStreamInfo schema = null;
        if (overlay && overlaySchemaJson != null) {
            String schemaHash = ArchiveCatalog.computeSchemaSha256(overlaySchemaJson);
            schema = decodedOverlaySchemas.getIfPresent(schemaHash);
            if (schema == null) {
                try {
                    schema = SerializerUtils.readIDataStreamInfoFromJson(overlaySchemaJson);
                    decodedOverlaySchemas.put(schemaHash, schema);
                } catch (IOException e) {
                    throw new IllegalStateException("Cannot decode archived overlay schema", e);
                }
            }
        }
        if (schema == null && generationId != null) {
            String cacheKey = generationId + ":" + archived.dataStreamId();
            String cachedHash = generationStreamSchemaHashes.getIfPresent(cacheKey);
            if (cachedHash != null)
                schema = decodedOverlaySchemas.getIfPresent(cachedHash);
            if (schema == null) {
                try {
                    Optional<ArchiveCatalog.SchemaReference> ref = transaction == null
                            ? archiveCatalog.schemaReference(generationId, archived.dataStreamId())
                            : archiveCatalog.schemaReference(transaction, generationId, archived.dataStreamId());
                    if (ref.isPresent()) {
                        ArchiveCatalog.SchemaReference schemaRef = ref.get();
                        schema = decodedOverlaySchemas.getIfPresent(schemaRef.schemaSha256());
                        if (schema == null) {
                            schema = SerializerUtils.readIDataStreamInfoFromJson(schemaRef.schemaJson());
                            decodedOverlaySchemas.put(schemaRef.schemaSha256(), schema);
                        }
                        generationStreamSchemaHashes.put(cacheKey, schemaRef.schemaSha256());
                    }
                } catch (Exception e) {
                    throw new IllegalStateException("Cannot decode archived datastream schema", e);
                }
            }
        }
        if (schema == null)
            throw new IllegalStateException((overlay ? "No live or archived schema for overlaid datastream " :
                    "No generation schema for archived datastream ") + archived.dataStreamId());
        return schema;
    }

    IObsData decodeLiveObservation(ArchivedObservation archived) {
        BigId dataStreamId = BigId.fromLong(idScope, archived.dataStreamId());
        IDataStreamInfo schema = getDataStreamInfo(dataStreamId);
        if (schema == null)
            throw new IllegalStateException(
                    "Cannot revalidate observation without datastream schema " + archived.dataStreamId());
        DataBlock result = SerializerUtils.readDataBlockFromJson(
                schema.getRecordStructure(), archived.resultJson());
        ObsData.Builder builder = new ObsData.Builder()
                .withDataStream(dataStreamId)
                .withResult(result);
        if (archived.foiId() != null)
            builder.withFoi(BigId.fromLong(idScope, archived.foiId()));
        if (archived.phenomenonTime() != null)
            builder.withPhenomenonTime(archived.phenomenonTime());
        if (archived.resultTime() != null)
            builder.withResultTime(archived.resultTime());
        return builder.build();
    }

    OverlayPayload prepareOverlay(BigId key, IObsData observation) {
        BigId dsBigId = observation.getDataStreamID();
        IDataStreamInfo schema = getDataStreamInfo(dsBigId);
        if (schema == null)
            throw new IllegalStateException("Cannot mutate archived observation without a live datastream schema");
        String resultJson = SerializerUtils.writeDataBlockToJson(
                schema.getRecordStructure(), schema.getRecordEncoding(), observation.getResult());
        long dsId = dsBigId.getIdAsLong();
        CachedOverlaySchema cachedSchema = liveOverlaySchemas.getIfPresent(dsId);
        if (cachedSchema == null || cachedSchema.sourceRef() != schema) {
            try {
                String schemaJson = SerializerUtils.writeIDataStreamInfoToJson(schema);
                String schemaSha256 = ArchiveCatalog.computeSchemaSha256(schemaJson);
                cachedSchema = new CachedOverlaySchema(schema, schemaJson, schemaSha256);
                liveOverlaySchemas.put(dsId, cachedSchema);
            } catch (IOException e) {
                throw new IllegalStateException("Cannot snapshot archived overlay datastream schema", e);
            }
        }
        return new OverlayPayload(new ArchivedObservation(
                idScope, key.getIdAsLong(), dsBigId.getScope(), dsId,
                observation.hasFoi() ? observation.getFoiID().getScope() : null,
                observation.hasFoi() ? observation.getFoiID().getIdAsLong() : null,
                observation.getPhenomenonTime(), observation.getResultTime(), resultJson, "OVERLAY"),
                cachedSchema.schemaJson(),
                cachedSchema.schemaSha256());
    }

    static final class LazyArchivedObsData extends ObsData {
        private final ArchivedObservation archived;
        private final Supplier<DataBlock> resultDecoder;
        private volatile DataBlock decodedResult;
        private volatile boolean phenomenonLocationResolved;

        LazyArchivedObsData(ArchivedObservation archived, Supplier<DataBlock> resultDecoder) {
            this.archived = archived;
            this.resultDecoder = resultDecoder;
            this.dataStreamID = BigId.fromLong(archived.dataStreamScope(), archived.dataStreamId());
            this.foiID = archived.foiId() != null
                    ? BigId.fromLong(archived.foiScope(), archived.foiId())
                    : IObsData.NO_FOI;
            this.phenomenonTime = archived.phenomenonTime();
            this.resultTime = archived.resultTime();
        }

        @Override
        public Geometry getPhenomenonLocation() {
            if (!phenomenonLocationResolved) {
                synchronized (this) {
                    if (!phenomenonLocationResolved) {
                        if (this.phenomenonLocation == null) {
                            this.phenomenonLocation = extractArchivedPhenomenonLocation(archived.resultJson());
                        }
                        this.phenomenonLocationResolved = true;
                    }
                }
            }
            return this.phenomenonLocation;
        }

        @Override
        public DataBlock getResult() {
            DataBlock local = decodedResult;
            if (local == null) {
                synchronized (this) {
                    local = decodedResult;
                    if (local == null) {
                        local = resultDecoder.get();
                        this.result = local;
                        this.decodedResult = local;
                    }
                }
            }
            return local;
        }
    }
}
