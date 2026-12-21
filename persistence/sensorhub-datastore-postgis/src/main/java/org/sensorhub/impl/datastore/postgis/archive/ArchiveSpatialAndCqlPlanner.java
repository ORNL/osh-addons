package org.sensorhub.impl.datastore.postgis.archive;

import com.google.common.collect.BoundType;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Cold generation summary pruning, cluster-sliced CQL candidate selection,
 * OCR bloom-filter pruning, WGS-84/antimeridian spatial envelope pruning,
 * and latest spatial position queries for {@link ArchiveCatalog}.
 */
final class ArchiveSpatialAndCqlPlanner {
    private final SqlConnectionProvider connections;
    private final String storeKey;
    private final int idScope;
    private final ArchiveOverlayAndLocatorCatalog overlayCatalog;

    ArchiveSpatialAndCqlPlanner(
            SqlConnectionProvider connections,
            String storeKey,
            int idScope,
            ArchiveOverlayAndLocatorCatalog overlayCatalog) {
        this.connections = connections;
        this.storeKey = storeKey;
        this.idScope = idScope;
        this.overlayCatalog = overlayCatalog;
    }

    /**
     * Prunes candidate generations whose per-datastream summary counters prove
     * zero matching rows (or filters to the exact generation recorded in
     * {@code oscar_event_locator} when {@code exactEventId} is present).
     */
    List<ArchiveGeneration> pruneZeroMatchSummaryCandidates(
            List<ArchiveGeneration> candidates, Set<Long> dataStreams,
            String summaryExpr, String exactEventId) {
        if (candidates == null || candidates.isEmpty())
            return List.of();
        List<ArchiveGeneration> working = candidates;
        if (exactEventId != null && !exactEventId.isEmpty()) {
            String locatorSql = "SELECT generation_id FROM oscar_event_locator " +
                    "WHERE store_key=? AND id_scope=? AND public_id=? AND state='ACTIVE' " +
                    "AND generation_id IS NOT NULL";
            try (Connection connection = connections.open();
                 PreparedStatement statement = connection.prepareStatement(locatorSql)) {
                statement.setString(1, storeKey);
                statement.setInt(2, idScope);
                statement.setString(3, exactEventId);
                try (ResultSet result = statement.executeQuery()) {
                    if (result.next()) {
                        UUID targetGen = result.getObject(1, UUID.class);
                        if (targetGen != null) {
                            working = working.stream()
                                    .filter(g -> targetGen.equals(g.id()))
                                    .toList();
                            if (working.isEmpty())
                                return List.of();
                        }
                    }
                }
            } catch (SQLException ignored) {
                // Fall back to full candidate list if locator lookup fails.
            }
        }
        if (summaryExpr == null)
            return working;
        if ("0::bigint".equals(summaryExpr))
            return List.of();

        boolean filterStreams = dataStreams != null;
        boolean zeroOnOmitted = JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(summaryExpr);
        String sql = "SELECT s.generation_id FROM oscar_archive_schema s WHERE " +
                "s.generation_id=ANY (?::uuid[])" +
                (filterStreams ? " AND s.datastream_id=ANY (?::bigint[])" : "") +
                " GROUP BY s.generation_id " +
                "HAVING BOOL_AND(s.summary_populated) AND COALESCE(SUM(" + summaryExpr + "), 0) = 0";
        Set<UUID> prune = new HashSet<>();
        Set<UUID> seenInSchema = new HashSet<>();
        Set<UUID> sparseComplete = Set.of();
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            sparseComplete = loadSparseCompleteTelemetryGenerationIds(connection, working);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                for (int offset = 0; offset < working.size(); offset += ArchiveCatalog.SUMMARY_GENERATION_BATCH_SIZE) {
                    int end = Math.min(offset + ArchiveCatalog.SUMMARY_GENERATION_BATCH_SIZE, working.size());
                    UUID[] batchIds = new UUID[end - offset];
                    for (int i = offset; i < end; i++)
                        batchIds[i - offset] = working.get(i).id();
                    java.sql.Array genArray = connection.createArrayOf("uuid", batchIds);
                    try {
                        statement.setArray(1, genArray);
                        if (streamArray != null)
                            statement.setArray(2, streamArray);
                        try (ResultSet result = statement.executeQuery()) {
                            while (result.next()) {
                                UUID gid = result.getObject(1, UUID.class);
                                prune.add(gid);
                            }
                        }
                    } finally {
                        genArray.free();
                    }
                }
            } finally {
                if (streamArray != null)
                    streamArray.free();
            }
            if (zeroOnOmitted && !sparseComplete.isEmpty()) {
                // Any sparse-complete RAW_TELEMETRY generation with NO matching row in
                // oscar_archive_schema has exact 0 across all signal counters.
                java.sql.Array sparseArr = connection.createArrayOf("uuid", sparseComplete.toArray(UUID[]::new));
                java.sql.Array dsArr = filterStreams
                        ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                        : null;
                try (PreparedStatement presentStmt = connection.prepareStatement(
                        "SELECT DISTINCT generation_id FROM oscar_archive_schema " +
                                "WHERE generation_id = ANY (?::uuid[])" +
                                (filterStreams ? " AND datastream_id = ANY (?::bigint[])" : ""))) {
                    presentStmt.setArray(1, sparseArr);
                    if (dsArr != null)
                        presentStmt.setArray(2, dsArr);
                    try (ResultSet rs = presentStmt.executeQuery()) {
                        while (rs.next())
                            seenInSchema.add(rs.getObject(1, UUID.class));
                    }
                } finally {
                    ArchiveCatalogSqlSupport.freeQuietly(sparseArr);
                    ArchiveCatalogSqlSupport.freeQuietly(dsArr);
                }
                for (UUID gid : sparseComplete) {
                    if (!seenInSchema.contains(gid)) {
                        prune.add(gid);
                    }
                }
            } else if (!zeroOnOmitted && !sparseComplete.isEmpty()) {
                prune.removeAll(sparseComplete);
            }
        } catch (SQLException e) {
            return working;
        }
        return prune.isEmpty() ? working : working.stream().filter(g -> !prune.contains(g.id())).toList();
    }

    private Set<UUID> loadSparseCompleteTelemetryGenerationIds(
            Connection connection, List<ArchiveGeneration> candidates) throws SQLException {
        List<UUID> telemetryIds = new ArrayList<>();
        for (ArchiveGeneration gen : candidates) {
            if (TieredArchiveConfig.PROFILE_RAW_TELEMETRY.equals(gen.profile())) {
                telemetryIds.add(gen.id());
            }
        }
        if (telemetryIds.isEmpty())
            return Set.of();
        Set<UUID> sparse = new HashSet<>(telemetryIds.size() * 2);
        for (int offset = 0; offset < telemetryIds.size(); offset += ArchiveCatalog.SUMMARY_GENERATION_BATCH_SIZE) {
            int end = Math.min(offset + ArchiveCatalog.SUMMARY_GENERATION_BATCH_SIZE, telemetryIds.size());
            UUID[] batch = telemetryIds.subList(offset, end).toArray(UUID[]::new);
            java.sql.Array arr = connection.createArrayOf("uuid", batch);
            try (PreparedStatement stmt = connection.prepareStatement(
                    "SELECT id FROM oscar_archive_generation " +
                            "WHERE id = ANY (?::uuid[]) AND telemetry_summary_complete = true")) {
                stmt.setArray(1, arr);
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next())
                        sparse.add(rs.getObject(1, UUID.class));
                }
            } finally {
                ArchiveCatalogSqlSupport.freeQuietly(arr);
            }
        }
        return sparse;
    }

    /**
     * Prunes zero-match archive generations using {@code oscar_archive_schema}
     * summary counters (or {@code oscar_event_locator} when {@code exactEventId}
     * is present), and slices surviving clusters into a bounded {@code primaryCandidates}
     * prefix that satisfies {@code readerLimit} plus a lazy {@code overflowCandidates}
     * remainder.
     */
    ArchiveCatalog.CandidateSelectionPlan selectSummaryMatchedCandidates(
            List<ArchiveGeneration> candidates,
            TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams,
            boolean descending,
            long readerLimit,
            boolean hasMutations,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            String exactEventId) {
        return selectSummaryMatchedCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter,
                dataStreams, descending, readerLimit, readerLimit,
                hasMutations, summarySpec, exactEventId);
    }

    ArchiveCatalog.CandidateSelectionPlan selectSummaryMatchedCandidates(
            List<ArchiveGeneration> candidates,
            TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams,
            boolean descending,
            long callerLimit,
            long readerLimit,
            boolean hasMutations,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            String exactEventId) {
        return selectSummaryMatchedCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter,
                dataStreams, descending, callerLimit, readerLimit,
                hasMutations, summarySpec, exactEventId, null);
    }

    ArchiveCatalog.CandidateSelectionPlan selectSummaryMatchedCandidates(
            List<ArchiveGeneration> candidates,
            TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams,
            boolean descending,
            long callerLimit,
            long readerLimit,
            boolean hasMutations,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            String exactEventId,
            java.util.function.BiFunction<List<ArchiveGeneration>, Map<UUID, Set<Long>>, Map<UUID, Long>> exactMutatedMatchResolver) {
        return selectSummaryMatchedCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter,
                dataStreams, descending, callerLimit, readerLimit,
                hasMutations, summarySpec, exactEventId, exactMutatedMatchResolver, 0L, null);
    }

    ArchiveCatalog.CandidateSelectionPlan selectSummaryMatchedCandidates(
            List<ArchiveGeneration> candidates,
            TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams,
            boolean descending,
            long callerLimit,
            long readerLimit,
            boolean hasMutations,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            String exactEventId,
            java.util.function.BiFunction<List<ArchiveGeneration>, Map<UUID, Set<Long>>, Map<UUID, Long>> exactMutatedMatchResolver,
            long offsetForSkip,
            java.util.function.ToLongBiFunction<Instant, Instant> preClusterPrecedingNonColdCount) {
        return selectSummaryMatchedCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter,
                dataStreams, descending, callerLimit, readerLimit,
                hasMutations, summarySpec, null, exactEventId,
                exactMutatedMatchResolver, offsetForSkip, preClusterPrecedingNonColdCount);
    }

    ArchiveCatalog.CandidateSelectionPlan selectSummaryMatchedCandidates(
            List<ArchiveGeneration> candidates,
            TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams,
            boolean descending,
            long callerLimit,
            long readerLimit,
            boolean hasMutations,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            JsonCqlEvaluator.TimeContainedSummarySpec timeContainedSpec,
            String exactEventId,
            java.util.function.BiFunction<List<ArchiveGeneration>, Map<UUID, Set<Long>>, Map<UUID, Long>> exactMutatedMatchResolver,
            long offsetForSkip,
            java.util.function.ToLongBiFunction<Instant, Instant> preClusterPrecedingNonColdCount) {
        if (candidates == null || candidates.isEmpty())
            return new ArchiveCatalog.CandidateSelectionPlan(List.of(), List.of());

        List<ArchiveGeneration> working = candidates;
        if (exactEventId != null && !exactEventId.isEmpty()) {
            String locatorSql = "SELECT generation_id FROM oscar_event_locator " +
                    "WHERE store_key=? AND id_scope=? AND public_id=? AND state='ACTIVE' " +
                    "AND generation_id IS NOT NULL";
            try (Connection connection = connections.open();
                 PreparedStatement statement = connection.prepareStatement(locatorSql)) {
                statement.setString(1, storeKey);
                statement.setInt(2, idScope);
                statement.setString(3, exactEventId);
                try (ResultSet result = statement.executeQuery()) {
                    if (result.next()) {
                        UUID targetGen = result.getObject(1, UUID.class);
                        if (targetGen != null) {
                            working = working.stream()
                                    .filter(g -> targetGen.equals(g.id()))
                                    .toList();
                            if (working.isEmpty())
                                return new ArchiveCatalog.CandidateSelectionPlan(List.of(), List.of());
                        }
                    }
                }
            } catch (SQLException ignored) {
                // Fall back to full candidate list if locator lookup fails.
            }
        }

        if (summarySpec == null && timeContainedSpec == null)
            return new ArchiveCatalog.CandidateSelectionPlan(working, List.of());
        if (summarySpec != null &&
                "0::bigint".equals(summarySpec.upperBoundExpr()) &&
                "true".equals(summarySpec.exactReadyExpr()))
            return new ArchiveCatalog.CandidateSelectionPlan(List.of(), List.of());

        String upperExpr = summarySpec != null ? summarySpec.upperBoundExpr() : timeContainedSpec.upperBoundExpr();
        String exactReadyExpr = summarySpec != null ? summarySpec.exactReadyExpr() : "false";
        String exactExpr = summarySpec != null ? summarySpec.exactExpr() : "0::bigint";
        boolean checkTimeContained = timeContainedSpec != null &&
                !timeContainedSpec.requiredTimeFields().isEmpty();
        String tcReadyExpr = checkTimeContained
                ? "((" + timeContainedSpec.exactReadyExpr() + ") AND ((" +
                  timeContainedSpec.upperBoundExpr() + ") = 0 OR (" +
                  buildRequiredTimeFieldsSchemaSql(timeContainedSpec.requiredTimeFields()) + ")))"
                : "false";
        String tcExactExpr = checkTimeContained ? timeContainedSpec.exactExpr() : "0::bigint";

        boolean filterStreams = dataStreams != null;
        String sql = "SELECT s.generation_id, " +
                "BOOL_AND(s.summary_populated), " +
                "COALESCE(SUM(" + upperExpr + "), 0)::bigint, " +
                "BOOL_AND(" + exactReadyExpr + "), " +
                "COALESCE(SUM(" + exactExpr + "), 0)::bigint" +
                (checkTimeContained
                        ? ", BOOL_AND(" + tcReadyExpr + "), COALESCE(SUM(" + tcExactExpr + "), 0)::bigint"
                        : "") +
                " FROM oscar_archive_schema s " +
                (checkTimeContained ? "LEFT JOIN oscar_archive_schema_blob b ON b.schema_sha256 = s.schema_sha256 " : "") +
                "WHERE s.generation_id=ANY (?::uuid[])" +
                (filterStreams ? " AND s.datastream_id=ANY (?::bigint[])" : "") +
                " GROUP BY s.generation_id";

        Map<UUID, Boolean> populatedByGen = new HashMap<>();
        Map<UUID, Long> upperByGen = new HashMap<>();
        Map<UUID, Boolean> exactReadyByGen = new HashMap<>();
        Map<UUID, Long> exactByGen = new HashMap<>();
        Map<UUID, Boolean> tcReadyByGen = checkTimeContained ? new HashMap<>() : Map.of();
        Map<UUID, Long> tcExactByGen = checkTimeContained ? new HashMap<>() : Map.of();
        Set<UUID> sparseComplete = Set.of();
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            sparseComplete = loadSparseCompleteTelemetryGenerationIds(connection, working);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                for (int offset = 0; offset < working.size(); offset += ArchiveCatalog.SUMMARY_GENERATION_BATCH_SIZE) {
                    int end = Math.min(offset + ArchiveCatalog.SUMMARY_GENERATION_BATCH_SIZE, working.size());
                    UUID[] batchIds = new UUID[end - offset];
                    for (int i = offset; i < end; i++)
                        batchIds[i - offset] = working.get(i).id();
                    java.sql.Array genArray = connection.createArrayOf("uuid", batchIds);
                    try {
                        statement.setArray(1, genArray);
                        if (streamArray != null)
                            statement.setArray(2, streamArray);
                        try (ResultSet result = statement.executeQuery()) {
                            while (result.next()) {
                                UUID genId = result.getObject(1, UUID.class);
                                populatedByGen.put(genId, result.getBoolean(2));
                                upperByGen.put(genId, result.getLong(3));
                                exactReadyByGen.put(genId, result.getBoolean(4));
                                exactByGen.put(genId, result.getLong(5));
                                if (checkTimeContained) {
                                    tcReadyByGen.put(genId, result.getBoolean(6));
                                    tcExactByGen.put(genId, result.getLong(7));
                                }
                            }
                        }
                    } finally {
                        genArray.free();
                    }
                }
            } finally {
                if (streamArray != null)
                    streamArray.free();
            }
        } catch (SQLException e) {
            return new ArchiveCatalog.CandidateSelectionPlan(working, List.of());
        }

        if (!sparseComplete.isEmpty()) {
            boolean zeroOnOmitted = JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(upperExpr)
                    && JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(exactExpr);
            boolean tcZeroOnOmitted = checkTimeContained
                    && JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(tcExactExpr);
            boolean pureRowCountAllStreams = !filterStreams
                    && "COALESCE(s.row_count, 0)".equals(upperExpr)
                    && "COALESCE(s.row_count, 0)".equals(exactExpr);
            for (ArchiveGeneration gen : working) {
                UUID genId = gen.id();
                if (!sparseComplete.contains(genId))
                    continue;
                if (zeroOnOmitted) {
                    if (!populatedByGen.containsKey(genId)) {
                        populatedByGen.put(genId, Boolean.TRUE);
                        upperByGen.put(genId, 0L);
                        exactReadyByGen.put(genId, Boolean.TRUE);
                        exactByGen.put(genId, 0L);
                        if (tcZeroOnOmitted) {
                            tcReadyByGen.put(genId, Boolean.TRUE);
                            tcExactByGen.put(genId, 0L);
                        }
                    }
                } else if (pureRowCountAllStreams) {
                    populatedByGen.put(genId, Boolean.TRUE);
                    upperByGen.put(genId, gen.rowCount());
                    exactReadyByGen.put(genId, Boolean.TRUE);
                    exactByGen.put(genId, gen.rowCount());
                } else {
                    populatedByGen.remove(genId);
                    upperByGen.remove(genId);
                    exactReadyByGen.remove(genId);
                    exactByGen.remove(genId);
                    if (checkTimeContained) {
                        tcReadyByGen.remove(genId);
                        tcExactByGen.remove(genId);
                    }
                }
            }
        }

        if (checkTimeContained) {
            for (ArchiveGeneration gen : working) {
                UUID genId = gen.id();
                if (!Boolean.TRUE.equals(exactReadyByGen.get(genId)) &&
                        Boolean.TRUE.equals(tcReadyByGen.get(genId)) &&
                        isGenerationInsideTimeContainedBounds(gen, timeContainedSpec)) {
                    exactReadyByGen.put(genId, Boolean.TRUE);
                    exactByGen.put(genId, tcExactByGen.getOrDefault(genId, 0L));
                }
            }
        }

        List<ArchiveGeneration> surviving = new ArrayList<>();
        for (ArchiveGeneration generation : working) {
            UUID genId = generation.id();
            boolean populated = Boolean.TRUE.equals(populatedByGen.get(genId));
            long upper = upperByGen.getOrDefault(genId, 0L);
            if (populated && upper == 0L)
                continue;
            surviving.add(generation);
        }
        if (surviving.isEmpty())
            return new ArchiveCatalog.CandidateSelectionPlan(List.of(), List.of());

        boolean boundedTarget = callerLimit != Long.MAX_VALUE && readerLimit != Long.MAX_VALUE;
        boolean canSkipClusters = boundedTarget && offsetForSkip > 0L && preClusterPrecedingNonColdCount != null;
        if (!hasMutations && !canSkipClusters && (!boundedTarget || surviving.size() <= 1))
            return new ArchiveCatalog.CandidateSelectionPlan(surviving, List.of());

        List<List<ArchiveGeneration>> clusters = groupDisjointClusters(surviving);
        if (descending)
            java.util.Collections.reverse(clusters);
        if (!hasMutations && !canSkipClusters && clusters.size() <= 1)
            return new ArchiveCatalog.CandidateSelectionPlan(surviving, List.of());

        Map<UUID, Set<Long>> mutatedByGen = hasMutations
                ? overlayCatalog.mutatedObservationIdsByGeneration(
                        surviving.stream().map(ArchiveGeneration::id).toList())
                : Map.of();
        if (mutatedByGen.isEmpty() && !canSkipClusters && (!boundedTarget || clusters.size() <= 1))
            return new ArchiveCatalog.CandidateSelectionPlan(surviving, List.of());

        long targetMatches = boundedTarget ? Math.max(1L, Math.min(callerLimit, readerLimit)) : Long.MAX_VALUE;
        Map<UUID, Long> exactMutatedMatches = new HashMap<>();
        if (exactMutatedMatchResolver != null && !mutatedByGen.isEmpty()) {
            int resolveLimit = clusters.size();
            if (boundedTarget) {
                long fastGuaranteed = 0L;
                for (int i = 0; i < clusters.size(); i++) {
                    List<ArchiveGeneration> cluster = clusters.get(i);
                    boolean clusterExact = true;
                    long clusterExactSum = 0L;
                    for (ArchiveGeneration gen : cluster) {
                        UUID genId = gen.id();
                        long mutatedCount = mutatedByGen.getOrDefault(genId, Set.of()).size();
                        if (Boolean.TRUE.equals(populatedByGen.get(genId)) &&
                                Boolean.TRUE.equals(exactReadyByGen.get(genId)) &&
                                isGenerationWindowFullyContained(gen, phenomenonTimeFilter) &&
                                isGenerationResultTimeFullyContained(gen, resultTimeFilter)) {
                            long exactUnmutated = Math.max(0L, exactByGen.getOrDefault(genId, 0L) - mutatedCount);
                            clusterExactSum = saturateAddLong(clusterExactSum, exactUnmutated);
                        } else {
                            clusterExact = false;
                            break;
                        }
                    }
                    if (clusterExact) {
                        fastGuaranteed = saturateAddLong(fastGuaranteed, clusterExactSum);
                        if (fastGuaranteed >= targetMatches) {
                            resolveLimit = i + 1;
                            break;
                        }
                    }
                }
            }

            List<ArchiveGeneration> eligibleMutated = new ArrayList<>();
            Map<UUID, Integer> lastGenClusterIndex = new HashMap<>();
            for (int i = 0; i < resolveLimit; i++) {
                List<ArchiveGeneration> cluster = clusters.get(i);
                for (ArchiveGeneration gen : cluster) {
                    UUID genId = gen.id();
                    if (!mutatedByGen.getOrDefault(genId, Set.of()).isEmpty() &&
                            Boolean.TRUE.equals(populatedByGen.get(genId)) &&
                            Boolean.TRUE.equals(exactReadyByGen.get(genId)) &&
                            isGenerationWindowFullyContained(gen, phenomenonTimeFilter) &&
                            isGenerationResultTimeFullyContained(gen, resultTimeFilter) &&
                            exactByGen.getOrDefault(genId, 0L) > 0L) {
                        eligibleMutated.add(gen);
                        lastGenClusterIndex.put(genId, i);
                    }
                }
            }

            int nextClusterToCheck = 0;
            long resolvedGuaranteed = 0L;
            int chunkSize = boundedTarget && targetMatches <= 128
                    ? 8
                    : (boundedTarget && targetMatches <= 2048 ? 16 : 256);
            int start = 0;
            while (start < eligibleMutated.size()) {
                int end = Math.min(eligibleMutated.size(), start + chunkSize);
                List<ArchiveGeneration> chunk = eligibleMutated.subList(start, end);
                exactMutatedMatches.putAll(exactMutatedMatchResolver.apply(chunk, mutatedByGen));
                if (boundedTarget) {
                    boolean moreChunksRemain = end < eligibleMutated.size();
                    int safeClusterExclusive = moreChunksRemain
                            ? lastGenClusterIndex.getOrDefault(eligibleMutated.get(end).id(), resolveLimit)
                            : resolveLimit;
                    while (nextClusterToCheck < safeClusterExclusive) {
                        List<ArchiveGeneration> cluster = clusters.get(nextClusterToCheck);
                        boolean clusterExact = true;
                        long clusterExactSum = 0L;
                        for (ArchiveGeneration gen : cluster) {
                            UUID genId = gen.id();
                            long mutatedCount = mutatedByGen.getOrDefault(genId, Set.of()).size();
                            if (Boolean.TRUE.equals(populatedByGen.get(genId)) &&
                                    Boolean.TRUE.equals(exactReadyByGen.get(genId)) &&
                                    isGenerationWindowFullyContained(gen, phenomenonTimeFilter) &&
                                    isGenerationResultTimeFullyContained(gen, resultTimeFilter)) {
                                long exactVal = exactByGen.getOrDefault(genId, 0L);
                                long exactUnmutated = exactMutatedMatches.containsKey(genId)
                                        ? Math.max(0L, exactVal - exactMutatedMatches.get(genId))
                                        : Math.max(0L, exactVal - mutatedCount);
                                clusterExactSum = saturateAddLong(clusterExactSum, exactUnmutated);
                            } else {
                                clusterExact = false;
                            }
                        }
                        nextClusterToCheck++;
                        if (clusterExact)
                            resolvedGuaranteed = saturateAddLong(resolvedGuaranteed, clusterExactSum);
                    }
                    if (resolvedGuaranteed >= targetMatches)
                        break;
                }
                start = end;
                if (chunkSize < 256) {
                    chunkSize = Math.min(256, chunkSize * 2);
                }
            }
        }

        long skippedExactRows = 0L;
        int startClusterIndex = 0;
        if (canSkipClusters) {
            while (startClusterIndex < clusters.size()) {
                List<ArchiveGeneration> rawCluster = clusters.get(startClusterIndex);
                boolean clusterExactForSkip = true;
                long clusterExactRemaining = 0L;
                Instant clusterMinStart = null;
                Instant clusterMaxEnd = null;
                for (ArchiveGeneration gen : rawCluster) {
                    if (gen.start() == null || gen.end() == null) {
                        clusterExactForSkip = false;
                        break;
                    }
                    if (clusterMinStart == null || gen.start().isBefore(clusterMinStart))
                        clusterMinStart = gen.start();
                    if (clusterMaxEnd == null || gen.end().isAfter(clusterMaxEnd))
                        clusterMaxEnd = gen.end();
                    UUID genId = gen.id();
                    Set<Long> genMutated = mutatedByGen.getOrDefault(genId, Set.of());
                    if (!Boolean.TRUE.equals(populatedByGen.get(genId)) ||
                            !Boolean.TRUE.equals(exactReadyByGen.get(genId)) ||
                            !isGenerationWindowFullyContained(gen, phenomenonTimeFilter) ||
                            !isGenerationResultTimeFullyContained(gen, resultTimeFilter)) {
                        clusterExactForSkip = false;
                        break;
                    }
                    long exactVal = exactByGen.getOrDefault(genId, 0L);
                    long exactRemaining;
                    if (genMutated.isEmpty()) {
                        exactRemaining = exactVal;
                    } else if (exactMutatedMatches.containsKey(genId)) {
                        exactRemaining = Math.max(0L, exactVal - exactMutatedMatches.get(genId));
                    } else {
                        clusterExactForSkip = false;
                        break;
                    }
                    clusterExactRemaining = saturateAddLong(clusterExactRemaining, exactRemaining);
                }
                if (!clusterExactForSkip || clusterMinStart == null || clusterMaxEnd == null)
                    break;
                if (clusterExactRemaining == 0L) {
                    startClusterIndex++;
                    continue;
                }
                long nonColdPreceding = preClusterPrecedingNonColdCount.applyAsLong(
                        clusterMinStart, clusterMaxEnd);
                if (nonColdPreceding < 0L)
                    break;
                long cumulativeRows = saturateAddLong(
                        nonColdPreceding, saturateAddLong(skippedExactRows, clusterExactRemaining));
                if (cumulativeRows <= offsetForSkip) {
                    skippedExactRows = saturateAddLong(skippedExactRows, clusterExactRemaining);
                    startClusterIndex++;
                } else {
                    break;
                }
            }
        }

        long remainingTargetMatches = boundedTarget
                ? Math.max(1L, targetMatches - skippedExactRows)
                : Long.MAX_VALUE;
        List<ArchiveGeneration> primary = new ArrayList<>();
        List<ArchiveGeneration> overflow = new ArrayList<>();
        long guaranteedMatches = 0L;
        long upperBoundMatches = 0L;
        int primaryClusterCount = 0;
        boolean fillOverflow = false;

        for (int clusterIdx = startClusterIndex; clusterIdx < clusters.size(); clusterIdx++) {
            List<ArchiveGeneration> rawCluster = clusters.get(clusterIdx);
            List<ArchiveGeneration> cluster = new ArrayList<>(rawCluster.size());
            for (ArchiveGeneration gen : rawCluster) {
                UUID genId = gen.id();
                if (exactMutatedMatches.containsKey(genId)) {
                    long exactRemaining = Math.max(0L,
                            exactByGen.getOrDefault(genId, 0L) - exactMutatedMatches.get(genId));
                    if (exactRemaining == 0L)
                        continue;
                }
                cluster.add(gen);
            }
            if (cluster.isEmpty())
                continue;
            if (!boundedTarget) {
                primary.addAll(cluster);
                continue;
            }
            if (fillOverflow) {
                overflow.addAll(cluster);
                continue;
            }
            primary.addAll(cluster);
            primaryClusterCount++;
            boolean clusterExact = true;
            long clusterExactSum = 0L;
            long clusterUpperSum = 0L;
            for (ArchiveGeneration gen : cluster) {
                UUID genId = gen.id();
                boolean populated = Boolean.TRUE.equals(populatedByGen.get(genId));
                long mutatedCount = mutatedByGen.getOrDefault(genId, Set.of()).size();
                if (exactMutatedMatches.containsKey(genId)) {
                    long exactRemaining = Math.max(0L,
                            exactByGen.getOrDefault(genId, 0L) - exactMutatedMatches.get(genId));
                    clusterUpperSum = saturateAddLong(clusterUpperSum, exactRemaining);
                    clusterExactSum = saturateAddLong(clusterExactSum, exactRemaining);
                    continue;
                }
                long upper = populated ? upperByGen.getOrDefault(genId, 0L) : remainingTargetMatches;
                clusterUpperSum = saturateAddLong(clusterUpperSum, Math.max(0L, upper - mutatedCount));
                if (clusterExact &&
                        Boolean.TRUE.equals(exactReadyByGen.get(genId)) &&
                        isGenerationWindowFullyContained(gen, phenomenonTimeFilter) &&
                        isGenerationResultTimeFullyContained(gen, resultTimeFilter)) {
                    long exactUnmutated = Math.max(0L, exactByGen.getOrDefault(genId, 0L) - mutatedCount);
                    clusterExactSum = saturateAddLong(clusterExactSum, exactUnmutated);
                } else {
                    clusterExact = false;
                }
            }
            upperBoundMatches = saturateAddLong(upperBoundMatches, clusterUpperSum);
            if (clusterExact)
                guaranteedMatches = saturateAddLong(guaranteedMatches, clusterExactSum);

            if (guaranteedMatches >= remainingTargetMatches) {
                break;
            }
            if (upperBoundMatches >= remainingTargetMatches && primaryClusterCount >= 4) {
                fillOverflow = true;
            }
        }

        primary.sort(java.util.Comparator.comparing(ArchiveGeneration::start)
                .thenComparing(ArchiveGeneration::end)
                .thenComparing(ArchiveGeneration::id));
        overflow.sort(java.util.Comparator.comparing(ArchiveGeneration::start)
                .thenComparing(ArchiveGeneration::end)
                .thenComparing(ArchiveGeneration::id));
        return new ArchiveCatalog.CandidateSelectionPlan(primary, overflow, skippedExactRows);
    }

    private static List<List<ArchiveGeneration>> groupDisjointClusters(List<ArchiveGeneration> generations) {
        List<ArchiveGeneration> ordered = new ArrayList<>(generations);
        ordered.sort(java.util.Comparator.comparing(ArchiveGeneration::start)
                .thenComparing(ArchiveGeneration::end)
                .thenComparing(ArchiveGeneration::id));
        List<List<ArchiveGeneration>> clusters = new ArrayList<>();
        Instant clusterEnd = null;
        for (ArchiveGeneration generation : ordered) {
            if (clusters.isEmpty() || !generation.start().isBefore(clusterEnd)) {
                clusters.add(new ArrayList<>());
                clusterEnd = generation.end();
            } else if (generation.end().isAfter(clusterEnd)) {
                clusterEnd = generation.end();
            }
            clusters.get(clusters.size() - 1).add(generation);
        }
        return clusters;
    }

    private static long saturateAddLong(long a, long b) {
        if (a == Long.MAX_VALUE || b <= 0L)
            return a;
        long r = a + b;
        return r < 0L ? Long.MAX_VALUE : r;
    }

    /**
     * Sums fully-contained generations directly from {@code oscar_archive_schema}
     * summary counters in PostgreSQL, records mutated interior generations whose
     * base matches must be subtracted by ID, and prunes zero-match generations.
     */
    ArchiveCatalog.ColdSummaryPlan summarizeColdCandidates(
            List<ArchiveGeneration> candidates, TemporalFilter phenomenonTimeFilter,
            Set<Long> dataStreams, Set<UUID> mutatedGenerationIds, String summaryExpr) {
        if (summaryExpr == null)
            return new ArchiveCatalog.ColdSummaryPlan(0L, candidates == null ? List.of() : candidates, List.of());
        return summarizeColdCandidates(candidates, phenomenonTimeFilter, null,
                dataStreams, mutatedGenerationIds,
                new JsonCqlEvaluator.SummaryCounterSpec(summaryExpr, summaryExpr, "s.summary_populated"));
    }

    ArchiveCatalog.ColdSummaryPlan summarizeColdCandidates(
            List<ArchiveGeneration> candidates, TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams, Set<UUID> mutatedGenerationIds,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec) {
        return summarizeColdCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter,
                dataStreams, mutatedGenerationIds, summarySpec, null);
    }

    ArchiveCatalog.ColdSummaryPlan summarizeColdCandidates(
            List<ArchiveGeneration> candidates, TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams, Set<UUID> mutatedGenerationIds,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            JsonCqlEvaluator.TimeContainedSummarySpec timeContainedSpec) {
        if (candidates == null || candidates.isEmpty() || (summarySpec == null && timeContainedSpec == null))
            return new ArchiveCatalog.ColdSummaryPlan(0L, candidates == null ? List.of() : candidates, List.of());
        if (summarySpec != null &&
                "0::bigint".equals(summarySpec.upperBoundExpr()) &&
                "true".equals(summarySpec.exactReadyExpr()))
            return new ArchiveCatalog.ColdSummaryPlan(0L, List.of(), List.of());
        String upperExpr = summarySpec != null ? summarySpec.upperBoundExpr() : timeContainedSpec.upperBoundExpr();
        String exactReadyExpr = summarySpec != null ? summarySpec.exactReadyExpr() : "false";
        String exactExpr = summarySpec != null ? summarySpec.exactExpr() : "0::bigint";
        boolean checkTimeContained = timeContainedSpec != null && !timeContainedSpec.requiredTimeFields().isEmpty();
        String tcReadyExpr = checkTimeContained
                ? "((" + timeContainedSpec.exactReadyExpr() + ") AND ((" +
                  timeContainedSpec.upperBoundExpr() + ") = 0 OR (" +
                  buildRequiredTimeFieldsSchemaSql(timeContainedSpec.requiredTimeFields()) + ")))"
                : "false";
        String tcExactExpr = checkTimeContained ? timeContainedSpec.exactExpr() : "0::bigint";

        boolean filterStreams = dataStreams != null;
        String sql = "SELECT s.generation_id, BOOL_AND(s.summary_populated), " +
                "COALESCE(SUM(" + upperExpr + "), 0)::bigint, " +
                "BOOL_AND(" + exactReadyExpr + "), " +
                "COALESCE(SUM(" + exactExpr + "), 0)::bigint, " +
                "BOOL_AND(" + tcReadyExpr + "), " +
                "COALESCE(SUM(" + tcExactExpr + "), 0)::bigint " +
                "FROM oscar_archive_schema s " +
                (checkTimeContained ? "LEFT JOIN oscar_archive_schema_blob b ON b.schema_sha256 = s.schema_sha256 " : "") +
                "WHERE s.generation_id=ANY (?::uuid[])" +
                (filterStreams ? " AND s.datastream_id=ANY (?::bigint[])" : "") +
                " GROUP BY s.generation_id";
        Map<UUID, Boolean> populatedByGen = new HashMap<>();
        Map<UUID, Long> upperByGen = new HashMap<>();
        Map<UUID, Boolean> exactReadyByGen = new HashMap<>();
        Map<UUID, Long> exactByGen = new HashMap<>();
        Map<UUID, Boolean> tcReadyByGen = checkTimeContained ? new HashMap<>() : Map.of();
        Map<UUID, Long> tcExactByGen = checkTimeContained ? new HashMap<>() : Map.of();
        Set<UUID> sparseComplete = Set.of();
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            sparseComplete = loadSparseCompleteTelemetryGenerationIds(connection, candidates);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                for (int offset = 0; offset < candidates.size(); offset += ArchiveCatalog.SUMMARY_GENERATION_BATCH_SIZE) {
                    int end = Math.min(offset + ArchiveCatalog.SUMMARY_GENERATION_BATCH_SIZE, candidates.size());
                    UUID[] batchIds = new UUID[end - offset];
                    for (int i = offset; i < end; i++)
                        batchIds[i - offset] = candidates.get(i).id();
                    java.sql.Array genArray = connection.createArrayOf("uuid", batchIds);
                    try {
                        statement.setArray(1, genArray);
                        if (streamArray != null)
                            statement.setArray(2, streamArray);
                        try (ResultSet result = statement.executeQuery()) {
                            while (result.next()) {
                                UUID genId = result.getObject(1, UUID.class);
                                populatedByGen.put(genId, result.getBoolean(2));
                                upperByGen.put(genId, result.getLong(3));
                                exactReadyByGen.put(genId, result.getBoolean(4));
                                exactByGen.put(genId, result.getLong(5));
                                if (checkTimeContained) {
                                    tcReadyByGen.put(genId, result.getBoolean(6));
                                    tcExactByGen.put(genId, result.getLong(7));
                                }
                            }
                        }
                    } finally {
                        genArray.free();
                    }
                }
            } finally {
                if (streamArray != null)
                    streamArray.free();
            }
        } catch (SQLException e) {
            return new ArchiveCatalog.ColdSummaryPlan(0L, candidates, List.of());
        }

        if (!sparseComplete.isEmpty()) {
            boolean zeroOnOmitted = JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(upperExpr)
                    && JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(exactExpr);
            boolean tcZeroOnOmitted = checkTimeContained
                    && JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(tcExactExpr);
            boolean pureRowCountAllStreams = !filterStreams
                    && "COALESCE(s.row_count, 0)".equals(upperExpr)
                    && "COALESCE(s.row_count, 0)".equals(exactExpr);
            for (ArchiveGeneration gen : candidates) {
                UUID genId = gen.id();
                if (!sparseComplete.contains(genId))
                    continue;
                if (zeroOnOmitted) {
                    if (!populatedByGen.containsKey(genId)) {
                        populatedByGen.put(genId, Boolean.TRUE);
                        upperByGen.put(genId, 0L);
                        exactReadyByGen.put(genId, Boolean.TRUE);
                        exactByGen.put(genId, 0L);
                        if (tcZeroOnOmitted) {
                            tcReadyByGen.put(genId, Boolean.TRUE);
                            tcExactByGen.put(genId, 0L);
                        }
                    }
                } else if (pureRowCountAllStreams) {
                    populatedByGen.put(genId, Boolean.TRUE);
                    upperByGen.put(genId, gen.rowCount());
                    exactReadyByGen.put(genId, Boolean.TRUE);
                    exactByGen.put(genId, gen.rowCount());
                } else {
                    populatedByGen.remove(genId);
                    upperByGen.remove(genId);
                    exactReadyByGen.remove(genId);
                    exactByGen.remove(genId);
                    if (checkTimeContained) {
                        tcReadyByGen.remove(genId);
                        tcExactByGen.remove(genId);
                    }
                }
            }
        }

        long summarized = 0L;
        List<ArchiveGeneration> remaining = new ArrayList<>();
        List<ArchiveGeneration> exactMutated = new ArrayList<>();
        for (ArchiveGeneration generation : candidates) {
            UUID genId = generation.id();
            boolean populated = Boolean.TRUE.equals(populatedByGen.get(genId));
            long upper = upperByGen.getOrDefault(genId, 0L);
            boolean exactReady = Boolean.TRUE.equals(exactReadyByGen.get(genId));
            long exact = exactByGen.getOrDefault(genId, 0L);
            boolean mutated = mutatedGenerationIds != null && mutatedGenerationIds.contains(genId);
            if (populated && upper == 0L) {
                continue; // Zero matching base rows in this generation even at window boundaries.
            }
            if (populated && exactReady &&
                    isGenerationWindowFullyContained(generation, phenomenonTimeFilter) &&
                    isGenerationResultTimeFullyContained(generation, resultTimeFilter)) {
                summarized = Math.addExact(summarized, exact);
                if (mutated && exact > 0L) {
                    exactMutated.add(generation);
                }
                continue;
            }
            if (checkTimeContained && populated &&
                    Boolean.TRUE.equals(tcReadyByGen.get(genId)) &&
                    isGenerationWindowFullyContained(generation, phenomenonTimeFilter) &&
                    isGenerationResultTimeFullyContained(generation, resultTimeFilter) &&
                    isGenerationInsideTimeContainedBounds(generation, timeContainedSpec)) {
                long tcExact = tcExactByGen.getOrDefault(genId, 0L);
                summarized = Math.addExact(summarized, tcExact);
                if (mutated && tcExact > 0L) {
                    exactMutated.add(generation);
                }
                continue;
            }
            remaining.add(generation);
        }
        return new ArchiveCatalog.ColdSummaryPlan(summarized, remaining, exactMutated);
    }

    private static boolean isGenerationInsideTimeContainedBounds(
            ArchiveGeneration generation, JsonCqlEvaluator.TimeContainedSummarySpec spec) {
        if (generation.start() == null || generation.end() == null)
            return false;
        Instant minStart = spec.minContainedWindowStart();
        if (minStart != null && generation.start().isBefore(minStart))
            return false;
        Instant maxEnd = spec.maxContainedWindowEnd();
        if (maxEnd != null && generation.end().isAfter(maxEnd))
            return false;
        return true;
    }

    private static String buildRequiredTimeFieldsSchemaSql(Set<String> requiredTimeFields) {
        List<String> checks = new ArrayList<>(requiredTimeFields.size());
        for (String field : requiredTimeFields) {
            String literal = switch (field) {
                case "startTime" -> "'[{\"name\":\"startTime\",\"type\":\"Time\"}]'::jsonb";
                case "endTime" -> "'[{\"name\":\"endTime\",\"type\":\"Time\"}]'::jsonb";
                case "samplingTime" -> "'[{\"name\":\"samplingTime\",\"type\":\"Time\"}]'::jsonb";
                default -> throw new IllegalArgumentException("Unsupported time summary field: " + field);
            };
            checks.add("COALESCE(s.schema_json, b.schema_json)->'recordSchema'->'fields' @> " + literal);
        }
        return checks.isEmpty() ? "false" : String.join(" AND ", checks);
    }

    private static boolean isGenerationWindowFullyContained(
            ArchiveGeneration generation, TemporalFilter filter) {
        if (filter == null)
            return true;
        if (filter.isLatestTime() || filter.isCurrentTime())
            return false;
        Instant min = filter.getMin();
        if (min != null && !Instant.MIN.equals(min)) {
            boolean lowerClosed = filter.getRange().lowerBoundType() == BoundType.CLOSED;
            if (lowerClosed ? generation.start().isBefore(min) : !generation.start().isAfter(min))
                return false;
        }
        Instant max = filter.getMax();
        if (max != null && !Instant.MAX.equals(max)) {
            // Every row in generation satisfies phenomenon_time < generation.end().
            if (generation.end().isAfter(max))
                return false;
        }
        return true;
    }

    private static boolean isGenerationResultTimeFullyContained(
            ArchiveGeneration generation, TemporalFilter filter) {
        if (filter == null)
            return true;
        if (filter.isLatestTime() || filter.isCurrentTime())
            return false;
        Instant min = filter.getMin();
        if (min != null && !Instant.MIN.equals(min)) {
            Instant minResult = generation.minResultTime();
            if (minResult == null)
                return false;
            boolean lowerClosed = filter.getRange().lowerBoundType() == BoundType.CLOSED;
            if (lowerClosed ? minResult.isBefore(min) : !minResult.isAfter(min))
                return false;
        }
        Instant max = filter.getMax();
        if (max != null && !Instant.MAX.equals(max)) {
            Instant maxResult = generation.maxResultTime();
            if (maxResult == null)
                return false;
            boolean upperClosed = filter.getRange().upperBoundType() == BoundType.CLOSED;
            if (upperClosed ? maxResult.isAfter(max) : !maxResult.isBefore(max))
                return false;
        }
        return true;
    }

    List<ArchiveGeneration> pruneOcrCandidates(
            List<ArchiveGeneration> candidates,
            Set<Long> dataStreams,
            org.geotools.api.filter.Filter cqlFilter) {
        if (candidates == null || candidates.isEmpty() || cqlFilter == null)
            return candidates;
        Optional<JsonCqlEvaluator.OcrGenerationMatcher> matcherOpt =
                JsonCqlEvaluator.extractOcrGenerationMatcher(cqlFilter);
        if (matcherOpt.isEmpty())
            return candidates;
        JsonCqlEvaluator.OcrGenerationMatcher matcher = matcherOpt.get();
        if (dataStreams != null && dataStreams.isEmpty())
            return List.of();

        boolean filterStreams = dataStreams != null;
        String sql = "SELECT generation_id, ocr_bloom, ocr_min_norm, ocr_max_norm " +
                "FROM oscar_archive_schema WHERE generation_id = ANY (?::uuid[])" +
                (filterStreams ? " AND datastream_id = ANY (?::bigint[])" : "");
        Map<UUID, Boolean> genMightMatch = new HashMap<>(candidates.size() * 2);
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            UUID[] genIds = candidates.stream().map(ArchiveGeneration::id).toArray(UUID[]::new);
            java.sql.Array genArray = connection.createArrayOf("uuid", genIds);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                stmt.setArray(1, genArray);
                if (streamArray != null)
                    stmt.setArray(2, streamArray);
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        UUID genId = rs.getObject(1, UUID.class);
                        if (Boolean.TRUE.equals(genMightMatch.get(genId)))
                            continue;
                        byte[] bloom = rs.getBytes(2);
                        String minNorm = rs.getString(3);
                        String maxNorm = rs.getString(4);
                        boolean match = matcher.mightMatch(bloom, minNorm, maxNorm);
                        genMightMatch.merge(genId, match, Boolean::logicalOr);
                    }
                }
            } finally {
                genArray.free();
                if (streamArray != null)
                    streamArray.free();
                connection.setReadOnly(oldReadOnly);
            }
            List<ArchiveGeneration> kept = new ArrayList<>(candidates.size());
            for (ArchiveGeneration gen : candidates) {
                Boolean status = genMightMatch.get(gen.id());
                if (status == null || status) {
                    kept.add(gen);
                }
            }
            return kept;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot prune OCR archive candidates", e);
        }
    }

    /**
     * Lists active/sealed archive generations that have at least one datastream
     * whose stored WGS-84 spatial envelope intersects the requested bounding box.
     * Supports both standard ({@code minLon <= maxLon}) and antimeridian-crossing
     * ({@code minLon > maxLon}) bounding boxes. Generations without spatial bounds
     * are pruned in PostgreSQL without opening DuckDB or Parquet files.
     */
    List<ArchiveGeneration> listGenerationsIntersectingBbox(
            Set<Long> dataStreamIds,
            Instant start,
            Instant end,
            double minLat,
            double maxLat,
            double minLon,
            double maxLon) {
        if (!Double.isFinite(minLat) || !Double.isFinite(maxLat)
                || !Double.isFinite(minLon) || !Double.isFinite(maxLon)
                || minLat < -90.0 || maxLat > 90.0 || minLat > maxLat
                || minLon < -180.0 || minLon > 180.0 || maxLon < -180.0 || maxLon > 180.0) {
            throw new IllegalArgumentException("Invalid WGS-84 bounding box");
        }
        if (dataStreamIds != null && dataStreamIds.isEmpty())
            return List.of();
        if (start != null && end != null && !start.isBefore(end))
            return List.of();
        boolean filterStreams = dataStreamIds != null;
        boolean crossesAntimeridian = minLon > maxLon;
        String lonPredicate = crossesAntimeridian
                ? "(s.max_lon >= ? OR s.min_lon <= ?)"
                : "(s.max_lon >= ? AND s.min_lon <= ?)";
        StringBuilder sql = new StringBuilder(
                "SELECT g.id, g.profile, g.window_start, g.window_end, g.object_path, g.sha256, " +
                "g.row_count, g.min_id, g.max_id, g.state, g.parity_verified, g.max_result_time, g.min_result_time " +
                "FROM oscar_archive_generation g " +
                "WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') ");
        if (end != null)
            sql.append("AND g.window_start < ? ");
        if (start != null)
            sql.append("AND g.window_end > ? ");
        sql.append("AND EXISTS (SELECT 1 FROM oscar_archive_schema s WHERE s.generation_id=g.id ")
                .append("AND s.min_lat IS NOT NULL AND s.max_lat IS NOT NULL ")
                .append("AND s.min_lon IS NOT NULL AND s.max_lon IS NOT NULL ")
                .append("AND s.max_lat >= ? AND s.min_lat <= ? AND ")
                .append(lonPredicate);
        if (filterStreams)
            sql.append(" AND s.datastream_id = ANY (?::bigint[])");
        sql.append(") ORDER BY g.window_start, g.id");

        List<ArchiveGeneration> out = new ArrayList<>();
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreamIds.toArray(Long[]::new))
                    : null;
            try (PreparedStatement stmt = connection.prepareStatement(sql.toString())) {
                int p = 1;
                stmt.setString(p++, storeKey);
                stmt.setInt(p++, idScope);
                if (end != null)
                    UtcJdbcTime.setInstant(stmt, p++, end);
                if (start != null)
                    UtcJdbcTime.setInstant(stmt, p++, start);
                stmt.setDouble(p++, minLat);
                stmt.setDouble(p++, maxLat);
                stmt.setDouble(p++, minLon);
                stmt.setDouble(p++, maxLon);
                if (streamArray != null)
                    stmt.setArray(p, streamArray);
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        out.add(ArchiveCatalogSqlSupport.readGeneration(rs));
                    }
                }
            } finally {
                if (streamArray != null)
                    streamArray.free();
                connection.setReadOnly(oldReadOnly);
            }
            return out;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot query archive generations by spatial bounding box", e);
        }
    }

    /**
     * Conservatively prunes candidate generations whose matching stream schemas
     * all carry non-null WGS-84 spatial bounds strictly disjoint from the
     * requested bounding box (including antimeridian wrap). Generations with
     * {@code NULL} spatial bounds (non-spatial fixed portals or legacy schemas)
     * are preserved so no matching observation can ever be falsely pruned.
     */
    List<ArchiveGeneration> pruneDisjointSpatialGenerations(
            List<ArchiveGeneration> candidates,
            Set<Long> dataStreamIds,
            double minLat,
            double maxLat,
            double minLon,
            double maxLon) {
        if (candidates == null || candidates.isEmpty())
            return List.of();
        if (!Double.isFinite(minLat) || !Double.isFinite(maxLat)
                || !Double.isFinite(minLon) || !Double.isFinite(maxLon)
                || minLat < -90.0 || maxLat > 90.0 || minLat > maxLat
                || minLon < -180.0 || minLon > 180.0 || maxLon < -180.0 || maxLon > 180.0) {
            return candidates;
        }
        if (dataStreamIds != null && dataStreamIds.isEmpty())
            return List.of();
        boolean filterStreams = dataStreamIds != null;
        boolean crossesAntimeridian = minLon > maxLon;
        String lonPredicate = crossesAntimeridian
                ? "(s.max_lon >= ? OR s.min_lon <= ?)"
                : "(s.max_lon >= ? AND s.min_lon <= ?)";
        StringBuilder sql = new StringBuilder(
                "SELECT DISTINCT s.generation_id FROM oscar_archive_schema s " +
                "WHERE s.generation_id = ANY (?::uuid[]) ");
        if (filterStreams)
            sql.append("AND s.datastream_id = ANY (?::bigint[]) ");
        sql.append("AND (s.min_lat IS NULL OR s.max_lat IS NULL OR s.min_lon IS NULL OR s.max_lon IS NULL ")
                .append("OR (s.max_lat >= ? AND s.min_lat <= ? AND ").append(lonPredicate).append("))");
        UUID[] candidateIds = candidates.stream().map(ArchiveGeneration::id).distinct().toArray(UUID[]::new);
        Set<UUID> kept = new HashSet<>(candidateIds.length * 2);
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            java.sql.Array genArray = connection.createArrayOf("uuid", candidateIds);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreamIds.toArray(Long[]::new))
                    : null;
            try (PreparedStatement stmt = connection.prepareStatement(sql.toString())) {
                int p = 1;
                stmt.setArray(p++, genArray);
                if (streamArray != null)
                    stmt.setArray(p++, streamArray);
                stmt.setDouble(p++, minLat);
                stmt.setDouble(p++, maxLat);
                stmt.setDouble(p++, minLon);
                stmt.setDouble(p, maxLon);
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        kept.add(rs.getObject(1, UUID.class));
                    }
                }
            }
            // Conservatively preserve sparse RAW_TELEMETRY generations that have at least one
            // matching non-spatial stream omitted from oscar_archive_schema (NULL spatial bounds).
            String sparseSpatialSql = "SELECT g.id FROM oscar_archive_generation g " +
                    "JOIN oscar_archive_stream_set ss ON ss.id = g.telemetry_stream_set_id " +
                    "WHERE g.id = ANY (?::uuid[]) AND g.telemetry_summary_complete = true " +
                    "AND EXISTS (" +
                    "  SELECT 1 FROM unnest(ss.datastream_ids) AS ds(id) " +
                    "  WHERE " + (filterStreams ? "ds.id = ANY (?::bigint[]) AND " : "") +
                    "  NOT EXISTS (SELECT 1 FROM oscar_archive_schema s " +
                    "    WHERE s.generation_id = g.id AND s.datastream_id = ds.id))";
            try (PreparedStatement sparseStmt = connection.prepareStatement(sparseSpatialSql)) {
                sparseStmt.setArray(1, genArray);
                if (streamArray != null)
                    sparseStmt.setArray(2, streamArray);
                try (ResultSet rs = sparseStmt.executeQuery()) {
                    while (rs.next()) {
                        kept.add(rs.getObject(1, UUID.class));
                    }
                }
            } finally {
                ArchiveCatalogSqlSupport.freeQuietly(genArray);
                ArchiveCatalogSqlSupport.freeQuietly(streamArray);
                connection.setReadOnly(oldReadOnly);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot prune disjoint spatial archive generations", e);
        }
        if (kept.size() == candidateIds.length)
            return candidates;
        List<ArchiveGeneration> filtered = new ArrayList<>(kept.size());
        for (ArchiveGeneration gen : candidates) {
            if (kept.contains(gen.id()))
                filtered.add(gen);
        }
        return filtered;
    }

    /**
     * Prunes candidate generations AND narrows spatial {@code datastream_id}s
     * against {@code oscar_archive_schema} WGS-84 envelopes.
     *
     * <p>Unlike legacy conservative pruning, compact V2 ({@code summary_version >= 2})
     * rows with {@code NULL} spatial bounds and {@code telemetry_summary_complete = true}
     * omitted streams are proven to carry zero spatial observations and are excluded,
     * cutting fixed non-spatial RPM portals out of mobile spatial queries while still
     * preserving legacy pre-V2 ({@code COALESCE(summary_version, 0) < 2}) rows whose
     * spatial envelopes have not been populated.</p>
     */
    ArchiveCatalog.SpatialPruneResult pruneDisjointSpatialGenerationsAndStreams(
            List<ArchiveGeneration> candidates,
            Set<Long> dataStreamIds,
            Double minLat,
            Double maxLat,
            Double minLon,
            Double maxLon,
            boolean allowAntimeridianWrap) {
        if (candidates == null || candidates.isEmpty())
            return new ArchiveCatalog.SpatialPruneResult(List.of(), Set.of());
        if (dataStreamIds != null && dataStreamIds.isEmpty())
            return new ArchiveCatalog.SpatialPruneResult(List.of(), Set.of());
        if (minLat == null && maxLat == null && minLon == null && maxLon == null)
            return new ArchiveCatalog.SpatialPruneResult(candidates, dataStreamIds);
        if ((minLat != null && (!Double.isFinite(minLat) || minLat < -90.0 || minLat > 90.0))
                || (maxLat != null && (!Double.isFinite(maxLat) || maxLat < -90.0 || maxLat > 90.0))
                || (minLon != null && (!Double.isFinite(minLon) || minLon < -180.0 || minLon > 180.0))
                || (maxLon != null && (!Double.isFinite(maxLon) || maxLon < -180.0 || maxLon > 180.0))) {
            return new ArchiveCatalog.SpatialPruneResult(candidates, dataStreamIds);
        }
        if (minLat != null && maxLat != null && minLat > maxLat)
            return new ArchiveCatalog.SpatialPruneResult(List.of(), Set.of());
        if (!allowAntimeridianWrap && minLon != null && maxLon != null && minLon > maxLon)
            return new ArchiveCatalog.SpatialPruneResult(List.of(), Set.of());

        boolean filterStreams = dataStreamIds != null;
        StringBuilder sql = new StringBuilder(
                "SELECT DISTINCT s.generation_id, s.datastream_id FROM oscar_archive_schema s " +
                "WHERE s.generation_id = ANY (?::uuid[]) ");
        if (filterStreams)
            sql.append("AND s.datastream_id = ANY (?::bigint[]) ");
        sql.append("AND ((s.min_lat IS NOT NULL AND s.max_lat IS NOT NULL ")
                .append("AND s.min_lon IS NOT NULL AND s.max_lon IS NOT NULL");
        if (minLat != null)
            sql.append(" AND s.max_lat >= ?");
        if (maxLat != null)
            sql.append(" AND s.min_lat <= ?");
        if (minLon != null && maxLon != null) {
            boolean crossesAntimeridian = allowAntimeridianWrap && minLon > maxLon;
            sql.append(crossesAntimeridian
                    ? " AND (s.max_lon >= ? OR s.min_lon <= ?)"
                    : " AND (s.max_lon >= ? AND s.min_lon <= ?)");
        } else if (minLon != null) {
            sql.append(" AND s.max_lon >= ?");
        } else if (maxLon != null) {
            sql.append(" AND s.min_lon <= ?");
        }
        sql.append(") OR (COALESCE(s.summary_version, 0) < 2 ")
                .append("AND (s.min_lat IS NULL OR s.max_lat IS NULL OR s.min_lon IS NULL OR s.max_lon IS NULL)))");

        UUID[] candidateIds = candidates.stream().map(ArchiveGeneration::id).distinct().toArray(UUID[]::new);
        Set<UUID> keptGenerations = new HashSet<>(candidateIds.length * 2);
        Set<Long> matchedStreams = new HashSet<>();
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            java.sql.Array genArray = connection.createArrayOf("uuid", candidateIds);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreamIds.toArray(Long[]::new))
                    : null;
            try (PreparedStatement stmt = connection.prepareStatement(sql.toString())) {
                int p = 1;
                stmt.setArray(p++, genArray);
                if (streamArray != null)
                    stmt.setArray(p++, streamArray);
                if (minLat != null)
                    stmt.setDouble(p++, minLat);
                if (maxLat != null)
                    stmt.setDouble(p++, maxLat);
                if (minLon != null && maxLon != null) {
                    stmt.setDouble(p++, minLon);
                    stmt.setDouble(p, maxLon);
                } else if (minLon != null) {
                    stmt.setDouble(p, minLon);
                } else if (maxLon != null) {
                    stmt.setDouble(p, maxLon);
                }
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        keptGenerations.add(rs.getObject(1, UUID.class));
                        matchedStreams.add(rs.getLong(2));
                    }
                }
            } finally {
                ArchiveCatalogSqlSupport.freeQuietly(genArray);
                ArchiveCatalogSqlSupport.freeQuietly(streamArray);
                connection.setReadOnly(oldReadOnly);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot prune disjoint spatial archive generations and streams", e);
        }
        if (keptGenerations.isEmpty() || matchedStreams.isEmpty())
            return new ArchiveCatalog.SpatialPruneResult(List.of(), Set.of());
        List<ArchiveGeneration> filtered;
        if (keptGenerations.size() == candidateIds.length) {
            filtered = candidates;
        } else {
            filtered = new ArrayList<>(keptGenerations.size());
            for (ArchiveGeneration gen : candidates) {
                if (keptGenerations.contains(gen.id()))
                    filtered.add(gen);
            }
        }
        return new ArchiveCatalog.SpatialPruneResult(filtered, Collections.unmodifiableSet(matchedStreams));
    }

    /**
     * Returns the latest non-tombstoned spatial positions recorded in
     * {@code oscar_obs_latest}, optionally filtered by datastream IDs and/or
     * a WGS-84 bounding box.
     */
    List<ArchiveCatalog.LatestSpatialPosition> selectLatestSpatialPositions(
            Set<Long> dataStreamIds,
            Double minLat,
            Double maxLat,
            Double minLon,
            Double maxLon) {
        if (dataStreamIds != null && dataStreamIds.isEmpty())
            return List.of();
        boolean hasAnyBbox = minLat != null || maxLat != null || minLon != null || maxLon != null;
        if (hasAnyBbox) {
            if (minLat == null || maxLat == null || minLon == null || maxLon == null
                    || !Double.isFinite(minLat) || !Double.isFinite(maxLat)
                    || !Double.isFinite(minLon) || !Double.isFinite(maxLon)
                    || minLat < -90.0 || maxLat > 90.0 || minLat > maxLat
                    || minLon < -180.0 || minLon > 180.0 || maxLon < -180.0 || maxLon > 180.0) {
                throw new IllegalArgumentException("Invalid WGS-84 bounding box");
            }
        }
        boolean filterStreams = dataStreamIds != null;
        StringBuilder sql = new StringBuilder(
                "SELECT latest.datastream_id, " +
                "COALESCE(ov.generation_id, latest.generation_id), " +
                "latest.observation_id, " +
                "COALESCE(ov.foi_id, latest.foi_id), " +
                "COALESCE(ov.phenomenon_time, latest.phenomenon_time), " +
                "COALESCE(ov.result_time, latest.result_time), " +
                "latest.latest_lat, latest.latest_lon, latest.latest_alt, " +
                "COALESCE(ov.result_json, latest.result_json)::text " +
                "FROM oscar_obs_latest latest " +
                "JOIN oscar_archive_generation g ON g.id = latest.generation_id " +
                "LEFT JOIN oscar_obs_overlay ov ON ov.store_key = latest.store_key " +
                "AND ov.id_scope = latest.id_scope AND ov.observation_id = latest.observation_id " +
                "WHERE latest.store_key=? AND latest.id_scope=? " +
                "AND g.store_key = latest.store_key AND g.id_scope = latest.id_scope " +
                "AND g.state IN ('ACTIVE','SEALED') " +
                "AND latest.latest_lat IS NOT NULL AND latest.latest_lon IS NOT NULL " +
                "AND NOT EXISTS (SELECT 1 FROM oscar_tombstone t " +
                "JOIN oscar_archive_generation tg ON tg.id = t.generation_id " +
                "WHERE t.store_key = latest.store_key AND t.id_scope = latest.id_scope " +
                "AND t.subject_type = 'OBSERVATION' AND t.subject_id = latest.observation_id::text " +
                "AND tg.store_key = t.store_key AND tg.id_scope = t.id_scope " +
                "AND tg.state IN ('ACTIVE','SEALED')) ");
        if (filterStreams)
            sql.append("AND latest.datastream_id = ANY (?::bigint[]) ");
        if (hasAnyBbox) {
            sql.append("AND latest.latest_lat >= ? AND latest.latest_lat <= ? ");
            if (minLon > maxLon)
                sql.append("AND (latest.latest_lon >= ? OR latest.latest_lon <= ?) ");
            else
                sql.append("AND latest.latest_lon >= ? AND latest.latest_lon <= ? ");
        }
        sql.append("ORDER BY COALESCE(ov.phenomenon_time, latest.phenomenon_time) DESC NULLS LAST, latest.observation_id DESC");

        List<ArchiveCatalog.LatestSpatialPosition> out = new ArrayList<>();
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreamIds.toArray(Long[]::new))
                    : null;
            try (PreparedStatement stmt = connection.prepareStatement(sql.toString())) {
                int p = 1;
                stmt.setString(p++, storeKey);
                stmt.setInt(p++, idScope);
                if (streamArray != null)
                    stmt.setArray(p++, streamArray);
                if (hasAnyBbox) {
                    stmt.setDouble(p++, minLat);
                    stmt.setDouble(p++, maxLat);
                    stmt.setDouble(p++, minLon);
                    stmt.setDouble(p, maxLon);
                }
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        double altVal = rs.getDouble(9);
                        Double alt = rs.wasNull() ? null : altVal;
                        out.add(new ArchiveCatalog.LatestSpatialPosition(
                                rs.getLong(1),
                                rs.getObject(2, UUID.class),
                                rs.getLong(3),
                                rs.getObject(4, Long.class),
                                UtcJdbcTime.getInstant(rs, 5),
                                UtcJdbcTime.getInstant(rs, 6),
                                rs.getDouble(7),
                                rs.getDouble(8),
                                alt,
                                rs.getString(10)));
                    }
                }
            } finally {
                if (streamArray != null)
                    streamArray.free();
                connection.setReadOnly(oldReadOnly);
            }
            return out;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read latest spatial positions", e);
        }
    }
}
