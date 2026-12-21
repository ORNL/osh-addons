package org.sensorhub.impl.datastore.postgis.archive;

import com.google.common.collect.BoundType;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader.ArchivedRow;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader.ClusterStep;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Stateless window-cluster grouping, sweep-line slicing, step planning, batching,
 * projected-column classification, operation-tier classification, and row comparators
 * for {@link ParquetArchiveReader}.
 */
final class ParquetClusterPlanner {
    static final int MAX_CLUSTER_STEP_FILES = 16;
    static final int MAX_RESULT_TIME_METADATA_BATCH = 64;
    static final int MAX_CQL_PAYLOAD_BATCH = 16;
    static final int MAX_CQL_AGGREGATE_BATCH = 16;
    static final int WIDE_RAW_TELEMETRY_GENERATION_THRESHOLD = 96;
    static final int BOUNDARY_CQL_COUNT_INTERACTIVE_THRESHOLD = 4;
    static final int BOUNDARY_CQL_ID_COUNT_INTERACTIVE_MAX_IDS = 64;

    private ParquetClusterPlanner() {
    }

    static JsonCqlEvaluator.ProjectedColumnMode resolveProjectedColumnMode(
            Collection<ArchiveGeneration> generations) {
        if (generations == null || generations.isEmpty())
            return JsonCqlEvaluator.ProjectedColumnMode.NONE;
        boolean anyProjected = false;
        boolean allProjected = true;
        for (ArchiveGeneration gen : generations) {
            if (TieredArchiveConfig.isProjectedEventProfile(gen.profile())) {
                anyProjected = true;
            } else {
                allProjected = false;
            }
        }
        if (allProjected && anyProjected)
            return JsonCqlEvaluator.ProjectedColumnMode.PURE_V2_EVENTS;
        if (anyProjected)
            return JsonCqlEvaluator.ProjectedColumnMode.MIXED_UNION_BY_NAME;
        return JsonCqlEvaluator.ProjectedColumnMode.NONE;
    }

    private static boolean sliceOverlapsTemporalFilter(
            Instant sliceStart, Instant sliceEnd, TemporalFilter filter) {
        if (filter == null || filter.isLatestTime())
            return true;
        Instant min = filter.getMin();
        if (min != null && !Instant.MIN.equals(min)) {
            if (!sliceEnd.isAfter(min))
                return false;
        }
        Instant max = filter.getMax();
        if (max != null && !Instant.MAX.equals(max)) {
            boolean upperClosed = filter.getRange().upperBoundType() == BoundType.CLOSED;
            if (upperClosed ? sliceStart.isAfter(max) : !sliceStart.isBefore(max))
                return false;
        }
        return true;
    }

    static List<ClusterStep> sliceWideCluster(
            List<ArchiveGeneration> cluster,
            ObsFilter filter,
            boolean descending,
            long callerHintLimit) {
        TreeSet<Instant> cutSet = new TreeSet<>();
        List<ArchiveGeneration> validGens = new ArrayList<>(cluster.size());
        for (ArchiveGeneration gen : cluster) {
            if (gen.start() != null)
                cutSet.add(gen.start());
            if (gen.end() != null)
                cutSet.add(gen.end());
            if (gen.start() != null && gen.end() != null && gen.start().isBefore(gen.end()))
                validGens.add(gen);
        }
        if (cutSet.size() < 2 || validGens.isEmpty()) {
            return List.of(new ClusterStep(cluster, null, null, false));
        }

        int validCount = validGens.size();
        ArchiveGeneration[] byStart = validGens.toArray(new ArchiveGeneration[0]);
        Arrays.sort(byStart, Comparator.comparing(ArchiveGeneration::start));
        ArchiveGeneration[] byEnd = validGens.toArray(new ArchiveGeneration[0]);
        Arrays.sort(byEnd, Comparator.comparing(ArchiveGeneration::end));

        List<Instant> initialCuts = new ArrayList<>(cutSet);
        boolean sqlBoundedTopN = callerHintLimit > 0L && callerHintLimit <= 1_024L &&
                (filter.getCQLFilter() == null ||
                 JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                         filter.getCQLFilter(), "result_json", resolveProjectedColumnMode(cluster)).isPresent());
        // Subdivide a wide homogeneous overlapping span into daily steps only
        // when DuckDB cannot execute a bounded SQL Top-N heap (e.g. unbounded
        // scans or Java-only CQL filters). For bounded SQL LIMIT queries over
        // identical-window generations, artificial daily slicing cannot reduce
        // file count and would multiply empty-day DuckDB opens by up to 31x.
        if (!sqlBoundedTopN) {
            int si = 0;
            int ei = 0;
            int activeCount = 0;
            for (int i = 0; i < initialCuts.size() - 1; i++) {
                Instant a = initialCuts.get(i);
                Instant b = initialCuts.get(i + 1);
                while (si < validCount && !byStart[si].start().isAfter(a)) {
                    activeCount++;
                    si++;
                }
                while (ei < validCount && !byEnd[ei].end().isAfter(a)) {
                    activeCount--;
                    ei++;
                }
                if (Duration.between(a, b).toHours() >= 2 &&
                        activeCount > MAX_CLUSTER_STEP_FILES) {
                    Instant day = a.truncatedTo(ChronoUnit.DAYS)
                            .plus(1, ChronoUnit.DAYS);
                    while (day.isBefore(b)) {
                        cutSet.add(day);
                        day = day.plus(1, ChronoUnit.DAYS);
                    }
                }
            }
        }

        List<Instant> cuts = new ArrayList<>(cutSet);
        record ElementarySlice(Instant start, Instant end, List<ArchiveGeneration> generations) {}
        List<ElementarySlice> elementary = new ArrayList<>(cuts.size() - 1);
        LinkedHashSet<ArchiveGeneration> active = new LinkedHashSet<>();
        int si = 0;
        int ei = 0;
        for (int i = 0; i < cuts.size() - 1; i++) {
            Instant s = cuts.get(i);
            Instant e = cuts.get(i + 1);
            while (si < validCount && !byStart[si].start().isAfter(s)) {
                active.add(byStart[si++]);
            }
            while (ei < validCount && !byEnd[ei].end().isAfter(s)) {
                active.remove(byEnd[ei++]);
            }
            if (s.isBefore(e) && !active.isEmpty() && sliceOverlapsTemporalFilter(s, e, filter.getPhenomenonTime())) {
                elementary.add(new ElementarySlice(s, e, List.copyOf(active)));
            }
        }
        if (elementary.isEmpty())
            return List.of();
        if (elementary.size() == 1 &&
                elementary.get(0).generations().size() == cluster.size() &&
                !elementary.get(0).start().isAfter(cuts.get(0)) &&
                !elementary.get(0).end().isBefore(cuts.get(cuts.size() - 1))) {
            return List.of(new ClusterStep(cluster, null, null, false));
        }
        if (descending)
            Collections.reverse(elementary);

        int leadUnmerged = callerHintLimit <= 64 ? 2 : 0;
        List<ClusterStep> steps = new ArrayList<>();
        Instant accStart = null;
        Instant accEnd = null;
        LinkedHashSet<ArchiveGeneration> accGens = null;
        boolean allowNullPhenomenonOnFirst = filter.getPhenomenonTime() == null;

        for (ElementarySlice slice : elementary) {
            List<ArchiveGeneration> intervalGens = slice.generations();
            if (accGens == null) {
                accStart = slice.start();
                accEnd = slice.end();
                accGens = new LinkedHashSet<>(intervalGens);
                continue;
            }
            boolean contiguous = descending
                    ? slice.end().equals(accStart)
                    : slice.start().equals(accEnd);
            if (contiguous && steps.size() >= leadUnmerged
                    && accGens.size() <= MAX_CLUSTER_STEP_FILES
                    && intervalGens.size() <= MAX_CLUSTER_STEP_FILES) {
                int extra = 0;
                for (ArchiveGeneration gen : intervalGens) {
                    if (!accGens.contains(gen))
                        extra++;
                }
                if (accGens.size() + extra <= MAX_CLUSTER_STEP_FILES) {
                    accStart = descending ? slice.start() : accStart;
                    accEnd = descending ? accEnd : slice.end();
                    accGens.addAll(intervalGens);
                    continue;
                }
            }
            boolean includeNull = allowNullPhenomenonOnFirst && steps.isEmpty();
            steps.add(new ClusterStep(List.copyOf(accGens), accStart, accEnd, includeNull));
            accStart = slice.start();
            accEnd = slice.end();
            accGens = new LinkedHashSet<>(intervalGens);
        }
        if (accGens != null) {
            boolean includeNull = allowNullPhenomenonOnFirst && steps.isEmpty();
            steps.add(new ClusterStep(List.copyOf(accGens), accStart, accEnd, includeNull));
        }
        return steps;
    }

    static ClusterStep intersectStepWithOuterSlice(
            ClusterStep step,
            Instant outerStartInclusive,
            Instant outerEndExclusive,
            boolean allowOuterIncludeNull) {
        if (outerStartInclusive == null && outerEndExclusive == null)
            return step;
        Instant start = step.sliceStartInclusive();
        if (outerStartInclusive != null && (start == null || outerStartInclusive.isAfter(start)))
            start = outerStartInclusive;
        Instant end = step.sliceEndExclusive();
        if (outerEndExclusive != null && (end == null || outerEndExclusive.isBefore(end)))
            end = outerEndExclusive;
        if (start != null && end != null && !start.isBefore(end))
            return null;
        boolean includeNull = allowOuterIncludeNull && step.includeNullPhenomenon();
        return new ClusterStep(step.generations(), start, end, includeNull);
    }

    static List<ClusterStep> planWindowClusterSteps(
            List<ArchiveGeneration> generations,
            ObsFilter filter,
            Set<Long> allowedDataStreams,
            long cursorLimit,
            long callerHintLimit,
            Instant outerSliceStartInclusive,
            Instant outerSliceEndExclusive,
            boolean outerIncludeNullPhenomenon) {
        List<List<ArchiveGeneration>> clusters = windowClusters(generations);
        boolean descending = filter.getPhenomenonTime() != null && filter.getPhenomenonTime().descendingOrder();
        if (descending)
            Collections.reverse(clusters);

        boolean hasWideCluster = false;
        for (List<ArchiveGeneration> c : clusters) {
            if (c.size() > MAX_CLUSTER_STEP_FILES) {
                hasWideCluster = true;
                break;
            }
        }

        List<ClusterStep> steps = new ArrayList<>();
        if (hasWideCluster) {
            boolean firstStep = true;
            for (List<ArchiveGeneration> cluster : clusters) {
                List<ClusterStep> clusterSteps = cluster.size() > MAX_CLUSTER_STEP_FILES
                        ? sliceWideCluster(cluster, filter, descending, callerHintLimit)
                        : List.of(new ClusterStep(cluster, null, null, firstStep && outerIncludeNullPhenomenon));
                for (ClusterStep rawStep : clusterSteps) {
                    ClusterStep intersected = intersectStepWithOuterSlice(
                            rawStep, outerSliceStartInclusive, outerSliceEndExclusive,
                            firstStep && outerIncludeNullPhenomenon);
                    if (intersected != null) {
                        steps.add(intersected);
                        firstStep = false;
                    }
                }
            }
        } else {
            boolean explicitIdLookup = filter.getInternalIDs() != null && !filter.getInternalIDs().isEmpty();
            boolean selectiveColdScan = explicitIdLookup || (filter.getCQLFilter() != null &&
                    JsonCqlEvaluator.hasSelectiveDuckDbPrefilter(filter.getCQLFilter()));
            if (selectiveColdScan && clusters.size() > 1) {
                int leadSingleClusters = callerHintLimit <= 64 ? 2 : 0;
                clusters = batchOrderedClustersWithLeadProbe(clusters, leadSingleClusters, MAX_CQL_PAYLOAD_BATCH);
            } else if (clusters.size() > 4 &&
                    (filter.getCQLFilter() != null ||
                     filter.getPhenomenonLocation() != null ||
                     (cursorLimit >= 2 && cursorLimit <= 64) ||
                     (cursorLimit == Long.MAX_VALUE && allowedDataStreams != null && allowedDataStreams.size() <= 256))) {
                int leadSingleClusters = (filter.getCQLFilter() != null || filter.getPhenomenonLocation() != null)
                        && callerHintLimit <= 64 ? 2 : 0;
                clusters = batchOrderedClustersWithLeadProbe(clusters, leadSingleClusters, MAX_CLUSTER_STEP_FILES);
            }
            for (int i = 0; i < clusters.size(); i++) {
                steps.add(new ClusterStep(
                        clusters.get(i),
                        outerSliceStartInclusive,
                        outerSliceEndExclusive,
                        i == 0 && outerIncludeNullPhenomenon));
            }
        }
        return steps;
    }

    static List<List<ArchiveGeneration>> windowClusters(List<ArchiveGeneration> generations) {
        List<ArchiveGeneration> ordered = generations.stream()
                .sorted(Comparator.comparing(ArchiveGeneration::start)
                        .thenComparing(ArchiveGeneration::end)
                        .thenComparing(ArchiveGeneration::id))
                .toList();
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

    static List<List<ArchiveGeneration>> batchWindowClusters(
            List<ArchiveGeneration> generations, int targetBatchSize) {
        return batchOrderedClusters(windowClusters(generations), targetBatchSize);
    }

    static List<List<ArchiveGeneration>> batchOrderedClustersWithLeadProbe(
            List<List<ArchiveGeneration>> orderedClusters, int leadSingleClusters, int targetBatchSize) {
        if (leadSingleClusters <= 0)
            return batchOrderedClusters(orderedClusters, targetBatchSize);
        if (orderedClusters.size() <= leadSingleClusters)
            return orderedClusters;
        List<List<ArchiveGeneration>> batches = new ArrayList<>();
        for (int i = 0; i < leadSingleClusters; i++)
            batches.add(orderedClusters.get(i));
        batches.addAll(batchOrderedClusters(
                orderedClusters.subList(leadSingleClusters, orderedClusters.size()), targetBatchSize));
        return batches;
    }

    static List<List<ArchiveGeneration>> batchOrderedClusters(
            List<List<ArchiveGeneration>> orderedClusters, int targetBatchSize) {
        List<List<ArchiveGeneration>> batches = new ArrayList<>();
        List<ArchiveGeneration> current = new ArrayList<>();
        for (List<ArchiveGeneration> cluster : orderedClusters) {
            if (!current.isEmpty() && current.size() + cluster.size() > targetBatchSize) {
                batches.add(current);
                current = new ArrayList<>();
            }
            current.addAll(cluster);
        }
        if (!current.isEmpty())
            batches.add(current);
        return batches;
    }

    static List<List<ArchiveGeneration>> partitionAndBatchForCountCql(
            List<ArchiveGeneration> generations, ObsFilter filter) {
        List<ArchiveGeneration> projectedEventGens = new ArrayList<>();
        List<ArchiveGeneration> otherGens = new ArrayList<>();
        for (ArchiveGeneration gen : generations) {
            if (TieredArchiveConfig.isProjectedEventProfile(gen.profile()))
                projectedEventGens.add(gen);
            else
                otherGens.add(gen);
        }
        List<List<ArchiveGeneration>> batches = new ArrayList<>();
        if (!projectedEventGens.isEmpty()) {
            boolean exactV2 = filter.getCQLFilter() != null &&
                    JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                            filter.getCQLFilter(), "result_json",
                            JsonCqlEvaluator.ProjectedColumnMode.PURE_V2_EVENTS).isPresent();
            int v2BatchSize = exactV2 ? MAX_CQL_AGGREGATE_BATCH : MAX_CQL_PAYLOAD_BATCH;
            batches.addAll(batchWindowClusters(projectedEventGens, v2BatchSize));
        }
        if (!otherGens.isEmpty()) {
            boolean exactV1 = filter.getCQLFilter() != null &&
                    JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                            filter.getCQLFilter(), "result_json",
                            JsonCqlEvaluator.ProjectedColumnMode.NONE).isPresent();
            int v1BatchSize = exactV1 ? MAX_CQL_AGGREGATE_BATCH : MAX_CQL_PAYLOAD_BATCH;
            batches.addAll(batchWindowClusters(otherGens, v1BatchSize));
        }
        return batches;
    }

    static String cqlCountOperationName(int uncachedGenerationCount) {
        return uncachedGenerationCount <= BOUNDARY_CQL_COUNT_INTERACTIVE_THRESHOLD
                ? "cold-count"
                : "cold-cql-count";
    }

    static String cqlIdCountOperationName(int generationCount, int targetIdCount) {
        return generationCount <= BOUNDARY_CQL_COUNT_INTERACTIVE_THRESHOLD
                && targetIdCount <= BOUNDARY_CQL_ID_COUNT_INTERACTIVE_MAX_IDS
                ? "cold-count"
                : "cold-cql-id-count";
    }

    static String queryOperationName(ObsFilter filter) {
        return filter != null
                && filter.getInternalIDs() != null
                && !filter.getInternalIDs().isEmpty()
                && filter.getCQLFilter() == null
                ? "point-query"
                : "cold-query";
    }

    static String queryOperationName(ObsFilter filter, Collection<ArchiveGeneration> generations) {
        String base = queryOperationName(filter);
        if (!"cold-query".equals(base)
                || generations == null
                || generations.size() <= WIDE_RAW_TELEMETRY_GENERATION_THRESHOLD) {
            return base;
        }
        int rawTelemetryCount = 0;
        for (ArchiveGeneration gen : generations) {
            if (gen != null && TieredArchiveConfig.PROFILE_RAW_TELEMETRY.equals(gen.profile())) {
                rawTelemetryCount++;
                if (rawTelemetryCount > WIDE_RAW_TELEMETRY_GENERATION_THRESHOLD) {
                    return "cold-telemetry-wide-query";
                }
            }
        }
        return base;
    }

    static String resolveOperationName(
            ObsFilter filter, Collection<ArchiveGeneration> generations, String operationNameOverride) {
        String base = queryOperationName(filter, generations);
        if (operationNameOverride != null && "cold-query".equals(base)) {
            return operationNameOverride;
        }
        return base;
    }

    static boolean later(ArchivedRow candidate, ArchivedRow previous, boolean resultTime) {
        Instant candidateTime = resultTime ? candidate.observation().resultTime() : candidate.observation().phenomenonTime();
        Instant previousTime = resultTime ? previous.observation().resultTime() : previous.observation().phenomenonTime();
        if (candidateTime == null)
            return false;
        if (previousTime == null)
            return true;
        int compared = candidateTime.compareTo(previousTime);
        return compared > 0 || (compared == 0 && candidate.observation().id() > previous.observation().id());
    }

    static Comparator<ArchivedRow> rowComparator(ObsFilter filter) {
        boolean descending = filter.getPhenomenonTime() != null && filter.getPhenomenonTime().descendingOrder();
        Comparator<Instant> timeOrder = descending ? Comparator.nullsFirst(Comparator.reverseOrder()) :
                Comparator.nullsFirst(Comparator.naturalOrder());
        Comparator<ArchivedRow> comparator = Comparator.comparing(
                row -> row.observation().phenomenonTime(), timeOrder);
        return comparator.thenComparingLong(row -> row.observation().id());
    }
}
