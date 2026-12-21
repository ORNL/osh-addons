package org.sensorhub.impl.datastore.postgis.archive;

import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader.DirectReadFaultInjector;
import org.sensorhub.impl.datastore.postgis.archive.ParquetLocalStageCache.Local9pParquetCache;
import org.sensorhub.impl.datastore.postgis.connection.ConnectionManager;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Parallel symlink-confined Parquet object authorization, SHA-256 verification
 * caching, and proactive/fallback local staging orchestration for
 * {@link ParquetArchiveReader}.
 */
final class ParquetObjectAuthorizer {
    private static final long VERIFICATION_TTL_NANOS = Duration.ofMinutes(30).toNanos();
    private static final int VERIFICATION_LOCK_STRIPES = 64;
    private static final int AUTHORIZE_PARALLELISM = 8;
    private static final AtomicInteger AUTHORIZE_THREAD_COUNTER = new AtomicInteger();
    private static final ExecutorService AUTHORIZE_EXECUTOR = Executors.newFixedThreadPool(
            AUTHORIZE_PARALLELISM, runnable -> {
                Thread thread = new Thread(
                        runnable, "oscar-archive-authorize-" + AUTHORIZE_THREAD_COUNTER.incrementAndGet());
                thread.setDaemon(true);
                return thread;
            });

    record AuthorizedObjects(
            Map<String, ArchiveGeneration> byFilename,
            Map<UUID, VerificationStamp> stampsByGenId) {
        AuthorizedObjects(Map<String, ArchiveGeneration> byFilename) {
            this(byFilename, Map.of());
        }
    }

    record VerificationStamp(String expectedSha256, long size,
                             FileTime lastModified,
                             Object fileKey, long verifiedAtNanos) {
        static VerificationStamp from(String expectedSha256, BasicFileAttributes attributes,
                                      long verifiedAtNanos) {
            return new VerificationStamp(expectedSha256, attributes.size(),
                    attributes.lastModifiedTime(), attributes.fileKey(), verifiedAtNanos);
        }

        boolean matches(String expected, BasicFileAttributes attributes, long now) {
            long age = now - verifiedAtNanos;
            return expectedSha256.equals(expected) && size == attributes.size() &&
                    lastModified.equals(attributes.lastModifiedTime()) &&
                    Objects.equals(fileKey, attributes.fileKey()) && age >= 0 &&
                    age <= VERIFICATION_TTL_NANOS;
        }
    }

    private record ResolvedSourceObject(Path path, BasicFileAttributes attributes) {}

    private static final class StagingIoException extends RuntimeException {
        StagingIoException(Exception cause) {
            super(cause);
        }
    }

    @FunctionalInterface
    private interface SliceTask {
        void runSlice(int startInclusive, int endExclusive);
    }

    private final Path root;
    private final TieredArchiveConfig config;
    private final Map<Path, VerificationStamp> verifiedObjects;
    private final Object[] verificationLocks = createVerificationLocks();
    private final AtomicLong authorizeColdStatCount = new AtomicLong();
    private volatile DirectReadFaultInjector directReadFaultInjector;
    private volatile Boolean archiveMountIs9p;
    private volatile Boolean forceProactiveLocalStagingForTesting;
    private volatile Local9pParquetCache localStageCacheForTesting;
    private volatile Optional<Local9pParquetCache> resolvedSharedLocal9pCache;

    ParquetObjectAuthorizer(Path root, TieredArchiveConfig config, Map<Path, VerificationStamp> verifiedObjects) {
        this.root = root;
        this.config = config;
        this.verifiedObjects = verifiedObjects;
    }

    private static Object[] createVerificationLocks() {
        Object[] locks = new Object[VERIFICATION_LOCK_STRIPES];
        for (int i = 0; i < locks.length; i++)
            locks[i] = new Object();
        return locks;
    }

    AuthorizedObjects authorize(List<ArchiveGeneration> generations) {
        int n = generations.size();
        if (n == 0)
            return new AuthorizedObjects(Map.of());

        Local9pParquetCache localCache = activeLocalStageCache();
        if (n == 1) {
            ArchiveGeneration generation = generations.get(0);
            Path normalizedRelative = validateNormalizedRelativePath(generation.objectPath());
            if (localCache != null && generation.parityVerified() && generation.sha256() != null) {
                Long cachedSize = localCache.verifyOrRecallCachedSize(generation.sha256());
                if (cachedSize != null) {
                    Path logicalCandidate = root.resolve(normalizedRelative).normalize();
                    VerificationStamp stamp = new VerificationStamp(
                            generation.sha256(),
                            cachedSize,
                            FileTime.fromMillis(0L),
                            null,
                            System.nanoTime());
                    verifiedObjects.put(logicalCandidate, stamp);
                    return new AuthorizedObjects(
                            Map.of(canonicalFilename(logicalCandidate), generation),
                            Map.of(generation.id(), stamp));
                }
            }
            Path realRoot = resolveRealRoot();
            verifyRelativeDirectories(realRoot, normalizedRelative);
            Path object = verifyLeafObject(realRoot, normalizedRelative, generation.sha256());
            VerificationStamp stamp = verifiedObjects.get(object);
            return new AuthorizedObjects(
                    Map.of(canonicalFilename(object), generation),
                    stamp != null ? Map.of(generation.id(), stamp) : Map.of());
        }

        Path[] normalizedRelatives = new Path[n];
        String[] filenames = new String[n];
        VerificationStamp[] stamps = new VerificationStamp[n];
        List<Integer> coldVerifyIndices = new ArrayList<>();
        Set<Path> uniqueRelativeDirs = new LinkedHashSet<>();

        for (int i = 0; i < n; i++) {
            ArchiveGeneration generation = generations.get(i);
            Path normalizedRelative = validateNormalizedRelativePath(generation.objectPath());
            normalizedRelatives[i] = normalizedRelative;
            if (localCache != null && generation.parityVerified() && generation.sha256() != null) {
                Long cachedSize = localCache.verifyOrRecallCachedSize(generation.sha256());
                if (cachedSize != null) {
                    Path logicalCandidate = root.resolve(normalizedRelative).normalize();
                    VerificationStamp stamp = new VerificationStamp(
                            generation.sha256(),
                            cachedSize,
                            FileTime.fromMillis(0L),
                            null,
                            System.nanoTime());
                    verifiedObjects.put(logicalCandidate, stamp);
                    filenames[i] = canonicalFilename(logicalCandidate);
                    stamps[i] = stamp;
                    continue;
                }
            }
            coldVerifyIndices.add(i);
            Path parent = normalizedRelative.getParent();
            if (parent != null) {
                Path prefix = null;
                for (Path component : parent) {
                    prefix = prefix == null ? component : prefix.resolve(component);
                    uniqueRelativeDirs.add(prefix);
                }
            }
        }

        if (!coldVerifyIndices.isEmpty()) {
            Path realRoot = resolveRealRoot();
            Runnable cancellationCheck = ConnectionManager.captureCancellableOperationCheck();
            if (!uniqueRelativeDirs.isEmpty()) {
                List<Path> dirList = new ArrayList<>(uniqueRelativeDirs);
                runParallelSlices(dirList.size(), (start, end) -> {
                    for (int i = start; i < end; i++) {
                        cancellationCheck.run();
                        Path relDir = dirList.get(i);
                        if (Files.isSymbolicLink(realRoot.resolve(relDir)))
                            throw new IllegalStateException(
                                    "Archive object path contains a symbolic link: " + root.resolve(relDir));
                    }
                });
            }

            runParallelSlices(coldVerifyIndices.size(), (start, end) -> {
                for (int m = start; m < end; m++) {
                    cancellationCheck.run();
                    int idx = coldVerifyIndices.get(m);
                    Path object = verifyLeafObject(
                            realRoot, normalizedRelatives[idx], generations.get(idx).sha256());
                    filenames[idx] = canonicalFilename(object);
                    stamps[idx] = verifiedObjects.get(object);
                }
            });
        }

        Map<String, ArchiveGeneration> objects = new LinkedHashMap<>(n * 2);
        Map<UUID, VerificationStamp> stampsByGenId = new HashMap<>(n * 2);
        for (int i = 0; i < n; i++) {
            ArchiveGeneration generation = generations.get(i);
            String filename = filenames[i];
            ArchiveGeneration previous = objects.putIfAbsent(filename, generation);
            if (previous != null && !previous.id().equals(generation.id()))
                throw new IllegalStateException("Multiple archive generations reference the same object: " + filename);
            if (stamps[i] != null)
                stampsByGenId.put(generation.id(), stamps[i]);
        }
        return new AuthorizedObjects(objects, stampsByGenId);
    }

    void verifyGenerationObjectUnpinned(ArchiveGeneration generation) {
        Path realRoot = resolveRealRoot();
        Path normalizedRelative = validateNormalizedRelativePath(generation.objectPath());
        verifyRelativeDirectories(realRoot, normalizedRelative);
        verifyLeafObject(realRoot, normalizedRelative, generation.sha256(), false);
    }

    void invalidateObjects(Collection<Path> relativeObjectPaths, Collection<String> sha256s) {
        if (relativeObjectPaths != null && !relativeObjectPaths.isEmpty()) {
            Path realRoot = null;
            try {
                realRoot = resolveRealRoot();
            } catch (Exception ignored) {
            }
            for (Path rel : relativeObjectPaths) {
                if (rel == null)
                    continue;
                verifiedObjects.remove(root.resolve(rel.normalize()).normalize());
                if (realRoot != null)
                    verifiedObjects.remove(realRoot.resolve(rel.normalize()).normalize());
            }
        }
        if (sha256s != null && !sha256s.isEmpty()) {
            Local9pParquetCache testCache = localStageCacheForTesting;
            if (testCache != null)
                testCache.evictCachedObjects(sha256s);
            Optional<Local9pParquetCache> shared = resolvedSharedLocal9pCache;
            if (shared != null && shared.isPresent())
                shared.get().evictCachedObjects(sha256s);
        }
    }

    boolean allHaveFreshInMemoryStamps(List<ArchiveGeneration> generations) {
        if (generations == null || generations.isEmpty())
            return true;
        Path realRoot;
        try {
            realRoot = resolveRealRoot();
        } catch (Exception ignored) {
            return false;
        }
        long now = System.nanoTime();
        for (ArchiveGeneration generation : generations) {
            Path rel = generation.objectPath();
            if (rel == null)
                return false;
            Path candidate = realRoot.resolve(rel.normalize()).normalize();
            VerificationStamp stamp = verifiedObjects.get(candidate);
            if (stamp == null || !stamp.expectedSha256().equals(generation.sha256()))
                return false;
            long age = now - stamp.verifiedAtNanos();
            if (age < 0 || age > VERIFICATION_TTL_NANOS)
                return false;
        }
        return true;
    }

    Local9pParquetCache activeLocalStageCache() {
        if (directReadFaultInjector != null)
            return null;
        Local9pParquetCache testCache = localStageCacheForTesting;
        if (testCache != null)
            return testCache;
        if (forceProactiveLocalStagingForTesting != null)
            return null;
        return isArchiveOn9pMount() ? resolveSharedLocal9pCache() : null;
    }

    private Local9pParquetCache resolveSharedLocal9pCache() {
        Optional<Local9pParquetCache> existing = resolvedSharedLocal9pCache;
        if (existing != null)
            return existing.orElse(null);
        synchronized (this) {
            existing = resolvedSharedLocal9pCache;
            if (existing != null)
                return existing.orElse(null);
            Local9pParquetCache found = ParquetLocalStageCache.resolveSharedLocal9pCache(root, config);
            resolvedSharedLocal9pCache = Optional.ofNullable(found);
            return found;
        }
    }

    boolean shouldProactivelyStage(AuthorizedObjects objects, Path operationDirectory) {
        if (objects.byFilename().isEmpty() || directReadFaultInjector != null)
            return false;
        if (localStageCacheForTesting != null)
            return true;
        Boolean forced = forceProactiveLocalStagingForTesting;
        if (forced != null)
            return forced;
        return isArchiveOn9pMount() &&
                (activeLocalStageCache() != null ||
                        (operationDirectory != null && !ParquetLocalStageCache.isPathOn9pMount(operationDirectory)));
    }

    /**
     * Returns {@code true} when proactive local staging is enabled and targets
     * the persistent {@link Local9pParquetCache}, which manages its own pin
     * directories and therefore does not require holding one of DuckDB's 2
     * process-wide execution permits during slow 9p copies and SHA-256 hashing.
     */
    boolean shouldProactivelyStageIntoLocalCache(AuthorizedObjects objects) {
        if (objects == null || objects.byFilename().isEmpty() || directReadFaultInjector != null)
            return false;
        if (activeLocalStageCache() == null)
            return false;
        if (localStageCacheForTesting != null)
            return true;
        Boolean forced = forceProactiveLocalStagingForTesting;
        if (forced != null)
            return forced;
        return isArchiveOn9pMount();
    }

    boolean allCachedInLocalCache(AuthorizedObjects objects) {
        Local9pParquetCache cache = activeLocalStageCache();
        if (cache == null || objects == null || objects.byFilename().isEmpty() || objects.stampsByGenId().isEmpty())
            return false;
        return cache.hasAllCached(objects.byFilename().values(), id -> {
            VerificationStamp stamp = objects.stampsByGenId().get(id);
            return stamp == null ? null : stamp.size();
        });
    }

    private boolean isArchiveOn9pMount() {
        Boolean cached = archiveMountIs9p;
        if (cached != null)
            return cached;
        boolean detected = ParquetLocalStageCache.isPathOn9pMount(resolveRealRoot());
        archiveMountIs9p = detected;
        return detected;
    }

    /**
     * Copies already-authorized Parquet objects in parallel into the bounded
     * DuckDB session's private local temporary directory or persistent local 9p
     * cache using 16 KiB stream reads and re-verifies each object's SHA-256
     * digest during staging.
     */
    AuthorizedObjects stageAuthorizedObjectsLocally(AuthorizedObjects objects, Path operationDirectory)
            throws Exception {
        int n = objects.byFilename().size();
        if (n == 0)
            return new AuthorizedObjects(Map.of());
        Local9pParquetCache localCache = activeLocalStageCache();
        Path stageDir;
        if (localCache != null) {
            stageDir = localCache.createPinDirectory();
        } else {
            Path normalizedOperationDir = operationDirectory.toAbsolutePath().normalize();
            stageDir = normalizedOperationDir.resolve("staged-" + UUID.randomUUID()).normalize();
            if (!stageDir.getParent().equals(normalizedOperationDir))
                throw new IllegalStateException("Unsafe local Parquet stage directory: " + stageDir);
            Files.createDirectory(stageDir);
        }

        boolean completed = false;
        try {
            List<ArchiveGeneration> generationList = new ArrayList<>(objects.byFilename().values());
            Runnable cancellationCheck = ConnectionManager.captureCancellableOperationCheck();
            cancellationCheck.run();

            String[] stagedFilenames = new String[n];
            List<Integer> missIndices = new ArrayList<>();
            if (localCache != null && !objects.stampsByGenId().isEmpty()) {
                for (int i = 0; i < n; i++) {
                    cancellationCheck.run();
                    ArchiveGeneration generation = generationList.get(i);
                    VerificationStamp stamp = objects.stampsByGenId().get(generation.id());
                    Path target = ParquetLocalStageCache.stageTargetPath(stageDir, i, generation);
                    if (stamp != null && localCache.tryPinCached(generation.sha256(), stamp.size(), target)) {
                        stagedFilenames[i] = canonicalFilename(target);
                    } else {
                        missIndices.add(i);
                    }
                }
                if (missIndices.isEmpty()) {
                    Map<String, ArchiveGeneration> fastStaged = new LinkedHashMap<>(n * 2);
                    for (int i = 0; i < n; i++) {
                        fastStaged.put(stagedFilenames[i], generationList.get(i));
                    }
                    completed = true;
                    return new AuthorizedObjects(fastStaged, objects.stampsByGenId());
                }
            } else {
                for (int i = 0; i < n; i++) {
                    missIndices.add(i);
                }
            }

            Path realRoot = resolveRealRoot();
            if (missIndices.size() == 1) {
                int idx = missIndices.get(0);
                ArchiveGeneration generation = generationList.get(idx);
                Path normalizedRelative = validateNormalizedRelativePath(generation.objectPath());
                verifyRelativeDirectories(realRoot, normalizedRelative);
                ResolvedSourceObject source = resolveLeafObjectForStaging(realRoot, normalizedRelative);
                Path target = ParquetLocalStageCache.stageTargetPath(stageDir, idx, generation);
                stageSingleObject(source, target, generation.sha256(), localCache, cancellationCheck);
                stagedFilenames[idx] = canonicalFilename(target);
            } else {
                int missCount = missIndices.size();
                Path[] normalizedRelatives = new Path[missCount];
                Set<Path> uniqueRelativeDirs = new LinkedHashSet<>();
                for (int m = 0; m < missCount; m++) {
                    int idx = missIndices.get(m);
                    Path normalizedRelative = validateNormalizedRelativePath(generationList.get(idx).objectPath());
                    normalizedRelatives[m] = normalizedRelative;
                    Path parent = normalizedRelative.getParent();
                    if (parent != null) {
                        Path prefix = null;
                        for (Path component : parent) {
                            prefix = prefix == null ? component : prefix.resolve(component);
                            uniqueRelativeDirs.add(prefix);
                        }
                    }
                }

                if (!uniqueRelativeDirs.isEmpty()) {
                    List<Path> dirList = new ArrayList<>(uniqueRelativeDirs);
                    runParallelSlices(dirList.size(), (start, end) -> {
                        for (int i = start; i < end; i++) {
                            cancellationCheck.run();
                            Path relDir = dirList.get(i);
                            if (Files.isSymbolicLink(realRoot.resolve(relDir)))
                                throw new IllegalStateException(
                                        "Archive object path contains a symbolic link: " + root.resolve(relDir));
                        }
                    });
                }

                runParallelSlices(missCount, (start, end) -> {
                    for (int m = start; m < end; m++) {
                        cancellationCheck.run();
                        int idx = missIndices.get(m);
                        ArchiveGeneration generation = generationList.get(idx);
                        ResolvedSourceObject source = resolveLeafObjectForStaging(realRoot, normalizedRelatives[m]);
                        Path target = ParquetLocalStageCache.stageTargetPath(stageDir, idx, generation);
                        try {
                            stageSingleObject(source, target, generation.sha256(), localCache, cancellationCheck);
                        } catch (RuntimeException | Error unchecked) {
                            throw unchecked;
                        } catch (Exception checked) {
                            throw new StagingIoException(checked);
                        }
                        stagedFilenames[idx] = canonicalFilename(target);
                    }
                });
            }

            Map<String, ArchiveGeneration> staged = new LinkedHashMap<>(n * 2);
            for (int i = 0; i < n; i++) {
                staged.put(stagedFilenames[i], generationList.get(i));
            }
            completed = true;
            return new AuthorizedObjects(staged, objects.stampsByGenId());
        } catch (StagingIoException wrapped) {
            if (wrapped.getCause() instanceof Exception checked)
                throw checked;
            throw wrapped;
        } finally {
            if (!completed)
                ParquetLocalStageCache.cleanupStageDirectoryQuietly(stageDir);
        }
    }

    private void stageSingleObject(
            ResolvedSourceObject source,
            Path target,
            String expectedSha256,
            Local9pParquetCache localCache,
            Runnable cancellationCheck) throws Exception {
        if (localCache == null) {
            ParquetLocalStageCache.copyAndVerifyParquet(source.path(), target, expectedSha256, cancellationCheck);
            return;
        }
        long now = System.nanoTime();
        VerificationStamp verified = verifiedObjects.get(source.path());
        if (verified != null && verified.matches(expectedSha256, source.attributes(), now) &&
                localCache.tryPinCached(expectedSha256, source.attributes().size(), target)) {
            return;
        }
        if (localCache.canCache(expectedSha256, source.attributes().size())) {
            Path tempFile = localCache.newTempFile();
            try {
                String actual = ParquetLocalStageCache.copyToTempAndHash(
                        source.path(), tempFile, localCache, cancellationCheck);
                if (!expectedSha256.equals(actual))
                    throw new IllegalStateException("Archive checksum mismatch while staging object: " + source.path());
                BasicFileAttributes after = readAttributes(source.path());
                if (!sameObject(source.attributes(), after)) {
                    throw new IllegalStateException(
                            "Archive object changed while its checksum was being verified: " + source.path());
                }
                localCache.putVerifiedTempFileAndPin(expectedSha256, after.size(), tempFile, target);
                verifiedObjects.put(source.path(), VerificationStamp.from(expectedSha256, after, System.nanoTime()));
                return;
            } finally {
                Files.deleteIfExists(tempFile);
            }
        }
        ParquetLocalStageCache.copyAndVerifyParquet(source.path(), target, expectedSha256, cancellationCheck);
    }

    static void cleanupStagedBatchObjects(AuthorizedObjects staged) {
        if (staged == null)
            return;
        ParquetLocalStageCache.cleanupStagedBatchFiles(staged.byFilename().keySet());
    }

    static AuthorizedObjects filterAuthorizedObjectsByGenIds(
            AuthorizedObjects objects, Collection<ArchiveGeneration> keep) {
        if (objects.byFilename().size() == keep.size())
            return objects;
        Set<UUID> keepIds = new HashSet<>(keep.size() * 2);
        for (ArchiveGeneration gen : keep)
            keepIds.add(gen.id());
        Map<String, ArchiveGeneration> filtered = new LinkedHashMap<>(keep.size() * 2);
        for (Map.Entry<String, ArchiveGeneration> entry : objects.byFilename().entrySet()) {
            if (keepIds.contains(entry.getValue().id()))
                filtered.put(entry.getKey(), entry.getValue());
        }
        return new AuthorizedObjects(filtered, objects.stampsByGenId());
    }

    static ArchiveGeneration generationForFilename(AuthorizedObjects objects, String returnedFilename) {
        String filename = canonicalFilename(Path.of(returnedFilename));
        ArchiveGeneration generation = objects.byFilename().get(filename);
        if (generation == null)
            throw new IllegalStateException("DuckDB returned an object outside the authorized file list: " + returnedFilename);
        return generation;
    }

    static String canonicalFilename(Path path) {
        return path.toAbsolutePath().normalize().toString();
    }

    void maybeInjectDirectReadFault(AuthorizedObjects objects) throws SQLException {
        DirectReadFaultInjector injector = directReadFaultInjector;
        if (injector != null)
            injector.beforeDirectRead(objects.byFilename().keySet());
    }

    boolean hasDirectReadFaultInjector() {
        return directReadFaultInjector != null;
    }

    long authorizeColdStatCountForTesting() {
        return authorizeColdStatCount.get();
    }

    void resetAuthorizeColdStatCountForTesting() {
        authorizeColdStatCount.set(0L);
    }

    void setDirectReadFaultInjectorForTesting(DirectReadFaultInjector injector) {
        this.directReadFaultInjector = injector;
    }

    void setForceProactiveLocalStagingForTesting(Boolean force) {
        this.forceProactiveLocalStagingForTesting = force;
    }

    void setLocalStageCacheForTesting(Path cacheDir, long maxBytes, boolean resetOnOpen) throws IOException {
        this.localStageCacheForTesting = cacheDir == null
                ? null
                : Local9pParquetCache.open(cacheDir, maxBytes, resetOnOpen);
    }

    long localStageCacheCopyCountForTesting() {
        Local9pParquetCache cache = localStageCacheForTesting;
        return cache == null ? 0L : cache.copyCount.get();
    }

    long localStageCachePinHitCountForTesting() {
        Local9pParquetCache cache = localStageCacheForTesting;
        return cache == null ? 0L : cache.pinHitCount.get();
    }

    long localStageCacheTrackedBytesForTesting() {
        Local9pParquetCache cache = localStageCacheForTesting;
        return cache == null ? 0L : cache.trackedBytes();
    }

    private Path resolveRealRoot() {
        try {
            return root.toRealPath();
        } catch (Exception e) {
            throw new IllegalStateException("Cannot resolve configured archive root " + root, e);
        }
    }

    private Path validateNormalizedRelativePath(Path relative) {
        if (relative.isAbsolute())
            throw new IllegalStateException("Archive catalog contains a non-portable absolute object path");
        Path resolved = root.resolve(relative).normalize();
        if (!resolved.startsWith(root))
            throw new IllegalStateException("Archive object escapes configured root");
        Path normalizedRelative = root.relativize(resolved);
        if (normalizedRelative.toString().isEmpty())
            throw new IllegalStateException("Cataloged archive object is not a regular file: " + resolved);
        return normalizedRelative;
    }

    private void verifyRelativeDirectories(Path realRoot, Path normalizedRelative) {
        Path parent = normalizedRelative.getParent();
        if (parent == null)
            return;
        Path currentReal = realRoot;
        Path currentLogical = root;
        for (Path component : parent) {
            currentReal = currentReal.resolve(component);
            currentLogical = currentLogical.resolve(component);
            if (Files.isSymbolicLink(currentReal))
                throw new IllegalStateException("Archive object path contains a symbolic link: " + currentLogical);
        }
    }

    private Path verifyLeafObject(Path realRoot, Path normalizedRelative, String expectedSha256) {
        return verifyLeafObject(realRoot, normalizedRelative, expectedSha256, true);
    }

    private Path verifyLeafObject(
            Path realRoot,
            Path normalizedRelative,
            String expectedSha256,
            boolean allowAdoptedLocalCache) {
        Path candidate = realRoot.resolve(normalizedRelative).normalize();
        if (!candidate.startsWith(realRoot))
            throw new IllegalStateException("Archive object resolves outside configured root");
        Path logicalPath = root.resolve(normalizedRelative);
        BasicFileAttributes before;
        try {
            authorizeColdStatCount.incrementAndGet();
            before = Files.readAttributes(candidate, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        } catch (Exception e) {
            verifiedObjects.remove(candidate);
            throw new IllegalStateException("Cannot resolve archive object " + logicalPath, e);
        }
        if (before.isSymbolicLink()) {
            verifiedObjects.remove(candidate);
            throw new IllegalStateException("Archive object path contains a symbolic link: " + logicalPath);
        }
        if (!before.isRegularFile()) {
            verifiedObjects.remove(candidate);
            throw new IllegalStateException("Cataloged archive object is not a regular file: " + candidate);
        }
        verifyOnceWithAttributes(candidate, expectedSha256, before, allowAdoptedLocalCache);
        return candidate;
    }

    private ResolvedSourceObject resolveLeafObjectForStaging(Path realRoot, Path normalizedRelative) {
        Path candidate = realRoot.resolve(normalizedRelative).normalize();
        if (!candidate.startsWith(realRoot))
            throw new IllegalStateException("Archive object resolves outside configured root");
        Path logicalPath = root.resolve(normalizedRelative);
        BasicFileAttributes attributes;
        try {
            attributes = Files.readAttributes(candidate, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        } catch (Exception e) {
            throw new IllegalStateException("Cannot resolve archive object " + logicalPath, e);
        }
        if (attributes.isSymbolicLink())
            throw new IllegalStateException("Archive object path contains a symbolic link: " + logicalPath);
        if (!attributes.isRegularFile())
            throw new IllegalStateException("Cataloged archive object is not a regular file: " + candidate);
        return new ResolvedSourceObject(candidate, attributes);
    }

    private void verifyOnceWithAttributes(
            Path object,
            String expectedSha256,
            BasicFileAttributes initialBefore,
            boolean allowAdoptedLocalCache) {
        try {
            long now = System.nanoTime();
            VerificationStamp cached = verifiedObjects.get(object);
            if (cached != null && cached.matches(expectedSha256, initialBefore, now))
                return;
            Object lock = verificationLocks[object.hashCode() & (VERIFICATION_LOCK_STRIPES - 1)];
            synchronized (lock) {
                BasicFileAttributes before = readAttributes(object);
                now = System.nanoTime();
                cached = verifiedObjects.get(object);
                if (cached != null && cached.matches(expectedSha256, before, now))
                    return;
                Local9pParquetCache localCache = activeLocalStageCache();
                if (localCache != null && localCache.canCache(expectedSha256, before.size())) {
                    if (allowAdoptedLocalCache &&
                            localCache.verifyCachedObjectOnLocalDisk(expectedSha256, before.size())) {
                        verifiedObjects.put(object, VerificationStamp.from(expectedSha256, before, now));
                        return;
                    }
                    Runnable cancellationCheck = ConnectionManager.captureCancellableOperationCheck();
                    Path tempFile = localCache.newTempFile();
                    try {
                        String actual = ParquetLocalStageCache.copyToTempAndHash(
                                object, tempFile, localCache, cancellationCheck);
                        if (!expectedSha256.equals(actual))
                            throw new IllegalStateException("Archive checksum mismatch: " + object);
                        BasicFileAttributes after = readAttributes(object);
                        if (!sameObject(before, after))
                            throw new IllegalStateException(
                                    "Archive object changed while its checksum was being verified: " + object);
                        localCache.putVerifiedTempFile(expectedSha256, after.size(), tempFile);
                        verifiedObjects.put(object, VerificationStamp.from(expectedSha256, after, now));
                    } finally {
                        Files.deleteIfExists(tempFile);
                    }
                } else {
                    String actual = ArchiveExporter.sha256(object);
                    if (!expectedSha256.equals(actual))
                        throw new IllegalStateException("Archive checksum mismatch: " + object);
                    BasicFileAttributes after = readAttributes(object);
                    if (!sameObject(before, after))
                        throw new IllegalStateException(
                                "Archive object changed while its checksum was being verified: " + object);
                    verifiedObjects.put(object, VerificationStamp.from(expectedSha256, after, now));
                }
            }
        } catch (Exception e) {
            verifiedObjects.remove(object);
            throw new IllegalStateException("Cannot verify archive object " + object, e);
        }
    }

    private static void runParallelSlices(int totalItems, SliceTask task) {
        if (totalItems <= 1) {
            task.runSlice(0, totalItems);
            return;
        }
        int slices = Math.min(AUTHORIZE_PARALLELISM, totalItems);
        List<Future<?>> futures = new ArrayList<>(slices - 1);
        for (int s = 1; s < slices; s++) {
            final int sliceStart = (int) (((long) s * totalItems) / slices);
            final int sliceEnd = (int) (((long) (s + 1) * totalItems) / slices);
            futures.add(AUTHORIZE_EXECUTOR.submit(() -> task.runSlice(sliceStart, sliceEnd)));
        }
        Throwable failure = null;
        try {
            int firstEnd = (int) ((long) totalItems / slices);
            task.runSlice(0, firstEnd);
        } catch (Throwable error) {
            failure = error;
        }
        for (Future<?> future : futures) {
            try {
                future.get();
            } catch (ExecutionException execError) {
                if (failure == null)
                    failure = execError.getCause() != null ? execError.getCause() : execError;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                for (Future<?> remaining : futures)
                    remaining.cancel(true);
                if (failure == null) {
                    CancellationException cancelled =
                            new CancellationException("Interrupted while authorizing archive objects");
                    cancelled.initCause(interrupted);
                    failure = cancelled;
                }
            }
        }
        if (failure instanceof RuntimeException runtimeError)
            throw runtimeError;
        if (failure instanceof Error fatalError)
            throw fatalError;
        if (failure != null)
            throw new IllegalStateException("Cannot authorize archive objects", failure);
    }

    private static BasicFileAttributes readAttributes(Path object) throws Exception {
        BasicFileAttributes attributes = Files.readAttributes(
                object, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!attributes.isRegularFile())
            throw new IllegalStateException("Cataloged archive object is not a regular file: " + object);
        return attributes;
    }

    private static boolean sameObject(BasicFileAttributes first, BasicFileAttributes second) {
        return first.size() == second.size() &&
                first.lastModifiedTime().equals(second.lastModifiedTime()) &&
                Objects.equals(first.fileKey(), second.fileKey());
    }
}
