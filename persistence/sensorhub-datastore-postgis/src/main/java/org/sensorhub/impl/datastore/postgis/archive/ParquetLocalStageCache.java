package org.sensorhub.impl.datastore.postgis.archive;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * Native-filesystem 9p/drvfs Parquet stage cache, mount detection, sizing policy,
 * and streaming SHA-256 copy/cleanup helpers for {@link ParquetArchiveReader}.
 */
final class ParquetLocalStageCache {
    static final long MIN_LOCAL_9P_CACHE_MAX_BYTES = 2_147_483_648L;
    static final long MAX_LOCAL_9P_CACHE_MAX_BYTES = 8_589_934_592L;
    static final long LOW_DISK_FLOOR_LOCAL_9P_CACHE_BYTES = 268_435_456L;
    static final long LOW_DISK_THRESHOLD_BYTES = 16L * 1024L * 1024L * 1024L;
    static final String PROP_LOCAL_9P_CACHE_MAX_BYTES = "oscar.archive.local9pCacheMaxBytes";
    static final String ENV_LOCAL_9P_CACHE_MAX_BYTES = "OSCAR_LOCAL_9P_CACHE_MAX_BYTES";
    static final int LOCAL_STAGE_COPY_RETRIES = 3;

    private static final Path DEFAULT_STATE_9P_CACHE_DIR = Path.of("/var/lib/oscar/.cache/oscar-9p-parquet-cache");
    private static final Path DEFAULT_LOCAL_9P_CACHE_DIR = Path.of("/var/tmp/oscar-9p-parquet-cache");
    private static final Pattern SHA256_HEX_PATTERN = Pattern.compile("^[0-9a-f]{64}$");
    private static final Set<PosixFilePermission> PRIVATE_CACHE_DIR_PERMISSIONS =
            PosixFilePermissions.fromString("rwx------");
    private static final Set<PosixFilePermission> PRIVATE_CACHE_FILE_PERMISSIONS =
            PosixFilePermissions.fromString("rw-------");
    private static final Map<Path, Optional<Local9pParquetCache>> SHARED_LOCAL_9P_CACHES =
            new ConcurrentHashMap<>();

    private ParquetLocalStageCache() {
    }

    static boolean is9pFileSystemType(String fsType) {
        if (fsType == null)
            return false;
        String normalized = fsType.trim().toLowerCase(Locale.ROOT);
        return "9p".equals(normalized) || "v9fs".equals(normalized) || "drvfs".equals(normalized);
    }

    static boolean isVolatileMemoryFileSystemType(String fsType) {
        if (fsType == null)
            return false;
        String normalized = fsType.trim().toLowerCase(Locale.ROOT);
        return "tmpfs".equals(normalized) || "ramfs".equals(normalized);
    }

    static boolean isPathOn9pMount(Path path) {
        try {
            return is9pFileSystemType(Files.getFileStore(path).type());
        } catch (Exception ignored) {
            return false;
        }
    }

    static List<Path> candidateLocal9pCacheDirectories(TieredArchiveConfig cfg) {
        Set<Path> candidates = new LinkedHashSet<>();
        if (cfg != null && cfg.duckDbTemporaryDirectory != null && !cfg.duckDbTemporaryDirectory.isBlank()) {
            try {
                Path duckTmp = Path.of(cfg.duckDbTemporaryDirectory).toAbsolutePath().normalize();
                Path duckParent = duckTmp.getParent();
                if (duckParent != null) {
                    candidates.add(duckParent.resolve(".cache").resolve("oscar-9p-parquet-cache").normalize());
                }
            } catch (Exception ignored) {
            }
        }
        candidates.add(DEFAULT_STATE_9P_CACHE_DIR.toAbsolutePath().normalize());
        candidates.add(DEFAULT_LOCAL_9P_CACHE_DIR.toAbsolutePath().normalize());
        return List.copyOf(candidates);
    }

    static Local9pParquetCache resolveSharedLocal9pCache(Path root, TieredArchiveConfig config) {
        Path duckTmp = null;
        if (config.duckDbTemporaryDirectory != null && !config.duckDbTemporaryDirectory.isBlank()) {
            try {
                duckTmp = Path.of(config.duckDbTemporaryDirectory).toAbsolutePath().normalize();
            } catch (Exception ignored) {
            }
        }
        for (Path candidate : candidateLocal9pCacheDirectories(config)) {
            if (pathsOverlap(candidate, root) || (duckTmp != null && pathsOverlap(candidate, duckTmp)))
                continue;
            Path ancestor = nearestExistingAncestor(candidate);
            if (ancestor == null)
                continue;
            try {
                if (!Files.isDirectory(ancestor, LinkOption.NOFOLLOW_LINKS) || !Files.isWritable(ancestor))
                    continue;
                String fsType = Files.getFileStore(ancestor).type();
                if (is9pFileSystemType(fsType) || isVolatileMemoryFileSystemType(fsType))
                    continue;
                Optional<Local9pParquetCache> opened = SHARED_LOCAL_9P_CACHES.computeIfAbsent(
                        candidate,
                        dir -> {
                            try {
                                long maxBytes = resolveLocal9pCacheMaxBytes(dir, root);
                                return Optional.of(Local9pParquetCache.open(dir, maxBytes, false));
                            } catch (Exception ignored) {
                                return Optional.empty();
                            }
                        });
                if (opened.isPresent()) {
                    return opened.get();
                }
            } catch (Exception ignored) {
            }
        }
        return null;
    }

    static long resolveLocal9pCacheMaxBytes(Path cacheDir, Path archiveRoot) {
        String explicit = System.getProperty(PROP_LOCAL_9P_CACHE_MAX_BYTES);
        if (explicit == null || explicit.isBlank()) {
            explicit = System.getenv(ENV_LOCAL_9P_CACHE_MAX_BYTES);
        }
        long minUsable = Long.MAX_VALUE;
        for (Path target : List.of(cacheDir, archiveRoot)) {
            Path ancestor = Files.exists(target, LinkOption.NOFOLLOW_LINKS) ? target : nearestExistingAncestor(target);
            if (ancestor == null)
                continue;
            try {
                long usable = Files.getFileStore(ancestor).getUsableSpace();
                if (usable > 0L && usable < minUsable) {
                    minUsable = usable;
                }
            } catch (Exception ignored) {
            }
        }
        return computeLocal9pCacheMaxBytes(minUsable, explicit);
    }

    static long computeLocal9pCacheMaxBytes(long minUsableBytes, String explicitOverride) {
        if (explicitOverride != null && !explicitOverride.isBlank()) {
            try {
                long parsed = Long.parseLong(explicitOverride.trim());
                if (parsed > 0L) {
                    return parsed;
                }
            } catch (NumberFormatException ignored) {
            }
        }
        if (minUsableBytes <= 0L || minUsableBytes == Long.MAX_VALUE) {
            return MIN_LOCAL_9P_CACHE_MAX_BYTES;
        }
        if (minUsableBytes < LOW_DISK_THRESHOLD_BYTES) {
            return Math.max(LOW_DISK_FLOOR_LOCAL_9P_CACHE_BYTES, minUsableBytes / 8L);
        }
        long proportional = minUsableBytes / 16L;
        return Math.max(MIN_LOCAL_9P_CACHE_MAX_BYTES, Math.min(MAX_LOCAL_9P_CACHE_MAX_BYTES, proportional));
    }

    private static boolean pathsOverlap(Path first, Path second) {
        return first.equals(second) || first.startsWith(second) || second.startsWith(first);
    }

    private static Path nearestExistingAncestor(Path target) {
        Path current = target.getParent();
        while (current != null && !Files.exists(current, LinkOption.NOFOLLOW_LINKS))
            current = current.getParent();
        return current;
    }

    static Path stageTargetPath(Path stageDir, int index, ArchiveGeneration generation) {
        Path target = stageDir.resolve("object-" + index + "-" + generation.id() + ".parquet").normalize();
        if (!target.getParent().equals(stageDir))
            throw new IllegalStateException("Unsafe staged Parquet path: " + target);
        return target;
    }

    static void cleanupStagedBatchFiles(Collection<String> filenames) {
        if (filenames == null || filenames.isEmpty())
            return;
        Path parent = null;
        for (String filename : filenames) {
            try {
                Path file = Path.of(filename);
                parent = file.getParent();
                Files.deleteIfExists(file);
            } catch (Exception ignored) {
            }
        }
        if (parent != null) {
            try {
                Files.deleteIfExists(parent);
            } catch (Exception ignored) {
            }
        }
    }

    static void cleanupStageDirectoryQuietly(Path stageDir) {
        if (stageDir == null)
            return;
        try {
            if (Files.exists(stageDir, LinkOption.NOFOLLOW_LINKS)) {
                try (var children = Files.newDirectoryStream(stageDir)) {
                    for (Path child : children) {
                        try {
                            Files.deleteIfExists(child);
                        } catch (Exception ignored) {
                        }
                    }
                }
                Files.deleteIfExists(stageDir);
            }
        } catch (Exception ignored) {
        }
    }

    static String copyToTempAndHash(
            Path source,
            Path tempTarget,
            Local9pParquetCache localCache,
            Runnable cancellationCheck) throws Exception {
        for (int attempt = 1; ; attempt++) {
            cancellationCheck.run();
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (var input = Files.newInputStream(source, LinkOption.NOFOLLOW_LINKS);
                 var output = Files.newOutputStream(
                         tempTarget,
                         StandardOpenOption.CREATE,
                         StandardOpenOption.TRUNCATE_EXISTING,
                         StandardOpenOption.WRITE,
                         LinkOption.NOFOLLOW_LINKS)) {
                byte[] buffer = new byte[ArchiveExporter.SHA256_READ_BUFFER_BYTES];
                int read;
                while ((read = input.read(buffer)) >= 0) {
                    cancellationCheck.run();
                    if (read > 0) {
                        digest.update(buffer, 0, read);
                        output.write(buffer, 0, read);
                    }
                }
                Local9pParquetCache.setPrivateFilePermissionsIfSupported(tempTarget);
                if (localCache != null)
                    localCache.copyCount.incrementAndGet();
                return HexFormat.of().formatHex(digest.digest());
            } catch (IOException error) {
                Files.deleteIfExists(tempTarget);
                if (attempt >= LOCAL_STAGE_COPY_RETRIES ||
                        !ArchiveExporter.isTransientAllocationIoError(error)) {
                    throw error;
                }
                Thread.sleep(20L * attempt);
            } catch (RuntimeException | Error error) {
                try {
                    Files.deleteIfExists(tempTarget);
                } catch (Exception ignored) {
                }
                throw error;
            }
        }
    }

    static void copyAndVerifyParquet(
            Path source, Path target, String expectedSha256, Runnable cancellationCheck) throws Exception {
        for (int attempt = 1; ; attempt++) {
            cancellationCheck.run();
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (var input = Files.newInputStream(source, LinkOption.NOFOLLOW_LINKS);
                 var output = Files.newOutputStream(
                         target,
                         StandardOpenOption.CREATE,
                         StandardOpenOption.TRUNCATE_EXISTING,
                         StandardOpenOption.WRITE,
                         LinkOption.NOFOLLOW_LINKS)) {
                byte[] buffer = new byte[ArchiveExporter.SHA256_READ_BUFFER_BYTES];
                int read;
                while ((read = input.read(buffer)) >= 0) {
                    cancellationCheck.run();
                    if (read > 0) {
                        digest.update(buffer, 0, read);
                        output.write(buffer, 0, read);
                    }
                }
                String actualSha256 = HexFormat.of().formatHex(digest.digest());
                if (!expectedSha256.equals(actualSha256)) {
                    Files.deleteIfExists(target);
                    throw new IllegalStateException("Archive checksum mismatch while staging object: " + source);
                }
                return;
            } catch (IOException error) {
                Files.deleteIfExists(target);
                if (attempt >= LOCAL_STAGE_COPY_RETRIES ||
                        !ArchiveExporter.isTransientAllocationIoError(error)) {
                    throw error;
                }
                Thread.sleep(20L * attempt);
            } catch (RuntimeException | Error error) {
                try {
                    Files.deleteIfExists(target);
                } catch (Exception ignored) {
                }
                throw error;
            }
        }
    }

    /**
     * Bounded, private native-filesystem cache of SHA-256-verified immutable
     * Parquet objects for WSL2 {@code 9p}/{@code drvfs} bind mounts.
     *
     * <p>During cold verification, each authorized Parquet object is streamed
     * once in 16 KiB chunks onto native container disk while computing its
     * SHA-256 digest. Subsequent DuckDB queries hard-link verified objects into
     * ephemeral {@code pin-<uuid>} directories on the same filesystem so
     * concurrent LRU eviction never unlinks an active DuckDB file handle and
     * {@code duckdb-tmp} remains empty at rest.</p>
     */
    static final class Local9pParquetCache {
        private final Path rootDir;
        private final Path objectsDir;
        private final Path pinsDir;
        private final Path tmpDir;
        private final long maxBytes;
        private final Object lock = new Object();
        private final LinkedHashMap<String, Long> lruSizes = new LinkedHashMap<>(512, 0.75f, true);
        private final Set<String> digestVerifiedInProcess = new LinkedHashSet<>();
        private long trackedBytes;
        final AtomicLong copyCount = new AtomicLong();
        final AtomicLong pinHitCount = new AtomicLong();

        private Local9pParquetCache(Path rootDir, Path objectsDir, Path pinsDir, Path tmpDir, long maxBytes) {
            this.rootDir = rootDir;
            this.objectsDir = objectsDir;
            this.pinsDir = pinsDir;
            this.tmpDir = tmpDir;
            this.maxBytes = maxBytes;
        }

        static Local9pParquetCache open(Path dir, long maxBytes, boolean resetOnOpen) throws IOException {
            if (maxBytes <= 0)
                throw new IllegalArgumentException("Local Parquet cache maxBytes must be positive");
            Path normalizedRoot = dir.toAbsolutePath().normalize();
            ensurePrivateDirectory(normalizedRoot);
            Path realRoot = normalizedRoot.toRealPath(LinkOption.NOFOLLOW_LINKS);
            ensurePrivateDirectory(realRoot);
            Path objectsDir = realRoot.resolve("objects");
            Path pinsDir = realRoot.resolve("pins");
            Path tmpDir = realRoot.resolve("tmp");
            ensurePrivateDirectory(objectsDir);
            ensurePrivateDirectory(pinsDir);
            ensurePrivateDirectory(tmpDir);
            sweepDirectoryChildren(pinsDir);
            sweepDirectoryChildren(tmpDir);
            if (resetOnOpen) {
                sweepDirectoryChildren(objectsDir);
                return new Local9pParquetCache(realRoot, objectsDir, pinsDir, tmpDir, maxBytes);
            }
            Local9pParquetCache cache = new Local9pParquetCache(realRoot, objectsDir, pinsDir, tmpDir, maxBytes);
            cache.adoptExistingObjects();
            return cache;
        }

        private void adoptExistingObjects() {
            record CandidateCachedFile(String sha256, long size, long lastModifiedMillis) {}
            List<CandidateCachedFile> retained = new ArrayList<>();
            try (var entries = Files.newDirectoryStream(objectsDir)) {
                for (Path entry : entries) {
                    try {
                        BasicFileAttributes attrs = Files.readAttributes(
                                entry, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                        String fileName = entry.getFileName().toString();
                        if (!attrs.isRegularFile() || attrs.isSymbolicLink() || !fileName.endsWith(".parquet")) {
                            if (attrs.isDirectory() && !attrs.isSymbolicLink())
                                sweepDirectoryChildren(entry);
                            Files.deleteIfExists(entry);
                            continue;
                        }
                        String sha = fileName.substring(0, fileName.length() - ".parquet".length());
                        if (!canCache(sha, attrs.size())) {
                            Files.deleteIfExists(entry);
                            continue;
                        }
                        retained.add(new CandidateCachedFile(
                                sha, attrs.size(), attrs.lastModifiedTime().toMillis()));
                    } catch (IOException ignored) {
                    }
                }
            } catch (IOException ignored) {
                return;
            }
            retained.sort(Comparator.comparingLong(CandidateCachedFile::lastModifiedMillis));
            synchronized (lock) {
                for (CandidateCachedFile item : retained) {
                    lruSizes.put(item.sha256(), item.size());
                    trackedBytes += item.size();
                }
                evictOverflowUnderLock(null);
            }
        }

        boolean canCache(String expectedSha256, long sizeBytes) {
            return expectedSha256 != null &&
                    sizeBytes >= 0 &&
                    sizeBytes <= maxBytes &&
                    SHA256_HEX_PATTERN.matcher(expectedSha256).matches();
        }

        Path newTempFile() {
            Path temp = tmpDir.resolve("verify-" + UUID.randomUUID() + ".tmp").normalize();
            if (!temp.getParent().equals(tmpDir))
                throw new IllegalStateException("Unsafe temporary cache file path: " + temp);
            return temp;
        }

        Path createPinDirectory() throws IOException {
            Path pinDir = pinsDir.resolve("pin-" + UUID.randomUUID()).normalize();
            if (!pinDir.getParent().equals(pinsDir))
                throw new IllegalStateException("Unsafe local Parquet pin directory: " + pinDir);
            if (supportsPosix(pinsDir)) {
                Files.createDirectory(pinDir, PosixFilePermissions.asFileAttribute(PRIVATE_CACHE_DIR_PERMISSIONS));
            } else {
                Files.createDirectory(pinDir);
            }
            return pinDir;
        }

        Long verifyOrRecallCachedSize(String sha256) {
            if (sha256 == null || !SHA256_HEX_PATTERN.matcher(sha256).matches())
                return null;
            Path verifyPin = null;
            try {
                long recordedSize;
                synchronized (lock) {
                    Long tracked = lruSizes.get(sha256);
                    if (tracked == null || tracked < 0 || tracked > maxBytes)
                        return null;
                    recordedSize = tracked;
                    Path cachedFile = objectPath(sha256);
                    BasicFileAttributes attrs;
                    try {
                        attrs = Files.readAttributes(cachedFile, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                    } catch (IOException missing) {
                        trackedBytes = Math.max(0L, trackedBytes - recordedSize);
                        lruSizes.remove(sha256);
                        digestVerifiedInProcess.remove(sha256);
                        return null;
                    }
                    if (!attrs.isRegularFile() || attrs.isSymbolicLink() || attrs.size() != recordedSize) {
                        Files.deleteIfExists(cachedFile);
                        trackedBytes = Math.max(0L, trackedBytes - recordedSize);
                        lruSizes.remove(sha256);
                        digestVerifiedInProcess.remove(sha256);
                        return null;
                    }
                    if (digestVerifiedInProcess.contains(sha256))
                        return recordedSize;
                    verifyPin = newTempFile();
                    linkOrCopy(cachedFile, verifyPin);
                }
                String actual = ArchiveExporter.sha256(verifyPin);
                if (!sha256.equals(actual)) {
                    synchronized (lock) {
                        Long removed = lruSizes.remove(sha256);
                        if (removed != null)
                            trackedBytes = Math.max(0L, trackedBytes - removed);
                        digestVerifiedInProcess.remove(sha256);
                        Files.deleteIfExists(objectPath(sha256));
                    }
                    return null;
                }
                synchronized (lock) {
                    Long currentSize = lruSizes.get(sha256);
                    if (currentSize != null && currentSize == recordedSize) {
                        digestVerifiedInProcess.add(sha256);
                        return recordedSize;
                    }
                    return null;
                }
            } catch (Exception ignored) {
                return null;
            } finally {
                if (verifyPin != null) {
                    try {
                        Files.deleteIfExists(verifyPin);
                    } catch (IOException ignored) {
                    }
                }
            }
        }

        void evictCachedObjects(Collection<String> sha256s) {
            if (sha256s == null || sha256s.isEmpty())
                return;
            synchronized (lock) {
                for (String sha : sha256s) {
                    if (sha == null || !SHA256_HEX_PATTERN.matcher(sha).matches())
                        continue;
                    Long removed = lruSizes.remove(sha);
                    if (removed != null)
                        trackedBytes = Math.max(0L, trackedBytes - removed);
                    digestVerifiedInProcess.remove(sha);
                    try {
                        Files.deleteIfExists(objectPath(sha));
                    } catch (IOException ignored) {
                    }
                }
            }
        }

        boolean verifyCachedObjectOnLocalDisk(String sha256, long expectedSize) {
            if (!canCache(sha256, expectedSize))
                return false;
            Path verifyPin = null;
            try {
                BasicFileAttributes beforeAttrs;
                synchronized (lock) {
                    Long recordedSize = lruSizes.get(sha256);
                    if (recordedSize == null || recordedSize != expectedSize)
                        return false;
                    Path cachedFile = objectPath(sha256);
                    try {
                        beforeAttrs = Files.readAttributes(cachedFile, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                    } catch (IOException missing) {
                        trackedBytes = Math.max(0L, trackedBytes - recordedSize);
                        lruSizes.remove(sha256);
                        digestVerifiedInProcess.remove(sha256);
                        return false;
                    }
                    if (!beforeAttrs.isRegularFile() || beforeAttrs.isSymbolicLink() || beforeAttrs.size() != expectedSize) {
                        Files.deleteIfExists(cachedFile);
                        trackedBytes = Math.max(0L, trackedBytes - recordedSize);
                        lruSizes.remove(sha256);
                        digestVerifiedInProcess.remove(sha256);
                        return false;
                    }
                    if (digestVerifiedInProcess.contains(sha256))
                        return true;
                    verifyPin = newTempFile();
                    linkOrCopy(cachedFile, verifyPin);
                }
                String actual = ArchiveExporter.sha256(verifyPin);
                if (!sha256.equals(actual)) {
                    synchronized (lock) {
                        Long removed = lruSizes.remove(sha256);
                        if (removed != null)
                            trackedBytes = Math.max(0L, trackedBytes - removed);
                        digestVerifiedInProcess.remove(sha256);
                        Files.deleteIfExists(objectPath(sha256));
                    }
                    return false;
                }
                synchronized (lock) {
                    Long currentSize = lruSizes.get(sha256);
                    if (currentSize != null && currentSize == expectedSize) {
                        digestVerifiedInProcess.add(sha256);
                        return true;
                    }
                    return false;
                }
            } catch (Exception ignored) {
                return false;
            } finally {
                if (verifyPin != null) {
                    try {
                        Files.deleteIfExists(verifyPin);
                    } catch (IOException ignored) {
                    }
                }
            }
        }

        boolean hasAllCached(
                Collection<ArchiveGeneration> generations,
                Function<UUID, Long> expectedSizeByGenId) {
            if (generations == null || generations.isEmpty())
                return false;
            synchronized (lock) {
                for (ArchiveGeneration generation : generations) {
                    Long expectedSize = expectedSizeByGenId.apply(generation.id());
                    if (expectedSize == null || generation.sha256() == null)
                        return false;
                    Long recordedSize = lruSizes.get(generation.sha256());
                    if (recordedSize == null || !recordedSize.equals(expectedSize))
                        return false;
                }
                return true;
            }
        }

        boolean tryPinCached(String sha256, long expectedSize, Path pinTarget) throws IOException {
            if (!canCache(sha256, expectedSize))
                return false;
            synchronized (lock) {
                Long recordedSize = lruSizes.get(sha256);
                Path cachedFile = objectPath(sha256);
                if (recordedSize == null || recordedSize != expectedSize)
                    return false;
                BasicFileAttributes attrs;
                try {
                    attrs = Files.readAttributes(cachedFile, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                } catch (IOException missing) {
                    trackedBytes = Math.max(0L, trackedBytes - recordedSize);
                    lruSizes.remove(sha256);
                    digestVerifiedInProcess.remove(sha256);
                    return false;
                }
                if (!attrs.isRegularFile() || attrs.isSymbolicLink() || attrs.size() != expectedSize) {
                    Files.deleteIfExists(cachedFile);
                    trackedBytes = Math.max(0L, trackedBytes - recordedSize);
                    lruSizes.remove(sha256);
                    digestVerifiedInProcess.remove(sha256);
                    return false;
                }
                linkOrCopy(cachedFile, pinTarget);
                pinHitCount.incrementAndGet();
                return true;
            }
        }

        void putVerifiedTempFile(String sha256, long sizeBytes, Path tempFile) throws IOException {
            if (!canCache(sha256, sizeBytes))
                return;
            synchronized (lock) {
                storeVerifiedTempUnderLock(sha256, sizeBytes, tempFile);
                evictOverflowUnderLock(null);
            }
        }

        void putVerifiedTempFileAndPin(String sha256, long sizeBytes, Path tempFile, Path pinTarget)
                throws IOException {
            synchronized (lock) {
                Path cachedFile = storeVerifiedTempUnderLock(sha256, sizeBytes, tempFile);
                linkOrCopy(cachedFile, pinTarget);
                evictOverflowUnderLock(sha256);
            }
        }

        long trackedBytes() {
            synchronized (lock) {
                return trackedBytes;
            }
        }

        private Path storeVerifiedTempUnderLock(String sha256, long sizeBytes, Path tempFile) throws IOException {
            Path cachedFile = objectPath(sha256);
            Long previous = lruSizes.remove(sha256);
            if (previous != null)
                trackedBytes = Math.max(0L, trackedBytes - previous);
            try {
                Files.move(tempFile, cachedFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException atomicUnsupported) {
                Files.move(tempFile, cachedFile, StandardCopyOption.REPLACE_EXISTING);
            }
            setPrivateFilePermissionsIfSupported(cachedFile);
            lruSizes.put(sha256, sizeBytes);
            digestVerifiedInProcess.add(sha256);
            trackedBytes += sizeBytes;
            return cachedFile;
        }

        private void evictOverflowUnderLock(String protectedSha256) {
            Iterator<Map.Entry<String, Long>> it = lruSizes.entrySet().iterator();
            while (trackedBytes > maxBytes && it.hasNext()) {
                Map.Entry<String, Long> eldest = it.next();
                if (protectedSha256 != null && protectedSha256.equals(eldest.getKey()))
                    continue;
                Path victim = objectPath(eldest.getKey());
                try {
                    Files.deleteIfExists(victim);
                } catch (IOException ignored) {
                }
                trackedBytes = Math.max(0L, trackedBytes - eldest.getValue());
                digestVerifiedInProcess.remove(eldest.getKey());
                it.remove();
            }
        }

        private Path objectPath(String sha256) {
            Path path = objectsDir.resolve(sha256 + ".parquet").normalize();
            if (!path.getParent().equals(objectsDir))
                throw new IllegalStateException("Unsafe cached Parquet path: " + path);
            return path;
        }

        private static void linkOrCopy(Path source, Path target) throws IOException {
            Files.deleteIfExists(target);
            try {
                Files.createLink(target, source);
            } catch (UnsupportedOperationException | IOException linkFailed) {
                Files.copy(source, target, StandardCopyOption.REPLACE_EXISTING);
                setPrivateFilePermissionsIfSupported(target);
            }
        }

        private static void ensurePrivateDirectory(Path dir) throws IOException {
            if (!Files.exists(dir, LinkOption.NOFOLLOW_LINKS)) {
                Path ancestor = dir.getParent();
                while (ancestor != null && !Files.exists(ancestor, LinkOption.NOFOLLOW_LINKS))
                    ancestor = ancestor.getParent();
                if (ancestor != null && supportsPosix(ancestor)) {
                    Files.createDirectories(dir, PosixFilePermissions.asFileAttribute(PRIVATE_CACHE_DIR_PERMISSIONS));
                } else {
                    Files.createDirectories(dir);
                }
            }
            BasicFileAttributes attrs = Files.readAttributes(dir, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (!attrs.isDirectory() || attrs.isSymbolicLink())
                throw new IllegalStateException("Local Parquet stage cache directory is not a regular directory: " + dir);
            if (supportsPosix(dir))
                Files.setPosixFilePermissions(dir, PRIVATE_CACHE_DIR_PERMISSIONS);
        }

        static void setPrivateFilePermissionsIfSupported(Path file) {
            try {
                if (supportsPosix(file))
                    Files.setPosixFilePermissions(file, PRIVATE_CACHE_FILE_PERMISSIONS);
            } catch (IOException ignored) {
            }
        }

        private static boolean supportsPosix(Path path) {
            return Files.getFileAttributeView(path, PosixFileAttributeView.class, LinkOption.NOFOLLOW_LINKS) != null;
        }

        private static void sweepDirectoryChildren(Path dir) {
            try (var entries = Files.newDirectoryStream(dir)) {
                for (Path entry : entries) {
                    BasicFileAttributes attrs = Files.readAttributes(
                            entry, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                    if (attrs.isDirectory() && !attrs.isSymbolicLink())
                        sweepDirectoryChildren(entry);
                    Files.deleteIfExists(entry);
                }
            } catch (IOException ignored) {
            }
        }
    }
}
