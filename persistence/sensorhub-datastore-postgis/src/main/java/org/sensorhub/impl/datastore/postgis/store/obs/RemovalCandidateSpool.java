package org.sensorhub.impl.datastore.postgis.store.obs;

import org.sensorhub.api.common.BigId;
import org.sensorhub.impl.datastore.postgis.archive.TieredArchiveConfig;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Bounded private-disk scratch spool for single-pass removal candidate snapshots.
 * Uses a JVM-static admission semaphore so concurrent removals cannot multiply
 * temporary disk footprint beyond the configured DuckDB scratch limit.
 */
final class RemovalCandidateSpool implements AutoCloseable {
    private static final long MEBIBYTE = 1024L * 1024L;
    static final Set<PosixFilePermission> PRIVATE_DIRECTORY_PERMISSIONS =
            PosixFilePermissions.fromString("rwx------");
    static final Set<PosixFilePermission> PRIVATE_FILE_PERMISSIONS =
            PosixFilePermissions.fromString("rw-------");
    static final Semaphore ADMISSION = new Semaphore(1, true);

    private final Path path;
    private final long maximumEntries;
    private DataOutputStream output;
    private DataInputStream input;
    private long entries;

    private RemovalCandidateSpool(Path path, long maximumEntries,
                                  DataOutputStream output) {
        this.path = path;
        this.maximumEntries = maximumEntries;
        this.output = output;
    }

    static RemovalCandidateSpool create(TieredArchiveConfig config) throws IOException {
        long maximumBytes;
        try {
            maximumBytes = Math.multiplyExact(
                    config.duckDbMaximumTemporaryMegabytes, MEBIBYTE);
        } catch (ArithmeticException overflow) {
            maximumBytes = Long.MAX_VALUE;
        }
        return createWithByteCap(
                Path.of(config.duckDbTemporaryDirectory),
                maximumBytes,
                config.duckDbSessionAcquireTimeoutSeconds);
    }

    static RemovalCandidateSpool createWithByteCap(
            Path temporaryDirectory, long maximumBytes, int acquireTimeoutSeconds) throws IOException {
        try {
            if (!ADMISSION.tryAcquire(acquireTimeoutSeconds, TimeUnit.SECONDS)) {
                throw new IllegalStateException(
                        "Removal candidate scratch is busy after " +
                                acquireTimeoutSeconds + " seconds");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Interrupted while waiting for removal candidate scratch", interrupted);
        }

        Path file = null;
        try {
            Path root = preparePrivateRoot(temporaryDirectory.toAbsolutePath().normalize());
            if (supportsPosix(root)) {
                file = Files.createTempFile(root, "remove-candidates-", ".bin",
                        PosixFilePermissions.asFileAttribute(PRIVATE_FILE_PERMISSIONS));
            } else {
                file = Files.createTempFile(root, "remove-candidates-", ".bin");
            }
            BasicFileAttributes attributes = Files.readAttributes(
                    file, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (!attributes.isRegularFile() || attributes.isSymbolicLink() ||
                    !file.toRealPath().getParent().equals(root)) {
                throw new IllegalStateException(
                        "Removal candidate scratch creation was redirected");
            }
            DataOutputStream output = new DataOutputStream(new BufferedOutputStream(
                    Files.newOutputStream(file, StandardOpenOption.WRITE,
                            StandardOpenOption.TRUNCATE_EXISTING,
                            LinkOption.NOFOLLOW_LINKS)));
            return new RemovalCandidateSpool(file, maximumBytes / Long.BYTES, output);
        } catch (IOException | RuntimeException | Error failure) {
            if (file != null) {
                try {
                    Files.deleteIfExists(file);
                } catch (IOException cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            ADMISSION.release();
            throw failure;
        }
    }

    Path path() {
        return path;
    }

    void append(long observationId) throws IOException {
        if (output == null)
            throw new IllegalStateException("Removal candidate snapshot is already sealed");
        if (entries >= maximumEntries) {
            throw new IllegalStateException(
                    "Removal candidate snapshot exceeds the configured DuckDB temporary limit");
        }
        output.writeLong(observationId);
        entries++;
    }

    void finishWriting() throws IOException {
        if (output == null)
            return;
        output.close();
        output = null;
        input = new DataInputStream(new BufferedInputStream(
                Files.newInputStream(path, StandardOpenOption.READ,
                        LinkOption.NOFOLLOW_LINKS)));
    }

    List<BigId> readBatch(int maximum, int scope) throws IOException {
        if (input == null)
            throw new IllegalStateException("Removal candidate snapshot is not sealed");
        List<BigId> batch = new ArrayList<>(maximum);
        while (batch.size() < maximum) {
            try {
                batch.add(BigId.fromLong(scope, input.readLong()));
            } catch (EOFException exhausted) {
                break;
            }
        }
        return batch;
    }

    @Override
    public void close() throws IOException {
        IOException failure = null;
        try {
            if (output != null)
                output.close();
        } catch (IOException error) {
            failure = error;
        }
        try {
            if (input != null)
                input.close();
        } catch (IOException error) {
            if (failure == null)
                failure = error;
            else
                failure.addSuppressed(error);
        }
        try {
            try {
                Files.delete(path);
            } catch (IOException error) {
                if (failure == null)
                    failure = error;
                else
                    failure.addSuppressed(error);
            }
        } finally {
            ADMISSION.release();
        }
        if (failure != null)
            throw failure;
    }

    private static Path preparePrivateRoot(Path root) throws IOException {
        Path ancestor = root;
        while (ancestor != null && Files.notExists(ancestor, LinkOption.NOFOLLOW_LINKS))
            ancestor = ancestor.getParent();
        if (ancestor == null)
            throw new IllegalStateException(
                    "Removal candidate scratch has no existing filesystem ancestor");
        if (supportsPosix(ancestor)) {
            Files.createDirectories(root,
                    PosixFilePermissions.asFileAttribute(PRIVATE_DIRECTORY_PERMISSIONS));
        } else {
            Files.createDirectories(root);
        }
        BasicFileAttributes attributes = Files.readAttributes(
                root, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!attributes.isDirectory() || attributes.isSymbolicLink())
            throw new IllegalStateException(
                    "Removal candidate scratch root is not a real directory: " + root);
        if (supportsPosix(root) && !Files.getPosixFilePermissions(
                root, LinkOption.NOFOLLOW_LINKS).equals(PRIVATE_DIRECTORY_PERMISSIONS)) {
            throw new IllegalStateException(
                    "Removal candidate scratch root must have POSIX mode 0700: " + root);
        }
        return root.toRealPath();
    }

    private static boolean supportsPosix(Path path) {
        return Files.getFileAttributeView(path, PosixFileAttributeView.class,
                LinkOption.NOFOLLOW_LINKS) != null;
    }
}
