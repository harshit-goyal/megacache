package io.megacache.featurecheck;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.stream.Stream;

/**
 * End-to-end feature check for MegaCache.
 *
 * Starts real MegaCache servers as child processes, drives them through the
 * Java SDK and the HTTP API, and prints one PASS/FAIL line per behavior.
 * Exit code 0 means every check passed.
 */
public final class FeatureCheck {
    private FeatureCheck() {}

    public static void main(String[] arguments) throws Exception {
        Path repoRoot = repoRoot(arguments);
        Path workDirectory = Files.createTempDirectory("megacache-feature-check-").toRealPath();
        Report report = new Report();
        System.out.println("MegaCache feature check");
        System.out.println("repository: " + repoRoot);
        System.out.println("work files: " + workDirectory);
        int exitCode;
        try {
            StandaloneChecks.run(report, repoRoot, Files.createDirectory(workDirectory.resolve("standalone")));
            ManagedChecks.run(report, repoRoot, Files.createDirectory(workDirectory.resolve("managed")));
            exitCode = report.finish();
        } catch (Exception error) {
            System.out.println();
            System.out.println("ABORTED: " + error.getMessage());
            System.out.println("server logs are kept in " + workDirectory);
            System.exit(2);
            return;
        }
        if (exitCode == 0) deleteRecursively(workDirectory);
        else System.out.println("server logs are kept in " + workDirectory);
        System.exit(exitCode);
    }

    private static Path repoRoot(String[] arguments) throws IOException {
        Path start = Path.of(arguments.length > 0 ? arguments[0] : "").toAbsolutePath();
        for (Path candidate = start; candidate != null; candidate = candidate.getParent()) {
            if (Files.isDirectory(candidate.resolve("src").resolve("megacache"))) return candidate;
        }
        throw new IOException("could not find the MegaCache repository above " + start
            + "; pass its path as the first argument");
    }

    private static void deleteRecursively(Path directory) throws IOException {
        try (Stream<Path> paths = Files.walk(directory)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
        }
    }
}
