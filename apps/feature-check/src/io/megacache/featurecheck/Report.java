package io.megacache.featurecheck;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Runs named checks, prints one line per check, and keeps the totals. */
final class Report {
    @FunctionalInterface
    interface Check {
        void run() throws Exception;
    }

    private final List<String> failures = new ArrayList<>();
    private String section = "";
    private int passed;

    void section(String name) {
        section = name;
        System.out.println();
        System.out.println(name);
    }

    void check(String name, Check body) {
        try {
            body.run();
            passed++;
            System.out.println("  PASS  " + name);
        } catch (Throwable error) {
            String reason = error instanceof AssertionError
                ? error.getMessage()
                : error.getClass().getSimpleName() + ": " + error.getMessage();
            failures.add(section + " / " + name + ": " + reason);
            System.out.println("  FAIL  " + name);
            System.out.println("        " + reason);
        }
    }

    /** Prints the summary and returns the process exit code. */
    int finish() {
        System.out.println();
        System.out.println(passed + " passed, " + failures.size() + " failed");
        for (String failure : failures) System.out.println("  - " + failure);
        return failures.isEmpty() ? 0 : 1;
    }

    static void expect(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    static void expectEquals(Object expected, Object actual, String what) {
        if (!Objects.equals(expected, actual)) {
            throw new AssertionError(what + ": expected <" + expected + "> but was <" + actual + ">");
        }
    }

    /** Polls until the condition holds or the timeout passes; returns whether it held. */
    static boolean eventually(long timeoutMillis, Check condition) throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (true) {
            try {
                condition.run();
                return true;
            } catch (Throwable error) {
                if (System.nanoTime() >= deadline) return false;
            }
            Thread.sleep(50);
        }
    }
}
