package util;

import java.io.PrintStream;

/** Minimal standard-output and standard-error logger used by the library. */
public class Logger {
    private static PrintStream INFO = System.out;
    private static PrintStream WARN = System.err;
    private static PrintStream ERROR = System.err;


    /** Writes an informational message to standard output. */
    public static final void info(final String message) {
        INFO.println(message);
    }

    /** Writes a warning message to standard error. */
    public static final void warn(final String message) {
        WARN.println(message);
    }

    /** Writes a warning and, when present, the throwable's stack trace. */
    public static final void warn(final String message, final Throwable t) {
        WARN.println(message);
        if (t != null) {
            t.printStackTrace(WARN);
        }
    }

    /** Writes an error and, when present, the throwable's stack trace. */
    public static final void err(final String message, final Throwable t) {
        ERROR.println(message);
        if (t != null) {
            t.printStackTrace(ERROR);
        }
    }

}
