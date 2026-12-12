// Jimmer Reactive: Keep the upstream enum and document the actual startup behavior.
package org.babyfish.jimmer.sql.runtime;

public enum DatabaseValidationMode {
    /** Do not acquire connections for schema validation. */
    NONE,

    /** Report mapping mismatches and continue startup. */
    WARNING,

    /** Report mapping mismatches and fail startup. */
    ERROR
}
