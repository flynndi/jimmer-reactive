/**
 * R2DBC adapter. Consume streams in an active transaction. The fetch size is a driver hint.
 * Delivery respects demand, but cancellation may still require draining the response.
 *
 * <p>
 * Observed driver behavior:
 * <ul>
 * <li>PostgreSQL 1.1.3.RELEASE can prefetch rows and queues follow-up queries behind the root stream.</li>
 * <li>MySQL 1.4.3 may fetch remaining rows after cancellation.</li>
 * <li>MariaDB 1.4.2 ignores the fetch size.</li>
 * <li>SQL Server 1.0.7.RELEASE may switch from cursors to direct execution. Pausing
 * a large multi-statement response can cause the driver to close the connection.</li>
 * <li>Oracle 1.3.0 supports follow-up queries on a paused stream. Streaming excludes
 * BLOB, CLOB and NCLOB columns.</li>
 * <li>H2 1.1.0.RELEASE may evaluate the entire result before delivering the first row.</li>
 * </ul>
 * Only Oracle currently allows projections requiring follow-up queries on the same connection.
 *
 * @see io.github.flynndi.jimmer.reactive.ReactiveTypedRootQuery#stream(int)
 */
package io.github.flynndi.jimmer.reactive.r2dbc;
