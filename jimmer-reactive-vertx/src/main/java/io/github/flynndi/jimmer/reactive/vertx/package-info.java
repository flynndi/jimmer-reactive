/**
 * Vert.x SQL client adapter. Consume streams in an active transaction on its Vert.x context.
 * Delivery respects demand even when a single read returns more rows than requested.
 *
 * <p>
 * Observed with Vert.x 5.2.3:
 * <ul>
 * <li>PostgreSQL, MySQL and MariaDB use cursors and allow follow-up queries on a paused stream.</li>
 * <li>SQL Server may switch to direct execution and return the whole result in one read.</li>
 * <li>Oracle JDBC prefetch can exceed the cursor read size.</li>
 * <li>The H2 JDBC bridge cannot close cursors or prepared statements explicitly.
 * Streaming is unsupported. Use {@code execute()} or pagination.</li>
 * </ul>
 * Use a query limit to cap the result size. Cancellation stops delivery but may leave
 * driver work in progress until cleanup completes.
 *
 * @see io.github.flynndi.jimmer.reactive.ReactiveTypedRootQuery#stream(int)
 */
package io.github.flynndi.jimmer.reactive.vertx;
