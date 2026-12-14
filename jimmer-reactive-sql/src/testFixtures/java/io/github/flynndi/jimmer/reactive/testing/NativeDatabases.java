package io.github.flynndi.jimmer.reactive.testing;

import java.util.UUID;

public final class NativeDatabases {

    public static final String POSTGRES = "postgresql://root:123456@localhost:5432/test";

    public static final String MYSQL = "mysql://root:123456@localhost:3306/test";

    // The Quarkus isolation test connects to MySQL and MariaDB at the same time.
    public static final String MARIADB = "mariadb://root:123456@localhost:3307/test";

    public static final String SQL_SERVER = "sqlserver://sa:TestSql2026x@localhost:1433/test";

    // A fresh database for each test. H2 discards it when the last connection closes.
    public static String h2() {
        return "h2:mem:///test_" + UUID.randomUUID();
    }

    private NativeDatabases() {
    }
}
