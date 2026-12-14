package io.github.flynndi.jimmer.reactive.testing;

public final class NativeDatabases {

    public static final String POSTGRES = "postgresql://root:123456@localhost:5432/test";

    public static final String MYSQL = "mysql://root:123456@localhost:3306/test";

    // The Quarkus isolation test connects to MySQL and MariaDB at the same time.
    public static final String MARIADB = "mariadb://root:123456@localhost:3307/test";

    private NativeDatabases() {
    }
}
