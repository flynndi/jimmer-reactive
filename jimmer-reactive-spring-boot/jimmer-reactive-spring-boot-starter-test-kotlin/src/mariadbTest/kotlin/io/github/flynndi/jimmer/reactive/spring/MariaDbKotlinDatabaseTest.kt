package io.github.flynndi.jimmer.reactive.spring

import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases

internal class MariaDbKotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.MARIADB, DatabaseProduct.MARIADB)
