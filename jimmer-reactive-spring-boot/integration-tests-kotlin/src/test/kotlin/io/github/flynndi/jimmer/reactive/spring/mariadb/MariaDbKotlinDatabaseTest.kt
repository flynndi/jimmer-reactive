package io.github.flynndi.jimmer.reactive.spring.mariadb

import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct
import io.github.flynndi.jimmer.reactive.spring.support.ReactorKDatabaseTest
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases

internal class MariaDbKotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.MARIADB, DatabaseProduct.MARIADB)
