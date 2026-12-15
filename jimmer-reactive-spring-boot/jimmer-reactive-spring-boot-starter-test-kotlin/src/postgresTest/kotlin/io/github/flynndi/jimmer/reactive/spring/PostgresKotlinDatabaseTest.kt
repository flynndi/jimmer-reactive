package io.github.flynndi.jimmer.reactive.spring

import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases

internal class PostgresKotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.POSTGRES, DatabaseProduct.POSTGRESQL)
