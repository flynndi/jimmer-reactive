package io.github.flynndi.jimmer.reactive.spring

import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases

internal class SqlServerKotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.SQL_SERVER, DatabaseProduct.SQL_SERVER)
