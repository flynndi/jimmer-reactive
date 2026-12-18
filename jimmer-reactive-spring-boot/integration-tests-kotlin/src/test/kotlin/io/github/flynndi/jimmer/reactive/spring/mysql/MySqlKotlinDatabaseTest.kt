package io.github.flynndi.jimmer.reactive.spring.mysql

import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct
import io.github.flynndi.jimmer.reactive.spring.support.ReactorKDatabaseTest
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases

internal class MySqlKotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.MYSQL, DatabaseProduct.MYSQL)
