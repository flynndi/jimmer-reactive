package io.github.flynndi.jimmer.reactive.spring.oracle

import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct
import io.github.flynndi.jimmer.reactive.spring.support.ReactorKDatabaseTest
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases

internal class OracleKotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.ORACLE_R2DBC, DatabaseProduct.ORACLE)
