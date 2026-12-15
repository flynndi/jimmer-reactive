package io.github.flynndi.jimmer.reactive.spring

import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases

internal class OracleKotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.ORACLE_R2DBC, DatabaseProduct.ORACLE)
