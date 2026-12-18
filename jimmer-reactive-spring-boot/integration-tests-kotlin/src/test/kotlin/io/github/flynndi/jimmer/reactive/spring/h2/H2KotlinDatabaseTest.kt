package io.github.flynndi.jimmer.reactive.spring.h2

import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct
import io.github.flynndi.jimmer.reactive.spring.support.ReactorKDatabaseTest
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases

internal class H2KotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.h2(), DatabaseProduct.H2)
