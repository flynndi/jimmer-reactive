# Verification

Use JDK 21 and the repository's Gradle wrapper. Run commands from the repository root. The [root build](../build.gradle.kts) sets the test time zone to `Asia/Shanghai`. Keep that setting when reproducing date, time and driver conversions.

## Pick the smallest useful suite

| Question | Command |
| --- | --- |
| Did the query plan change? | `./gradlew :jimmer-reactive-sql:test --tests '*QueryPlanTest'` |
| Do cancellation and error ownership still work? | `./gradlew :jimmer-reactive-sql:test --tests '*QueryStream*' --tests '*ConnectionCancellationTest'` |
| Do the Kotlin DSL and classpaths still link? | `./gradlew :jimmer-reactive-sql-kotlin:test :jimmer-reactive-sql-kotlin:verifySqlClasspaths` |
| Does the Vert.x cursor behave under partial demand? | `./gradlew :jimmer-reactive-vertx:postgresDriverTest --tests '*VertxCursorTest'` |
| Is Spring's subscription cleanup intact? | `./gradlew :jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter:test --tests '*SpringConnectionManagerTest'` |
| Do CDI discovery and configuration still work? | `./gradlew :quarkus-jimmer-reactive:deployment:test` |
| Do all four H2 examples work? | `./gradlew :quarkus-jimmer-reactive:integration-tests-java:test :quarkus-jimmer-reactive:integration-tests-kotlin:test h2Test` |
| Local regression without external database servers | `./gradlew test h2Test spotlessCheck checkDatabaseDependencies` |
| All database suites, including cross-database tests | `./gradlew integrationTest` |
| Full JVM run | `./gradlew test integrationTest spotlessCheck checkDatabaseDependencies :quarkus-jimmer-reactive:integration-tests-java:quarkusIntTest :quarkus-jimmer-reactive:integration-tests-kotlin:quarkusIntTest --no-parallel --continue` |

`test` includes isolated driver tests where configured. It excludes the database packages registered by [DatabaseTests.kt](../buildSrc/src/main/kotlin/DatabaseTests.kt). H2 over the Quarkus example's JDBC bridge runs in ordinary tests. R2DBC H2 runs in `h2Test`. Gradle's `--offline` flag affects dependency resolution only.

## GitHub Actions

[CI](../.github/workflows/ci.yml) runs after a push to `main` or a manual **Actions → CI → Run workflow** request. It reports the result on the commit. It does not block a push. [Publishing a release](#publishing-a-release) requires a separate tag push.

Four jobs run in parallel on separate runners. The JVM job runs local checks, H2 and the packaged Java and Kotlin Quarkus HTTP tests. PostgreSQL, MySQL and MariaDB share a runner for the cross-database tests. SQL Server and Oracle each have a dedicated runner. Gradle runs the suites within each job sequentially to keep shared fixtures isolated. A failing job uploads available test reports for seven days and leaves the other jobs running.

Native image builds are separate. See [build and packaging checks](#build-and-packaging-checks).

## Database prerequisites

Use **disposable local databases**. Suites may create, truncate and drop tables, schemas and other test objects. Never point them at shared data. Credentials and URL construction live in [NativeDatabases](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/NativeDatabases.java) and the Quarkus [Java](../quarkus-jimmer-reactive/integration-tests-java/src/test/resources/application.properties) and [Kotlin](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/resources/application.properties) profiles. The fixtures contain local test credentials only.

| Task | Default target and preconditions |
| --- | --- |
| `postgresTest` | PostgreSQL on `localhost:5432` with `test`. Also create `inventory` on the same server for the Quarkus multi-pool cases. Allow schema creation. |
| `mysqlTest` | MySQL on `localhost:3306/test`. |
| `mariadbTest` | MariaDB on `localhost:3307/test`. A separate port allows both servers to run together. |
| `sqlserverTest` | SQL Server on `localhost:1433` with database `test`. |
| `oracleTest` | Oracle service `localhost:1521/FREEPDB1` with the fixture user and space for schema objects. Check the different Vert.x and R2DBC URL forms. |
| `h2Test` | In-memory H2. No external server. |
| `postgresMysqlTest`, `mysqlMariadbTest` | Quarkus Java cross-database cases. Bring up both named servers. |

Select one adapter with a qualified task, for example `./gradlew :jimmer-reactive-r2dbc:postgresTest`. A root selector such as `./gradlew postgresTest` also finds matching framework and Kotlin tasks. Live suites rerun on each invocation and missing databases fail the run. Check [driver coverage](drivers.md) before assuming every example has every task.

## How to add coverage

- Place tests under `src/test/java` or `src/test/kotlin`. Group by behavior for ordinary cases. The registered task name selects a lowercase database package, for example `postgres`, `postgresdriver` or `postgresmysql`.
- Put a reusable Java model or shared driver assertion in [SQL test fixtures](../jimmer-reactive-sql/src/testFixtures). Put shared KSP models in [Kotlin test fixtures](../jimmer-reactive-sql-kotlin/src/testFixtures). Keep application-specific models and configuration in their own application.
- Reuse [database contracts](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/DatabaseTests.java) for common behavior. Put native SQL, parameter types and DDL specific to one driver in that driver's tests. Assert the query, data and cleanup visible to a reactive consumer.
- Keep an ordinary test that runs without an optional driver when testing class loading. The adapter suites compile together, then select the driver on the isolated runtime classpath. Quarkus builds one shared application per project and selects pools via test profiles.
- For HTTP behavior use the [Mutiny contract](../quarkus-jimmer-reactive/runtime/src/testFixtures/java/io/github/flynndi/jimmer/reactive/quarkus/it/fixture/AbstractJimmerHttpTest.java) or the [WebFlux contract](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures/java/io/github/flynndi/jimmer/reactive/spring/AbstractBookWebFluxTest.java). Exercise generated models and response serialization across the HTTP boundary.
- For transaction changes, cover commit, rollback, cancellation and reuse of a one-connection pool. For streaming, test partial demand, late failures, cleanup and the final incomplete batch. See [streaming verification](streaming.md#verification).
- For a public API change, check the [client parity tests](architecture.md#extending-a-query-operation) and compile real consumers with the official processors. Preserve precompiled Kotlin expression linkage.

## Build and packaging checks

- `spotlessCheck` verifies Java, Kotlin and Kotlin Gradle files. `spotlessApply` rewrites them. The aggregate `build` task schedules formatting before source consumers. Prefer focused verification when a working tree contains unrelated edits.
- [CheckDatabaseDependencies](../buildSrc/src/main/kotlin/CheckDatabaseDependencies.kt) inspects registered classpaths, generated POMs and Gradle module metadata. It checks driver isolation, framework dependencies, fixture leakage and Kotlin's SQL exclusion without publishing. It does not prove an artifact is available from a remote repository.
- Build native programs separately with a compatible GraalVM installation. [Quarkus native smoke](../quarkus-jimmer-reactive/native-smoke/build.gradle.kts) chooses a single client via `-PsmokeDbKind`. [Spring native examples](../jimmer-reactive-spring-boot/build.gradle.kts) select an AOT driver via `-PnativeDatabase`. Supply matching runtime database settings and exercise the executable after compilation.

```sh
./gradlew :quarkus-jimmer-reactive:native-smoke:quarkusBuild \
  -Dquarkus.native.enabled=true -Dquarkus.package.jar.enabled=false -PsmokeDbKind=postgresql
./gradlew -Pnative -PnativeDatabase=postgresql :jimmer-reactive-spring-boot:integration-tests-java:nativeCompile
```

## Reading the results

Use the selected module's `build/test-results/<task>/TEST-*.xml` or `build/reports/tests/<task>/index.html`. Ignore reports from tasks outside the run. Distinguish executed, up-to-date and skipped tests. After a retry, identify the failed tasks and use their final reports only once. Report JVM runs, native compilation and native execution separately.

## Publishing a release

[Release](../.github/workflows/release.yml) starts on a version tag push. Only the owner of `flynndi/jimmer-reactive` can publish or re-run a publication. GitHub identifies the account that pushes the tag, independently of the Git author or tagger. A branch push, a moved or deleted tag, and a manual CI run cannot publish.

### Configure GitHub once

Add the following [repository secrets](https://github.com/flynndi/jimmer-reactive/settings/secrets/actions) under **Settings → Secrets and variables → Actions**. Use a [Central Portal user token](https://central.sonatype.org/publish/generate-portal-token/) authorized for `io.github.flynndi`. Keep the values out of the repository and workflow logs.

| Secret | Value |
| --- | --- |
| `MAVEN_CENTRAL_USERNAME` | Username from the token pair |
| `MAVEN_CENTRAL_PASSWORD` | Password from the same token pair |
| `SIGNING_KEY` | Complete ASCII-armored OpenPGP private signing key, including the header, footer and line breaks |
| `SIGNING_PASSWORD` | Passphrase if the signing key is encrypted |
| `SIGNING_KEY_ID` | Optional signing key ID, for example to select a signing subkey |

GitHub supplies the token for release notes. Only the GitHub Release job gets `contents: write`. The owner check applies to this workflow. Review access to repository secrets before granting anyone permission to push other workflows.

### Publish one version

1. Set `VERSION` in [gradle.properties](../gradle.properties), update both README examples and push the release commit to `main`. Wait for [CI](../.github/workflows/ci.yml) to pass on that exact commit.
2. From the tested commit on `main`, push **one** tag. For `VERSION=0.2.0-preview` both `0.2.0-preview` and `v0.2.0-preview` are valid. Snapshot versions are rejected.

```sh
version=$(sed -n 's/^VERSION=//p' gradle.properties)
git tag -a "$version" -m "Release $version"
git push --no-follow-tags origin "refs/tags/$version:refs/tags/$version"
```

3. Monitor [Release runs](https://github.com/flynndi/jimmer-reactive/actions/workflows/release.yml). The tag must resolve to a first-parent commit on `main`. The workflow waits for the existing `main` push checks, signs all seven libraries in one `publishAndReleaseToMavenCentral` invocation, then creates a GitHub Release with generated notes after Central confirms publication. A version with a suffix such as `-preview` becomes a GitHub pre-release.

If only the GitHub Release job fails, choose **Re-run failed jobs**. If the Central job times out, check the [Central Portal](https://central.sonatype.com/publishing/deployments) before retrying. A published Maven version cannot be replaced.
