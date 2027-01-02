/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.io.File
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.time.Duration

val airflowSupervisorSchemaVersion: String by project

plugins {
    `java-library`
    `java-test-fixtures`
    id("airflow-jvm-conventions")
    id("airflow-publish")
    id("org.jetbrains.dokka") version "2.3.0"
    id("org.jetbrains.dokka-javadoc") version "2.3.0"
    // jsonschema2pojo 1.3.3 targets Java 17:
    // https://github.com/joelittlejohn/jsonschema2pojo/blob/jsonschema2pojo-1.3.3/jsonschema2pojo-gradle-plugin/build.gradle#L45-L48
    id("org.jsonschema2pojo") version "1.2.2"
    kotlin("plugin.serialization") version "2.4.21"
}

val schemaInput = layout.projectDirectory.file("schema/schema.json")
val pointersDir = layout.buildDirectory.dir("schema-pointers/main")
val jsonSchemaPackage = "org.apache.airflow.sdk.execution.comm"
val schemaModelsDir = layout.buildDirectory.dir("generate-resources/main/src/main/java")
val discriminatorDir = layout.buildDirectory.dir("generated-resources/main/src/main/kotlin")
val dagSchemaInput = layout.projectDirectory.file("schema/dag-schema.json")
val dagDslDir = layout.buildDirectory.dir("generated-resources/dsl/src/main/kotlin")

dependencies {
    compileOnly("com.github.spotbugs:spotbugs-annotations:4.10.5")
    compileOnly("javax.annotation:javax.annotation-api:1.3.2")

    implementation("com.fasterxml.jackson.core:jackson-annotations:2.23")
    implementation("com.fasterxml.jackson.core:jackson-core:2.22.4")
    implementation("com.fasterxml.jackson.core:jackson-databind:2.22.4")
    implementation("com.fasterxml.jackson.dataformat:jackson-dataformat-yaml:2.22.4")
    implementation("com.fasterxml.jackson.datatype:jackson-datatype-jsr310:2.22.4")
    implementation("com.xenomachina:kotlin-argparser:2.0.7")
    implementation("io.ktor:ktor-network:3.6.1")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.13.0")
    implementation("org.msgpack:msgpack-core:0.9.12")
    implementation("org.msgpack:jackson-dataformat-msgpack:0.9.12")

    testImplementation(kotlin("test"))
    // Must match jackson-databind's minor version, or the module fails to register.
    testImplementation("com.fasterxml.jackson.module:jackson-module-scala_2.13:2.22.4")
    testImplementation("com.squareup.okhttp3:mockwebserver:4.12.1")
}

// jsonSchema2Pojo does not accept the single JSON Schema file directly.
// It needs a list of schema files, each containing a "$ref" pointer to
// a $def. This task walks over all $ref items in the Supervisor Schema
// file and generates one JSON file with $ref for each one.
abstract class GeneratePointersTask : DefaultTask() {
    @get:InputFile
    abstract val schemaFile: RegularFileProperty

    @get:OutputDirectory
    abstract val targetDirectory: DirectoryProperty

    @TaskAction
    fun generate() {
        val srcFile = schemaFile.get().asFile
        val outDir =
            targetDirectory.get().asFile.also {
                it.deleteRecursively()
                it.mkdirs()
            }

        srcFile.copyTo(outDir.resolve(srcFile.name), overwrite = true)

        com.fasterxml.jackson.databind
            .ObjectMapper()
            .readTree(srcFile)
            .path("\$defs")
            .fieldNames()
            .forEach { type ->
                outDir
                    .resolve("$type.json")
                    .writeText("""{"${"$"}ref": "${srcFile.name}#/${"$"}defs/$type"}""" + "\n")
            }
    }
}

// Generate a name->class mapping of known jsonSchema2Pojo models.
// This is needed for type discrimination in the MessagePack decoder.
abstract class GenerateDiscriminatorTask : DefaultTask() {
    @get:Input
    abstract val modelPackage: Property<String>

    @get:InputFile
    abstract val schemaFile: RegularFileProperty

    @get:OutputDirectory
    abstract val targetDirectory: DirectoryProperty

    @TaskAction
    fun generate() {
        data class Entry(
            val wireType: String,
            val className: String,
        )

        val entries =
            buildList {
                com.fasterxml.jackson.databind
                    .ObjectMapper()
                    .readTree(schemaFile.get().asFile)
                    .path("\$defs")
                    .fields()
                    .forEach { (className, def) ->
                        val constNode = def.path("properties").path("type").path("const")
                        if (!constNode.isMissingNode && !constNode.isNull) {
                            add(Entry(constNode.asText(), className))
                        }
                    }
            }.sortedBy { it.className }

        val outDir =
            targetDirectory
                .get()
                .asFile
                .resolve("org/apache/airflow/sdk/execution/comm")
                .also { it.mkdirs() }

        outDir.resolve("Discriminator.kt").writeText(
            buildString {
                appendLine("package ${modelPackage.get()}")
                appendLine()
                appendLine("// Maps every wire `type` discriminator string to its generated model class.")
                appendLine("// Generated from the Supervisor Schema; do not edit by hand.")
                appendLine("internal object Discriminator {")
                appendLine("  val types: Map<String, Class<*>> =")
                appendLine("    mapOf(")
                entries.forEach { appendLine("      \"${it.wireType}\" to ${it.className}::class.java,") }
                appendLine("    )")
                appendLine("}")
            },
        )
    }
}

abstract class SyncSupervisorSchemaTask : DefaultTask() {
    @get:Input
    abstract val schemaVersion: Property<String>

    @get:Internal
    abstract val schemaFile: RegularFileProperty

    /** The Task SDK schema; missing outside the monorepo. */
    @get:Internal
    abstract val sourceFile: RegularFileProperty

    private fun apiVersionOf(file: File): String =
        if (file.exists()) {
            com.fasterxml.jackson.databind
                .ObjectMapper()
                .readTree(file)
                .path("api_version")
                .asText()
        } else {
            ""
        }

    @TaskAction
    fun sync() {
        val file = schemaFile.get().asFile
        val version = schemaVersion.get()
        val source = sourceFile.get().asFile
        if (apiVersionOf(source) == version) {
            if (file.exists() && file.readBytes().contentEquals(source.readBytes())) {
                logger.lifecycle("Supervisor Schema is up-to-date (api_version=$version).")
                return
            }
            logger.lifecycle("Refreshing Supervisor Schema from $source")
            file.parentFile.mkdirs()
            Files.copy(source.toPath(), file.toPath(), StandardCopyOption.REPLACE_EXISTING)
            return
        }
        val vendored = apiVersionOf(file)
        if (vendored != version) {
            throw GradleException(
                "${file.name} is api_version='$vendored' but airflowSupervisorSchemaVersion is '$version'",
            )
        }
        logger.lifecycle("Supervisor Schema is up-to-date (api_version=$version).")
    }
}

// Keep the vendored Dag serialization schema in sync with the monorepo copy.
// The vendored file makes standalone (source-release) builds work; in-repo
// builds refresh it from airflow-core, and a prek hook guards against drift.
abstract class SyncDagSchemaTask : DefaultTask() {
    @get:Internal
    abstract val sourceFile: RegularFileProperty

    @get:Internal
    abstract val targetFile: RegularFileProperty

    // False for an ordinary in-repo build, which must keep refreshing the copy silently
    // so it does not break on a schema a developer is actively editing. True for the
    // prek hook, which passes -PfailOnDagSchemaDrift so a commit that leaves the
    // vendored copy behind fails instead of shipping unnoticed.
    @get:Internal
    abstract val failOnDagSchemaDrift: Property<Boolean>

    @TaskAction
    fun sync() {
        val src = sourceFile.get().asFile
        if (!src.exists()) {
            logger.lifecycle("Monorepo serialization schema not present; keeping vendored dag-schema.json.")
            return
        }
        val dst = targetFile.get().asFile
        if (dst.exists() && dst.readText() == src.readText()) {
            logger.lifecycle("Vendored dag-schema.json is up-to-date.")
            return
        }
        logger.lifecycle("Refreshing vendored dag-schema.json from ${src.path}")
        src.copyTo(dst, overwrite = true)
        if (failOnDagSchemaDrift.getOrElse(false)) {
            throw GradleException(
                "Vendored dag-schema.json was out of date and has been refreshed from ${src.path}. " +
                    "Review the diff and commit it.",
            )
        }
    }
}

// Generate the Dag-authoring DSL surface from the Dag serialization schema:
//
//  - org.apache.airflow.sdk.Airflow and its nested Dag / Task annotations,
//    whose configuration attributes mirror the scalar keys of the schema's
//    "dag" and "operator" definitions (the annotation processor lowers
//    explicitly-set attributes into DagDef.config / TaskDef.config calls), and
//  - org.apache.airflow.sdk.internal.SchemaFields, the key -> type table that
//    DagDef.config / TaskDef.config validate against at registration time.
//
// Field selection mirrors the Go SDK's TaskSpec generator: scalar properties
// only (string/integer/number/boolean plus timedelta/datetime refs),
// serializer-owned keys skipped ("_"-prefixed, schema-required, "has_on_"
// callbacks), and a documented exclusion list for Python-only concerns. An
// exclusion entry that stops matching an eligible key fails generation, so
// the list cannot go stale.
abstract class GenerateDagDslTask : DefaultTask() {
    @get:InputFile
    abstract val schemaFile: RegularFileProperty

    @get:OutputDirectory
    abstract val targetDirectory: DirectoryProperty

    private data class DslField(
        val key: String,
        val attribute: String,
        val fieldType: String,
        val attrType: String,
        val attrDefault: String,
        val doc: String,
        val notBlank: Boolean = false,
        val deprecated: String? = null,
    )

    // Schema keys whose value cannot be blank, in every table that holds them.
    private val notBlankKeys = setOf("queue")

    // Schema keys that shipped as attributes and now do nothing, with what to say about them. Removing one would
    // break compilation in a minor release, so each stays until the next major one.
    private val deprecatedKeys =
        mapOf(
            "map_index_template" to
                "Nothing renders the template, so the value is dropped; use Client.setRenderedMapIndex.",
        )

    private fun constrained(fields: List<DslField>): List<DslField> =
        fields.map { field ->
            field
                .let { if (it.key in notBlankKeys) it.copy(notBlank = true) else it }
                .let { if (it.key in deprecatedKeys) it.copy(deprecated = deprecatedKeys.getValue(it.key)) else it }
        }

    private fun camelCase(key: String): String =
        key
            .split('_')
            .filter { it.isNotEmpty() }
            .mapIndexed { i, seg ->
                if (i == 0) seg else seg.replaceFirstChar(Char::uppercase)
            }.joinToString("")

    private fun quote(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

    private fun resolveField(
        key: String,
        prop: com.fasterxml.jackson.databind.JsonNode,
        typeOverride: String?,
    ): DslField? {
        val ref = prop.path("\$ref").asText("").substringAfterLast('/')
        val schemaType =
            when {
                ref == "timedelta" -> "timedelta"
                ref == "datetime" -> "datetime"
                ref.isNotEmpty() -> return null
                prop.path("type").isTextual -> prop.path("type").asText()
                else -> return null
            }
        val default = prop.path("default")
        val defaultJson = if (default.isMissingNode || default.isNull) null else default.toString()
        val attribute = camelCase(key)
        return when (schemaType) {
            "string" ->
                DslField(
                    key,
                    attribute,
                    "STRING",
                    "String",
                    quote(default.asText("")),
                    "Airflow's `$key` setting.",
                )
            "boolean" ->
                DslField(
                    key,
                    attribute,
                    "BOOLEAN",
                    "Boolean",
                    default.asBoolean(false).toString(),
                    "Airflow's `$key` setting.",
                )
            "integer", "number" ->
                if (typeOverride == "Double") {
                    DslField(
                        key,
                        attribute,
                        "NUMBER",
                        "Double",
                        if (defaultJson != null) default.asDouble().toString() else "-1.0",
                        "Airflow's `$key` setting.",
                    )
                } else {
                    DslField(
                        key,
                        attribute,
                        "INTEGER",
                        "Int",
                        if (defaultJson != null) default.asInt().toString() else "-1",
                        "Airflow's `$key` setting.",
                    )
                }
            "timedelta" ->
                DslField(
                    key,
                    attribute,
                    "TIMEDELTA",
                    "String",
                    if (defaultJson != null) {
                        quote(Duration.ofSeconds(default.asLong()).toString())
                    } else {
                        quote("")
                    },
                    "Airflow's `$key` setting; an ISO-8601 duration such as `\"PT5M\"`.",
                )
            "datetime" ->
                DslField(
                    key,
                    attribute,
                    "DATETIME",
                    "String",
                    quote(""),
                    "Airflow's `$key` setting; an ISO-8601 date-time such as `\"2026-01-01T00:00:00Z\"`.",
                )
            "array" ->
                if (prop.path("items").path("type").asText("") == "string" || key == "tags") {
                    DslField(
                        key,
                        attribute,
                        "STRING_ARRAY",
                        "Array<String>",
                        "[]",
                        "Airflow's `$key` setting.",
                    )
                } else {
                    null
                }
            else -> null
        }
    }

    @TaskAction
    fun generate() {
        // Keys left out of the generated @Airflow.Task attributes and SchemaFields.TASK: Python-only
        // "operator" keys, keys a method or annotation of their own sets (is_setup through
        // @Airflow.Setup, returns_dag_result through @Airflow.Result), and on_failure_fail_dagrun,
        // which only a teardown takes.
        val excludedTaskKeys =
            setOf(
                "doc",
                "doc_json",
                "doc_yaml",
                "doc_rst",
                "allow_nested_operators",
                "multiple_outputs",
                "start_from_trigger",
                "is_setup",
                "is_teardown",
                "on_failure_fail_dagrun",
                "returns_dag_result",
                // The flag marks a task that has a retry policy, so an author cannot set it.
                "has_retry_policy",
                // Edges come from before/after, never from configuration.
                "downstream_task_ids",
            )
        // Dag-level keys exposed for configuration, mirroring the Go SDK's
        // hand-curated DagSpec field list. "schedule" is virtual: the schema
        // models it as the serializer-owned "timetable" object.
        val dagAllowlist =
            listOf(
                "description",
                "dag_display_name",
                "doc_md",
                "start_date",
                "end_date",
                "dagrun_timeout",
                "tags",
                "max_active_tasks",
                "max_active_runs",
                "max_consecutive_failed_dag_runs",
                "catchup",
                "fail_fast",
                "render_template_as_native_obj",
                "disable_bundle_versioning",
                "is_paused_upon_creation",
            )

        val root =
            com.fasterxml.jackson.databind
                .ObjectMapper()
                .readTree(schemaFile.get().asFile)
        val dagProps = root.path("definitions").path("dag").path("properties")
        val operator = root.path("definitions").path("operator")
        val operatorRequired = operator.path("required").map { it.asText() }.toSet()

        val dagFields =
            buildList {
                add(
                    DslField(
                        "schedule",
                        "schedule",
                        "STRING",
                        "String",
                        quote(""),
                        "`\"@once\"`, `\"@continuous\"`, a cron expression, or empty for no schedule.",
                    ),
                )
                // The schema has no Dag-level queue; a Python Dag sets one through default_args instead.
                // Every task of a Java Dag runs on the Java coordinator, so one queue on the Dag routes all of them there.
                if (!dagProps.path("queue").isMissingNode) {
                    throw GradleException("The schema now has a Dag-level 'queue'; resolve it from the schema instead")
                }
                add(
                    DslField(
                        "queue",
                        "queue",
                        "STRING",
                        "String",
                        quote(""),
                        "Queue each task of the Dag runs on, unless the task sets its own `queue`. It cannot be blank.",
                    ),
                )
                dagAllowlist.forEach { key ->
                    val prop = dagProps.path(key)
                    if (prop.isMissingNode) {
                        throw GradleException("Dag allowlist key '$key' is missing from the schema; update the allowlist")
                    }
                    add(
                        resolveField(key, prop, null)
                            ?: throw GradleException("Dag allowlist key '$key' is not a scalar the DSL can express"),
                    )
                }
            }.let(::constrained)

        val excludedSeen = mutableSetOf<String>()
        val taskFields =
            buildList {
                operator.path("properties").fields().forEach { (key, prop) ->
                    val serializerOwned =
                        key.startsWith("_") || key in operatorRequired || key.startsWith("has_on_")
                    if (serializerOwned) return@forEach
                    if (key in excludedTaskKeys) {
                        excludedSeen += key
                        return@forEach
                    }
                    // retry_exponential_backoff is "number" with an integral
                    // default, but Python declares it float (a backoff
                    // multiplier), so the mechanical mapping would pick Int.
                    val override = if (key == "retry_exponential_backoff") "Double" else null
                    resolveField(key, prop, override)?.let { add(it) }
                }
            }.let(::constrained)
        // Only a teardown has on_failure_fail_dagrun, and a teardown has no trigger_rule: it always gets
        // all_done_setup_success. So @Airflow.Teardown has the attributes of @Airflow.Task, with the
        // one swapped for the other.
        val onFailureFailDagrun =
            resolveField("on_failure_fail_dagrun", operator.path("properties").path("on_failure_fail_dagrun"), null)
                ?.takeIf { it.fieldType == "BOOLEAN" }
                ?: throw GradleException("on_failure_fail_dagrun is missing from the schema or is not a boolean")
        val teardownFields = taskFields.filter { it.key != "trigger_rule" } + onFailureFailDagrun
        (excludedTaskKeys - excludedSeen).takeIf { it.isNotEmpty() }?.let {
            throw GradleException("Excluded task keys match no eligible schema property; remove or fix: $it")
        }
        // "id" and "to" name the annotations' structural attributes, so a schema
        // key camel-casing to one would silently shadow it.
        (dagFields + taskFields).firstOrNull { it.attribute in setOf("id", "to") }?.let {
            throw GradleException("Schema key '${it.key}' collides with a structural annotation attribute")
        }

        val outDir = targetDirectory.get().asFile.also { it.deleteRecursively() }

        fun attrLines(fields: List<DslField>): String =
            fields.joinToString("\n") { f ->
                val deprecation = f.deprecated?.let { "    @Deprecated(${quote(it)})\n" } ?: ""
                "    /** ${f.doc} */\n$deprecation    val ${f.attribute}: ${f.attrType} = ${f.attrDefault},"
            }

        outDir.resolve("org/apache/airflow/sdk").apply { mkdirs() }.resolve("Airflow.kt").writeText(
            """
            |package org.apache.airflow.sdk
            |
            |// Generated from the Dag serialization schema (sdk/schema/dag-schema.json); do not edit by hand.
            |
            |/**
            | * Container for the annotation-based Dag-authoring API.
            | *
            | * Annotating a class with [Dag] generates a `<Class>Builder` whose static
            | * `build()` returns the [DagDef] to add to a [Bundle], and a `<Class>Deps`
            | * wiring view for the class's [Deps] class to implement.
            | *
            | * Example:
            | *
            | * ```java
            | * @Airflow.Dag(id = "my_pipeline", schedule = "@daily")
            | * public class MyPipeline {
            | *
            | *     @Airflow.Task(id = "extract", retries = 2)
            | *     public long extract(Client client) { ... }
            | *
            | *     @Airflow.Task(id = "transform")
            | *     public long transform(Client client, long extracted) { ... }
            | *
            | *     @Airflow.Deps
            | *     static class Wiring implements MyPipelineDeps {
            | *       void depends() { transform(extract()); }
            | *     }
            | * }
            | * ```
            | *
            | * A task method's data parameters, meaning every parameter other than the
            | * injected [Client] and [Context], receive by position the inputs the
            | * [Deps] class wired. For a task the Python Dag file declares with `@task.stub`,
            | * the arguments bound at that call site take their place. Keyword
            | * arguments bind by name instead through a single [TaskInput] parameter.
            | */
            |class Airflow internal constructor() {
            |  /**
            |   * Annotation to automate a Dag-builder pattern.
            |   *
            |   * When applied on a class Foo, this generates a FooBuilder class with a
            |   * static build method to create the Dag structure automatically.
            |   *
            |   * Configuration attributes are Airflow's own Dag settings; only
            |   * attributes written explicitly at the use site are applied, so
            |   * Airflow's own defaults apply to everything left out.
            |   */
            |  @Target(AnnotationTarget.CLASS)
            |  @MustBeDocumented
            |  annotation class Dag(
            |    /** Dag ID. Empty derives it from the annotated class's name. */
            |    val id: String = "",
            |    /** Name of the generated builder class. Empty derives `<Class>Builder`. */
            |    val to: String = "",
            |${attrLines(dagFields)}
            |  )
            |
            |  /**
            |   * Annotation to automate task definition in a Dag-builder pattern.
            |   *
            |   * Configuration attributes are Airflow's own task settings; only
            |   * attributes written explicitly at the use site are applied.
            |   */
            |  @Target(AnnotationTarget.FUNCTION)
            |  @MustBeDocumented
            |  annotation class Task(
            |    /** Task ID. Empty derives it from the annotated function's name. */
            |    val id: String = "",
            |${attrLines(taskFields)}
            |  )
            |
            |  /**
            |   * Annotation to declare a setup task, which provisions what the tasks after it use.
            |   * It stands where [Task] does, inside a [TaskGroup] class too, and has [Task]'s
            |   * attributes. Airflow reads the task's role from the Dag, so the Dag run and
            |   * clearing treat it as a setup, as they do Python's `@setup`.
            |   *
            |   * ```java
            |   * @Airflow.Setup(id = "create_cluster")
            |   * public String createCluster() { return Clusters.start(); }
            |   * ```
            |   */
            |  @Target(AnnotationTarget.FUNCTION)
            |  @MustBeDocumented
            |  annotation class Setup(
            |    /** Task ID. Empty derives it from the annotated function's name. */
            |    val id: String = "",
            |${attrLines(taskFields)}
            |  )
            |
            |  /**
            |   * Annotation to declare a teardown task, which cleans up what a setup task provisioned.
            |   * It stands where [Task] does, inside a [TaskGroup] class too, and has [Task]'s
            |   * attributes, except that it has no `triggerRule`, because a teardown always gets
            |   * `all_done_setup_success`, and it has `onFailureFailDagrun`, which only a teardown has.
            |   *
            |   * A teardown pairs with the setup tasks upstream of it, whether the edge carries a value
            |   * or only orders the two, so a teardown whose parameter takes a setup's result, or that
            |   * runs `after` it, is paired with it.
            |   *
            |   * ```java
            |   * @Airflow.Teardown(id = "delete_cluster", onFailureFailDagrun = true)
            |   * public void deleteCluster(String clusterId) { Clusters.stop(clusterId); }
            |   * ```
            |   */
            |  @Target(AnnotationTarget.FUNCTION)
            |  @MustBeDocumented
            |  annotation class Teardown(
            |    /** Task ID. Empty derives it from the annotated function's name. */
            |    val id: String = "",
            |${attrLines(teardownFields)}
            |  )
            |
            |  /**
            |   * Marks a task method whose return value is part of the Dag run's result, as Python's
            |   * `@result` does. It goes on a method that [Task], [Setup] or [Teardown] declares, and
            |   * `GET /api/v2/dags/{dag_id}/dagRuns/{run_id}/wait?interval=1` then returns the value
            |   * under the task's ID:
            |   *
            |   * ```java
            |   * @Airflow.Result
            |   * @Airflow.Task(id = "total")
            |   * public long total(long rows) { return rows * 2; }
            |   * ```
            |   *
            |   * Beside [Mapped], the value is a list ordered by map index, which leaves out the instances
            |   * that pushed nothing. A mapped task with no instances has no entry in the result.
            |   *
            |   * A Dag built with [DagDef] calls `result()` on the task's handle instead. Beside [If],
            |   * [Switch] or [Until], on a method that returns a `TriggerDagRun` or on one inside a
            |   * [Loop] class, it fails the build. A task that sets `do_xcom_push` to `false` cannot be a
            |   * result either: the Dag then fails to load.
            |   */
            |  @Target(AnnotationTarget.FUNCTION)
            |  @MustBeDocumented
            |  annotation class Result
            |
            |  /**
            |   * Marks a task method whose `boolean` picks one of two tasks; the
            |   * other is skipped.
            |   *
            |   * The method is an ordinary task method that returns `boolean`. Its
            |   * wiring-view method returns a [ConditionRef] rather than a
            |   * [TaskRef], so each side is named where the Dag is wired:
            |   *
            |   * ```java
            |   * @Airflow.If(id = "has_rows")
            |   * public boolean hasRows(long rows) { return rows > 0; }
            |   *
            |   * @Airflow.Deps
            |   * static class Wiring implements EtlDeps {
            |   *   void depends() { hasRows(extract()).Then(load()).Else(reportEmpty()); }
            |   * }
            |   * ```
            |   *
            |   * The condition skips only the side not taken, so a task that runs
            |   * after both sides needs a trigger rule that tolerates one skipped
            |   * upstream, such as `none_failed_min_one_success`.
            |   *
            |   * Configuration attributes are [Task]'s, and apply to the deciding
            |   * task.
            |   */
            |  @Target(AnnotationTarget.FUNCTION)
            |  @MustBeDocumented
            |  annotation class If(
            |    /** Task ID. Empty derives it from the annotated function's name. */
            |    val id: String = "",
            |${attrLines(taskFields)}
            |  )
            |
            |  /**
            |   * Marks a task method that chooses one of several tasks to run;
            |   * every other one is skipped.
            |   *
            |   * The method returns the class the Dag's builder generated for the task it
            |   * chose, as `Class<? extends Task>`. Its wiring-view method returns a
            |   * [SwitchRef], so the cases are listed where the Dag is wired:
            |   *
            |   * ```java
            |   * @Airflow.Switch(id = "pick_path")
            |   * public Class<? extends Task> pickPath(long rows) {
            |   *   return rows > 1000 ? EtlBuilder.HandleLong.class : EtlBuilder.HandleShort.class;
            |   * }
            |   *
            |   * @Airflow.Deps
            |   * static class Wiring implements EtlDeps {
            |   *   void depends() { pickPath(extract()).Case(handleLong()).Case(handleShort()); }
            |   * }
            |   * ```
            |   *
            |   * A switch chooses exactly one case, so a task that runs after
            |   * several of them needs a trigger rule that tolerates a skipped
            |   * upstream, such as `none_failed_min_one_success`.
            |   *
            |   * Configuration attributes are [Task]'s, and apply to the deciding
            |   * task.
            |   */
            |  @Target(AnnotationTarget.FUNCTION)
            |  @MustBeDocumented
            |  annotation class Switch(
            |    /** Task ID. Empty derives it from the annotated function's name. */
            |    val id: String = "",
            |${attrLines(taskFields)}
            |  )
            |
            |  /**
            |   * Marks a method as the Java body of a task the Python Dag file
            |   * declares with `@task.stub`.
            |   *
            |   * This is not [Task] under another name. Python declares the task and
            |   * Java supplies only its body, so the handler names the pair it binds
            |   * to rather than an id it owns:
            |   *
            |   * ```java
            |   * @Airflow.TaskHandler(dag = "etl", task = "score")
            |   * public long score(Client client, long rows) { ... }
            |   * ```
            |   *
            |   * Register every handler a class holds with [Bundle.register]; there
            |   * is no [Dag] annotation on this surface, because the Dag is the
            |   * Python file's.
            |   *
            |   * @param dag Dag ID as declared in the Python Dag file.
            |   * @param task Task ID as declared by the `@task.stub` function. Empty
            |   *    derives it from the annotated method's name.
            |   */
            |  @Target(AnnotationTarget.FUNCTION)
            |  @MustBeDocumented
            |  annotation class TaskHandler(
            |    val dag: String,
            |    val task: String = "",
            |  )
            |
            |  /**
            |   * Marks the method that stops a task when Airflow asks the task to stop.
            |   *
            |   * The class the annotation processor generates for the task then
            |   * implements [StoppableTask]. The documentation of its `onKill` method
            |   * explains when the SDK calls this method. This method is called on the
            |   * object that runs the task method, so the two methods can share a
            |   * `volatile` field:
            |   *
            |   * ```java
            |   * private volatile String jobId;
            |   *
            |   * @Airflow.Task(id = "build_report", retries = 2)
            |   * public void buildReport(Context context) throws Exception {
            |   *   jobId = service.submit();
            |   *   if (context.isCancelled()) {
            |   *     service.cancel(jobId);
            |   *     throw new IllegalStateException("Airflow asked the task to stop");
            |   *   }
            |   *   service.waitFor(jobId); // Throws if the job fails or is cancelled.
            |   * }
            |   *
            |   * @Airflow.OnKill(task = "build_report")
            |   * public void stopReport() throws Exception {
            |   *   if (jobId != null) service.cancel(jobId);
            |   * }
            |   * ```
            |   *
            |   * The method can take a [Context] parameter. It cannot take any other
            |   * parameter, and it cannot be private, static or abstract. If a task
            |   * method only checks [Context.isCancelled] in a loop, this method can be
            |   * empty. The generated class checks for a stop request just before it
            |   * calls the task method, and fails the task if it finds a request.
            |   *
            |   * @param task ID of the task. The class that declares this method must
            |   *    also declare the task with [Task], [If], [Switch] or [TaskHandler].
            |   *    In a [TaskGroup] class, leave out the group's prefix. A task that
            |   *    triggers a Dag run has no body to stop, so it cannot have a method
            |   *    with this annotation.
            |   */
            |  @Target(AnnotationTarget.FUNCTION)
            |  @MustBeDocumented
            |  annotation class OnKill(
            |    val task: String,
            |  )
            |
            |  /**
            |   * Marks a static method of the [Dag] class that returns the params of the Dag
            |   * or of one of its tasks, as a `Map<String, Param>`.
            |   *
            |   * Annotation attributes have to be constants, so a map of params cannot be an
            |   * attribute. The generated builder calls the method instead. The trigger
            |   * form lists the params in the map's iteration order, and the Dag version's
            |   * hash depends on that order. A `LinkedHashMap` or a `SortedMap` keeps its
            |   * order, so use a `LinkedHashMap` to choose it. Any other map is sorted by
            |   * name, including a wrapper such as `Collections.unmodifiableMap(linked)`,
            |   * which loses its order. A param name cannot be empty.
            |   *
            |   * A Dag with a schedule cannot have a `Param.required()` param, as in Python:
            |   * serializing it fails, and Airflow shows an import error. The SDK does not
            |   * check a default against its schema, which Airflow does only when a run is
            |   * created, so a scheduled Dag with a default that does not match fails every run.
            |   *
            |   * ```java
            |   * @Airflow.Params
            |   * static Map<String, Param> params() {
            |   *   var params = new LinkedHashMap<String, Param>();
            |   *   params.put("region", Param.of("us").schema(Map.of("enum", List.of("us", "eu"))));
            |   *   params.put("owner", Param.required().schema(Map.of("type", "string")));
            |   *   return params;
            |   * }
            |   *
            |   * @Airflow.Params(task = "report")
            |   * static Map<String, Param> reportParams() {
            |   *   // One param, so there is no order to choose.
            |   *   return Map.of("dry_run", Param.of(false));
            |   * }
            |   * ```
            |   *
            |   * The method takes no parameters, is static and is not private, and its return type
            |   * is assignable to `Map<String, Param>`, such as `LinkedHashMap<String, Param>`.
            |   * A Dag class has at most one method for the Dag and one for each task. The
            |   * compiler reports an error on the method.
            |   *
            |   * @param task ID of the task whose own params the method returns, which override
            |   *    the Dag's for that task. A task inside a task group or a loop is named by its full
            |   *    dotted ID, such as `extract.load`. Empty means the Dag's params.
            |   */
            |  @Target(AnnotationTarget.FUNCTION)
            |  @MustBeDocumented
            |  annotation class Params(
            |    val task: String = "",
            |  )
            |
            |  /**
            |   * Marks the nested class that declares this Dag's task graph.
            |   *
            |   * Declare it as a `static` nested class that implements the generated
            |   * `<Dag>Deps` wiring view and has a no-argument `depends()` method.
            |   * Calling a view method registers its task; passing the handle one
            |   * returned into another call wires a data edge; `before` and `after`
            |   * wire an ordering-only one:
            |   *
            |   * ```java
            |   * @Airflow.Deps
            |   * static class Wiring implements EtlPipelineDeps {
            |   *   void depends() {
            |   *     var rows = extract();
            |   *     var loaded = load(transform(rows, lit(0.9)));
            |   *     rows.before(audit());
            |   *     report().after(loaded, audit());
            |   *   }
            |   * }
            |   * ```
            |   *
            |   * Every [Dag] class declares one, because the graph is what the Dag
            |   * owns. A class that supplies only task bodies, for a Dag a Python
            |   * file declares, carries [TaskHandler] instead.
            |   */
            |  @Target(AnnotationTarget.CLASS)
            |  @MustBeDocumented
            |  annotation class Deps
            |
            |  /**
            |   * Marks a nested class that groups the tasks declared inside it, as
            |   * Python's `TaskGroup` does.
            |   *
            |   * Declare it as a `static` nested class of the [Dag] class, or of
            |   * another [TaskGroup] class to nest one group in another. Everything it
            |   * declares carries its ID as a prefix, so `stage` in `Staging` is the
            |   * task `Staging.stage`:
            |   *
            |   * ```java
            |   * @Airflow.TaskGroup
            |   * static class Staging {
            |   *   @Airflow.Task
            |   *   public long stage(long rows) { ... }
            |   *
            |   *   @Airflow.TaskGroup(id = "checks")
            |   *   static class Checks {
            |   *     @Airflow.Task
            |   *     public void nulls(long staged) { ... }
            |   *   }
            |   * }
            |   * ```
            |   *
            |   * The wiring class reaches them through the generated view, where the
            |   * group is both a namespace and a point in the flow:
            |   * `staging().checks().nulls(staged)` and `extract().before(staging())`.
            |   *
            |   * @param id Group ID within its enclosing group. Empty derives it from
            |   *    the annotated class's name. Must contain only ASCII letters,
            |   *    digits, underscores, or dashes.
            |   */
            |  @Target(AnnotationTarget.CLASS)
            |  @MustBeDocumented
            |  annotation class TaskGroup(
            |    val id: String = "",
            |  )
            |
            |  /**
            |   * Marks a nested class as a task loop: a [TaskGroup] whose tasks run
            |   * again and again, up to [maxIterations] times, until its [Until]
            |   * method says stop:
            |   *
            |   * ```java
            |   * @Airflow.Loop(id = "refine", maxIterations = 10)
            |   * static class Refine {
            |   *   @Airflow.Task(id = "improve")
            |   *   public double improve(Loop<Metrics> loop) { ... }
            |   *
            |   *   @Airflow.Task(id = "evaluate")
            |   *   public Metrics evaluate(double estimate) { ... }
            |   *
            |   *   @Airflow.Until(id = "accurate_enough")
            |   *   public LoopDecision accurateEnough(Metrics result) { ... }
            |   * }
            |   * ```
            |   *
            |   * The loop's body ends in exactly one task, its terminal task, which
            |   * the SDK orders before the gate. A loop with no [Until] method runs
            |   * [maxIterations] times. A task method in the loop declares a
            |   * `Loop<T>` parameter, where `T` is the type the terminal task returns,
            |   * to read its iteration and the previous iteration's result. A task
            |   * outside the loop reads every iteration of a body task through an
            |   * `XComSequence<E>` parameter.
            |   *
            |   * @param id Group ID within its enclosing group. Empty derives it from
            |   *    the annotated class's name.
            |   * @param maxIterations The most iterations the loop runs. At least 1.
            |   */
            |  @Target(AnnotationTarget.CLASS)
            |  @MustBeDocumented
            |  annotation class Loop(
            |    val id: String = "",
            |    val maxIterations: Int,
            |  )
            |
            |  /**
            |   * Marks a task method as mapped: it runs once for each element of what its call passes to
            |   * `expand(...)` in the wiring class, as Python's `expand()` does, and the arguments left
            |   * unexpanded are the same for every instance, as Python's `partial()` makes them. It stands
            |   * beside [Task] and has no attributes of its own.
            |   *
            |   * ```java
            |   * @Airflow.Mapped
            |   * @Airflow.Task(id = "measure_file")
            |   * public long measureFile(String bucket, String path) { ... }
            |   *
            |   * @Airflow.Deps
            |   * static class Wiring implements EtlDeps {
            |   *   void depends() { measureFile(lit("raw"), expand(listFiles())); }
            |   * }
            |   * ```
            |   *
            |   * Its wiring-view method returns a `MappedTaskRef`. Passed plainly to a parameter declared
            |   * `XComSequence`, that handle is the results of every instance.
            |   */
            |  @Target(AnnotationTarget.FUNCTION)
            |  @MustBeDocumented
            |  annotation class Mapped
            |
            |  /**
            |   * Marks the gate of a [Loop]: the method that runs after each
            |   * iteration and decides whether another follows. It returns a
            |   * `LoopDecision`, or a `boolean` for a decision with no reason, and
            |   * takes the loop's terminal result as a data parameter, bound in
            |   * `depends()` like any other task's.
            |   *
            |   * Configuration attributes are [Task]'s, and apply to the gate task,
            |   * except that registration refuses `triggerRule`, `dependsOnPast`,
            |   * `startDate` and `endDate`, which would change when the gate runs.
            |   */
            |  @Target(AnnotationTarget.FUNCTION)
            |  @MustBeDocumented
            |  annotation class Until(
            |    /** Task ID. Empty derives it from the annotated function's name. */
            |    val id: String = "",
            |${attrLines(taskFields)}
            |  )
            |}
            |
            """.trimMargin(),
        )

        fun tableLines(fields: List<DslField>): String =
            fields.joinToString("\n") { f ->
                listOf(
                    "      \"${f.key}\" to",
                    "        Field(",
                    "          \"${f.key}\",",
                    "          \"${f.attribute}\",",
                    "          FieldType.${f.fieldType},",
                    "          ${f.notBlank},",
                    "        ),",
                ).joinToString("\n")
            }

        // The Field of one schema key, as a constructor call indented by [indent] spaces.
        fun fieldLiteral(
            f: DslField,
            indent: Int,
        ): String {
            val pad = " ".repeat(indent)
            return listOf(
                "${pad}Field(",
                "$pad  \"${f.key}\",",
                "$pad  \"${f.attribute}\",",
                "$pad  FieldType.${f.fieldType},",
                "$pad  ${f.notBlank},",
                "$pad)",
            ).joinToString("\n")
        }

        outDir.resolve("org/apache/airflow/sdk/internal").apply { mkdirs() }.resolve("SchemaFields.kt").writeText(
            """
            |package org.apache.airflow.sdk.internal
            |
            |// Generated from the Dag serialization schema (sdk/schema/dag-schema.json); do not edit by hand.
            |
            |/**
            | * Configuration keys accepted by `DagDef.config` and `TaskDef.config`,
            | * keyed by Dag serialization schema property name. Public so that the
            | * annotation processor can lower `@Airflow.Dag` / `@Airflow.Task`
            | * attributes onto the same tables; not user-facing API.
            | */
            |object SchemaFields {
            |  val DAG: Map<String, Field> =
            |    linkedMapOf(
            |${tableLines(dagFields)}
            |    )
            |
            |  val TASK: Map<String, Field> =
            |    linkedMapOf(
            |${tableLines(taskFields)}
            |    )
            |
            |  /**
            |   * The `on_failure_fail_dagrun` key of a task. It is not in [TASK], because only a teardown
            |   * takes it: `TaskDef.config` accepts it on a teardown, and `@Airflow.Teardown` has the attribute.
            |   */
            |  val ON_FAILURE_FAIL_DAGRUN: Field =
            |${fieldLiteral(onFailureFailDagrun, 4)}
            |}
            |
            """.trimMargin(),
        )
    }
}

val syncSupervisorSchema by tasks.registering(SyncSupervisorSchemaTask::class) {
    description = "Ensure the bundled Supervisor Schema is up-to-date with the Gradle property."
    schemaVersion = airflowSupervisorSchemaVersion
    schemaFile = schemaInput
    sourceFile = layout.projectDirectory.file("../../task-sdk/src/airflow/sdk/execution_time/schema/schema.json")
}

tasks.register<GenerateDiscriminatorTask>("generateDiscriminator") {
    dependsOn(syncSupervisorSchema)
    description = "Generate Discriminator to wire type strings to model classes"
    schemaFile = schemaInput
    modelPackage = jsonSchemaPackage
    targetDirectory = discriminatorDir
}

tasks.register<GeneratePointersTask>("generatePointers") {
    dependsOn(syncSupervisorSchema)
    description = "Generate pointer files for jsonSchema2Pojo"
    schemaFile = schemaInput
    targetDirectory = pointersDir
}

val syncDagSchema by tasks.registering(SyncDagSchemaTask::class) {
    description = "Refresh the vendored Dag serialization schema from the monorepo copy when present."
    sourceFile = layout.projectDirectory.file("../../airflow-core/src/airflow/serialization/schema.json")
    targetFile = dagSchemaInput
    // -PfailOnDagSchemaDrift carries no value, so presence (not content) is the signal.
    failOnDagSchemaDrift = providers.gradleProperty("failOnDagSchemaDrift").map { true }.orElse(false)
}

tasks.register<GenerateDagDslTask>("generateDagDsl") {
    dependsOn(syncDagSchema)
    description = "Generate the Airflow.Dag/Airflow.Task annotations and SchemaFields from the Dag serialization schema"
    schemaFile = dagSchemaInput
    targetDirectory = dagDslDir
}

val javadocJar by tasks.registering(Jar::class) {
    description = "Assembles Javadoc JAR from Dokka output"
    group = JavaBasePlugin.DOCUMENTATION_GROUP
    archiveClassifier.set("javadoc")
    from(tasks.named("dokkaGeneratePublicationJavadoc"))
}

jsonSchema2Pojo {
    setSource(listOf(pointersDir.get().asFile))
    targetPackage = jsonSchemaPackage
    targetDirectory = schemaModelsDir.get().asFile
    setAnnotationStyle("jackson")
    dateTimeType = "java.time.OffsetDateTime"
    generateBuilders = false
    includeAdditionalProperties = false
    includeConstructors = false
    includeHashcodeAndEquals = true
    includeJsr305Annotations = true
    includeToString = true
    initializeCollections = true
    removeOldOutput = true
    useTitleAsClassname = true
}

sourceSets {
    main {
        java.srcDir(tasks.named("generateJsonSchema2Pojo").map { schemaModelsDir })
        kotlin.srcDir(tasks.named("generateDiscriminator").map { discriminatorDir })
        kotlin.srcDir(tasks.named("generateDagDsl").map { dagDslDir })
    }
}

dokka {
    moduleVersion.set(project.version.toString())
    pluginsConfiguration.html {
        // Widens the narrow compatibility-matrix columns; see the comments in the file.
        customStyleSheets.from(layout.projectDirectory.file("dokka/matrix.css"))
    }
    dokkaSourceSets.configureEach {
        // Module-level documentation, including the generated Language SDK compatibility matrix.
        // Dokka rejects the file unless "# Module sdk" is its very first line, so module.md carries
        // the ASF license header just below the heading instead of above it.
        includes.from("module.md")
        // Suppress everything in 'execution' and 'internal' since they're
        // implementation detail: generated task classes call into them, so they
        // are public on the JVM, but no Dag author writes against them.
        perPackageOption {
            matchingRegex = """org\.apache\.airflow\.sdk\.execution.*"""
            suppress.set(true)
        }
        perPackageOption {
            matchingRegex = """org\.apache\.airflow\.sdk\.internal.*"""
            suppress.set(true)
        }
    }
}

java {
    withSourcesJar() // Required by Maven Central.
    // Do NOT call withJavadocJar(); we use Dokka to generate documentation. See javadocJar above.
}

tasks.named("generateJsonSchema2Pojo") {
    dependsOn("generatePointers")
}

tasks.named("compileKotlin") {
    dependsOn("generateJsonSchema2Pojo")
}

tasks.named("runKtlintCheckOverMainSourceSet") {
    dependsOn("generateJsonSchema2Pojo", "generateDiscriminator", "generateDagDsl")
}

tasks.matching { it.name.startsWith("dokkaGenerate") }.configureEach {
    dependsOn("generateJsonSchema2Pojo", "generateDiscriminator", "generateDagDsl")
}

tasks.withType<Jar> {
    dependsOn("generateJsonSchema2Pojo", "generateDiscriminator", "generateDagDsl")
    manifest {
        attributes(
            "Airflow-Supervisor-Schema-Version" to airflowSupervisorSchemaVersion,
        )
    }
}

tasks.withType<Test> {
    useJUnitPlatform()
}

publishing {
    publications {
        create<MavenPublication>("mavenJava") {
            artifactId = "airflow-sdk"
            from(components["java"])
            // test-fixtures are not published to Maven Central.
            suppressPomMetadataWarningsFor("testFixturesApiElements")
            suppressPomMetadataWarningsFor("testFixturesRuntimeElements")
            artifact(javadocJar)
            pom {
                name = "Apache Airflow Java SDK"
                description = "Java SDK for implementing Apache Airflow task logic on the JVM."
            }
        }
    }
}

// Prints the classpath that runs the conformance serializer, for
// scripts/ci/lang_sdk_serialization/check_java_sdk.py.
tasks.register("printConformanceClasspath") {
    dependsOn("testClasses")
    // Capture early to keep compatibility to the Gradle configuration cache.
    val classpath = sourceSets.test.get().runtimeClasspath
    doLast { println(classpath.asPath) }
}
