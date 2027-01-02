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

@file:Suppress("PLATFORM_CLASS_MAPPED_TO_KOTLIN")

package org.apache.airflow.sdk

import com.squareup.javapoet.ClassName
import com.squareup.javapoet.CodeBlock
import com.squareup.javapoet.FieldSpec
import com.squareup.javapoet.JavaFile
import com.squareup.javapoet.MethodSpec
import com.squareup.javapoet.ParameterizedTypeName
import com.squareup.javapoet.TypeName
import com.squareup.javapoet.TypeSpec
import com.squareup.javapoet.WildcardTypeName
import org.apache.airflow.sdk.internal.ArgValues
import org.apache.airflow.sdk.internal.DagSource
import org.apache.airflow.sdk.internal.Field
import org.apache.airflow.sdk.internal.FieldType
import org.apache.airflow.sdk.internal.GROUP_ID
import org.apache.airflow.sdk.internal.Loops
import org.apache.airflow.sdk.internal.PreparedTask
import org.apache.airflow.sdk.internal.Refs
import org.apache.airflow.sdk.internal.SchemaFields
import org.apache.airflow.sdk.internal.TaskArgs
import org.apache.airflow.sdk.internal.TypeRef
import org.apache.airflow.sdk.internal.ValueTask
import org.apache.airflow.sdk.internal.deriveJoinNodeIds
import org.apache.airflow.sdk.internal.foldArgName
import org.apache.airflow.sdk.internal.registrarName
import java.time.Duration
import java.time.OffsetDateTime
import java.time.format.DateTimeParseException
import javax.annotation.processing.AbstractProcessor
import javax.annotation.processing.ProcessingEnvironment
import javax.annotation.processing.RoundEnvironment
import javax.annotation.processing.SupportedAnnotationTypes
import javax.annotation.processing.SupportedSourceVersion
import javax.lang.model.SourceVersion
import javax.lang.model.element.AnnotationMirror
import javax.lang.model.element.AnnotationValue
import javax.lang.model.element.Element
import javax.lang.model.element.ElementKind
import javax.lang.model.element.ExecutableElement
import javax.lang.model.element.Modifier
import javax.lang.model.element.TypeElement
import javax.lang.model.element.VariableElement
import javax.lang.model.type.DeclaredType
import javax.lang.model.type.PrimitiveType
import javax.lang.model.type.TypeKind
import javax.lang.model.type.TypeMirror
import javax.lang.model.type.WildcardType
import javax.tools.Diagnostic
import java.lang.reflect.Modifier as ReflectModifier
import org.apache.airflow.sdk.internal.builderName as generatedBuilderName

/**
 * @suppress
 *
 * Annotation processor for [Airflow.Dag].
 *
 * This is registered as a standard javac processor via
 * `META-INF/services/javax.annotation.processing.Processor`; not intended to be
 * instantiated or referenced directly.
 *
 * For each class annotated with [Airflow.Dag], generates:
 *
 * - A `*Builder` class containing one inner class per [Airflow.Task]-annotated
 *   method (implementing [Task]), and a static `build()` that constructs the
 *   [DagDef], lowers every explicitly-written `@Airflow.Dag` attribute into a
 *   `DagDef.config` call, then runs the class's [Airflow.Deps] class and
 *   verifies it registered every task.
 * - A `*Deps` wiring-view interface whose methods mirror the task methods:
 *   injectable parameters ([Client],
 *   [Context]) are dropped, data parameters become [Arg]-typed inputs, and the
 *   return value becomes a [TaskRef]. Calling one registers the task with its
 *   explicitly-written `@Airflow.Task` attributes lowered into `TaskDef.config`
 *   calls; passing one call's handle to another wires the dependency edge and
 *   feeds the upstream's return-value XCom into the downstream's parameter,
 *   type-checked by javac through the [Arg] / [TaskRef] generics.
 *
 * In the generated `execute` bodies, a task's data parameters resolve against
 * the arg bindings the supervisor delivered for the run: flat parameters
 * through [TaskArgs], by their position among the data parameters, and
 * [TaskInput] fields through [ArgValues], by argument name. Non-`void` return values are
 * forwarded to `client.setXCom`. For a task with an [Airflow.OnKill] method, the processor
 * generates a [StoppableTask], which calls that method on the object that runs the task
 * method.
 */
@SupportedAnnotationTypes(
  "org.apache.airflow.sdk.Airflow.Dag",
  "org.apache.airflow.sdk.Airflow.Task",
  "org.apache.airflow.sdk.Airflow.Setup",
  "org.apache.airflow.sdk.Airflow.Teardown",
  "org.apache.airflow.sdk.Airflow.If",
  "org.apache.airflow.sdk.Airflow.Switch",
  "org.apache.airflow.sdk.Airflow.TaskGroup",
  "org.apache.airflow.sdk.Airflow.Loop",
  "org.apache.airflow.sdk.Airflow.Until",
  "org.apache.airflow.sdk.Airflow.TaskHandler",
  "org.apache.airflow.sdk.Airflow.Deps",
  "org.apache.airflow.sdk.Airflow.OnKill",
  "org.apache.airflow.sdk.Airflow.Params",
  "org.apache.airflow.sdk.Airflow.Result",
  "org.apache.airflow.sdk.Airflow.RetryPolicy",
)
@SupportedSourceVersion(SourceVersion.RELEASE_11)
class AirflowProcessor : AbstractProcessor() {
  override fun process(
    annotations: Set<TypeElement>,
    roundEnv: RoundEnvironment,
  ): Boolean {
    if (annotations.isEmpty()) return false
    roundEnv.getElementsAnnotatedWith(Airflow.Deps::class.java).forEach { el ->
      val owner = el.enclosingElement
      if (owner !is TypeElement || owner.getAnnotation(Airflow.Dag::class.java) == null) {
        processingEnv.messager.printMessage(
          Diagnostic.Kind.ERROR,
          "@Airflow.Deps class '${el.simpleName}' must be nested directly in an @Airflow.Dag class",
          el,
        )
      }
    }
    for ((annotation, spelling) in listOf(
      Airflow.TaskGroup::class.java to "@Airflow.TaskGroup",
      Airflow.Loop::class.java to "@Airflow.Loop",
    )) {
      roundEnv.getElementsAnnotatedWith(annotation).forEach { el ->
        val owner = el.enclosingElement
        val nested =
          owner is TypeElement &&
            (
              owner.getAnnotation(Airflow.Dag::class.java) != null ||
                owner.getAnnotation(Airflow.TaskGroup::class.java) != null ||
                owner.getAnnotation(Airflow.Loop::class.java) != null
            )
        if (!nested) {
          processingEnv.messager.printMessage(
            Diagnostic.Kind.ERROR,
            "$spelling class '${el.simpleName}' must be nested in an @Airflow.Dag class or in " +
              "an @Airflow.TaskGroup or @Airflow.Loop class",
            el,
          )
        }
      }
    }
    roundEnv.getElementsAnnotatedWith(Airflow.Until::class.java).forEach { el ->
      if ((el.enclosingElement as? TypeElement)?.getAnnotation(Airflow.Loop::class.java) == null) {
        processingEnv.messager.printMessage(
          Diagnostic.Kind.ERROR,
          "@Airflow.Until method '${el.simpleName}' must be declared directly in an @Airflow.Loop class, whose gate it is",
          el,
        )
      }
    }
    roundEnv.getElementsAnnotatedWith(Airflow.Params::class.java).forEach { el ->
      val owner = el.enclosingElement
      if (owner !is TypeElement || owner.getAnnotation(Airflow.Dag::class.java) == null) {
        processingEnv.messager.printMessage(
          Diagnostic.Kind.ERROR,
          "@Airflow.Params method '${el.simpleName}' must be declared in an @Airflow.Dag class",
          el,
        )
      }
    }
    roundEnv.getElementsAnnotatedWith(Airflow.Result::class.java).forEach { el ->
      checkResult(el)?.let { processingEnv.messager.printMessage(Diagnostic.Kind.ERROR, it, el) }
    }
    roundEnv.getElementsAnnotatedWith(Airflow.OnKill::class.java).filterIsInstance<ExecutableElement>().forEach { el ->
      runCatching { checkKillHook(el) }.onFailure { e ->
        processingEnv.messager.printMessage(Diagnostic.Kind.ERROR, e.message ?: "Unknown error", el)
      }
    }
    roundEnv.getElementsAnnotatedWith(Airflow.RetryPolicy::class.java).filterIsInstance<ExecutableElement>().forEach { el ->
      runCatching { checkRetryPolicy(el) }.onFailure { e ->
        processingEnv.messager.printMessage(Diagnostic.Kind.ERROR, e.message ?: "Unknown error", el)
      }
    }
    roundEnv
      .getElementsAnnotatedWith(Airflow.TaskHandler::class.java)
      .mapNotNull { it.enclosingElement as? TypeElement }
      .distinct()
      .forEach { el ->
        with(processingEnv) {
          runCatching {
            JavaFile
              .builder(elementUtils.getPackageOf(el).qualifiedName.toString(), buildHandlers(el))
              .build()
              .writeTo(filer)
          }.onFailure { e -> messager.printMessage(Diagnostic.Kind.ERROR, e.message ?: "Unknown error", el) }
        }
      }
    roundEnv.getElementsAnnotatedWith(Airflow.Dag::class.java).filterIsInstance<TypeElement>().forEach { el ->
      with(processingEnv) {
        runCatching {
          val packageName = elementUtils.getPackageOf(el).qualifiedName.toString()
          val scope = collectScope(el, emptyList(), emptyList())
          checkIds(scope)
          val builderName =
            ClassName.get(
              packageName,
              generatedBuilderName(packageName, el.simpleName.toString(), dagAnnotation(el).to).substringAfterLast('.'),
            )
          val depsName = ClassName.get(packageName, "${el.simpleName}Deps")
          val deps = findDeps(el, depsName)
          checkViewNames(scope)
          val params = findParams(el, scope)
          JavaFile
            .builder(packageName, buildBuilder(el, scope, deps, builderName, params))
            .build()
            .writeTo(filer)
          JavaFile.builder(packageName, buildDeps(el, scope, builderName, depsName)).build().writeTo(filer)
        }.onFailure { e ->
          messager.printMessage(
            Diagnostic.Kind.ERROR,
            e.message ?: "Unknown error",
            (e as? ElementError)?.element ?: el,
          )
        }
      }
    }
    return true
  }

  /**
   * Why [el] cannot carry [Airflow.Result], or null when it can. The annotation marks a task that a
   * Java Dag declares with [Airflow.Task], [Airflow.Setup] or [Airflow.Teardown]. A condition, a switch
   * or a loop's gate cannot be a result, nor can a task in a loop's body, as Python's `@result` refuses
   * one, or a task that triggers another Dag, which returns no value. A task handler's task belongs to a
   * Python Dag, which marks it with `@result` itself.
   */
  private fun checkResult(el: Element): String? {
    val kinds = TaskKind.declaring.filter { kind -> el.annotationMirrors.any { it.names(kind.annotation) } }
    val other = kinds.firstOrNull { it !in TaskKind.result }
    val loop =
      generateSequence(el.enclosingElement) { it.enclosingElement }
        .filterIsInstance<TypeElement>()
        .firstOrNull { it.getAnnotation(Airflow.Loop::class.java) != null }
    return when {
      el.getAnnotation(Airflow.TaskHandler::class.java) != null ->
        "@Airflow.Result cannot go on task handler '${el.simpleName}'; its task belongs to the Python Dag, " +
          "so put @result on the @task.stub there"
      other != null ->
        "@Airflow.Result cannot go on ${other.spelling} method '${el.simpleName}'; only a task from " +
          "@Airflow.Task, @Airflow.Setup or @Airflow.Teardown can be a Dag result"
      kinds.isEmpty() ->
        "@Airflow.Result on '${el.simpleName}' needs @Airflow.Task, @Airflow.Setup or @Airflow.Teardown " +
          "beside it, to declare the task whose return value is the result"
      el is ExecutableElement && with(processingEnv) { isType(el.returnType, TRIGGER_TYPE) } ->
        "@Airflow.Result cannot go on '${el.simpleName}', which returns a TriggerDagRun; that task returns no " +
          "value, so it has no result"
      loop != null ->
        "@Airflow.Result cannot go on '${el.simpleName}', which is inside @Airflow.Loop class ${loop.simpleName}; " +
          "a task in a loop cannot be a Dag result, so publish the result through a task outside the loop"
      else -> null
    }
  }

  /**
   * Generates the registrar for a class of [Airflow.TaskHandler] methods: one
   * [Task] implementation per handler, and a `registerInto` that binds each to
   * the Dag and task the annotation names.
   *
   * There is no Dag to build here — the Python Dag file owns it — so this is a
   * registrar rather than a builder.
   */
  private fun buildHandlers(el: TypeElement): TypeSpec {
    require(el.enclosingElement !is TypeElement || Modifier.STATIC in el.modifiers) {
      "Nested class '${el.simpleName}' holding @Airflow.TaskHandler methods must be static"
    }
    val registrar =
      TypeSpec
        .classBuilder(registrarName(ClassName.get(el).reflectionName()).substringAfterLast('.'))
        .addModifiers(Modifier.PUBLIC, Modifier.FINAL)
        .addJavadoc(
          "Registers {@link \$T}'s task handlers against the Dags the Python file owns.\n",
          ClassName.get(el),
        )
    val registerInto =
      MethodSpec
        .methodBuilder("registerInto")
        .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
        .addParameter(BUNDLE_TYPE, "bundle")

    val names = mutableSetOf<String>()
    for (inner in el.enclosedElements) {
      if (inner !is ExecutableElement) continue
      val handler = inner.getAnnotation(Airflow.TaskHandler::class.java) ?: continue
      if (inner.isVarArgs) {
        throw IllegalArgumentException("Cannot create task from vararg function ${inner.simpleName}")
      }
      require(handler.dag.isNotBlank()) {
        "@Airflow.TaskHandler on '${inner.simpleName}' must name the Dag the Python file declares"
      }
      val taskId = handler.task.ifBlank { inner.simpleName.toString() }
      val decl = TaskDeclaration(inner, taskId, collectDataParams(inner), el, onKill = findKillHook(el, taskId))
      require(names.add(inner.simpleName.toString())) {
        "Class ${el.simpleName} overloads task-handler method '${inner.simpleName}'; a method's name is " +
          "the name of its generated task class, so rename one and keep its task id with " +
          "@Airflow.TaskHandler(task = \"${decl.id}\")"
      }
      registrar.addType(buildTask(decl))
      registerInto.addStatement(
        $$"bundle.register($S, $S, $L.class)",
        handler.dag,
        decl.id,
        decl.className,
      )
    }
    return registrar.addMethod(registerInto.build()).build()
  }

  private fun dagAnnotation(el: TypeElement): Airflow.Dag = el.getAnnotation(Airflow.Dag::class.java)!!

  private fun buildBuilder(
    el: TypeElement,
    scope: Scope,
    deps: TypeElement,
    builderName: ClassName,
    params: ParamMethods,
  ): TypeSpec {
    val declarations = scope.allTasks()
    val ann = dagAnnotation(el)

    val builderClass =
      TypeSpec
        .classBuilder(builderName)
        .addModifiers(Modifier.PUBLIC, Modifier.FINAL)

    val buildMethod =
      MethodSpec
        .methodBuilder("build")
        .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
        .returns(DAG_DEF_TYPE)
        .addStatement(
          $$"var dag = $T.declaredBy(new $T($S), $T.class)",
          DAG_SOURCE_TYPE,
          DAG_DEF_TYPE,
          ann.id.ifBlank { el.simpleName },
          ClassName.get(el),
        )
    explicitConfig(el, DAG_ANNOTATION, DAG_STRUCTURAL_ATTRIBUTES, SchemaFields.DAG).forEach { (key, value) ->
      buildMethod.addStatement($$"dag.config($S, $L)", key, value)
    }
    findRetryPolicy(el, "")?.let { buildMethod.addStatement($$"dag.retryPolicy($L)", retryPolicyCode(it)) }
    val taskIds = CodeBlock.join(declarations.map { CodeBlock.of($$"$S", it.id) }, ", ")
    val groupIds = CodeBlock.join(scope.allGroups().map { CodeBlock.of($$"$S", it.fullId) }, ", ")
    val loops = scope.allGroups().filter { it.maxIterations != null }
    // A Dag with params records its tasks first and sets the params after, then returns.
    val record = if (params.isEmpty) "return " else ""
    if (loops.isEmpty()) {
      buildMethod.addStatement(
        $$"$L$T.record(dag, $T.of($L), $T.of($L), new $T()::depends)",
        record,
        REFS_TYPE,
        LIST_TYPE,
        taskIds,
        LIST_TYPE,
        groupIds,
        ClassName.get(deps),
      )
    } else {
      val entries = CodeBlock.join(loops.map { CodeBlock.of($$"$T.entry($S, $L)", MAP_TYPE, it.fullId, it.maxIterations) }, ", ")
      buildMethod.addStatement(
        $$"$L$T.record(dag, $T.of($L), $T.of($L), $T.ofEntries($L), new $T()::depends)",
        record,
        REFS_TYPE,
        LIST_TYPE,
        taskIds,
        LIST_TYPE,
        groupIds,
        MAP_TYPE,
        entries,
        ClassName.get(deps),
      )
    }
    if (!params.isEmpty) {
      params.dag?.let { buildMethod.addStatement($$"$T.dagParams(dag, $T.$N())", REFS_TYPE, ClassName.get(el), it.simpleName) }
      params.tasks.forEach { (taskId, method) ->
        buildMethod.addStatement(
          $$"$T.taskParams(dag, $S, $T.$N())",
          REFS_TYPE,
          taskId,
          ClassName.get(el),
          method.simpleName,
        )
      }
      buildMethod.addStatement("return dag")
    }
    builderClass.addMethod(buildMethod.build())

    declarations.filterNot { it.kind == TaskKind.TRIGGER }.forEach { builderClass.addType(buildTask(it)) }
    return builderClass.build()
  }

  /**
   * The [Airflow.Params] methods of the Dag class [el]: the one that gives the Dag's params, and the one that
   * gives the params of each task.
   */
  private fun findParams(
    el: TypeElement,
    scope: Scope,
  ): ParamMethods {
    val taskIds = scope.allTasks().map { it.id }.toSet()
    var dag: ExecutableElement? = null
    val tasks = linkedMapOf<String, ExecutableElement>()
    el.enclosedElements.filterIsInstance<ExecutableElement>().forEach { method ->
      val ann = method.getAnnotation(Airflow.Params::class.java) ?: return@forEach
      checkParamsMethod(method)
      if (ann.task.isEmpty()) {
        if (dag != null) {
          throw ElementError(
            "Class ${el.simpleName} declares more than one @Airflow.Params method for the Dag",
            method,
          )
        }
        dag = method
      } else {
        if (ann.task !in taskIds) {
          throw ElementError(
            "@Airflow.Params method '${method.simpleName}' names task '${ann.task}', but Dag class " +
              "${el.simpleName} declares no such task; the tasks are ${taskIds.joinToString { "'$it'" }}",
            method,
          )
        }
        if (tasks.putIfAbsent(ann.task, method) != null) {
          throw ElementError(
            "Class ${el.simpleName} declares more than one @Airflow.Params method for task '${ann.task}'",
            method,
          )
        }
      }
    }
    return ParamMethods(dag, tasks)
  }

  /**
   * Rejects an [Airflow.Params] method the generated builder cannot call to get a `Map<String, Param>`, such as
   * one that throws a checked exception, naming the method as the culprit. A return type that is assignable to
   * it, such as `LinkedHashMap<String, Param>`, is fine.
   */
  private fun checkParamsMethod(method: ExecutableElement) {
    val name = method.simpleName
    if (Modifier.STATIC !in method.modifiers || Modifier.PRIVATE in method.modifiers) {
      throw ElementError(
        "@Airflow.Params method '$name' must be static and not private, because the generated builder calls it",
        method,
      )
    }
    if (method.parameters.isNotEmpty()) {
      throw ElementError("@Airflow.Params method '$name' must take no parameters", method)
    }
    val checked = method.thrownTypes.filterNot { isUnchecked(it) }
    if (checked.isNotEmpty()) {
      throw ElementError(
        "@Airflow.Params method '$name' must not throw checked exceptions, because the generated builder calls it " +
          "where they cannot be thrown: ${checked.joinToString()}",
        method,
      )
    }
    with(processingEnv) {
      val params = elementUtils.getTypeElement(PARAM_TYPE.canonicalName()).asType()
      val string = elementUtils.getTypeElement("java.lang.String").asType()
      val expected = typeUtils.getDeclaredType(elementUtils.getTypeElement("java.util.Map"), string, params)
      if (!typeUtils.isAssignable(method.returnType, expected)) {
        throw ElementError("@Airflow.Params method '$name' must return Map<String, Param>, not ${method.returnType}", method)
      }
    }
  }

  /**
   * Generates the Dag's wiring view: one default method per task, with the
   * injected arguments stripped, each data argument lifted to [Arg] and the
   * return lifted to [TaskRef].
   *
   * It is an interface so the `@Airflow.Deps` class can *implement* it and
   * keep its own `extends` free, and so the Dag class's real task methods --
   * which differ only in their injected arguments -- do not clash with it.
   */
  private fun buildDeps(
    el: TypeElement,
    scope: Scope,
    builderName: ClassName,
    depsName: ClassName,
  ): TypeSpec {
    val view =
      TypeSpec
        .interfaceBuilder(depsName)
        .addModifiers(Modifier.PUBLIC)
        .addSuperinterface(DEPS_TYPE)
        .addJavadoc(
          "Wiring view of {@link \$T}'s task methods, for declaring its task graph.\n\n" +
            "<p>Calling one registers its task with the Dag being built; passing the handle it\n" +
            "returned into another call feeds the upstream's output into that task's parameter\n" +
            "and wires the data edge. {@code before} and {@code after} wire an ordering-only edge.\n" +
            "<p>A task group is reached by calling it, and stands at either end of an edge:\n" +
            "{@code staging().stage(rows)} and {@code extract().before(staging())}.\n",
          ClassName.get(el),
        )
    val loopResults =
      scope.allTasks().filter { it.kind == TaskKind.TASK && it.inLoop }.mapNotNull { boxResult(it.method.returnType) }
    addScope(view, scope, builderName, depsName, loopResults)
    return view.build()
  }

  /** Adds one scope's task methods, and a nested interface plus accessor per group it holds. */
  private fun addScope(
    view: TypeSpec.Builder,
    scope: Scope,
    builderName: ClassName,
    viewName: ClassName,
    loopResults: List<TypeMirror>,
    inGroup: Boolean = false,
  ) {
    scope.tasks.forEach { decl -> viewMethods(decl, builderName, inGroup, loopResults).forEach(view::addMethod) }
    for (group in scope.groups) {
      val nested = viewName.nestedClass(group.element.simpleName.toString())
      view.addMethod(
        MethodSpec
          .methodBuilder(group.accessor)
          .addModifiers(Modifier.PUBLIC, Modifier.DEFAULT)
          .returns(nested)
          .addJavadoc("The task group {@code \$L}, and everything declared in it.\n", group.fullId)
          .addStatement($$"return new $T() {}", nested)
          .build(),
      )
      val groupView =
        TypeSpec
          .interfaceBuilder(nested)
          .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
          .addSuperinterface(GROUP_TYPE)
          .addJavadoc("Wiring view of the task group {@code \$L}.\n", group.fullId)
          .addMethod(
            MethodSpec
              .methodBuilder("groupId")
              .addAnnotation(Override::class.java)
              .addModifiers(Modifier.PUBLIC, Modifier.DEFAULT)
              .returns(String::class.java)
              .addStatement($$"return $S", group.fullId)
              .build(),
          )
      addScope(groupView, group.scope, builderName, nested, loopResults, inGroup = true)
      view.addType(groupView.build())
    }
  }

  /**
   * One task's methods on the wiring view: injected arguments stripped, inputs lifted to [Arg]. A task
   * with an [XComSequence] parameter gets a second method, which takes a loop body task's
   * [LoopTaskRef] there, so javac checks whichever reading the wiring declares. The second method is
   * generated only for a parameter that some loop body task of the Dag, returning one of
   * [loopResults], can feed, so the pair does not multiply where no loop task could be read.
   */
  private fun viewMethods(
    decl: TaskDeclaration,
    builderName: ClassName,
    inGroup: Boolean,
    loopResults: List<TypeMirror>,
  ): List<MethodSpec> {
    val sequences =
      decl.dataParams.filter { param ->
        with(processingEnv) { isSequence(param.type) } && loopResults.any { canFeedSequence(it, param.type) }
      }
    val asArgs = viewMethod(decl, builderName, inGroup) { inType(it.type) }
    if (sequences.isEmpty()) return listOf(asArgs)
    val asLoopRefs =
      viewMethod(decl, builderName, inGroup) { param ->
        if (param in sequences) {
          ParameterizedTypeName.get(LOOP_TASK_REF_TYPE, WildcardTypeName.subtypeOf(getSequenceElement(param.type)))
        } else {
          inType(param.type)
        }
      }
    return listOf(asArgs, asLoopRefs)
  }

  private fun viewMethod(
    decl: TaskDeclaration,
    builderName: ClassName,
    inGroup: Boolean,
    paramType: (DataParam) -> TypeName,
  ): MethodSpec {
    val returned = TypeName.get(decl.method.returnType).boxIfPossible()
    val method =
      MethodSpec
        .methodBuilder(decl.method.simpleName.toString())
        .addModifiers(Modifier.PUBLIC, Modifier.DEFAULT)
        .returns(
          when {
            decl.kind.refType != null -> decl.kind.refType
            decl.kind == TaskKind.TRIGGER || decl.kind == TaskKind.UNTIL -> ParameterizedTypeName.get(TASK_HANDLE_TYPE, VOID_TYPE)
            decl.inLoop -> ParameterizedTypeName.get(LOOP_TASK_REF_TYPE, returned)
            else -> ParameterizedTypeName.get(TASK_HANDLE_TYPE, returned)
          },
        )
    decl.dataParams.forEach { method.addParameter(paramType(it), it.name) }
    val def = taskDefCode(decl, CodeBlock.of($$"$T.$L", builderName, decl.className))
    // The view knows the group it belongs to, so the recorder is told where
    // the task goes instead of deriving it from the task's ID.
    val group = if (inGroup) CodeBlock.of("groupId()") else CodeBlock.of($$"$S", "")
    val loopTask = decl.kind == TaskKind.TASK && decl.inLoop
    val wrap = { call: CodeBlock ->
      when {
        decl.kind.refType != null -> CodeBlock.of($$"$T.of($L)", decl.kind.refType, call)
        loopTask -> CodeBlock.of($$"$T.of($L)", LOOP_TASK_REF_TYPE, call)
        else -> call
      }
    }
    if (decl.kind == TaskKind.UNTIL) {
      method.addStatement(
        $$"return $T.gate($L, $L, $T.of($L)$L)",
        REFS_TYPE,
        group,
        def,
        LIST_TYPE,
        CodeBlock.join(decl.dataParams.map { CodeBlock.of($$"$S", it.name) }, ", "),
        decl.dataParams.joinToString("") { ", ${it.name}" },
      )
    } else if (decl.dataParams.isEmpty()) {
      // A loop body task's handle is wrapped, so the call names the type javac would infer from the return.
      val node =
        if (loopTask) {
          CodeBlock.of($$"$T.<$T>node($L, $L)", REFS_TYPE, returned, group, def)
        } else {
          CodeBlock.of($$"$T.node($L, $L)", REFS_TYPE, group, def)
        }
      method.addStatement($$"return $L", wrap(node))
    } else {
      // The parameter names ride along so the serialized Dag can name each
      // argument, as the binding spec ADR-0007 defines requires.
      val callee = if (loopTask) CodeBlock.of($$"$T.<$T>call", REFS_TYPE, returned) else CodeBlock.of($$"$T.call", REFS_TYPE)
      method.addStatement(
        $$"return $L",
        wrap(
          CodeBlock.of(
            $$"$L($L, $L, $T.of($L), $L)",
            callee,
            group,
            def,
            LIST_TYPE,
            CodeBlock.join(decl.dataParams.map { CodeBlock.of($$"$S", it.name) }, ", "),
            decl.dataParams.joinToString { it.name },
          ),
        ),
      )
    }
    return method.build()
  }

  /**
   * Emits `new TaskDef(id, <classRef>.class)` with the explicitly-written
   * `@Airflow.Task` attributes lowered into chained `.config` calls.
   */
  private fun taskDefCode(
    decl: TaskDeclaration,
    classRef: CodeBlock,
  ): CodeBlock {
    val taskDef =
      CodeBlock
        .builder()
        .apply {
          if (decl.kind == TaskKind.TRIGGER && decl.role != null) {
            add(
              $$"$T.$L($S, new $T().$L())",
              TASK_DEF_TYPE,
              decl.role.factory,
              decl.id,
              ClassName.get(decl.owner),
              decl.method.simpleName,
            )
          } else if (decl.kind == TaskKind.TRIGGER) {
            add($$"new $T($S, new $T().$L())", TASK_DEF_TYPE, decl.id, ClassName.get(decl.owner), decl.method.simpleName)
          } else if (decl.kind == TaskKind.SETUP || decl.kind == TaskKind.TEARDOWN) {
            add($$"$T.$L($S, $L.class)", TASK_DEF_TYPE, decl.kind.factory, decl.id, classRef)
          } else {
            add($$"new $T($S, $L.class)", TASK_DEF_TYPE, decl.id, classRef)
          }
        }
    // A teardown also takes on_failure_fail_dagrun, which the generated task table leaves out. A
    // trigger declared as a setup or teardown reads the settings of the annotation it carries.
    val declared = decl.role ?: decl.kind
    val table =
      if (declared == TaskKind.TEARDOWN) {
        SchemaFields.TASK + (SchemaFields.ON_FAILURE_FAIL_DAGRUN.key to SchemaFields.ON_FAILURE_FAIL_DAGRUN)
      } else {
        SchemaFields.TASK
      }
    explicitConfig(decl.method, declared.annotation, TASK_STRUCTURAL_ATTRIBUTES, table).forEach { (key, value) ->
      taskDef.add($$".config($S, $L)", key, value)
    }
    val policy = findLocalTaskId(decl.method)?.let { findRetryPolicy(decl.owner, it) }
    if (policy != null && retryPolicyForm(policy) != RetryPolicyForm.FACTORY) {
      taskDef.add($$".retryPolicy($L)", retryPolicyCode(policy))
    }
    var code = taskDef.build()
    if (policy != null && retryPolicyForm(policy) == RetryPolicyForm.FACTORY) {
      // The wiring calls a task method once per use, so the factory runs when the task is registered.
      code = CodeBlock.of($$"$T.retryPolicyFactory($L, () -> $L)", REFS_TYPE, code, retryPolicyCode(policy))
    }
    if (decl.method.getAnnotation(Airflow.Result::class.java) != null) {
      code = CodeBlock.of($$"$T.returnsDagResult($L)", REFS_TYPE, code)
    }
    val sequences = decl.dataParams.filter { with(processingEnv) { isSequence(it.type) } }
    if (sequences.isNotEmpty()) {
      code =
        CodeBlock.of(
          $$"$T.readsSequences($L, $T.of($L))",
          REFS_TYPE,
          code,
          LIST_TYPE,
          CodeBlock.join(sequences.map { CodeBlock.of($$"$S", it.name) }, ", "),
        )
    }
    // Registration checks a Loop<T> against what the loop's terminal task returns.
    if (decl.inLoop && decl.kind != TaskKind.TRIGGER) {
      val loopParam = decl.method.parameters.firstOrNull { with(processingEnv) { isLoop(it.asType()) } }
      val loopValue =
        loopParam?.let { getLoopValueType(it.asType()) }?.let { CodeBlock.of($$"$T.class", getRawTypeName(it)) } ?: CodeBlock.of("null")
      code =
        CodeBlock.of(
          $$"$T.loopTypes($L, $T.class, $L)",
          REFS_TYPE,
          code,
          getRawTypeName(decl.method.returnType),
          loopValue,
        )
    }
    return code
  }

  /** [type], boxed, or null for `void`, whose task has no result to read. */
  private fun boxResult(type: TypeMirror): TypeMirror? =
    when {
      type.kind == TypeKind.VOID -> null
      type.kind.isPrimitive -> processingEnv.typeUtils.boxedClass(type as PrimitiveType).asType()
      else -> type
    }

  /** Whether a loop task returning [result] can feed [sequence], an `XComSequence<E>` parameter. */
  private fun canFeedSequence(
    result: TypeMirror,
    sequence: TypeMirror,
  ): Boolean {
    val element = (sequence as? DeclaredType)?.typeArguments?.singleOrNull() ?: return true
    if (element.kind == TypeKind.WILDCARD) return true
    return processingEnv.typeUtils.isAssignable(result, element)
  }

  /** The class of [type] without its type arguments, boxed, as a `.class` literal names it. */
  private fun getRawTypeName(type: TypeMirror): TypeName =
    if (type.kind == TypeKind.VOID) VOID_TYPE else TypeName.get(processingEnv.typeUtils.erasure(type)).boxIfPossible()

  /**
   * Maps a data parameter's declared type to its wiring-view input type,
   * `Arg<? extends T>` of the boxed type. A numeric parameter therefore takes
   * only its own type, so javac rejects wiring that could lose a value, such
   * as a `double` upstream into a `long` parameter. An `Object` parameter
   * takes any upstream, including a `void` task's handle, whose value is null.
   */
  private fun inType(paramType: TypeMirror): TypeName =
    ParameterizedTypeName.get(ARG_TYPE, WildcardTypeName.subtypeOf(TypeName.get(paramType).boxIfPossible()))

  /** The Dag's tasks and task groups, read from the class tree the author wrote. */
  private fun collectScope(
    el: TypeElement,
    path: List<String>,
    classPath: List<String>,
    inLoop: Boolean = false,
  ): Scope {
    val tasks = mutableListOf<TaskDeclaration>()
    for (inner in el.enclosedElements) {
      if (inner !is ExecutableElement) continue
      val declared =
        TaskKind.declaring.filter { kind -> inner.annotationMirrors.any { it.names(kind.annotation) } }
      if (declared.isEmpty()) continue
      val declaredKind =
        declared.singleOrNull()
          ?: throw IllegalArgumentException(
            "Method '${inner.simpleName}' carries ${declared.joinToString { it.spelling }}; a task is " +
              "declared by one of them alone",
          )
      // A task, setup or teardown method that hands back a TriggerDagRun declares what to trigger
      // rather than a body to run, so it is read when the Dag is built. A setup or teardown keeps
      // its role, as Python's as_setup and as_teardown give one to a TriggerDagRunOperator.
      val role = declaredKind.takeIf { it == TaskKind.SETUP || it == TaskKind.TEARDOWN }
      val triggers =
        (declaredKind == TaskKind.TASK || role != null) && with(processingEnv) { isType(inner.returnType, TRIGGER_TYPE) }
      val kind = if (triggers) TaskKind.TRIGGER else declaredKind
      require(kind != TaskKind.UNTIL || el.getAnnotation(Airflow.Loop::class.java) != null) {
        "@Airflow.Until method '${inner.simpleName}' must be declared directly in an @Airflow.Loop class, whose gate it is"
      }
      require(kind != TaskKind.UNTIL || tasks.none { it.kind == TaskKind.UNTIL }) {
        "Loop class ${el.simpleName} declares more than one @Airflow.Until method; a loop has one gate"
      }
      require(inLoop || inner.parameters.none { with(processingEnv) { isLoop(it.asType()) } }) {
        "Task method '${inner.simpleName}' declares a Loop parameter, but it is not in an @Airflow.Loop class"
      }
      val annotated = declaredId(inner, declaredKind)
      if (inner.isVarArgs) throw IllegalArgumentException("Cannot create task from vararg function ${inner.simpleName}")
      checkDeciderReturn(kind, inner)
      if (kind == TaskKind.TRIGGER) {
        require(inner.parameters.isEmpty()) {
          "${declaredKind.spelling} method '${inner.simpleName}' returns a TriggerDagRun, so it runs when the Dag " +
            "is built rather than when the task runs; it takes no parameters"
        }
        val checked = inner.thrownTypes.filterNot { isUnchecked(it) }
        require(checked.isEmpty()) {
          "${declaredKind.spelling} method '${inner.simpleName}' returns a TriggerDagRun, so it runs when the Dag " +
            "is built, where a checked exception cannot be thrown; it must not throw: ${checked.joinToString()}"
        }
      }
      val localId = annotated.ifBlank { inner.simpleName.toString() }
      require(tasks.none { it.method.simpleName.contentEquals(inner.simpleName) }) {
        "Class ${el.simpleName} overloads task method '${inner.simpleName}'; a method's name is the " +
          "name of its generated task class and of its wiring-view method, so rename one and keep its " +
          "task id with ${declaredKind.spelling}(id = \"$localId\")"
      }
      tasks +=
        TaskDeclaration(
          inner,
          (path + localId).joinToString("."),
          collectDataParams(inner),
          el,
          classPath,
          kind,
          findKillHook(el, localId),
          role,
          inLoop,
        )
    }

    val groups = mutableListOf<GroupDeclaration>()
    for (inner in el.enclosedElements.filterIsInstance<TypeElement>()) {
      val groupAnn = inner.getAnnotation(Airflow.TaskGroup::class.java)
      val loopAnn = inner.getAnnotation(Airflow.Loop::class.java)
      if (groupAnn == null && loopAnn == null) continue
      require(groupAnn == null || loopAnn == null) {
        "Class ${inner.simpleName} carries both @Airflow.TaskGroup and @Airflow.Loop; a loop is a task group already"
      }
      require(loopAnn == null || !inLoop) {
        "@Airflow.Loop class ${inner.simpleName} is inside another loop, and loops do not nest"
      }
      require(loopAnn == null || loopAnn.maxIterations >= 1) {
        "@Airflow.Loop class ${inner.simpleName} has maxIterations ${loopAnn?.maxIterations}; a loop runs at least once"
      }
      val spelling = if (loopAnn != null) "@Airflow.Loop" else "@Airflow.TaskGroup"
      val localId = checkGroupClass(inner, loopAnn?.id ?: groupAnn!!.id, spelling)
      require(groups.none { it.id == localId }) {
        "Class ${el.simpleName} declares more than one task group '$localId'"
      }
      val scope = collectScope(inner, path + localId, classPath + inner.simpleName.toString(), inLoop || loopAnn != null)
      groups += GroupDeclaration(inner, localId, (path + localId).joinToString("."), scope, loopAnn?.maxIterations)
    }
    return Scope(tasks, groups)
  }

  /** Checks that `new <group class>()` compiles and names a valid group, and returns its local ID. */
  private fun checkGroupClass(
    el: TypeElement,
    annotatedId: String,
    spelling: String,
  ): String {
    val name = el.simpleName
    require(el.kind == ElementKind.CLASS && Modifier.ABSTRACT !in el.modifiers) {
      "$spelling '$name' must be a concrete class"
    }
    require(Modifier.STATIC in el.modifiers && Modifier.PRIVATE !in el.modifiers) {
      "$spelling class '$name' must be static and non-private"
    }
    require(
      el.enclosedElements
        .filterIsInstance<ExecutableElement>()
        .any { it.kind == ElementKind.CONSTRUCTOR && it.parameters.isEmpty() && Modifier.PRIVATE !in it.modifiers },
    ) {
      "$spelling class '$name' needs a non-private no-argument constructor"
    }
    val id = annotatedId.ifBlank { name.toString() }
    require(GROUP_ID.matches(id)) {
      "Task group ID '$id' must contain only ASCII letters, digits, underscores, or dashes"
    }
    return id
  }

  /**
   * Finds and validates the class's `@Airflow.Deps` wiring class, which
   * declares the Dag's task graph and is what makes it a Dag Java owns.
   *
   * The generated builder runs `new Wiring()::depends`, so everything that
   * expression needs is checked here, where the error can name the class.
   */
  private fun findDeps(
    el: TypeElement,
    view: ClassName,
  ): TypeElement {
    val classes =
      el.enclosedElements
        .filterIsInstance<TypeElement>()
        .filter { it.getAnnotation(Airflow.Deps::class.java) != null }
    require(classes.isNotEmpty()) {
      "Dag class ${el.simpleName} must declare an @Airflow.Deps class implementing ${view.simpleName()} " +
        "to declare its task graph; a class of task bodies for a Dag the Python file owns carries " +
        "@Airflow.TaskHandler instead"
    }
    val deps =
      classes.singleOrNull()
        ?: throw IllegalArgumentException(
          "Dag class ${el.simpleName} declares more than one @Airflow.Deps class: " +
            classes.joinToString { it.simpleName.toString() },
        )
    val name = deps.simpleName
    require(deps.kind == ElementKind.CLASS && Modifier.ABSTRACT !in deps.modifiers) {
      "@Airflow.Deps '$name' must be a concrete class"
    }
    require(Modifier.STATIC in deps.modifiers && Modifier.PRIVATE !in deps.modifiers) {
      "@Airflow.Deps class '$name' must be static and non-private"
    }
    require(deps.interfaces.any { it.isView(view) }) {
      "@Airflow.Deps class '$name' must implement ${view.simpleName()}, the wiring view of ${el.simpleName}"
    }
    require(
      deps.enclosedElements
        .filterIsInstance<ExecutableElement>()
        .any { it.kind == ElementKind.CONSTRUCTOR && it.parameters.isEmpty() && Modifier.PRIVATE !in it.modifiers },
    ) {
      "@Airflow.Deps class '$name' needs a non-private no-argument constructor"
    }
    val depends =
      processingEnv.elementUtils
        .getAllMembers(deps)
        .filterIsInstance<ExecutableElement>()
        .firstOrNull { it.isNoArgDepends() }
        ?: throw IllegalArgumentException(
          "@Airflow.Deps class '$name' must have a non-private, no-argument depends() method",
        )
    val checked = depends.thrownTypes.filterNot { isUnchecked(it) }
    require(checked.isEmpty()) {
      "depends() of @Airflow.Deps class '$name' must not throw checked exceptions: ${checked.joinToString()}"
    }
    return deps
  }

  /**
   * Rejects two tasks of the Dag sharing an ID, a task and a task group
   * sharing one, and two task methods whose generated classes would collide.
   * Also rejects a task or task group that takes the ID of a group's join
   * node.
   */
  private fun checkIds(scope: Scope) {
    val declarations = scope.allTasks()
    val taskIds = mutableSetOf<String>()
    declarations.forEach { decl ->
      require(taskIds.add(decl.id)) { "Tasks in Dag have duplicate ID: ${decl.id}" }
    }
    val groups = scope.allGroups()
    val groupIds = groups.mapTo(mutableSetOf()) { it.fullId }
    groups.forEach { group ->
      require(group.fullId !in taskIds) {
        "Dag has both a task and a task group with ID '${group.fullId}'; rename one"
      }
      deriveJoinNodeIds(group.fullId).forEach { joinId ->
        require(joinId !in taskIds) {
          "Task '$joinId' has the ID of a join node of task group '${group.fullId}'; rename the task"
        }
        require(joinId !in groupIds) {
          "Task group '$joinId' has the ID of a join node of task group '${group.fullId}'; rename the nested group"
        }
      }
    }
    val byClassName = mutableMapOf<String, TaskDeclaration>()
    // A task that triggers a Dag run has no generated class to collide with.
    declarations.filterNot { it.kind == TaskKind.TRIGGER }.forEach { decl ->
      byClassName.put(decl.className, decl)?.let { first ->
        throw IllegalArgumentException(
          "Task methods '${first.id}' and '${decl.id}' both generate the task class " +
            "'${decl.className}'; rename one of them or an enclosing @Airflow.TaskGroup class",
        )
      }
    }
  }

  /**
   * Rejects a task method or task group whose wiring-view twin would clash
   * with a member the view already has: `depends`, `lit`, a method of
   * `Object`, or, inside a group, one of `Deps.TaskGroup`'s own. Names scope to their
   * own group, so only one scope is compared.
   */
  private fun checkViewNames(
    scope: Scope,
    inGroup: Boolean = false,
  ) {
    val reserved = if (inGroup) RESERVED_VIEW_NAMES + RESERVED_GROUP_VIEW_NAMES else RESERVED_VIEW_NAMES
    scope.tasks.forEach { decl ->
      val name = decl.method.simpleName.toString()
      require(name !in reserved) {
        "Task method '$name' clashes with a member of the wiring view; rename the method and keep " +
          "the task id with ${decl.kind.spelling}(id = \"${decl.id.substringAfterLast('.')}\")"
      }
    }
    val accessors = mutableMapOf<String, GroupDeclaration>()
    scope.groups.forEach { group ->
      require(group.accessor !in reserved) {
        "Task group class '${group.element.simpleName}' clashes with a member of the wiring view; " +
          "rename the class and keep the group id with @Airflow.TaskGroup(id = \"${group.id}\")"
      }
      require(scope.tasks.none { it.method.simpleName.contentEquals(group.accessor) }) {
        "Task group class '${group.element.simpleName}' and task method '${group.accessor}' would both " +
          "be '${group.accessor}()' on the wiring view; rename one"
      }
      accessors[group.accessor]?.let { first ->
        throw IllegalArgumentException(
          "Task group classes '${first.element.simpleName}' and '${group.element.simpleName}' would both " +
            "be '${group.accessor}()' on the wiring view; rename one",
        )
      }
      accessors[group.accessor] = group
      checkViewNames(group.scope, inGroup = true)
    }
  }

  /**
   * Matches the view by the name the class wrote: the view is generated in
   * this same round, so javac may not have resolved it yet.
   */
  private fun TypeMirror.isView(view: ClassName): Boolean = toString().let { it == view.canonicalName() || it == view.simpleName() }

  private fun isException(type: TypeMirror): Boolean =
    with(processingEnv) {
      typeUtils.isAssignable(type, elementUtils.getTypeElement(Exception::class.java.canonicalName).asType())
    }

  private fun isUnchecked(type: TypeMirror): Boolean =
    with(processingEnv) {
      listOf(RuntimeException::class.java, Error::class.java).any {
        typeUtils.isAssignable(type, elementUtils.getTypeElement(it.canonicalName).asType())
      }
    }

  private fun ExecutableElement.isNoArgDepends(): Boolean =
    simpleName.contentEquals("depends") &&
      parameters.isEmpty() &&
      Modifier.PRIVATE !in modifiers &&
      Modifier.STATIC !in modifiers

  /**
   * Lowers the explicitly-written configuration attributes of [element]'s
   * [annotationName] annotation into (schema key, value code) pairs. Only
   * attributes present at the use site are lowered, so annotation defaults
   * never override the defaults Airflow fills from its config.
   */
  private fun explicitConfig(
    element: Element,
    annotationName: String,
    structural: Set<String>,
    table: Map<String, Field>,
  ): List<Pair<String, CodeBlock>> {
    val mirror =
      element.annotationMirrors.firstOrNull {
        (it.annotationType.asElement() as TypeElement).qualifiedName.contentEquals(annotationName)
      } ?: return emptyList()
    val byAttribute = table.values.associateBy { it.attribute }
    return mirror.elementValues.mapNotNull { (attr, value) ->
      val name = attr.simpleName.toString()
      if (name in structural) return@mapNotNull null
      val field =
        requireNotNull(byAttribute[name]) {
          "Annotation attribute '$name' has no Dag serialization schema key"
        }
      field.key to configValueCode(field, value)
    }
  }

  private fun configValueCode(
    field: Field,
    value: AnnotationValue,
  ): CodeBlock =
    when (field.type) {
      FieldType.STRING -> {
        val text = value.value as String
        field.checkString(text) { "Annotation attribute '${field.attribute}'" }
        CodeBlock.of($$"$S", text)
      }
      FieldType.BOOLEAN, FieldType.INTEGER, FieldType.NUMBER -> CodeBlock.of($$"$L", value.value)
      FieldType.STRING_ARRAY -> {
        @Suppress("UNCHECKED_CAST")
        val items = value.value as List<AnnotationValue>
        CodeBlock.of(
          $$"$T.of($L)",
          ClassName.get(List::class.java),
          CodeBlock.join(items.map { CodeBlock.of($$"$S", it.value) }, ", "),
        )
      }
      FieldType.TIMEDELTA -> {
        val text = value.value as String
        parseTemporal(field, text) { Duration.parse(text) }
        CodeBlock.of($$"$T.parse($S)", ClassName.get(Duration::class.java), text)
      }
      FieldType.DATETIME -> {
        val text = value.value as String
        parseTemporal(field, text) { OffsetDateTime.parse(text) }
        CodeBlock.of($$"$T.parse($S)", ClassName.get(OffsetDateTime::class.java), text)
      }
      FieldType.DAG_RUN_STATES, FieldType.JSON_OBJECT ->
        error("Field '${field.key}' is not an annotation attribute")
    }

  private fun parseTemporal(
    field: Field,
    text: String,
    parse: () -> Any,
  ) {
    try {
      parse()
    } catch (e: DateTimeParseException) {
      throw IllegalArgumentException("Annotation attribute '${field.attribute}' is not valid ISO-8601: '$text'")
    }
  }

  /**
   * Checks what a decider hands back, which is what the SDK reads its decision
   * from. A plain task may return anything, including nothing.
   */
  private fun checkDeciderReturn(
    kind: TaskKind,
    method: ExecutableElement,
  ) {
    val returns = method.returnType
    when (kind) {
      TaskKind.TASK, TaskKind.SETUP, TaskKind.TEARDOWN, TaskKind.TRIGGER -> return
      TaskKind.CONDITION ->
        require(returns.kind == TypeKind.BOOLEAN || with(processingEnv) { isType(returns, BOXED_BOOLEAN_TYPE) }) {
          "@Airflow.If method '${method.simpleName}' returns $returns, but a condition returns boolean: " +
            "true runs the task named by Then, false the one named by Else"
        }
      TaskKind.UNTIL ->
        require(
          returns.kind == TypeKind.BOOLEAN ||
            with(processingEnv) { isType(returns, BOXED_BOOLEAN_TYPE) || isType(returns, LOOP_DECISION_TYPE) },
        ) {
          "@Airflow.Until method '${method.simpleName}' returns $returns, but a loop's gate returns a LoopDecision, " +
            "or a boolean for a decision with no reason"
        }
      TaskKind.SWITCH ->
        require(returnsTaskClass(returns)) {
          "@Airflow.Switch method '${method.simpleName}' returns $returns, but a switch returns the " +
            "class of the task it chose, as Class<? extends Task>"
        }
    }
  }

  /** Whether [type] is `Class<T>` or `Class<? extends T>` for a [Task] type `T`. */
  private fun returnsTaskClass(type: TypeMirror): Boolean {
    val declared = type as? DeclaredType ?: return false
    if (!(declared.asElement() as TypeElement).qualifiedName.contentEquals("java.lang.Class")) return false
    val argument = declared.typeArguments.singleOrNull() ?: return false
    val bound = if (argument is WildcardType) argument.extendsBound else argument
    return bound != null &&
      with(processingEnv) { typeUtils.isAssignable(bound, elementUtils.getTypeElement(TASK_TYPE.canonicalName()).asType()) }
  }

  /** Returns [owner]'s [Airflow.OnKill] method for the task that [owner] declares as [taskId], if [owner] has such a method. */
  private fun findKillHook(
    owner: TypeElement,
    taskId: String,
  ): ExecutableElement? =
    owner.enclosedElements
      .filterIsInstance<ExecutableElement>()
      .firstOrNull { it.getAnnotation(Airflow.OnKill::class.java)?.task == taskId }

  /**
   * Rejects an [Airflow.OnKill] method that is private, static or abstract, that takes the wrong
   * parameters, or that does not name exactly one task with a body.
   */
  private fun checkKillHook(hook: ExecutableElement) {
    val name = hook.simpleName
    val owner = hook.enclosingElement as TypeElement
    val taskId = hook.getAnnotation(Airflow.OnKill::class.java).task
    val methods = owner.enclosedElements.filterIsInstance<ExecutableElement>()
    require(hook.modifiers.none { it == Modifier.PRIVATE || it == Modifier.STATIC || it == Modifier.ABSTRACT }) {
      "@Airflow.OnKill method '$name' must not be private, static or abstract"
    }
    require(hook.parameters.all { with(processingEnv) { isType(it.asType(), CONTEXT_TYPE) } } && hook.parameters.size <= 1) {
      "@Airflow.OnKill method '$name' can take a Context and no other parameter"
    }
    require(methods.count { it.getAnnotation(Airflow.OnKill::class.java)?.task == taskId } == 1) {
      "Class ${owner.simpleName} declares more than one @Airflow.OnKill method for task '$taskId'"
    }
    val tasks = methods.filter { findLocalTaskId(it) == taskId }
    require(tasks.isNotEmpty()) {
      "@Airflow.OnKill method '$name' names task '$taskId', but class ${owner.simpleName} declares no such " +
        "task; the method must be in the class that declares the task"
    }
    val task =
      tasks.singleOrNull()
        ?: throw IllegalArgumentException(
          "@Airflow.OnKill method '$name' names task '$taskId', but class ${owner.simpleName} declares more " +
            "than one such task; move the handlers into separate classes",
        )
    val declaredAsTask =
      task.annotationMirrors.any { mirror ->
        listOf(TaskKind.TASK, TaskKind.SETUP, TaskKind.TEARDOWN).any { mirror.names(it.annotation) }
      }
    require(!declaredAsTask || !with(processingEnv) { isType(task.returnType, TRIGGER_TYPE) }) {
      "@Airflow.OnKill method '$name' names task '$taskId', which returns a TriggerDagRun; that task has no " +
        "body to stop"
    }
  }

  /** The [Airflow.RetryPolicy] method of [owner] for task [taskId], or for the Dag when [taskId] is empty. */
  private fun findRetryPolicy(
    owner: TypeElement,
    taskId: String,
  ): ExecutableElement? =
    owner.enclosedElements
      .filterIsInstance<ExecutableElement>()
      .firstOrNull { it.getAnnotation(Airflow.RetryPolicy::class.java)?.task == taskId }

  /** Which of the two forms of [Airflow.RetryPolicy] [method] has, or null for neither. */
  private fun retryPolicyForm(method: ExecutableElement): RetryPolicyForm? =
    with(processingEnv) {
      val params = method.parameters.map { it.asType() }
      when {
        params.size == 2 &&
          isType(params[0], THROWABLE_TYPE) &&
          isType(params[1], RETRY_CONTEXT_TYPE) &&
          isType(method.returnType, RETRY_DECISION_TYPE) -> RetryPolicyForm.POLICY
        params.isEmpty() && isAssignableTo(method.returnType, RETRY_POLICY_TYPE) -> RetryPolicyForm.FACTORY
        else -> null
      }
    }

  /**
   * The policy [method] gives: the call of a factory, which runs when the Dag is built, or a lambda
   * that calls the policy method on each failure. The lambda's parameter names cannot clash with a
   * task method's parameters, which the enclosing wiring method takes.
   */
  private fun retryPolicyCode(method: ExecutableElement): CodeBlock {
    val owner = ClassName.get(method.enclosingElement as TypeElement)
    return when (retryPolicyForm(method)) {
      RetryPolicyForm.FACTORY -> CodeBlock.of($$"new $T().$L()", owner, method.simpleName)
      else -> CodeBlock.of($$"(error$$, context$$) -> new $T().$L(error$$, context$$)", owner, method.simpleName)
    }
  }

  /**
   * Rejects an [Airflow.RetryPolicy] method outside a class of the Dag, of another form, private,
   * static or abstract, a factory that throws a checked exception, a second method for the same task
   * or for the Dag, and one that names a task its class does not declare.
   */
  private fun checkRetryPolicy(method: ExecutableElement) {
    val name = method.simpleName
    val owner = method.enclosingElement as TypeElement
    val taskId = method.getAnnotation(Airflow.RetryPolicy::class.java).task
    val inDag = owner.getAnnotation(Airflow.Dag::class.java) != null
    val inGroup = owner.getAnnotation(Airflow.TaskGroup::class.java) != null || owner.getAnnotation(Airflow.Loop::class.java) != null
    val methods = owner.enclosedElements.filterIsInstance<ExecutableElement>()
    require(inDag || inGroup) {
      val handlers = methods.any { it.getAnnotation(Airflow.TaskHandler::class.java) != null }
      "@Airflow.RetryPolicy method '$name' must be in an @Airflow.Dag class, or in the @Airflow.TaskGroup or " +
        "@Airflow.Loop class that declares its task, and class ${owner.simpleName} is neither, so nothing would " +
        "use it" + if (handlers) "; a task handler takes no retry policy" else ""
    }
    require(TaskKind.declaring.none { kind -> method.annotationMirrors.any { it.names(kind.annotation) } }) {
      "@Airflow.RetryPolicy method '$name' also declares a task; put the policy on a method of its own and name " +
        "the task with @Airflow.RetryPolicy(task = ...)"
    }
    require(taskId.isNotEmpty() || inDag) {
      "@Airflow.RetryPolicy method '$name' sets no task, so it is the Dag's policy and must be in the @Airflow.Dag class"
    }
    require(method.modifiers.none { it == Modifier.PRIVATE || it == Modifier.STATIC || it == Modifier.ABSTRACT }) {
      "@Airflow.RetryPolicy method '$name' must not be private, static or abstract"
    }
    val form = retryPolicyForm(method) ?: throw IllegalArgumentException(retryPolicyFormError(method))
    // What the generated call can throw, with each thrown type variable as javac infers it there.
    val thrown = method.thrownTypes.map { inferredThrownType(it) }
    if (form == RetryPolicyForm.FACTORY) {
      val checked = thrown.filterNot { isUnchecked(it) }
      require(checked.isEmpty()) {
        "@Airflow.RetryPolicy method '$name' returns a RetryPolicy, so it runs when the Dag is built, where a " +
          "checked exception cannot be thrown; it must not throw: ${checked.joinToString()}"
      }
    } else {
      // The generated RetryPolicy.evaluate throws Exception, so the method may throw any Exception, but no
      // other checked Throwable.
      val beyond = thrown.filterNot { isUnchecked(it) || isException(it) }
      require(beyond.isEmpty()) {
        "@Airflow.RetryPolicy method '$name' is called from RetryPolicy.evaluate, which throws Exception; it " +
          "must not throw: ${beyond.joinToString()}"
      }
    }
    // Report a second policy for the same task once, on the method that repeats it.
    val first = methods.first { it.getAnnotation(Airflow.RetryPolicy::class.java)?.task == taskId }
    require(first == method) {
      val target = if (taskId.isEmpty()) "the Dag" else "task '$taskId'"
      "Class ${owner.simpleName} declares more than one @Airflow.RetryPolicy method for $target; " +
        "'${first.simpleName}' already gives its policy"
    }
    require(
      taskId.isEmpty() || methods.any { it.getAnnotation(Airflow.TaskHandler::class.java) == null && findLocalTaskId(it) == taskId },
    ) {
      "@Airflow.RetryPolicy method '$name' names task '$taskId', but class ${owner.simpleName} declares no such " +
        "task; the method must be in the class that declares the task, and name it without its group's prefix"
    }
  }

  /** Why [method] has neither form of [Airflow.RetryPolicy], naming the form its parameters point to. */
  private fun retryPolicyFormError(method: ExecutableElement): String {
    val name = method.simpleName
    val params = method.parameters.joinToString(", ") { it.asType().toString() }
    return when (method.parameters.size) {
      0 ->
        "@Airflow.RetryPolicy method '$name' takes nothing, so it is a factory and must return RetryPolicy, not " +
          "${method.returnType}"
      2 ->
        "@Airflow.RetryPolicy method '$name' takes two parameters, so it is the policy and must take (Throwable, " +
          "RetryContext) and return RetryDecision, not take ($params) and return ${method.returnType}"
      else ->
        "@Airflow.RetryPolicy method '$name' must take (Throwable, RetryContext) and return RetryDecision, or take " +
          "nothing and return RetryPolicy"
    }
  }

  /**
   * [type] as javac infers it at the generated call. A thrown type variable bounded by no more than
   * `Exception`, `Throwable` or `Object` is inferred as `RuntimeException`, and one with a tighter bound
   * as that bound (JLS 18.4).
   */
  private fun inferredThrownType(type: TypeMirror): TypeMirror {
    if (type.kind != TypeKind.TYPEVAR) return type
    val bound = (type as javax.lang.model.type.TypeVariable).upperBound
    val loose =
      listOf(Exception::class.java, Throwable::class.java, Any::class.java).any {
        processingEnv.typeUtils.isSameType(bound, processingEnv.elementUtils.getTypeElement(it.canonicalName).asType())
      }
    return if (loose) processingEnv.elementUtils.getTypeElement(RuntimeException::class.java.canonicalName).asType() else bound
  }

  /** Returns the ID under which [method] declares a task in its own class, or null if [method] does not declare a task. */
  private fun findLocalTaskId(method: ExecutableElement): String? {
    val kind = TaskKind.declaring.firstOrNull { kind -> method.annotationMirrors.any { it.names(kind.annotation) } }
    val declared =
      when {
        kind != null -> declaredId(method, kind)
        else -> method.getAnnotation(Airflow.TaskHandler::class.java)?.task ?: return null
      }
    return declared.ifBlank { method.simpleName.toString() }
  }

  /** The `id` the declaring annotation sets, empty when it leaves it out. */
  private fun declaredId(
    method: ExecutableElement,
    kind: TaskKind,
  ): String {
    val mirror = method.annotationMirrors.first { it.names(kind.annotation) }
    val id = mirror.elementValues.entries.firstOrNull { it.key.simpleName.contentEquals("id") }
    return id?.value?.value as String? ?: ""
  }

  private fun buildTask(decl: TaskDeclaration): TypeSpec {
    val inner = decl.method
    // The SDK pushes what the method returns, once it knows the task returned within its execution_timeout.
    val returnsValue = decl.kind in TaskKind.result && inner.returnType.kind != TypeKind.VOID
    val executeSpec =
      MethodSpec
        .methodBuilder(if (returnsValue) "call" else decl.kind.bodyMethod)
        .addAnnotation(Override::class.java)
        .addModifiers(Modifier.PUBLIC)
        .returns(
          when {
            returnsValue -> TypeName.OBJECT
            else ->
              when (decl.kind) {
                TaskKind.TASK, TaskKind.SETUP, TaskKind.TEARDOWN, TaskKind.TRIGGER -> TypeName.VOID
                TaskKind.CONDITION -> TypeName.BOOLEAN
                TaskKind.SWITCH -> TASK_CLASS_TYPE
                TaskKind.UNTIL -> LOOP_DECISION_TYPE
              }
          },
        ).addParameter(CONTEXT_TYPE, "context")
        .addParameter(CLIENT_TYPE, "client")
        .addException(Exception::class.java)

    // The task's arguments are read in prepare, which the SDK calls before it starts the
    // execution_timeout clock, and held in fields of the same names for the task method.
    val prepareSpec =
      MethodSpec
        .methodBuilder("prepare")
        .addAnnotation(Override::class.java)
        .addModifiers(Modifier.PUBLIC)
        .addParameter(CONTEXT_TYPE, "context")
        .addParameter(CLIENT_TYPE, "client")
        .addException(Exception::class.java)
    val fields = mutableListOf<FieldSpec>()

    val dataByName = decl.dataParams.associateBy { it.name }
    val innerArgs =
      with(processingEnv) {
        inner.parameters.joinToString { param ->
          val type = param.asType()
          when {
            isType(type, CLIENT_TYPE) -> "client"
            isType(type, CONTEXT_TYPE) -> "context"
            isLoop(type) -> LOOP_LOCAL
            else -> dataByName.getValue(param.simpleName.toString()).local
          }
        }
      }

    inner.parameters.firstOrNull { with(processingEnv) { isLoop(it.asType()) } }?.let { param ->
      val value = getLoopValueType(param.asType())
      val target =
        when (value) {
          null -> CodeBlock.of($$"$T.class", TypeName.OBJECT)
          is DeclaredType ->
            if (value.typeArguments.isEmpty()) {
              CodeBlock.of(
                $$"$T.class",
                TypeName.get(value),
              )
            } else {
              CodeBlock.of($$"new $T<$T>() {}", TYPE_REF_TYPE, TypeName.get(value))
            }
          else -> CodeBlock.of($$"new $T<$T>() {}", TYPE_REF_TYPE, TypeName.get(value))
        }
      fields += FieldSpec.builder(TypeName.get(param.asType()), LOOP_LOCAL, Modifier.PRIVATE).build()
      prepareSpec.addStatement($$"this.$L = $T.of(context, $L)", LOOP_LOCAL, LOOPS_TYPE, target)
    }
    val taken = decl.dataParams.mapTo(mutableSetOf()) { it.local }
    val argsLocal = generateSequence("args") { "${it}_" }.first { it !in taken }
    val flatParams = decl.dataParams.filterNot { it.isTaskInput }
    if (flatParams.isNotEmpty()) {
      prepareSpec.addStatement(
        $$"$T $L = $T.of(context, client, $L)",
        TASK_ARGS_TYPE,
        argsLocal,
        TASK_ARGS_TYPE,
        flatParams.size,
      )
    }
    decl.dataParams.forEach { param ->
      val paramType = TypeName.get(param.type)
      fields += FieldSpec.builder(paramType, param.local, Modifier.PRIVATE).build()
      if (param.isTaskInput) {
        prepareSpec.addStatement(
          $$"this.$L = $T.bindInput(context, client, $T.class)",
          param.local,
          ARG_VALUES_TYPE,
          paramType,
        )
      } else {
        prepareSpec.addStatement($$"this.$L = $L", param.local, positionalAccess(argsLocal, param))
      }
    }

    val owner = ClassName.get(decl.owner)
    val hook = decl.onKill
    if (hook != null) {
      // The instance is made here rather than in a field initializer. If the constructor throws, the task
      // fails and its retries apply, as they do for a task without a hook.
      executeSpec
        .addStatement($$"this.instance = new $T()", owner)
        // If the stop request came before this point, the hook had no instance to call, so the hook could
        // not stop the task method.
        .beginControlFlow("if (context.isCancelled())")
        .addStatement($$"throw new $T($S)", IllegalStateException::class.java, "Airflow asked the task to stop before it started")
        .endControlFlow()
    }
    val target = if (hook == null) CodeBlock.of($$"new $T()", owner) else CodeBlock.of("this.instance")
    when {
      // A boolean is a decision with no reason.
      decl.kind == TaskKind.UNTIL && !with(processingEnv) { isType(inner.returnType, LOOP_DECISION_TYPE) } ->
        $$"return new $${LOOP_DECISION_TYPE.canonicalName()}($L.$L($L))"
      // The SDK pushes a decider's choice itself, after it has skipped what the choice rules out, and
      // a gate's decision once it has told Airflow.
      decl.kind.refType != null || decl.kind == TaskKind.UNTIL || returnsValue -> $$"return $L.$L($L)"
      else -> $$"$L.$L($L)"
    }.also {
      executeSpec.addStatement(
        it,
        target,
        inner.simpleName,
        innerArgs,
      )
    }

    val task =
      TypeSpec
        .classBuilder(decl.className)
        .addModifiers(Modifier.PUBLIC, Modifier.FINAL, Modifier.STATIC)
        .addFields(fields)
    if (fields.isNotEmpty()) task.addMethod(prepareSpec.build())
    task.addMethod(executeSpec.build())
    // StoppableTask extends Task, so a class with a hook does not also need to implement Task.
    val taskInterface = if (returnsValue) VALUE_TASK_TYPE else decl.kind.taskInterface
    if (hook == null || taskInterface != TASK_TYPE) task.addSuperinterface(taskInterface)
    if (fields.isNotEmpty()) task.addSuperinterface(PREPARED_TASK_TYPE)
    if (hook != null) {
      task
        .addSuperinterface(STOPPABLE_TASK_TYPE)
        .addField(owner, "instance", Modifier.PRIVATE, Modifier.VOLATILE)
        .addMethod(buildKillMethod(owner, hook))
    }
    return task.build()
  }

  /** The generated `onKill`, which calls [hook] on the object that runs the task method, once that object exists. */
  private fun buildKillMethod(
    owner: ClassName,
    hook: ExecutableElement,
  ): MethodSpec =
    MethodSpec
      .methodBuilder("onKill")
      .addAnnotation(Override::class.java)
      .addModifiers(Modifier.PUBLIC)
      .addParameter(CONTEXT_TYPE, "context")
      .addException(Exception::class.java)
      .addStatement($$"$T target = this.instance", owner)
      .beginControlFlow("if (target != null)")
      .addStatement($$"target.$L($L)", hook.simpleName, if (hook.parameters.isEmpty()) "" else "context")
      .endControlFlow()
      .build()

  /**
   * Collects the task method's data parameters — every parameter the SDK does
   * not inject — in declaration order. A parameter's index in the returned
   * list is the position it binds at: Java parameter names are not API, so
   * renaming one must never rebind an input.
   *
   * Each gets the local the generated body reads it into, which is its own
   * name unless that is one the body already uses: `execute`'s injected
   * `context` and `client` are in scope for the whole method, so a data
   * parameter sharing a name with one binds through a suffixed local instead.
   */
  private fun collectDataParams(method: ExecutableElement): List<DataParam> {
    val params = mutableListOf<DataParam>()
    // A data parameter's local is also a field of the generated task, beside a hook's "instance".
    val taken = mutableSetOf("context", "client", LOOP_LOCAL, "instance")
    with(processingEnv) {
      require(method.parameters.count { isLoop(it.asType()) } <= 1) {
        "Task method '${method.simpleName}' declares more than one Loop parameter"
      }
      for (param in method.parameters) {
        val type = param.asType()
        if (isType(type, CLIENT_TYPE) || isType(type, CONTEXT_TYPE) || isLoop(type)) continue
        val declaresTaskInput = isTaskInput(type)
        if (declaresTaskInput) validateTaskInput(method, param)
        val name = param.simpleName.toString()
        val local = generateSequence(name) { "${it}_" }.first { it !in taken }
        taken += local
        params += DataParam(type, name, local, params.size, declaresTaskInput)
      }
    }
    val inputs = params.filter { it.isTaskInput }
    require(inputs.size <= 1) {
      "Task method '${method.simpleName}' declares more than one TaskInput parameter: " +
        inputs.joinToString { "'${it.name}'" }
    }
    inputs.singleOrNull()?.let { input ->
      require(params.size == 1) {
        "Task method '${method.simpleName}' declares TaskInput parameter '${input.name}' and other data " +
          "parameters; a TaskInput owns the whole named-argument surface, so it must be the only one"
      }
    }
    return params
  }

  private fun ProcessingEnvironment.isTaskInput(type: TypeMirror): Boolean {
    val marker = elementUtils.getTypeElement(TASK_INPUT_TYPE.canonicalName()) ?: return false
    return !type.kind.isPrimitive && typeUtils.isAssignable(type, marker.asType())
  }

  /**
   * Checks at compile time that a [TaskInput] class can be populated at
   * runtime: [ArgValues.bindInput] assigns each public non-static non-final
   * field the argument it claims, by its [ArgName] value or by its own name
   * folded. Two fields whose names fold alike are rejected here rather than
   * at run time, since neither could be reached.
   */
  private fun ProcessingEnvironment.validateTaskInput(
    method: ExecutableElement,
    param: VariableElement,
  ) {
    val inputType =
      typeUtils.asElement(param.asType()) as? TypeElement
        ?: throw IllegalArgumentException(
          "TaskInput parameter '${param.simpleName}' of task method '${method.simpleName}' has no class type",
        )
    val hasNoArgConstructor =
      inputType.enclosedElements
        .filterIsInstance<ExecutableElement>()
        .any { it.kind == ElementKind.CONSTRUCTOR && it.parameters.isEmpty() && Modifier.PUBLIC in it.modifiers }
    require(hasNoArgConstructor) {
      "TaskInput class ${inputType.simpleName} needs a public no-argument constructor"
    }
    val claimed = mutableMapOf<String, String>()
    instanceFields(inputType).forEach { field ->
      require(Modifier.PUBLIC in field.modifiers && Modifier.FINAL !in field.modifiers) {
        "TaskInput field ${inputType.simpleName}.${field.simpleName} must be public and non-final " +
          "so the SDK can assign its binding"
      }
      val argName = field.getAnnotation(ArgName::class.java)?.value ?: field.simpleName.toString()
      val previous = claimed.put(foldArgName(argName), field.simpleName.toString())
      require(previous == null) {
        "TaskInput fields ${inputType.simpleName}.$previous and ${inputType.simpleName}.${field.simpleName} " +
          "claim argument names that differ only in case or underscores, which the fold cannot tell " +
          "apart; rename one of them"
      }
    }
  }

  /**
   * Every instance field [ArgValues.bindInput] will reach, subclass first —
   * the same walk up the superclass chain the runtime makes. Declared members
   * alone would miss an inherited field, and a private one would then surface
   * mid-run as the very failure the build-time check exists to prevent.
   */
  private fun ProcessingEnvironment.instanceFields(inputType: TypeElement): List<VariableElement> {
    val fields = mutableListOf<VariableElement>()
    var current: TypeElement? = inputType
    while (current != null && !current.qualifiedName.contentEquals("java.lang.Object")) {
      fields +=
        current.enclosedElements
          .filterIsInstance<VariableElement>()
          .filter { it.kind == ElementKind.FIELD && Modifier.STATIC !in it.modifiers }
      current = typeUtils.asElement(current.superclass) as? TypeElement
    }
    return fields
  }
}

/** The tasks and task groups one class declares. */
private class Scope(
  val tasks: List<TaskDeclaration>,
  val groups: List<GroupDeclaration>,
) {
  /** Every task of this scope and the groups beneath it, outermost first. */
  fun allTasks(): List<TaskDeclaration> = tasks + groups.flatMap { it.scope.allTasks() }

  /** Every group beneath this scope, parents before the groups nested in them. */
  fun allGroups(): List<GroupDeclaration> = groups.flatMap { listOf(it) + it.scope.allGroups() }
}

/** A processing error that the compiler reports on [element], rather than on the Dag class being processed. */
private class ElementError(
  message: String,
  val element: Element,
) : IllegalArgumentException(message)

/** The [Airflow.Params] methods of a Dag class: the Dag's own, and each task's by task ID. */
private class ParamMethods(
  val dag: ExecutableElement?,
  val tasks: Map<String, ExecutableElement>,
) {
  val isEmpty: Boolean get() = dag == null && tasks.isEmpty()
}

/** One `@Airflow.TaskGroup` class, and what it declares. */
private class GroupDeclaration(
  val element: TypeElement,
  val id: String,
  val fullId: String,
  val scope: Scope,
  /** The bound of an `@Airflow.Loop` class, and null for a plain task group. */
  val maxIterations: Int? = null,
) {
  /** The view method that reaches this group, named after the class it is declared as. */
  val accessor: String = element.simpleName.toString().replaceFirstChar(Char::lowercase)
}

/**
 * One [Airflow.Task]-annotated method with its resolved id and data parameters.
 * [owner] is the class that declares the task, and the generated body instantiates
 * that class. [classPath] lists the task-group classes that enclose the task. [onKill]
 * is the method of [owner] that stops the task.
 */
private class TaskDeclaration(
  val method: ExecutableElement,
  val id: String,
  val dataParams: List<DataParam>,
  val owner: TypeElement,
  val classPath: List<String> = emptyList(),
  val kind: TaskKind = TaskKind.TASK,
  val onKill: ExecutableElement? = null,
  /** SETUP or TEARDOWN for a method under that annotation, a trigger included; null otherwise. */
  val role: TaskKind? = null,
  /** Whether a loop holds the task, so its wiring-view method hands back a [LoopTaskRef]. */
  val inLoop: Boolean = false,
) {
  val className: String =
    (classPath + method.simpleName.toString().replaceFirstChar(Char::uppercase)).joinToString("_")
}

/**
 * One data parameter of a task method, positioned among its peers, read into
 * [local] by the generated body. [isTaskInput] marks a [TaskInput] parameter,
 * which binds by field name instead.
 */
private class DataParam(
  val type: TypeMirror,
  val name: String,
  val local: String,
  val position: Int,
  val isTaskInput: Boolean,
)

private val DAG_DEF_TYPE = ClassName.get(DagDef::class.java)
private val TASK_DEF_TYPE = ClassName.get(TaskDef::class.java)
private val BUNDLE_TYPE = ClassName.get(Bundle::class.java)
private val CLIENT_TYPE = ClassName.get(Client::class.java)
private val CONTEXT_TYPE = ClassName.get(Context::class.java)
private val TASK_INPUT_TYPE = ClassName.get(TaskInput::class.java)
private val TASK_ARGS_TYPE = ClassName.get(TaskArgs::class.java)
private val TYPE_REF_TYPE = ClassName.get(TypeRef::class.java)
private val ARG_VALUES_TYPE = ClassName.get(ArgValues::class.java)
private val DAG_SOURCE_TYPE = ClassName.get(DagSource::class.java)
private val REFS_TYPE = ClassName.get(Refs::class.java)
private val PARAM_TYPE = ClassName.get(Param::class.java)
private val ARG_TYPE = ClassName.get(Arg::class.java)
private val TASK_HANDLE_TYPE = ClassName.get(TaskRef::class.java)
private val TASK_TYPE = ClassName.get(Task::class.java)
private val STOPPABLE_TASK_TYPE = ClassName.get(StoppableTask::class.java)
private val VALUE_TASK_TYPE = ClassName.get(ValueTask::class.java)
private val PREPARED_TASK_TYPE = ClassName.get(PreparedTask::class.java)
private val CONDITION_TASK_TYPE = ClassName.get(ConditionTask::class.java)
private val CONDITION_REF_TYPE = ClassName.get(ConditionRef::class.java)
private val SWITCH_TASK_TYPE = ClassName.get(SwitchTask::class.java)
private val SWITCH_REF_TYPE = ClassName.get(SwitchRef::class.java)
private val TASK_CLASS_TYPE =
  ParameterizedTypeName.get(ClassName.get(Class::class.java), WildcardTypeName.subtypeOf(TASK_TYPE))
private val TRIGGER_TYPE = ClassName.get(TriggerDagRun::class.java)
private val THROWABLE_TYPE = ClassName.get(Throwable::class.java)
private val RETRY_CONTEXT_TYPE = ClassName.get(RetryContext::class.java)
private val RETRY_DECISION_TYPE = ClassName.get(RetryDecision::class.java)
private val RETRY_POLICY_TYPE = ClassName.get(RetryPolicy::class.java)

/** The two forms of an [Airflow.RetryPolicy] method. */
private enum class RetryPolicyForm { POLICY, FACTORY }

private val VOID_TYPE = ClassName.get("java.lang", "Void")
private val BOXED_BOOLEAN_TYPE = ClassName.get("java.lang", "Boolean")
private val DEPS_TYPE = ClassName.get(Deps::class.java)
private val GROUP_TYPE = DEPS_TYPE.nestedClass("TaskGroup")
private val LIST_TYPE = ClassName.get(List::class.java)
private val MAP_TYPE = ClassName.get(Map::class.java)
private val LOOP_TYPE = ClassName.get(Loop::class.java)
private val LOOPS_TYPE = ClassName.get(Loops::class.java)
private val LOOP_DECISION_TYPE = ClassName.get(LoopDecision::class.java)
private val LOOP_TASK_REF_TYPE = ClassName.get(LoopTaskRef::class.java)
private val UNTIL_TASK_TYPE = ClassName.get(UntilTask::class.java)
private val XCOM_SEQUENCE_TYPE = ClassName.get(XComSequence::class.java)

/** The local the generated body reads a task method's injected `Loop<T>` into. */
private const val LOOP_LOCAL = "airflowLoop"

/** Whether [t] is `Loop` or `Loop<T>`. */
private fun ProcessingEnvironment.isLoop(t: TypeMirror): Boolean = isErasure(t, LOOP_TYPE)

/** Whether [t] is `XComSequence` or `XComSequence<E>`. */
private fun ProcessingEnvironment.isSequence(t: TypeMirror): Boolean = isErasure(t, XCOM_SEQUENCE_TYPE)

private fun ProcessingEnvironment.isErasure(
  t: TypeMirror,
  c: ClassName,
): Boolean =
  t.kind == TypeKind.DECLARED &&
    typeUtils.isSameType(typeUtils.erasure(t), typeUtils.erasure(elementUtils.getTypeElement(c.canonicalName()).asType()))

/** The `T` of a `Loop<T>`, or null for a raw `Loop` or `Loop<?>`. */
private fun getLoopValueType(t: TypeMirror): TypeMirror? =
  (t as? DeclaredType)?.typeArguments?.singleOrNull()?.takeIf { it.kind != TypeKind.WILDCARD }

/** The `E` of an `XComSequence<E>`, as the type a [LoopTaskRef] carries; `Object` for a raw one. */
private fun getSequenceElement(t: TypeMirror): TypeName =
  (t as? DeclaredType)?.typeArguments?.singleOrNull()?.let { TypeName.get(it).boxIfPossible() } ?: TypeName.OBJECT

private const val DAG_ANNOTATION = "org.apache.airflow.sdk.Airflow.Dag"

/**
 * What a declared task is, and the annotation that declares it. A decider
 * differs from a plain task in what it implements and in what its wiring-view
 * method hands back, but carries the same configuration attributes.
 */
private enum class TaskKind(
  val annotation: String,
  val spelling: String,
  /** Method the generated class implements, and the type its wiring view hands back. */
  val bodyMethod: String,
  val taskInterface: ClassName,
  val refType: ClassName?,
  /** The `TaskDef` factory that declares the task with its role, for a setup or a teardown. */
  val factory: String? = null,
) {
  TASK("org.apache.airflow.sdk.Airflow.Task", "@Airflow.Task", "execute", TASK_TYPE, null),
  SETUP("org.apache.airflow.sdk.Airflow.Setup", "@Airflow.Setup", "execute", TASK_TYPE, null, "setup"),
  TEARDOWN("org.apache.airflow.sdk.Airflow.Teardown", "@Airflow.Teardown", "execute", TASK_TYPE, null, "teardown"),
  TRIGGER("org.apache.airflow.sdk.Airflow.Task", "@Airflow.Task", "execute", TASK_TYPE, null),
  CONDITION("org.apache.airflow.sdk.Airflow.If", "@Airflow.If", "decide", CONDITION_TASK_TYPE, CONDITION_REF_TYPE),
  SWITCH("org.apache.airflow.sdk.Airflow.Switch", "@Airflow.Switch", "choose", SWITCH_TASK_TYPE, SWITCH_REF_TYPE),
  UNTIL("org.apache.airflow.sdk.Airflow.Until", "@Airflow.Until", "check", UNTIL_TASK_TYPE, null),
  ;

  companion object {
    /**
     * The kinds an annotation declares. TRIGGER is left out: it shares
     * [TASK]'s annotation and is told apart by the method's return type.
     */
    val declaring = listOf(TASK, SETUP, TEARDOWN, CONDITION, SWITCH, UNTIL)

    /** The kinds that [Airflow.Result] can mark. */
    val result = listOf(TASK, SETUP, TEARDOWN)
  }
}

/** Whether this annotation is the one [name] qualifies. */
private fun AnnotationMirror.names(name: String): Boolean = (annotationType.asElement() as TypeElement).qualifiedName.contentEquals(name)

private val RESERVED_VIEW_NAMES =
  setOf(
    "depends",
    "lit",
    "clone",
    "equals",
    "finalize",
    "getClass",
    "hashCode",
    "notify",
    "notifyAll",
    "toString",
    "wait",
  )

/**
 * What a group's view inherits from `Deps.TaskGroup`, on top of
 * [RESERVED_VIEW_NAMES]. Read from the interface so it cannot drift when a
 * member is added there.
 */
private val RESERVED_GROUP_VIEW_NAMES: Set<String> =
  Deps.TaskGroup::class.java
    .methods
    .filterNot { ReflectModifier.isStatic(it.modifiers) }
    .map { it.name }
    .toSet()

private val DAG_STRUCTURAL_ATTRIBUTES = setOf("id", "to")
private val TASK_STRUCTURAL_ATTRIBUTES = setOf("id")

private fun TypeName.boxIfPossible(): TypeName = if (this == TypeName.VOID || isPrimitive) box() else this

private fun ProcessingEnvironment.isType(
  t: TypeMirror,
  c: ClassName,
): Boolean = typeUtils.isSameType(t, elementUtils.getTypeElement(c.canonicalName()).asType())

private fun ProcessingEnvironment.isAssignableTo(
  t: TypeMirror,
  c: ClassName,
): Boolean = typeUtils.isAssignable(t, elementUtils.getTypeElement(c.canonicalName()).asType())

/**
 * Emits the read for one flat data parameter, bound at its position. A
 * primitive parameter cannot hold null, so `require` fails with a clear
 * [MissingXComException] when the binding resolves to nothing; boxed and
 * reference parameters take `get` and receive null instead.
 *
 * A parameter whose declared type has type arguments reads through [TypeRef]
 * so its element type survives the decode — a cast cannot express
 * `List<String>`, and erasure would let one succeed over a list of numbers
 * and fail much later at the first element read.
 */
private fun positionalAccess(
  argsLocal: String,
  param: DataParam,
): CodeBlock {
  val type = TypeName.get(param.type)
  val reader = if (type.isPrimitive) "require" else "get"
  val target =
    if (type is ParameterizedTypeName) {
      CodeBlock.of($$"new $T<$T>() {}", TYPE_REF_TYPE, type)
    } else {
      CodeBlock.of($$"$T.class", type.box())
    }
  return CodeBlock.of($$"$L.$L($L, $L)", argsLocal, reader, param.position, target)
}
