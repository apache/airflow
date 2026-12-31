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

package org.apache.airflow.sdk.execution

import com.fasterxml.jackson.annotation.JsonTypeInfo
import io.ktor.utils.io.ByteChannel
import io.ktor.utils.io.exhausted
import io.ktor.utils.io.readByteArray
import io.ktor.utils.io.writeByteArray
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.airflow.sdk.ApiError
import org.apache.airflow.sdk.TaskStateStore
import org.apache.airflow.sdk.execution.comm.ArgBindingsFailed
import org.apache.airflow.sdk.execution.comm.GetVariable
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.comm.TaskInstance
import org.apache.airflow.sdk.execution.comm.XComResult
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.msgpack.core.MessagePack
import org.msgpack.core.buffer.ArrayBufferInput
import org.msgpack.value.Value
import org.msgpack.value.ValueFactory
import org.msgpack.value.ValueFactory.newArray
import org.msgpack.value.ValueFactory.newBoolean
import org.msgpack.value.ValueFactory.newInteger
import org.msgpack.value.ValueFactory.newMapBuilder
import org.msgpack.value.ValueFactory.newString
import scala.Option
import scala.jdk.javaapi.CollectionConverters
import java.io.ByteArrayOutputStream
import java.time.Duration
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread
import org.apache.airflow.sdk.Client as PublicClient
import scala.collection.immutable.`Map$` as ScalaMaps

fun byteArrayFromHexString(hexString: String): ByteArray =
  hexString
    .split(' ', '\r', '\n')
    .filter { it.isNotEmpty() }
    .map { it.toUByte(16).toByte() }
    .toByteArray()

class CommsTest {
  @Test
  @DisplayName("Should decode startup details")
  fun shouldDecodeStartupDetails() {
    // [2, msg, null] with msg coming from
    // https://github.com/astronomer/airflow/blob/f39c8da8/task-sdk/tests/task_sdk/execution_time/test_comms.py#L73-L108
    val data =
      """
      92 02 88 a4 74 79 70 65 ae 53 74 61 72 74 75 70 44 65 74 61 69 6c 73 a2 74 69 86 a2 69 64 d9 24
      34 64 38 32 38 61 36 32 2d 61 34 31 37 2d 34 39 33 36 2d 61 37 61 36 2d 32 62 33 66 61 62 61 63
      65 63 61 62 a7 74 61 73 6b 5f 69 64 a1 61 aa 74 72 79 5f 6e 75 6d 62 65 72 01 a6 72 75 6e 5f 69
      64 a1 62 a6 64 61 67 5f 69 64 a1 63 ae 64 61 67 5f 76 65 72 73 69 6f 6e 5f 69 64 d9 24 34 64 38
      32 38 61 36 32 2d 61 34 31 37 2d 34 39 33 36 2d 61 37 61 36 2d 32 62 33 66 61 62 61 63 65 63 61
      62 aa 74 69 5f 63 6f 6e 74 65 78 74 85 a7 64 61 67 5f 72 75 6e 8c a6 64 61 67 5f 69 64 a1 63 a6
      72 75 6e 5f 69 64 a1 62 ac 6c 6f 67 69 63 61 6c 5f 64 61 74 65 b4 32 30 32 34 2d 31 32 2d 30 31
      54 30 31 3a 30 30 3a 30 30 5a b3 64 61 74 61 5f 69 6e 74 65 72 76 61 6c 5f 73 74 61 72 74 b4 32
      30 32 34 2d 31 32 2d 30 31 54 30 30 3a 30 30 3a 30 30 5a b1 64 61 74 61 5f 69 6e 74 65 72 76 61
      6c 5f 65 6e 64 b4 32 30 32 34 2d 31 32 2d 30 31 54 30 31 3a 30 30 3a 30 30 5a aa 73 74 61 72 74
      5f 64 61 74 65 b4 32 30 32 34 2d 31 32 2d 30 31 54 30 31 3a 30 30 3a 30 30 5a a9 72 75 6e 5f 61
      66 74 65 72 b4 32 30 32 34 2d 31 32 2d 30 31 54 30 31 3a 30 30 3a 30 30 5a a8 65 6e 64 5f 64 61
      74 65 c0 a8 72 75 6e 5f 74 79 70 65 a6 6d 61 6e 75 61 6c a5 73 74 61 74 65 a7 73 75 63 63 65 73
      73 a4 63 6f 6e 66 c0 b5 63 6f 6e 73 75 6d 65 64 5f 61 73 73 65 74 5f 65 76 65 6e 74 73 90 a9 6d
      61 78 5f 74 72 69 65 73 00 ac 73 68 6f 75 6c 64 5f 72 65 74 72 79 c2 a9 76 61 72 69 61 62 6c 65
      73 c0 ab 63 6f 6e 6e 65 63 74 69 6f 6e 73 c0 a4 66 69 6c 65 a9 2f 64 65 76 2f 6e 75 6c 6c aa 73
      74 61 72 74 5f 64 61 74 65 b4 32 30 32 34 2d 31 32 2d 30 31 54 30 31 3a 30 30 3a 30 30 5a ac 64
      61 67 5f 72 65 6c 5f 70 61 74 68 a9 2f 64 65 76 2f 6e 75 6c 6c ab 62 75 6e 64 6c 65 5f 69 6e 66
      6f 82 a4 6e 61 6d 65 a8 61 6e 79 2d 6e 61 6d 65 a7 76 65 72 73 69 6f 6e ab 61 6e 79 2d 76 65 72
      73 69 6f 6e b2 73 65 6e 74 72 79 5f 69 6e 74 65 67 72 61 74 69 6f 6e a0 c0
      """.trimIndent()
    val result = CoordinatorComm.decode(byteArrayFromHexString(data))
    Assertions.assertInstanceOf(IncomingFrame::class.java, result)
    Assertions.assertInstanceOf(StartupDetails::class.java, result.body)
  }

  @Test
  @DisplayName("Should serialize all fields")
  fun shouldEncodeSucceedTask() {
    val endDate = OffsetDateTime.of(2024, 12, 1, 1, 0, 0, 0, ZoneOffset.UTC)
    val bytes =
      CoordinatorComm
        .encode(OutgoingFrame(3, TaskResult.success(endDate = endDate)))
        .fold(ByteArray(0)) { acc, buffer -> acc + buffer.toByteArray() }
    val actual = bytes.toHexString(HexFormat { bytes { byteSeparator = " " } })

    val expected =
      """
      92 03 85 a5 73 74 61 74 65 a7 73 75 63 63 65 73 73 a8 65 6e 64 5f 64 61 74 65 b4 32 30 32 34 2d
      31 32 2d 30 31 54 30 31 3a 30 30 3a 30 30 5a ac 74 61 73 6b 5f 6f 75 74 6c 65 74 73 90 ad 6f 75
      74 6c 65 74 5f 65 76 65 6e 74 73 90 a4 74 79 70 65 ab 53 75 63 63 65 65 64 54 61 73 6b
      """.trimIndent().replace('\n', ' ')

    Assertions.assertEquals(expected, actual)
  }

  private fun bodyFrame(
    type: String,
    vararg fields: Pair<String, Value>,
  ): (Int) -> ByteArray =
    { id ->
      val body =
        newMapBuilder()
          .apply { fields.forEach { (key, value) -> put(newString(key), value) } }
          .put(newString("type"), newString(type))
          .build()
      val out = ByteArrayOutputStream()
      MessagePack.newDefaultPacker(out).use { packer ->
        packer.packArrayHeader(3)
        packer.packInt(id)
        packer.packValue(body)
        packer.packNil()
      }
      out.toByteArray()
    }

  private fun responseFrame(
    id: Int,
    key: String = "return_value",
  ): ByteArray = bodyFrame("XComResult", "key" to newString(key), "value" to newInteger(1))(id)

  private fun okResponseFrame(id: Int): ByteArray = bodyFrame("OKResponse", "ok" to newBoolean(true))(id)

  // The supervisor answers a request that yields no result with a bare `[id]` frame.
  private fun emptyResponseFrame(id: Int): ByteArray {
    val out = ByteArrayOutputStream()
    MessagePack.newDefaultPacker(out).use { packer ->
      packer.packArrayHeader(1)
      packer.packInt(id)
    }
    return out.toByteArray()
  }

  private fun errorResponseFrame(id: Int): ByteArray {
    val out = ByteArrayOutputStream()
    MessagePack.newDefaultPacker(out).use { packer ->
      packer.packArrayHeader(3)
      packer.packInt(id)
      packer.packNil()
      packer.packMapHeader(2)
      packer.packString("type")
      packer.packString("ErrorResponse")
      packer.packString("detail")
      packer.packMapHeader(1)
      packer.packString("status_code")
      packer.packInt(500)
    }
    return out.toByteArray()
  }

  // An ErrorResponse carrying a typed `error` code and a one-entry `detail`, as the supervisor sends it.
  private fun typedErrorFrame(
    error: String,
    detailKey: String,
    detailValue: String,
  ): (Int) -> ByteArray =
    { id ->
      val out = ByteArrayOutputStream()
      MessagePack.newDefaultPacker(out).use { packer ->
        packer.packArrayHeader(3)
        packer.packInt(id)
        packer.packNil()
        packer.packMapHeader(3)
        packer.packString("type")
        packer.packString("ErrorResponse")
        packer.packString("error")
        packer.packString(error)
        packer.packString("detail")
        packer.packMapHeader(1)
        packer.packString(detailKey)
        packer.packString(detailValue)
      }
      out.toByteArray()
    }

  private fun readRequest(fromClient: ByteChannel): RawFrame =
    runBlocking {
      val prefix = fromClient.readByteArray(4)
      val payload = fromClient.readByteArray(Frame.parseLengthPrefix(prefix).toInt())
      Frame.decodeRaw(ArrayBufferInput(payload))
    }

  /**
   * Run one call on the public client against a fake supervisor that answers
   * its single request with [response]. Returns the raw request body as sent
   * on the wire and the exception the call threw, if any.
   */
  private fun roundTrip(
    response: (Int) -> ByteArray,
    details: StartupDetails = StartupDetails(),
    call: (PublicClient) -> Unit,
  ): Pair<Map<*, *>, Throwable?> {
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)
    val client = PublicClient(details, CoordinatorClient(comm))

    val requests = ConcurrentLinkedQueue<RawFrame>()
    val server =
      Thread {
        val request = readRequest(fromClient)
        requests.add(request)
        runBlocking { toClient.writeFrame(response(request.id)) }
      }
    server.start()
    val failure = runCatching { call(client) }.exceptionOrNull()
    server.join()
    comm.close()

    return (requests.single().rawBody as Map<*, *>) to failure
  }

  /**
   * Like [roundTrip], but on the transport client, which is where the calls a
   * trigger or a decider makes live.
   */
  private fun <T> transportRoundTrip(
    response: (Int) -> ByteArray,
    call: (CoordinatorClient) -> T,
  ): Triple<Map<*, *>, T?, Throwable?> {
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)
    val client = CoordinatorClient(comm)

    val requests = ConcurrentLinkedQueue<RawFrame>()
    val server =
      Thread {
        val request = readRequest(fromClient)
        requests.add(request)
        runBlocking { toClient.writeFrame(response(request.id)) }
      }
    server.start()
    val outcome = runCatching { call(client) }
    server.join()
    comm.close()

    return Triple(requests.single().rawBody as Map<*, *>, outcome.getOrNull(), outcome.exceptionOrNull())
  }

  private suspend fun ByteChannel.writeFrame(payload: ByteArray) {
    writeByteArray(Frame.lengthPrefix(payload.size.toUInt()))
    writeByteArray(payload)
  }

  private suspend fun ByteChannel.readOneRequest() {
    val prefix = readByteArray(4)
    readByteArray(Frame.parseLengthPrefix(prefix).toInt())
  }

  @Test
  @DisplayName("Should deliver a reply while other callers wait for room in LogSender")
  @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  fun deliversReplyWhileOtherCallersWaitForLogRoom() {
    val savedNamed = Log.namedThresholds
    // The code that reads replies logs a warning for the stray frame below. The WARNING threshold keeps debug lines
    // off, so the calling thread logs nothing.
    Log.namedThresholds = mapOf(CoordinatorComm::class.java.typeName to Level.WARNING)
    val logs = ByteChannel(autoFlush = true)
    val waiting = blockLogRoom(logs)
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)
    try {
      val result =
        runBlocking {
          toClient.writeFrame(responseFrame(99, key = "stray"))
          toClient.writeFrame(responseFrame(0, key = "return_value"))
          withTimeoutOrNull(10_000) { comm.communicate<XComResult>(GetVariable().also { it.key = "k" }) }
        }
      Assertions.assertEquals("return_value", result?.key, "the reply should arrive although other callers wait for room")
    } finally {
      comm.close()
      releaseLogRoom(logs, waiting)
      Log.namedThresholds = savedNamed
    }
  }

  @Test
  @DisplayName("Should deliver a reply, and log it at debug level, while other callers wait for room in LogSender")
  @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  fun deliversReplyWithDebugLogWhileOtherCallersWaitForLogRoom() {
    val savedNamed = Log.namedThresholds
    Log.namedThresholds = mapOf(CoordinatorComm::class.java.typeName to Level.DEBUG)
    LogSender.reset()
    val logs = ByteChannel(autoFlush = true)
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)
    var waiting: Thread? = null
    try {
      val result =
        runBlocking {
          val reply = async(Dispatchers.IO) { comm.communicate<XComResult>(GetVariable().also { it.key = "k" }) }
          // The calling thread logs the request before LogSender has a channel, so that line needs no room.
          fromClient.readOneRequest()
          waiting = blockLogRoom(logs)
          toClient.writeFrame(responseFrame(0, key = "return_value"))
          withTimeoutOrNull(10_000) { reply.await() }.also { if (it == null) reply.cancel() }
        }
      Assertions.assertEquals("return_value", result?.key, "the reply should arrive although other callers wait for room")
    } finally {
      comm.close()
      waiting?.let { releaseLogRoom(logs, it) }
      Log.namedThresholds = savedNamed
    }
  }

  @Test
  @DisplayName("Should read the first frame, and log it at debug level, while other callers wait for room in LogSender")
  @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  fun readsFirstFrameWithDebugLogWhileOtherCallersWaitForLogRoom() {
    val savedNamed = Log.namedThresholds
    Log.namedThresholds = mapOf(CoordinatorComm::class.java.typeName to Level.DEBUG)
    val logs = ByteChannel(autoFlush = true)
    val waiting = blockLogRoom(logs)
    val toClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, ByteChannel(autoFlush = true))
    try {
      val frame = CompletableFuture<IncomingFrame>()
      // A separate thread reads the frame, so that the test can fail with its own assertion message if the read waits
      // for room.
      thread { frame.complete(runBlocking { comm.readMessage() }) }
      runBlocking { toClient.writeFrame(responseFrame(7, key = "first")) }

      val read = runCatching { frame.get(10, TimeUnit.SECONDS) }.getOrNull()
      Assertions.assertEquals(7, read?.id, "the first frame should arrive although other callers wait for room")
    } finally {
      comm.close()
      releaseLogRoom(logs, waiting)
      Log.namedThresholds = savedNamed
    }
  }

  @Test
  @DisplayName("Should discard a frame with no matching waiter and still deliver the correct response")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun discardsUnmatchedFrameAndDeliversCorrectResponse() {
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)

    val result =
      runBlocking {
        // A frame whose id (99) matches no in-flight request.
        // The dispatcher must drop the stray frame and still hand id 0 to its waiter.
        toClient.writeFrame(responseFrame(99, key = "stray"))
        toClient.writeFrame(responseFrame(0, key = "return_value"))
        comm.communicate<XComResult>(GetVariable().also { it.key = "k" })
      }

    Assertions.assertEquals("return_value", result.key)
    comm.close()
  }

  @Test
  @DisplayName("Should keep many requests in flight and match out-of-order responses")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun allowsMultipleInFlightRequestsAnsweredOutOfOrder() {
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)
    val n = 10

    // Collect every request before answering any, then reply in reverse order.
    val server =
      Thread {
        runBlocking {
          val ids =
            (0 until n).map {
              val prefix = fromClient.readByteArray(4)
              val payload = fromClient.readByteArray(Frame.parseLengthPrefix(prefix).toInt())
              CoordinatorComm.decode(payload).id
            }
          ids.reversed().forEach { toClient.writeFrame(responseFrame(it)) }
        }
      }
    server.start()

    val errors = ConcurrentLinkedQueue<Throwable>()
    val results = ConcurrentLinkedQueue<XComResult>()
    val workers =
      (1..n).map {
        Thread {
          try {
            results.add(runBlocking { comm.communicate<XComResult>(GetVariable().also { it.key = "k" }) })
          } catch (e: Throwable) {
            errors.add(e)
          }
        }
      }
    workers.forEach { it.start() }
    workers.forEach { it.join() }
    server.join()

    Assertions.assertTrue(errors.isEmpty(), "concurrent in-flight calls failed: $errors")
    Assertions.assertEquals(n, results.size)
    comm.close()
  }

  @Test
  @DisplayName("Should stay correlated when the client is called from many threads")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun publicClientSurvivesConcurrentThreadCalls() {
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)
    val details =
      StartupDetails().also {
        it.ti =
          TaskInstance().also { ti ->
            ti.dagId = "d"
            ti.runId = "r"
          }
      }
    val client = PublicClient(details, CoordinatorClient(comm))
    val n = 50

    val server =
      Thread {
        runBlocking {
          repeat(n) {
            val prefix = fromClient.readByteArray(4)
            val payload = fromClient.readByteArray(Frame.parseLengthPrefix(prefix).toInt())
            toClient.writeFrame(responseFrame(CoordinatorComm.decode(payload).id))
          }
        }
      }
    server.start()

    val errors = ConcurrentLinkedQueue<Throwable>()
    val results = ConcurrentLinkedQueue<Any?>()
    val workers =
      (1..n).map {
        Thread {
          try {
            results.add(client.getXCom(taskId = "upstream"))
          } catch (e: Throwable) {
            errors.add(e)
          }
        }
      }
    workers.forEach { it.start() }
    workers.forEach { it.join() }
    server.join()

    Assertions.assertTrue(errors.isEmpty(), "concurrent public-client calls failed: $errors")
    Assertions.assertEquals(n, results.size)
    comm.close()
  }

  @Test
  @DisplayName("triggerDagRun takes the OKResponse the supervisor answers a trigger with")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun triggerDagRunAcceptsOkResponse() {
    val (body, alreadyExists, failure) =
      transportRoundTrip(::okResponseFrame) {
        it.triggerDagRun(
          dagId = "downstream",
          runId = "manual__2026-09-30T00:00:00+00:00",
          logicalDate = OffsetDateTime.parse("2026-09-30T00:00:00Z"),
          runAfter = null,
          conf = mapOf("rows" to 2),
          resetDagRun = false,
          note = null,
        )
      }

    Assertions.assertNull(failure, "triggerDagRun should return normally on an OKResponse, got $failure")
    Assertions.assertEquals(false, alreadyExists)
    Assertions.assertEquals("TriggerDagRun", body["type"])
    Assertions.assertEquals("downstream", body["dag_id"])
    Assertions.assertEquals("manual__2026-09-30T00:00:00+00:00", body["run_id"])
    // MessagePack packs a small integer as a byte, so the conf is compared by how it reads.
    Assertions.assertEquals("{rows=2}", body["conf"].toString())
  }

  @Test
  @DisplayName("triggerDagRun reports an existing run rather than failing")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun triggerDagRunReportsAnExistingRun() {
    val (_, alreadyExists, failure) =
      transportRoundTrip(typedErrorFrame("DAGRUN_ALREADY_EXISTS", "dag_id", "downstream")) {
        it.triggerDagRun("downstream", "run", null, null, null, false, null)
      }

    Assertions.assertNull(failure, "an existing run is a value, not an error, got $failure")
    Assertions.assertEquals(true, alreadyExists)
  }

  @Test
  @DisplayName("getDagRunState reads the state out of a DagRunStateResult")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun getDagRunStateReadsTheState() {
    val (body, state, failure) =
      transportRoundTrip(
        bodyFrame("DagRunStateResult", "state" to newString("running")),
      ) { it.getDagRunState("downstream", "run") }

    Assertions.assertNull(failure, "getDagRunState should return normally, got $failure")
    Assertions.assertEquals("running", state)
    Assertions.assertEquals("GetDagRunState", body["type"])
    Assertions.assertEquals("downstream", body["dag_id"])
    Assertions.assertEquals("run", body["run_id"])
  }

  @Test
  @DisplayName("isDagPaused reads is_paused out of a DagResult")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun isDagPausedReadsTheFlag() {
    val (body, paused, failure) =
      transportRoundTrip(
        bodyFrame(
          "DagResult",
          "dag_id" to newString("downstream"),
          "is_paused" to newBoolean(true),
        ),
      ) { it.isDagPaused("downstream") }

    Assertions.assertNull(failure, "isDagPaused should return normally, got $failure")
    Assertions.assertEquals(true, paused)
    Assertions.assertEquals("GetDag", body["type"])
    Assertions.assertEquals("downstream", body["dag_id"])
  }

  @Test
  @DisplayName("getVariable returns null on VARIABLE_NOT_FOUND instead of raising")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun getVariableReturnsNullWhenNotFound() {
    var value: Any? = "unset"
    val (body, failure) =
      roundTrip(typedErrorFrame("VARIABLE_NOT_FOUND", "key", "optional_setting")) {
        value = it.getVariable("optional_setting")
      }

    Assertions.assertNull(failure, "getVariable should return normally on VARIABLE_NOT_FOUND, got $failure")
    Assertions.assertEquals("GetVariable", body["type"])
    Assertions.assertEquals("optional_setting", body["key"])
    Assertions.assertNull(value)
  }

  @Test
  @DisplayName("getVariable raises ApiError for any other error response")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun getVariableRaisesApiErrorOnOtherErrors() {
    val (_, failure) = roundTrip(::errorResponseFrame) { it.getVariable("optional_setting") }

    Assertions.assertInstanceOf(ApiError::class.java, failure)
  }

  @Test
  @DisplayName("setVariable keeps a null description on the wire so the supervisor accepts the request")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun setVariableKeepsNullDescriptionOnTheWire() {
    val (body, failure) = roundTrip(::emptyResponseFrame) { it.setVariable("k", "v") }

    Assertions.assertNull(failure, "setVariable should return normally on an empty response, got $failure")
    Assertions.assertEquals("PutVariable", body["type"])
    Assertions.assertEquals("k", body["key"])
    Assertions.assertEquals("v", body["value"])
    Assertions.assertTrue(body.containsKey("description"), "description must be sent even when null: $body")
    Assertions.assertNull(body["description"])
  }

  @Test
  @DisplayName("setXCom keeps a null value on the wire so the supervisor stores a null XCom")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun setXComKeepsNullValueOnTheWire() {
    val details =
      StartupDetails().also {
        it.ti =
          TaskInstance().also { ti ->
            ti.dagId = "d"
            ti.taskId = "t"
            ti.runId = "r"
          }
      }
    val (body, failure) = roundTrip(::emptyResponseFrame, details) { it.setXCom(value = null) }

    Assertions.assertNull(failure, "setXCom should return normally on an empty response, got $failure")
    Assertions.assertEquals("SetXCom", body["type"])
    Assertions.assertEquals("return_value", body["key"])
    Assertions.assertTrue(body.containsKey("value"), "value must be sent even when null: $body")
    Assertions.assertNull(body["value"])
  }

  @Test
  @DisplayName("setXCom sends dag_result only when Airflow says the task returns the Dag result")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun setXComSendsDagResultForAResultTask() {
    for (returnsDagResult in listOf(true, false, null)) {
      val details = setXComDetails().also { it.tiContext = TIRunContext().also { c -> c.returnsDagResult = returnsDagResult } }
      val (body, failure) = roundTrip(::emptyResponseFrame, details) { it.setXCom(key = "extra", value = 1L) }

      Assertions.assertNull(failure, "setXCom should return normally, got $failure")
      Assertions.assertEquals(returnsDagResult == true, body["dag_result"], "returns_dag_result=$returnsDagResult")
    }
  }

  @Test
  @DisplayName("setVariable sends the description when one is given")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun setVariableSendsDescription() {
    val (body, failure) = roundTrip(::emptyResponseFrame) { it.setVariable("k", "v", "why") }

    Assertions.assertNull(failure, "setVariable should return normally on an empty response, got $failure")
    Assertions.assertEquals("why", body["description"])
  }

  @Test
  @DisplayName("deleteVariable sends the key and accepts the supervisor's OK response")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun deleteVariableAcceptsOkResponse() {
    val (body, failure) = roundTrip(::okResponseFrame) { it.deleteVariable("k") }

    Assertions.assertNull(failure, "deleteVariable should return normally on OKResponse, got $failure")
    Assertions.assertEquals("DeleteVariable", body["type"])
    Assertions.assertEquals("k", body["key"])
  }

  @Test
  @DisplayName("deleteVariable raises ApiError when the supervisor reports an error")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun deleteVariableRaisesApiErrorOnErrorResponse() {
    val (_, failure) = roundTrip(::errorResponseFrame) { it.deleteVariable("k") }

    Assertions.assertInstanceOf(ApiError::class.java, failure)
  }

  @Test
  @DisplayName("getXCom sends a null map index, which the server resolves by the task's definition")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun getXComSendsNullMapIndex() {
    val (body, failure) =
      roundTrip({ responseFrame(it) }) {
        it.getXCom(dagId = "dag", runId = "run", taskId = "upstream")
      }

    Assertions.assertNull(failure, "getXCom should return normally on XComResult, got $failure")
    Assertions.assertEquals("GetXCom", body["type"])
    Assertions.assertNull(body["map_index"])
  }

  private val tiId: UUID = UUID.fromString("0199a5d6-1c2e-7c6a-9c1e-7a2f7f0d1e42")

  private fun currentTaskInstance() = StartupDetails().also { it.ti = TaskInstance().also { ti -> ti.id = tiId } }

  @Test
  @DisplayName("taskStateStore.get sends the task instance ID and key and unwraps the stored value")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun taskStateStoreGetUnwrapsResult() {
    var value: Any? = null
    val (body, failure) =
      roundTrip(bodyFrame("TaskStateStoreResult", "value" to newString("job-42")), currentTaskInstance()) {
        value = it.taskStateStore.get("job_id")
      }

    Assertions.assertNull(failure, "get should return normally on TaskStateStoreResult, got $failure")
    Assertions.assertEquals("GetTaskStateStore", body["type"])
    Assertions.assertEquals(tiId.toString(), body["ti_id"])
    Assertions.assertEquals("job_id", body["key"])
    Assertions.assertEquals("job-42", value)
  }

  @Test
  @DisplayName("taskStateStore.get returns null on TASK_STORE_NOT_FOUND instead of raising")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun taskStateStoreGetReturnsNullWhenNotFound() {
    var value: Any? = "unset"
    val (_, failure) =
      roundTrip(typedErrorFrame("TASK_STORE_NOT_FOUND", "key", "job_id"), currentTaskInstance()) {
        value = it.taskStateStore.get("job_id")
      }

    Assertions.assertNull(failure, "get should return normally on TASK_STORE_NOT_FOUND, got $failure")
    Assertions.assertNull(value)
  }

  @Test
  @DisplayName("taskStateStore.get raises ApiError for any other error response")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun taskStateStoreGetRaisesApiErrorOnOtherErrors() {
    val (_, failure) = roundTrip(::errorResponseFrame, currentTaskInstance()) { it.taskStateStore.get("job_id") }

    Assertions.assertInstanceOf(ApiError::class.java, failure)
  }

  @Test
  @DisplayName("taskStateStore.set keeps a null expires_at on the wire so the supervisor accepts the request")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun taskStateStoreSetKeepsNullExpiresAtOnTheWire() {
    val (body, failure) =
      roundTrip(::okResponseFrame, currentTaskInstance()) { it.taskStateStore.set("job_id", 42, TaskStateStore.NEVER_EXPIRE) }

    Assertions.assertNull(failure, "set should return normally on OKResponse, got $failure")
    Assertions.assertEquals("SetTaskStateStore", body["type"])
    Assertions.assertEquals(tiId.toString(), body["ti_id"])
    Assertions.assertEquals("job_id", body["key"])
    Assertions.assertEquals(42L, body["value"])
    Assertions.assertTrue(body.containsKey("expires_at"), "expires_at must be sent even when null: $body")
    Assertions.assertNull(body["expires_at"])
  }

  @Test
  @DisplayName("taskStateStore.set sends expires_at as an ISO-8601 timestamp when a retention is given")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun taskStateStoreSetSendsIsoExpiresAt() {
    val (body, failure) =
      roundTrip(::okResponseFrame, currentTaskInstance()) { it.taskStateStore.set("job_id", 42, Duration.ofHours(6)) }

    Assertions.assertNull(failure, "set should return normally on OKResponse, got $failure")
    val expiresAt = OffsetDateTime.parse(body["expires_at"] as String)
    Assertions.assertEquals(ZoneOffset.UTC, expiresAt.offset)
    Assertions.assertTrue(expiresAt.isAfter(OffsetDateTime.now(ZoneOffset.UTC).plusHours(5)), "expires_at $expiresAt")
  }

  @Test
  @DisplayName("taskStateStore.delete and clear send the task instance ID and accept the supervisor's OK response")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun taskStateStoreDeleteAndClearAcceptOkResponse() {
    val (deleteBody, deleteFailure) = roundTrip(::okResponseFrame, currentTaskInstance()) { it.taskStateStore.delete("job_id") }
    val (clearBody, clearFailure) = roundTrip(::okResponseFrame, currentTaskInstance()) { it.taskStateStore.clear() }

    Assertions.assertNull(deleteFailure, "delete should return normally on OKResponse, got $deleteFailure")
    Assertions.assertEquals("DeleteTaskStateStore", deleteBody["type"])
    Assertions.assertEquals(tiId.toString(), deleteBody["ti_id"])
    Assertions.assertEquals("job_id", deleteBody["key"])

    Assertions.assertNull(clearFailure, "clear should return normally on OKResponse, got $clearFailure")
    Assertions.assertEquals("ClearTaskStateStore", clearBody["type"])
    Assertions.assertEquals(tiId.toString(), clearBody["ti_id"])
  }

  @Test
  @DisplayName("skipDownstreamTasks sends the task IDs to skip and accepts the supervisor's empty response")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun skipDownstreamTasksSendsTaskIds() {
    val (body, failure) =
      roundTrip(::emptyResponseFrame) { it.impl.skipDownstreamTasks(listOf("report_empty", "audit")) }

    Assertions.assertNull(failure, "skipDownstreamTasks should return normally on an empty response, got $failure")
    Assertions.assertEquals("SkipDownstreamTasks", body["type"])
    Assertions.assertEquals(listOf("report_empty", "audit"), body["tasks"])
  }

  @Test
  @DisplayName("setRenderedMapIndex sends the label as it is and accepts the supervisor's empty response")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun setRenderedMapIndexSendsTheLabel() {
    for (label in listOf("instance 3 of 10", "")) {
      val (body, failure) = roundTrip(::emptyResponseFrame) { it.impl.setRenderedMapIndex(label) }

      Assertions.assertNull(failure, "setRenderedMapIndex should return normally on an empty response, got $failure")
      Assertions.assertEquals("SetRenderedMapIndex", body["type"], "label '$label'")
      Assertions.assertEquals(label, body["rendered_map_index"], "label '$label'")
    }
  }

  @Test
  @DisplayName("skipDownstreamTasks sends nothing when there is nothing to skip")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun skipDownstreamTasksSendsNothingForEmptyList() {
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)

    CoordinatorClient(comm).skipDownstreamTasks(emptyList())

    runBlocking { fromClient.flushAndClose() }
    Assertions.assertTrue(fromClient.isClosedForRead, "no frame should have been written")
    comm.close()
  }

  @Test
  @DisplayName("setXCom rejects a byte array nested in the value without writing anything to the supervisor")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun setXComRejectsByteArrayBeforeWriting() {
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)
    val details =
      StartupDetails().also {
        it.ti =
          TaskInstance().also { ti ->
            ti.dagId = "d"
            ti.taskId = "t"
            ti.runId = "r"
          }
      }
    val client = PublicClient(details, CoordinatorClient(comm))
    // Answer the first request in advance. If setXCom sent the byte array anyway,
    // this reply would let setXCom return. Then assertThrows would fail at once
    // instead of the test waiting for its 30-second timeout.
    runBlocking { toClient.writeFrame(emptyResponseFrame(0)) }

    val error =
      Assertions.assertThrows(IllegalArgumentException::class.java) {
        client.setXCom(value = mapOf("blob" to byteArrayOf(1)))
      }

    Assertions.assertTrue("Base64" in error.message.orEmpty(), "the error should suggest an encoding: $error")
    runBlocking { fromClient.flushAndClose() }
    Assertions.assertTrue(runBlocking { fromClient.exhausted() }, "nothing should be written to the supervisor")
    comm.close()
  }

  @Test
  @DisplayName("setXCom rejects an object with no properties without writing anything to the supervisor")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun setXComRejectsEmptyBeanBeforeWriting() {
    val error = assertSetXComRejectedWithoutWriting(NoProperties())
    Assertions.assertTrue(NoProperties::class.java.name in error.message.orEmpty(), error.message)
    Assertions.assertTrue("would be stored as {}" in error.message.orEmpty(), error.message)
  }

  @Test
  @DisplayName("setXCom rejects an object with no properties nested in a map or list")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun setXComRejectsNestedEmptyBeanBeforeWriting() {
    val inMap = assertSetXComRejectedWithoutWriting(mapOf("score" to NoProperties()))
    Assertions.assertTrue(NoProperties::class.java.name in inMap.message.orEmpty(), inMap.message)
    Assertions.assertTrue("[\"score\"]" in inMap.message.orEmpty(), "the error should name the path: ${inMap.message}")
    val inList = assertSetXComRejectedWithoutWriting(listOf(1L, NoProperties()))
    Assertions.assertTrue(NoProperties::class.java.name in inList.message.orEmpty(), inList.message)
  }

  @Test
  @DisplayName("setXCom rejects an object with no properties in a field typed with a type id, with the same message")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun setXComRejectsTypedEmptyBeanBeforeWriting() {
    val error = assertSetXComRejectedWithoutWriting(Outcome(Skipped()))
    Assertions.assertTrue(Skipped::class.java.name in error.message.orEmpty(), error.message)
    Assertions.assertTrue("would be stored as {}" in error.message.orEmpty(), error.message)
  }

  @Test
  @DisplayName("setXCom encodes a type with the Jackson module registered for it on the classpath")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun setXComUsesJacksonModulesOnTheClasspath() {
    val (body, failure) =
      roundTrip(::emptyResponseFrame, setXComDetails()) {
        it.setXCom(value = mapOf("custom" to listOf(ModuleEncoded())))
      }
    Assertions.assertNull(failure, "setXCom should return normally, got $failure")
    Assertions.assertEquals(mapOf("custom" to listOf("encoded by TestValueModule")), body["value"])
  }

  @Test
  @DisplayName("setXCom encodes Scala collections and Option as JSON with jackson-module-scala on the classpath")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun setXComEncodesScalaValues() {
    val rows = CollectionConverters.asScala(listOf(1L, 2L)).toList()
    val options = ScalaMaps.`MODULE$`.from(CollectionConverters.asScala(mapOf("region" to "eu")))
    val value = mapOf("rows" to rows, "options" to options, "region" to Option.apply("eu"), "missing" to Option.empty<String>())

    val (body, failure) = roundTrip(::emptyResponseFrame, setXComDetails()) { it.setXCom(value = value) }

    Assertions.assertNull(failure, "setXCom should return normally, got $failure")
    Assertions.assertEquals(
      mapOf("rows" to listOf(1L, 2L), "options" to mapOf("region" to "eu"), "region" to "eu", "missing" to null),
      body["value"],
    )
  }

  @Test
  @DisplayName("setXCom sends JSON scalars, maps and lists unchanged, including null elements")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun setXComSendsJsonValues() {
    val details = setXComDetails()
    val values =
      listOf<Any>(
        42L,
        "ok",
        true,
        listOf(1L, 2L),
        mapOf("region" to "eu", "threshold" to 0.5),
        mapOf("region" to null),
        listOf(1L, null),
      )
    for (value in values) {
      val (body, failure) = roundTrip(::emptyResponseFrame, details) { it.setXCom(value = value) }
      Assertions.assertNull(failure, "setXCom($value) should return normally, got $failure")
      Assertions.assertEquals("SetXCom", body["type"])
      Assertions.assertEquals(value, body["value"])
    }
  }

  @Test
  @DisplayName("setXCom encodes a Java bean as its properties, an enum as its name and a date-time as an ISO-8601 string")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun setXComEncodesJavaObjects() {
    val details = setXComDetails()
    val at = OffsetDateTime.of(2024, 12, 1, 1, 0, 0, 0, ZoneOffset.UTC)

    val (beanBody, beanFailure) = roundTrip(::emptyResponseFrame, details) { it.setXCom(value = Score("eu", 0.5)) }
    Assertions.assertNull(beanFailure, "setXCom of a bean should return normally, got $beanFailure")
    Assertions.assertEquals("SetXCom", beanBody["type"])
    Assertions.assertEquals(mapOf("region" to "eu", "threshold" to 0.5), beanBody["value"])

    val (enumBody, enumFailure) = roundTrip(::emptyResponseFrame, details) { it.setXCom(value = Region.EU) }
    Assertions.assertNull(enumFailure, "setXCom of an enum should return normally, got $enumFailure")
    Assertions.assertEquals("EU", enumBody["value"])

    val (timeBody, timeFailure) = roundTrip(::emptyResponseFrame, details) { it.setXCom(value = at) }
    Assertions.assertNull(timeFailure, "setXCom of an OffsetDateTime should return normally, got $timeFailure")
    Assertions.assertEquals("2024-12-01T01:00:00Z", timeBody["value"])
  }

  @Test
  @DisplayName("setXCom and taskStateStore.set encode a class with a type id as its properties, without the id")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun userValuesOmitTypeIds() {
    val (xcomBody, xcomFailure) =
      roundTrip(::emptyResponseFrame, setXComDetails()) { it.setXCom(value = TypedScore("eu")) }
    Assertions.assertNull(xcomFailure, "setXCom should return normally, got $xcomFailure")
    Assertions.assertEquals(mapOf("region" to "eu"), xcomBody["value"])

    val (storeBody, storeFailure) =
      roundTrip(::okResponseFrame, currentTaskInstance()) {
        it.taskStateStore.set("job_id", TypedScore("eu"), TaskStateStore.NEVER_EXPIRE)
      }
    Assertions.assertNull(storeFailure, "taskStateStore.set should return normally, got $storeFailure")
    Assertions.assertEquals(mapOf("region" to "eu"), storeBody["value"])
  }

  @Test
  @DisplayName("taskStateStore.set encodes a Java bean as its properties")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun taskStateStoreSetSendsBean() {
    val (body, failure) =
      roundTrip(::okResponseFrame, currentTaskInstance()) {
        it.taskStateStore.set("job_id", Score("eu", 0.5), TaskStateStore.NEVER_EXPIRE)
      }
    Assertions.assertNull(failure, "taskStateStore.set of a bean should return normally, got $failure")
    Assertions.assertEquals("SetTaskStateStore", body["type"])
    Assertions.assertEquals(mapOf("region" to "eu", "threshold" to 0.5), body["value"])
  }

  @Test
  @DisplayName("taskStateStore.set rejects an object with no properties without writing anything to the supervisor")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun taskStateStoreSetRejectsEmptyBeanBeforeWriting() {
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)
    val client = PublicClient(currentTaskInstance(), CoordinatorClient(comm))
    runBlocking { toClient.writeFrame(okResponseFrame(0)) }

    val error =
      Assertions.assertThrows(IllegalArgumentException::class.java) {
        client.taskStateStore.set("job_id", NoProperties(), TaskStateStore.NEVER_EXPIRE)
      }

    Assertions.assertTrue(NoProperties::class.java.name in error.message.orEmpty(), error.message)
    runBlocking { fromClient.flushAndClose() }
    Assertions.assertTrue(runBlocking { fromClient.exhausted() }, "nothing should be written to the supervisor")
    comm.close()
  }

  private fun setXComDetails() =
    StartupDetails().also {
      it.ti =
        TaskInstance().also { ti ->
          ti.dagId = "d"
          ti.taskId = "t"
          ti.runId = "r"
        }
    }

  private fun assertSetXComRejectedWithoutWriting(value: Any): IllegalArgumentException {
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)
    val client = PublicClient(setXComDetails(), CoordinatorClient(comm))
    // Answer the first request in advance. If setXCom sent the value anyway,
    // this reply would let setXCom return. Then assertThrows would fail at once
    // instead of the test waiting for its 30-second timeout.
    runBlocking { toClient.writeFrame(emptyResponseFrame(0)) }

    val error =
      Assertions.assertThrows(IllegalArgumentException::class.java) {
        client.setXCom(value = value)
      }

    runBlocking { fromClient.flushAndClose() }
    Assertions.assertTrue(runBlocking { fromClient.exhausted() }, "nothing should be written to the supervisor")
    comm.close()
    return error
  }

  /** A class with no JavaBean properties. */
  private class NoProperties

  /** A type that Jackson writes with a type id wherever a field declares it. */
  @JsonTypeInfo(use = JsonTypeInfo.Id.CLASS)
  private abstract class Verdict

  /** A [Verdict] with no JavaBean properties. */
  private class Skipped : Verdict()

  /** Holds a [Verdict] in a field declared as one, so Jackson writes it through serializeWithType. */
  @Suppress("unused")
  private class Outcome(
    val verdict: Verdict,
  )

  /** A class Jackson stores as its bean properties. */
  @Suppress("unused")
  private class Score(
    val region: String,
    val threshold: Double,
  )

  /** A class Jackson would write with a type id if it were serialized as the root value. */
  @Suppress("unused")
  @JsonTypeInfo(use = JsonTypeInfo.Id.CLASS)
  private class TypedScore(
    val region: String,
  )

  private enum class Region { EU }

  @Test
  @DisplayName("Should fail a pending call when the coordinator socket closes")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun failsPendingCallWhenSocketCloses() {
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)

    Assertions.assertThrows(ApiError::class.java) {
      runBlocking {
        val call = async { comm.communicate<XComResult>(GetVariable().also { it.key = "k" }) }
        // No response is ever written; closing the read side must surface an
        // error to the waiting caller instead of hanging forever.
        toClient.flushAndClose()
        call.await()
      }
    }
    comm.close()
  }

  @Test
  @DisplayName("Should fail a call that is still in flight when the comm is closed")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun closeFailsInFlightCall() {
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)

    Assertions.assertThrows(ApiError::class.java) {
      runBlocking {
        val call = async { comm.communicate<XComResult>(GetVariable().also { it.key = "k" }) }
        fromClient.readOneRequest()
        // The waiter awaits in the caller's own scope, so closing the comm should make it stop waiting.
        comm.close()
        call.await()
      }
    }
  }

  @Test
  @DisplayName("Should fail only the request whose response cannot be decoded")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun undecodableResponseFailsOnlyItsOwnRequest() {
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)

    runBlocking {
      supervisorScope {
        // Start the calls one at a time so their ids are known: 0, then 1.
        val undecodable = async { comm.communicate<XComResult>(GetVariable().also { it.key = "a" }) }
        fromClient.readOneRequest()
        val healthy = async { comm.communicate<XComResult>(GetVariable().also { it.key = "b" }) }
        fromClient.readOneRequest()

        toClient.writeFrame(bodyFrame("SomeFutureMessage")(0))
        toClient.writeFrame(responseFrame(1))

        Assertions.assertInstanceOf(
          ApiError::class.java,
          runCatching { undecodable.await() }.exceptionOrNull(),
          "a response naming an unknown type should fail its own request",
        )
        // The dispatcher survived the bad frame, so the other call still lands.
        Assertions.assertEquals("return_value", healthy.await().key)
      }
    }
    comm.close()
  }

  @Test
  @DisplayName("Should keep the original cause when a malformed frame stops the dispatcher")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun malformedFramePreservesOriginalCause() {
    val toClient = ByteChannel(autoFlush = true)
    val fromClient = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toClient, fromClient)

    val failure =
      runBlocking {
        supervisorScope {
          val call = async { comm.communicate<XComResult>(GetVariable().also { it.key = "k" }) }
          fromClient.readOneRequest()
          // Msgpack nil where the frame envelope belongs: without an id there is no
          // request to attribute the failure to, so every waiter goes down with it.
          toClient.writeFrame(byteArrayOf(0xc0.toByte()))
          runCatching { call.await() }.exceptionOrNull()
        }
      }

    Assertions.assertInstanceOf(ApiError::class.java, failure)
    val causes = generateSequence(failure) { it.cause }.toList()
    Assertions.assertTrue(
      causes.any { it !is ApiError },
      "the underlying decode failure should be preserved, got: $causes",
    )
    comm.close()
  }

  @Test
  @DisplayName("resolveArgBindings sends the Dag document as it is, and answers with the resolved bindings")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun resolveArgBindingsRoundTrip() {
    val document = mapOf("__version" to 3L, "dag" to mapOf("dag_id" to "d", "deadline" to null, "tasks" to listOf(mapOf("task_id" to "t"))))
    val binding =
      ValueFactory.newMap(
        newString("name"),
        newString("path"),
        newString("kind"),
        newString("literal"),
        newString("value"),
        newString("a"),
        newString("apply_map"),
        newBoolean(true),
      )

    val (request, reply, failure) =
      transportRoundTrip(bodyFrame("ArgBindingsResult", "bindings" to newArray(binding))) { it.resolveArgBindings(document) }

    Assertions.assertNull(failure, "resolveArgBindings failed: $failure")
    Assertions.assertEquals("ResolveArgBindings", request["type"])
    Assertions.assertEquals(document, request["dag"])
    val resolved = (reply as ArgBindingsReply.Resolved).bindings
    Assertions.assertEquals(listOf(mapOf("name" to "path", "kind" to "literal", "value" to "a", "apply_map" to true)), resolved)
  }

  @Test
  @DisplayName("resolveArgBindings reports each outcome Airflow answers with, and an error as an ApiError")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun resolveArgBindingsOutcomes() {
    for ((wire, outcome) in listOf(
      "skip" to ArgBindingsFailed.Outcome.SKIP,
      "fail" to ArgBindingsFailed.Outcome.FAIL,
      "fail_without_retry" to ArgBindingsFailed.Outcome.FAIL_WITHOUT_RETRY,
    )) {
      val (_, reply, failure) =
        transportRoundTrip(bodyFrame("ArgBindingsFailed", "outcome" to newString(wire), "error" to newString("no file"))) {
          it.resolveArgBindings(emptyMap())
        }

      Assertions.assertNull(failure, "$wire: $failure")
      val failed = reply as ArgBindingsReply.Failed
      Assertions.assertEquals(outcome, failed.outcome, wire)
      Assertions.assertEquals("no file", failed.error, wire)
    }
    val (_, _, error) = transportRoundTrip(typedErrorFrame("API_SERVER_ERROR", "status_code", "503")) { it.resolveArgBindings(emptyMap()) }

    Assertions.assertInstanceOf(ApiError::class.java, error)
    Assertions.assertTrue(error!!.message!!.contains("API_SERVER_ERROR"), error.message)
  }

  @Test
  @DisplayName("a slice read sends its bounds and leaves step to the supervisor")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun sliceReadSendsItsBounds() {
    val (slice, values, failure) =
      transportRoundTrip(bodyFrame("XComSequenceSliceResult", "root" to newArray(newString("b"), newString("c")))) {
        it.getXComSequenceSlice("etl", "run", "body.a", "return_value", previousIteration = false, start = 1, stop = 3)
      }
    Assertions.assertNull(failure, "getXComSequenceSlice failed: $failure")
    Assertions.assertEquals(listOf("b", "c"), values)
    Assertions.assertEquals("GetXComSequenceSlice", slice["type"])
    Assertions.assertEquals("1", slice["start"].toString())
    Assertions.assertEquals("3", slice["stop"].toString())
    // Core's model requires all three keys, nullable but without a default, so an absent key is refused.
    Assertions.assertTrue(slice.containsKey("step"), "step is sent, as null")
    Assertions.assertNull(slice["step"])

    val (whole, _, wholeFailure) =
      transportRoundTrip(bodyFrame("XComSequenceSliceResult", "root" to newArray(newString("b")))) {
        it.getXComSequenceSlice("etl", "run", "body.a", "return_value", previousIteration = false)
      }
    Assertions.assertNull(wholeFailure, "getXComSequenceSlice failed: $wholeFailure")
    for (key in listOf("start", "stop", "step")) {
      Assertions.assertTrue(whole.containsKey(key), "$key is sent when the whole sequence is read")
      Assertions.assertNull(whole[key], key)
    }
  }

  @Test
  @DisplayName("the loop's XCom reads send what they read and decode what the supervisor answers")
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun loopXComReadsRoundTrip() {
    val (count, len, countFailure) =
      transportRoundTrip(bodyFrame("XComCountResponse", "len" to newInteger(3))) {
        it.getXComCount("etl", "run", "body.a", "return_value", previousIteration = true)
      }
    Assertions.assertNull(countFailure, "getXComCount failed: $countFailure")
    Assertions.assertEquals(3, len)
    Assertions.assertEquals("GetXComCount", count["type"])
    Assertions.assertEquals("body.a", count["task_id"])
    Assertions.assertEquals(true, count["previous_iteration"])

    val (item, found, itemFailure) =
      transportRoundTrip(bodyFrame("XComSequenceIndexResult", "root" to newString("x"))) {
        it.getXComSequenceItem("etl", "run", "body.a", "return_value", 2, previousIteration = false)
      }
    Assertions.assertNull(itemFailure, "getXComSequenceItem failed: $itemFailure")
    Assertions.assertEquals("x", found?.root)
    Assertions.assertEquals("GetXComSequenceItem", item["type"])
    Assertions.assertEquals("2", item["offset"].toString())
    Assertions.assertEquals(false, item["previous_iteration"])

    val (_, missing, missingFailure) =
      transportRoundTrip(typedErrorFrame("XCOM_NOT_FOUND", "key", "return_value")) {
        it.getXComSequenceItem("etl", "run", "body.a", "return_value", 9, previousIteration = false)
      }
    Assertions.assertNull(missingFailure, "a missing item is null, not an error, got $missingFailure")
    Assertions.assertNull(missing)

    val (slice, values, sliceFailure) =
      transportRoundTrip(bodyFrame("XComSequenceSliceResult", "root" to newArray(newString("a"), newString("b")))) {
        it.getXComSequenceSlice("etl", "run", "body.a", "return_value", previousIteration = true)
      }
    Assertions.assertNull(sliceFailure, "getXComSequenceSlice failed: $sliceFailure")
    Assertions.assertEquals(listOf("a", "b"), values)
    Assertions.assertEquals("GetXComSequenceSlice", slice["type"])
    Assertions.assertEquals(true, slice["previous_iteration"])
    Assertions.assertNull(slice["start"])
    Assertions.assertNull(slice["stop"])
    Assertions.assertNull(slice["step"])

    val (previous, value, previousFailure) =
      transportRoundTrip(bodyFrame("XComResult", "key" to newString("return_value"), "value" to newInteger(4))) {
        it.getPreviousIterationXCom("etl", "run", "body.a", "return_value")
      }
    Assertions.assertNull(previousFailure, "getPreviousIterationXCom failed: $previousFailure")
    Assertions.assertEquals("4", value.toString())
    Assertions.assertEquals("GetXCom", previous["type"])
    Assertions.assertEquals(true, previous["previous_iteration"])

    val (_, nothing, nothingFailure) =
      transportRoundTrip(typedErrorFrame("XCOM_NOT_FOUND", "key", "return_value")) {
        it.getPreviousIterationXCom("etl", "run", "body.a", "return_value")
      }
    Assertions.assertNull(nothingFailure, "a missing previous result is null, not an error, got $nothingFailure")
    Assertions.assertNull(nothing)
  }
}
