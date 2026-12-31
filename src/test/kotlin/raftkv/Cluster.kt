package raftkv

import java.io.Closeable
import java.net.ServerSocket
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.TimeUnit

internal fun eventually(message: String, timeout: Long = 12000, condition: () -> Boolean) {
    val end = now() + timeout
    do {
        if (condition()) return
        Thread.sleep(35)
    } while (now() < end)
    error("Timed out: $message")
}

class Cluster(size: Int) : Closeable {
    private val dir = Files.createTempDirectory("raftkv-")
    private val nodes = mutableMapOf<Int, Process>()
    private val addresses = List(size) { ServerSocket(0) }.map {
        it.use { "127.0.0.1:${it.localPort}" }
    }
    private val http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
        .connectTimeout(Duration.ofMillis(300)).build()
    val members = addresses.indices.toSet()
    val live get() = nodes.keys.toSet()

    fun processId(id: Int) = nodes.getValue(id).pid()

    fun start(ids: Set<Int> = members) {
        for (id in ids) {
            check(id !in nodes)
            val java = Path.of(System.getProperty("java.home"), "bin", "java")
            val cp = System.getProperty("node.classpath", System.getProperty("java.class.path"))
            val command = ProcessBuilder(
                java.toString(), "-Xmx96m", "-XX:ActiveProcessorCount=2", "-cp", cp, "raftkv.MainKt",
                id.toString(), addresses.joinToString(","), dir.resolve("n$id").toString(), "--experiments"
            )
            command.environment()["RAFT_BIND"] = "127.0.0.1"
            nodes[id] = command.redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(dir.resolve("$id.log").toFile())).start()
        }
        eventually("start $ids") {
            ids.all { id ->
                check(nodes.getValue(id).isAlive) { Files.readString(dir.resolve("$id.log")) }
                runCatching { status(id) }.isSuccess
            }
        }
    }

    fun kill(ids: Set<Int>) {
        val stopped = ids.map { nodes.getValue(it).destroyForcibly() }
        stopped.forEach { check(it.waitFor(5, TimeUnit.SECONDS)) }
        ids.forEach { nodes.remove(it) }
    }

    fun call(id: Int, method: String, path: String, body: String = ""): Result {
        val request = HttpRequest.newBuilder(URI.create("http://${addresses[id]}$path"))
            .timeout(Duration.ofSeconds(5))
            .method(method, HttpRequest.BodyPublishers.ofString(body)).build()
        val response = http.send(request, HttpResponse.BodyHandlers.ofString())
        return Result(response.statusCode(), response.body())
    }

    fun status(id: Int) = json.fromJson(call(id, "GET", "/status").text, Status::class.java)

    fun leader(ids: Set<Int> = live): Status {
        var elected: Status? = null
        eventually("leader in $ids") {
            val states = ids.map { status(it) }
            elected = states.singleOrNull { it.ready }
            elected != null && states.all { it.term == elected!!.term && it.leader == elected!!.id }
        }
        return checkNotNull(elected)
    }

    fun fault(id: Int, fault: Fault) {
        check(call(id, "POST", "/debug/fault", json.toJson(fault)).code == 200)
    }

    fun partition(vararg groups: Set<Int>) {
        check(groups.flatMap { it }.sorted() == live.sorted())
        for (group in groups) for (id in group) fault(id, Fault(live - group))
    }

    fun converged(expected: Map<String, String>, ids: Set<Int> = live) {
        eventually("same committed data on $ids") {
            val states = ids.map { status(it) }
            states.map { it.commit }.distinct().size == 1 && states.all { it.last == it.commit } &&
                ids.all { json.fromJson(call(it, "GET", "/debug/state").text, Map::class.java) == expected }
        }
    }

    override fun close() {
        kill(live)
        http.close()
        dir.toFile().deleteRecursively()
    }
}
