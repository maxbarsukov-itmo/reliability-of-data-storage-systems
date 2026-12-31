package raftkv

import java.io.IOException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.TimeUnit

internal class DemoConsole(private val firstPort: Int) {
    private val ids = 0..4
    private val nodes = mutableMapOf<Int, Process>()
    private val addresses = ids.map { "127.0.0.1:${firstPort + it}" }
    private val directory = Path.of("data", "demo-$firstPort").toAbsolutePath()
    private val client = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(250)).build()

    fun run() {
        require(firstPort in 1024..65531)
        val hook = Thread { stop(ids.toList()) }
        Runtime.getRuntime().addShutdownHook(hook)
        try {
            start(ids.toList())
            while (true) {
                print("raft> ")
                System.out.flush()
                val words = readlnOrNull()?.trim()?.split(Regex("\\s+")) ?: break
                try {
                    when (words.first()) {
                        "exit" -> break
                        "status", "" -> show()
                        "start" -> start(targets(words.drop(1)))
                        "stop" -> stop(targets(words.drop(1)))
                        else -> println("Use status, start, stop or exit")
                    }
                } catch (e: Exception) {
                    println("Error: ${e.message}")
                }
            }
        } finally {
            stop(ids.toList())
            client.close()
            Runtime.getRuntime().removeShutdownHook(hook)
        }
    }

    private fun targets(args: List<String>): List<Int> {
        require(args.isNotEmpty()) { "Specify node IDs or all" }
        if (args == listOf("all")) return ids.toList()
        if (args == listOf("leader")) {
            val leader = ids.mapNotNull(::status).singleOrNull { it.ready }
            return listOf(checkNotNull(leader) { "No unique ready leader. Check status and retry." }.id)
        }
        return args.map { it.removePrefix("n").toInt() }.distinct().onEach {
            require(it in ids) { "Expected node ID 0..4" }
        }
    }

    @Synchronized
    private fun start(targets: List<Int>) {
        val missing = targets.filter { nodes[it]?.isAlive != true }
        for (id in missing) {
            ServerSocket().use {
                it.reuseAddress = true
                it.bind(InetSocketAddress("127.0.0.1", firstPort + id))
            }
        }
        Files.createDirectories(directory)
        for (id in missing) {
            val command = ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx96m", "-XX:ActiveProcessorCount=2", "-cp", System.getProperty("java.class.path"),
                "raftkv.MainKt", id.toString(), addresses.joinToString(","), directory.resolve("n$id").toString()
            )
            command.environment()["RAFT_BIND"] = "127.0.0.1"
            command.environment().remove("RAFT_UI_PORTS")
            nodes[id] = command.redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(directory.resolve("n$id.log").toFile())).start()
        }
        val until = now() + 12000
        while (missing.any { status(it) == null }) {
            check(missing.all { nodes.getValue(it).isAlive } && now() < until) { "Check logs in $directory" }
            Thread.sleep(100)
        }
        println("Running: ${ids.filter { nodes[it]?.isAlive == true }}")
    }

    @Synchronized
    private fun stop(targets: List<Int>) {
        val stopped = targets.filter { nodes[it]?.isAlive == true }
        stopped.forEach { nodes.getValue(it).destroyForcibly() }
        stopped.forEach { check(nodes.getValue(it).waitFor(5, TimeUnit.SECONDS)) }
        if (stopped.isNotEmpty()) println("Stopped: $stopped")
    }

    private fun status(id: Int): Status? {
        if (nodes[id]?.isAlive != true) return null
        val request = HttpRequest.newBuilder(URI.create("http://${addresses[id]}/status"))
            .timeout(Duration.ofMillis(700)).build()
        return try {
            val response = client.send(request, HttpResponse.BodyHandlers.ofString())
            json.fromJson(response.body(), Status::class.java)
        } catch (_: IOException) {
            null
        }
    }

    private fun show() {
        println("NODE   PORT   ROLE         TERM   LEADER   COMMIT   LAST   READY")
        for (id in ids) {
            val state = status(id)
            if (state == null) println("n$id     ${firstPort + id}   OFFLINE")
            else println("n%d     %d   %-12s %-6d %-8d %-8d %-6d %s".format(
                id, firstPort + id, state.role, state.term, state.leader, state.commit, state.last, state.ready
            ))
        }
    }
}
