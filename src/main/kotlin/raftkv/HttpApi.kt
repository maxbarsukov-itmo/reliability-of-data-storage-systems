package raftkv

import com.google.gson.JsonParseException
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import java.io.IOException
import java.net.InetSocketAddress
import java.util.concurrent.Executors

class HttpApi(
    private val raft: Raft,
    private val transport: PeerTransport,
    private val experiments: Boolean,
    private val docs: Swagger
) {
    fun start(address: InetSocketAddress) {
        val server = HttpServer.create(address, 64)
        server.executor = Executors.newVirtualThreadPerTaskExecutor()
        server.createContext("/") { exchange ->
            exchange.use {
                try {
                    handle(it)
                } catch (_: IOException) {
                    return@use
                }
            }
        }
        server.start()
    }

    private fun handle(exchange: HttpExchange) {
        if (docs.handle(exchange)) return
        val path = exchange.requestURI.path
        val result = try {
            route(exchange, path)
        } catch (_: IllegalArgumentException) {
            Result(400, "invalid request")
        } catch (_: JsonParseException) {
            Result(400, "invalid JSON")
        } catch (_: java.nio.charset.CharacterCodingException) {
            Result(400, "invalid UTF-8")
        }
        val bytes = result.text.encodeToByteArray()
        val isJson = path in listOf("/status", "/raft", "/debug/state") && result.code == 200
        val type = if (isJson) "application/json" else "text/plain"
        exchange.responseHeaders.set("Content-Type", "$type; charset=utf-8")
        exchange.responseHeaders.set("Cache-Control", "no-store")
        exchange.sendResponseHeaders(result.code, bytes.size.toLong())
        exchange.responseBody.write(bytes)
    }

    private fun route(exchange: HttpExchange, path: String): Result {
        val method = exchange.requestMethod
        return when {
            path == "/status" && method == "GET" -> Result(200, json.toJson(raft.status()))
            path == "/raft" && method == "POST" -> rpc(exchange.body(8 * 1024 * 1024))
            path.startsWith("/kv/") -> kv(exchange, path.removePrefix("/kv/"))
            experiments && path == "/debug/state" && method == "GET" ->
                Result(200, json.toJson(raft.snapshot()))
            experiments && path == "/debug/fault" && method == "POST" -> {
                val fault = requireNotNull(json.fromJson(exchange.body(4096), Fault::class.java))
                requireNotNull(fault.blocked)
                require(fault.delayMs in 0..5000)
                transport.fault = fault
                Result(200, "ok")
            }
            else -> Result(404, "unknown endpoint")
        }
    }

    private fun rpc(body: String): Result {
        val rpc = requireNotNull(json.fromJson(body, Rpc::class.java))
        rpc.validate()
        val fault = transport.fault
        if (rpc.sender in fault.blocked) return Result(503, "blocked")
        if (fault.delayMs > 0) Thread.sleep(fault.delayMs)
        return Result(200, json.toJson(raft.receive(rpc)))
    }

    private fun kv(exchange: HttpExchange, key: String): Result {
        require(key.isNotEmpty() && key.length <= MAX_KEY_LENGTH)
        return when (exchange.requestMethod) {
            "GET" -> raft.read(key)
            "PUT" -> raft.write(Operation.PUT, key, exchange.body(MAX_VALUE_BYTES))
            "DELETE" -> raft.write(Operation.DELETE, key, "")
            else -> Result(405, "use GET, PUT or DELETE")
        }
    }

    private fun HttpExchange.body(limit: Int): String {
        val bytes = requestBody.readNBytes(limit + 1)
        require(bytes.size <= limit)
        return bytes.decodeToString(throwOnInvalidSequence = true)
    }
}
