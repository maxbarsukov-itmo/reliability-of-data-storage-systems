package raftkv

import com.google.gson.JsonParser
import com.sun.net.httpserver.HttpExchange
import java.util.Properties

class Swagger(id: Int, members: List<String>, publishedPorts: String?) {
    private val ports = when {
        publishedPorts != null -> publishedPorts.split(',').map { it.trim().toInt() }
        members.all { it.substringBefore(':') in localHosts } ->
            members.map { it.substringAfterLast(':').toInt() }
        else -> emptyList()
    }
    private val origins = localHosts.flatMap { host -> ports.map { "http://$host:$it" } }.toSet()
    private val spec by lazy {
        val document = stream("/openapi.json").bufferedReader().use { JsonParser.parseReader(it).asJsonObject }
        val servers = ports.indices.sortedBy { it != id }.map {
            mapOf("url" to "http://127.0.0.1:${ports[it]}", "description" to "n$it")
        }
        if (servers.isNotEmpty()) document.add("servers", json.toJsonTree(servers))
        json.toJson(document).encodeToByteArray()
    }

    init {
        require(ports.isEmpty() || ports.size == members.size && ports.toSet().size == ports.size &&
            ports.all { it in 1..65535 }) { "Expected one unique public port per node in RAFT_UI_PORTS" }
    }

    fun handle(exchange: HttpExchange): Boolean {
        val path = exchange.requestURI.path
        if (path == "/status" || path.startsWith("/kv/")) return cors(exchange)
        if (exchange.requestMethod != "GET") return false
        val resource = when {
            path == "/openapi.json" -> "openapi.json"
            path in setOf("/", "/swagger", "/swagger/", "/swagger-ui", "/swagger-ui/") -> "index.html"
            path.startsWith("/swagger/") -> path.removePrefix("/swagger/")
            path.startsWith("/swagger-ui/") -> path.removePrefix("/swagger-ui/")
            else -> return false
        }
        val bytes = when (resource) {
            "openapi.json" -> spec
            else -> assets[resource]?.value ?: return false
        }
        val type = when (resource.substringAfterLast('.')) {
            "html" -> "text/html"
            "css" -> "text/css"
            "js" -> "text/javascript"
            "png" -> "image/png"
            else -> "application/json"
        }
        exchange.responseHeaders.set("Content-Type", if (type == "image/png") type else "$type; charset=utf-8")
        exchange.responseHeaders.set("X-Content-Type-Options", "nosniff")
        exchange.responseHeaders.set("Cache-Control", "no-cache")
        exchange.sendResponseHeaders(200, bytes.size.toLong())
        exchange.responseBody.write(bytes)
        return true
    }

    private fun cors(exchange: HttpExchange): Boolean {
        val origin = exchange.requestHeaders.getFirst("Origin") ?: return false
        if (origin !in origins) return false
        val headers = exchange.responseHeaders
        headers.set("Access-Control-Allow-Origin", origin)
        headers.set("Vary", "Origin")
        if (exchange.requestMethod != "OPTIONS") return false
        headers.set("Access-Control-Allow-Methods", "GET, PUT, DELETE")
        headers.set("Access-Control-Allow-Headers", "Content-Type, Accept")
        headers.set("Access-Control-Max-Age", "600")
        exchange.sendResponseHeaders(204, -1)
        return true
    }

    private companion object {
        val localHosts = setOf("127.0.0.1", "localhost")

        fun stream(path: String) = checkNotNull(Swagger::class.java.getResourceAsStream(path)) {
            "Missing Swagger resource: $path"
        }

        val library by lazy {
            val properties = Properties()
            stream("/META-INF/maven/org.webjars/swagger-ui/pom.properties").use { properties.load(it) }
            "/META-INF/resources/webjars/swagger-ui/${properties.getProperty("version")}"
        }

        val assets = listOf(
            "index.html", "index.css", "swagger-ui.css", "swagger-ui-bundle.js",
            "swagger-ui-standalone-preset.js", "swagger-initializer.js", "favicon-16x16.png", "favicon-32x32.png"
        ).associateWith { name ->
            lazy {
                val source = if (name == "swagger-initializer.js") "/swagger/$name" else "$library/$name"
                stream(source).use { input ->
                    if (name == "index.html") {
                        input.bufferedReader().readText().replace("<head>", "<head><base href=\"/swagger/\">")
                            .encodeToByteArray()
                    } else input.readBytes()
                }
            }
        }
    }
}
