package raftkv

import com.google.gson.JsonParser
import org.junit.Assert.*
import org.junit.Test
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

class SwaggerTest {
    @Test fun servesOfflineUiAndAllowsOnlyClusterOriginsForClientRoutes() {
        Cluster(3).use { cluster ->
            cluster.start()
            val docs = cluster.call(0, "GET", "/swagger")
            assertEquals(200, docs.code)
            assertTrue(docs.text.contains("<base href=\"/swagger/\">"))
            for (file in listOf("swagger-ui.css", "swagger-ui-bundle.js", "index.css",
                    "swagger-ui-standalone-preset.js", "swagger-initializer.js")) {
                assertTrue(docs.text.contains(file))
                assertEquals(200, cluster.call(0, "GET", "/swagger/$file").code)
            }
            val initializer = cluster.call(0, "GET", "/swagger/swagger-initializer.js").text
            assertTrue(initializer.contains("StandaloneLayout"))
            assertTrue(initializer.contains("/openapi.json"))
            val spec = JsonParser.parseString(cluster.call(0, "GET", "/openapi.json").text).asJsonObject
            val paths = spec.getAsJsonObject("paths")
            assertEquals(setOf("/status", "/kv/{key}"), paths.keySet())
            assertEquals(setOf("parameters", "get", "put", "delete"), paths.getAsJsonObject("/kv/{key}").keySet())
            val ports = spec.getAsJsonArray("servers").map { URI.create(it.asJsonObject["url"].asString).port }
            assertEquals(3, ports.size)
            val origin = "http://127.0.0.1:${ports.first()}"
            HttpClient.newHttpClient().use { http ->
                fun preflight(path: String, from: String): HttpResponse<String> {
                    val request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:${ports.last()}$path"))
                        .header("Origin", from)
                        .header("Access-Control-Request-Method", "PUT")
                        .method("OPTIONS", HttpRequest.BodyPublishers.noBody()).build()
                    return http.send(request, HttpResponse.BodyHandlers.ofString())
                }

                val header = "Access-Control-Allow-Origin"
                val kv = preflight("/kv/city", origin)
                assertEquals(204, kv.statusCode())
                assertEquals(origin, kv.headers().firstValue(header).get())
                assertFalse(preflight("/kv/city", "https://example.org").headers().firstValue(header).isPresent)
                for (internal in listOf("/raft", "/debug/fault", "/debug/state")) {
                    assertFalse(preflight(internal, origin).headers().firstValue(header).isPresent)
                }
            }
        }
    }
}
