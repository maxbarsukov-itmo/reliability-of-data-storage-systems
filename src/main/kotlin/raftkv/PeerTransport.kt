package raftkv

import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

class PeerTransport(private val addresses: List<String>) {
    private val http = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_1_1)
        .connectTimeout(Duration.ofMillis(300))
        .build()

    @Volatile
    var fault = Fault()

    fun send(peer: Int, rpc: Rpc): Reply? {
        if (peer in fault.blocked) return null
        val request = HttpRequest.newBuilder(URI.create("http://${addresses[peer]}/raft"))
            .timeout(Duration.ofMillis(RPC_TIMEOUT_MS))
            .POST(HttpRequest.BodyPublishers.ofString(json.toJson(rpc)))
            .build()
        return try {
            val response = http.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200 && peer !in fault.blocked) {
                json.fromJson(response.body(), Reply::class.java)
            } else null
        } catch (_: IOException) {
            null
        }
    }
}
