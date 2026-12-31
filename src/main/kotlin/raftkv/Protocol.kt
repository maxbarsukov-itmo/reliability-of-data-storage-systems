package raftkv

import com.google.gson.Gson

internal val json = Gson()
internal const val RPC_TIMEOUT_MS = 450L
internal const val BATCH_SIZE = 16
internal const val MAX_KEY_LENGTH = 256
internal const val MAX_VALUE_BYTES = 65536

enum class Role { FOLLOWER, CANDIDATE, LEADER }

data class Status(
    val id: Int, val role: Role, val term: Long, val leader: Int,
    val commit: Int, val last: Int, val ready: Boolean
)

enum class Method { VOTE, APPEND }

data class Rpc(
    val method: Method, val sender: Int, val term: Long,
    val index: Int, val logTerm: Long, val commit: Int = 0,
    val entries: List<Entry> = emptyList()
) {
    fun validate() {
        requireNotNull(method)
        require(term > 0 && index >= 0 && logTerm in 0..term && commit >= 0)
        require((index == 0) == (logTerm == 0L))
        require(requireNotNull(entries).size <= BATCH_SIZE)
        require(method == Method.APPEND || entries.isEmpty())
        var previous = logTerm
        for (entry in entries) {
            requireNotNull(entry)
            require(entry.term in maxOf(1L, previous)..term)
            require(requireNotNull(entry.key).length <= MAX_KEY_LENGTH)
            require(requireNotNull(entry.value).encodeToByteArray().size <= MAX_VALUE_BYTES)
            when (requireNotNull(entry.op)) {
                Operation.NOOP -> require(entry.key.isEmpty() && entry.value.isEmpty())
                Operation.DELETE -> require(entry.key.isNotEmpty() && entry.value.isEmpty())
                Operation.PUT -> require(entry.key.isNotEmpty())
            }
            previous = entry.term
        }
    }
}

data class Reply(val term: Long, val success: Boolean, val next: Int = 0)

data class Result(val code: Int, val text: String)

data class Fault(val blocked: Set<Int> = emptySet(), val delayMs: Long = 0)

data class Timing(
    val heartbeat: Long = 100,
    val electionMin: Long = 550,
    val electionMax: Long = 1000,
    val clientTimeout: Long = 2200
) {
    init { require(heartbeat in 1 until electionMin && electionMin < electionMax && clientTimeout > 0) }
}

internal fun now() = System.nanoTime() / 1_000_000
