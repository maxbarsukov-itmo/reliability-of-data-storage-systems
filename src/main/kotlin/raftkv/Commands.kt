package raftkv

import java.util.concurrent.TimeUnit

internal class Commands(private val state: NodeState, private val replication: Replication) {
    fun read(key: String): Result = with(state) {
        if (role != Role.LEADER) return redirect()
        val round = replication.beginRead()
        if (!await { replication.canRead(round) }) return Result(503, "quorum unavailable")
        val value = disk.read(key) ?: return Result(404, "missing")
        Result(200, value)
    }

    fun write(op: Operation, key: String, value: String): Result = with(state) {
        if (role != Role.LEADER) return redirect()
        replication.append(Entry(disk.term, op, key, value))
        val index = disk.last
        if (!await { disk.commit >= index }) return Result(503, "write outcome unknown")
        Result(200, "committed=$index")
    }

    private fun redirect() = Result(409, "leader=${state.leader}")

    private fun await(done: () -> Boolean): Boolean = with(state) {
        val term = disk.term
        val until = now() + timing.clientTimeout
        while (role == Role.LEADER && disk.term == term) {
            if (done()) return true
            val left = until - now()
            if (left <= 0) break
            changed.await(left, TimeUnit.MILLISECONDS)
        }
        false
    }
}
