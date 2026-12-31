package raftkv

internal class Replication(private val state: NodeState) {
    private val next = IntArray(state.size)
    private val match = IntArray(state.size)
    private val contact = LongArray(state.size)
    private val confirmed = LongArray(state.size)
    var readRound = 0L
        private set

    fun startTerm() = with(state) {
        next.fill(disk.last + 1)
        match.fill(0)
        confirmed.fill(0)
        contact.fill(now() - timing.electionMax)
        append(Entry(disk.term, Operation.NOOP))
    }

    fun hasQuorum(time: Long) = with(state) {
        1 + peers.count { time - contact[it] < timing.electionMax } >= quorum
    }

    fun beginRead() = with(state) {
        broadcast()
        ++readRound
    }

    fun canRead(round: Long) = with(state) {
        ready && 1 + peers.count { confirmed[it] >= round } >= quorum
    }

    fun append(entry: Entry) = with(state) {
        disk.append(entry)
        match[id] = disk.last
        advanceCommit()
        broadcast()
    }

    private fun advanceCommit() = with(state) {
        val n = match.sortedDescending()[quorum - 1]
        if (n > disk.commit && disk[n].term == disk.term) {
            disk.update(disk.last + 1, emptyList(), n)
            broadcast()
        }
    }

    fun receive(rpc: Rpc): Reply = with(state) {
        transition(Role.FOLLOWER, rpc.sender)
        resetElection()
        if (rpc.index > disk.last) return Reply(disk.term, false, disk.last + 1)
        if (disk[rpc.index].term != rpc.logTerm) {
            var first = rpc.index
            while (first > 1 && disk[first - 1].term == disk[rpc.index].term) first--
            return Reply(disk.term, false, first)
        }
        val end = rpc.index + rpc.entries.size
        val commit = maxOf(disk.commit, minOf(end, rpc.commit))
        val conflict = rpc.entries.indices.firstOrNull {
            val i = rpc.index + 1 + it
            i > disk.last || disk[i].term != rpc.entries[it].term
        }
        if (conflict == null) {
            disk.update(disk.last + 1, emptyList(), commit)
        } else {
            disk.update(rpc.index + 1 + conflict, rpc.entries.drop(conflict), commit)
        }
        Reply(disk.term, true, end + 1)
    }

    fun request(peer: Int) = with(state) {
        val prev = next[peer] - 1
        Rpc(Method.APPEND, id, disk.term, prev, disk[prev].term, disk.commit, disk.batch(prev + 1))
    }

    fun acknowledge(peer: Int, rpc: Rpc, round: Long, reply: Reply) = with(state) {
        contact[peer] = now()
        if (reply.success) {
            match[peer] = rpc.index + rpc.entries.size
            next[peer] = match[peer] + 1
            confirmed[peer] = round
            advanceCommit()
            changed.signalAll()
        } else {
            next[peer] = minOf(next[peer] - 1, reply.next).coerceAtLeast(1)
        }
        if (next[peer] <= disk.last) pending[peer] = true
    }
}
