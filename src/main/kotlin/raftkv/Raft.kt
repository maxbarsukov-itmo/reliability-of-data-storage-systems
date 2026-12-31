package raftkv

import kotlin.concurrent.withLock

class Raft(id: Int, size: Int, disk: Journal, timing: Timing = Timing()) {
    private val state = NodeState(id, size, disk, timing)
    private val replication = Replication(state)
    private val election = Election(state, replication)
    private val commands = Commands(state, replication)

    fun tick() = state.lock.withLock { election.tick() }

    fun status() = state.lock.withLock {
        with(state) { Status(id, role, disk.term, leader, disk.commit, disk.last, ready) }
    }

    fun snapshot() = state.lock.withLock { state.disk.snapshot() }

    fun read(key: String) = state.lock.withLock { commands.read(key) }

    fun write(op: Operation, key: String, value: String) = state.lock.withLock {
        commands.write(op, key, value)
    }

    fun receive(rpc: Rpc): Reply = state.lock.withLock {
        require(rpc.sender in state.peers && rpc.term > 0 && rpc.index >= 0)
        if (rpc.term < state.disk.term) return Reply(state.disk.term, false)
        state.observeTerm(rpc.term)
        when (rpc.method) {
            Method.VOTE -> election.consider(rpc)
            Method.APPEND -> replication.receive(rpc)
        }
    }

    private fun awaitRequest(peer: Int) = state.lock.withLock {
        while (!state.pending[peer] || state.role == Role.FOLLOWER) state.changed.await()
        state.pending[peer] = false
        val rpc = if (state.role == Role.CANDIDATE) election.request() else replication.request(peer)
        rpc to replication.readRound
    }

    fun replicate(peer: Int, send: (Rpc) -> Reply?) {
        while (!Thread.currentThread().isInterrupted) {
            val (rpc, round) = awaitRequest(peer)
            val reply = send(rpc) ?: continue
            state.lock.withLock {
                state.observeTerm(reply.term)
                if (rpc.term != state.disk.term || reply.term != state.disk.term) return@withLock
                when (rpc.method) {
                    Method.VOTE -> if (reply.success) election.recordVote(peer)
                    Method.APPEND -> if (state.role == Role.LEADER) {
                        replication.acknowledge(peer, rpc, round, reply)
                    }
                }
            }
        }
    }
}
