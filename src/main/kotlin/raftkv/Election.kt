package raftkv

internal class Election(private val state: NodeState, private val replication: Replication) {
    private val votes = mutableSetOf<Int>()
    private var heartbeatAt = 0L

    fun tick() = with(state) {
        val time = now()
        if (role != Role.LEADER) {
            if (time >= deadline) campaign()
        } else if (time >= heartbeatAt) {
            if (time >= deadline && !replication.hasQuorum(time)) {
                transition(Role.FOLLOWER)
                resetElection()
            } else {
                heartbeatAt = time + timing.heartbeat
                broadcast()
            }
        }
    }

    private fun campaign() = with(state) {
        disk.termAndVote(disk.term + 1, id)
        transition(Role.CANDIDATE)
        resetElection()
        votes.clear()
        recordVote(id)
        broadcast()
    }

    fun recordVote(peer: Int) = with(state) {
        if (role == Role.CANDIDATE && votes.add(peer) && votes.size >= quorum) {
            transition(Role.LEADER, id)
            deadline = now() + timing.electionMax
            heartbeatAt = now() + timing.heartbeat
            replication.startTerm()
        }
    }

    fun request() = with(state) {
        Rpc(Method.VOTE, id, disk.term, disk.last, disk[disk.last].term)
    }

    fun consider(rpc: Rpc) = with(state) {
        val lastTerm = disk[disk.last].term
        val fresh = rpc.logTerm > lastTerm || (rpc.logTerm == lastTerm && rpc.index >= disk.last)
        val grant = fresh && (disk.vote == -1 || disk.vote == rpc.sender)
        if (grant) {
            if (disk.vote == -1) disk.termAndVote(disk.term, rpc.sender)
            resetElection()
        }
        Reply(disk.term, grant)
    }
}
