package raftkv

import java.util.concurrent.locks.ReentrantLock
import kotlin.random.Random

internal class NodeState(
    val id: Int,
    val size: Int,
    val disk: Journal,
    val timing: Timing
) {
    val peers = (0 until size).filter { it != id }
    val quorum = size / 2 + 1
    val lock = ReentrantLock()
    val changed = lock.newCondition()
    val pending = BooleanArray(size)
    var role = Role.FOLLOWER
        private set
    var leader = -1
        private set
    var deadline = 0L
    val ready get() = role == Role.LEADER && disk[disk.commit].term == disk.term

    init {
        require(id in 0 until size)
        resetElection()
    }

    fun resetElection() {
        deadline = now() + Random.nextLong(timing.electionMin, timing.electionMax)
    }

    fun broadcast() {
        peers.forEach { pending[it] = true }
        changed.signalAll()
    }

    fun transition(to: Role, newLeader: Int = -1) {
        if (role != to || leader != newLeader) {
            println("node=$id term=${disk.term} role=$to leader=$newLeader commit=${disk.commit}")
        }
        role = to
        leader = newLeader
        changed.signalAll()
    }

    fun observeTerm(term: Long) {
        if (term > disk.term) {
            disk.termAndVote(term, -1)
            transition(Role.FOLLOWER)
            resetElection()
        }
    }
}
