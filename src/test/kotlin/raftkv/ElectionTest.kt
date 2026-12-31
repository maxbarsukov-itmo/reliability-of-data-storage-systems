package raftkv

import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import kotlin.concurrent.withLock

class ElectionTest {
    @get:Rule val folder = TemporaryFolder()

    @Test fun requiresDistinctVotesAndCurrentTermCommit() {
        Journal(folder.newFolder().toPath(), 0, 5).use { journal ->
            journal.termAndVote(1, 0)
            journal.append(Entry(1, Operation.PUT, "old", "value"))
            val state = NodeState(0, 5, journal, Timing())
            val replication = Replication(state)
            val election = Election(state, replication)
            state.lock.withLock {
                state.deadline = now()
                election.tick()
                repeat(3) { election.recordVote(1) }
                assertEquals(Role.CANDIDATE, state.role)
                election.recordVote(2)
                assertEquals(Role.LEADER, state.role)
                assertFalse(state.ready)
                val old = Rpc(Method.APPEND, 0, 2, 1, 1)
                for (id in 1..2) replication.acknowledge(id, old, 0, Reply(2, true))
                assertEquals(0, journal.commit)
                for (id in 1..2) {
                    replication.acknowledge(id, replication.request(id), 0, Reply(2, true))
                }
                assertTrue(state.ready)
                assertEquals(2, journal.commit)
                assertEquals("value", journal.read("old"))
                val round = replication.beginRead()
                for (id in 1..2) replication.acknowledge(id, replication.request(id), 0, Reply(2, true))
                assertFalse(replication.canRead(round))
                for (id in 1..2) replication.acknowledge(id, replication.request(id), round, Reply(2, true))
                assertTrue(replication.canRead(round))
                state.observeTerm(3)
                assertFalse(replication.canRead(round))
            }
        }
    }

    @Test fun singleMemberConfirmsLocally() {
        Journal(folder.newFolder().toPath(), 0, 1).use { disk ->
            val node = Raft(0, 1, disk, Timing(1, 2, 3))
            eventually("single member leader") {
                node.tick()
                node.status().ready
            }
            assertEquals(200, node.write(Operation.PUT, "x", "1").code)
            assertEquals(Result(200, "1"), node.read("x"))
            assertEquals(200, node.write(Operation.DELETE, "x", "").code)
            assertEquals(404, node.read("x").code)
        }
    }
}
