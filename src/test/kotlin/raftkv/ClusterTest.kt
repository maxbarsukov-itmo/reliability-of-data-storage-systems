package raftkv

import org.junit.Assert.*
import org.junit.Test
import java.util.concurrent.Executors

class ClusterTest {
    @Test fun concurrentWritesCatchUpAndRestart() {
        Cluster(3).use { cluster ->
            cluster.start()
            val leader = cluster.leader().id
            val stopped = (cluster.members - leader).first()
            assertEquals(400, cluster.call(leader, "POST", "/raft", "{}").code)
            assertEquals(400, cluster.call(leader, "GET", "/kv/").code)
            assertEquals(409, cluster.call(stopped, "PUT", "/kv/x", "wrong").code)
            cluster.kill(setOf(stopped))
            val values = (1..40).associate { "key$it" to "значение $it" } + ("empty" to "")
            Executors.newFixedThreadPool(6).use { pool ->
                val writes = values.map { (key, value) ->
                    pool.submit<Result> { cluster.call(leader, "PUT", "/kv/$key", value) }
                }
                writes.forEach { assertEquals(200, it.get().code) }
            }
            assertEquals(Result(200, ""), cluster.call(leader, "GET", "/kv/empty"))
            assertEquals(200, cluster.call(leader, "PUT", "/kv/large", "x".repeat(65536)).code)
            assertEquals(Result(200, "x".repeat(65536)), cluster.call(leader, "GET", "/kv/large"))
            assertEquals(200, cluster.call(leader, "DELETE", "/kv/large").code)
            assertEquals(200, cluster.call(leader, "DELETE", "/kv/key1").code)
            assertEquals(404, cluster.call(leader, "GET", "/kv/key1").code)
            assertEquals(400, cluster.call(leader, "PUT", "/kv/big", "x".repeat(65537)).code)
            cluster.start(setOf(stopped))
            cluster.leader()
            val expected = values - "key1"
            cluster.converged(expected)
            cluster.kill(cluster.live)
            cluster.start()
            val recovered = cluster.leader()
            assertEquals(Result(200, "значение 40"), cluster.call(recovered.id, "GET", "/kv/key40"))
            cluster.converged(expected)
        }
    }

    @Test fun minorityCannotConfirmReadsOrWrites() {
        Cluster(3).use { cluster ->
            cluster.start()
            val old = cluster.leader()
            assertEquals(200, cluster.call(old.id, "PUT", "/kv/x", "first").code)
            val majority = cluster.members - old.id
            cluster.fault(old.id, Fault(majority))
            Executors.newFixedThreadPool(2).use { pool ->
                val failed = pool.submit<Result> { cluster.call(old.id, "PUT", "/kv/lost", "minority") }
                val read = pool.submit<Result> { cluster.call(old.id, "GET", "/kv/x") }
                val current = cluster.leader(majority)
                assertTrue(current.term > old.term)
                assertEquals(200, cluster.call(current.id, "PUT", "/kv/x", "second").code)
                assertEquals(503, read.get().code)
                assertEquals(503, failed.get().code)
            }
            cluster.fault(old.id, Fault())
            cluster.leader()
            cluster.converged(mapOf("x" to "second"))
        }
    }
}
