package raftkv

import com.google.gson.GsonBuilder
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.concurrent.Executors

private const val OBSERVATION_MS = 2200L

private data class Trial(
    val scenario: String,
    val size: Int,
    val round: Int,
    val unavailable: List<Int>,
    val before: Status,
    val elected: Status?,
    val leaderMs: Long?,
    val writeMs: Long?,
    val samples: Int,
    val rejectedCodes: List<Int>,
    val restored: Status,
    val verifiedKeys: Int,
    val delayMs: Long = 0
)

private class Scenarios(private val cluster: Cluster) {
    private val expected = mutableMapOf<String, String>()
    private val size = cluster.members.size

    private fun put(leader: Int, key: String, value: String) {
        val response = cluster.call(leader, "PUT", "/kv/$key", value)
        check(response.code == 200) { "Node $leader: $response" }
        expected[key] = value
    }

    private fun baseline(): Status {
        val leader = cluster.leader()
        put(leader.id, "before", "term-${leader.term}")
        cluster.converged(expected)
        return cluster.status(leader.id)
    }

    private fun verify(): Status {
        val leader = cluster.leader()
        cluster.converged(expected)
        for ((key, value) in expected) {
            check(cluster.call(leader.id, "GET", "/kv/$key") == Result(200, value))
        }
        return cluster.status(leader.id)
    }

    private fun observe(ids: Set<Int>, leader: Status?): Int {
        val until = now() + OBSERVATION_MS
        var samples = 0
        do {
            val states = ids.map { cluster.status(it) }
            val leaders = states.filter { it.role == Role.LEADER }
            if (leader == null) {
                check(leaders.isEmpty()) { "Leader without majority: $leaders" }
            } else {
                check(leaders.single().id == leader.id && states.all { it.term == leader.term })
            }
            samples++
            Thread.sleep(100)
        } while (now() < until)
        return samples
    }

    fun failover(count: Int, round: Int, stopLeader: Boolean = true, delayMs: Long = 0): Trial {
        val old = baseline()
        val followers = (cluster.members - old.id).toList().shuffled()
        val stopped = (if (stopLeader) listOf(old.id) + followers else followers).take(count)
        if (delayMs > 0) followers.forEach { cluster.fault(it, Fault(delayMs = delayMs)) }
        val start = now()
        cluster.kill(stopped.toSet())
        val elected = cluster.leader()
        val leaderMs = now() - start
        if (stopLeader) check(elected.term > old.term && elected.id != old.id)
        else check(elected.term == old.term && elected.id == old.id)
        put(elected.id, "active", "term-${elected.term}-$round")
        val writeMs = now() - start
        val samples = observe(cluster.live, elected)
        if (delayMs > 0) cluster.live.forEach { cluster.fault(it, Fault()) }
        cluster.start(stopped.toSet())
        val restored = verify()
        return Trial(if (stopLeader) "leader-crash" else "follower-crash", size, round, stopped,
            old, elected, leaderMs, writeMs, samples, emptyList(), restored, expected.size, delayMs)
    }

    fun loseQuorum(delayMs: Long = 0): Trial {
        val old = baseline()
        val stopped = if (delayMs > 0) listOf(old.id) else
            (listOf(old.id) + (cluster.members - old.id)).take(size / 2 + 1)
        if (delayMs > 0) (cluster.members - old.id).forEach { cluster.fault(it, Fault(delayMs = delayMs)) }
        cluster.kill(stopped.toSet())
        val samples = observe(cluster.live, null)
        val codes = cluster.live.map { cluster.call(it, "PUT", "/kv/forbidden", "x").code }
        check(codes.all { it == 409 || it == 503 })
        val restart = now()
        if (delayMs > 0) cluster.live.forEach { cluster.fault(it, Fault()) }
        else cluster.start(setOf(stopped.last()))
        val leader = cluster.leader()
        val leaderMs = now() - restart
        put(leader.id, "quorum", "restored")
        val writeMs = now() - restart
        cluster.start(stopped.toSet() - cluster.live)
        val scenario = if (delayMs > 0) "rpc-timeout-recovery" else "quorum-loss-restart-one"
        return Trial(scenario, size, 1, stopped, old, leader, leaderMs,
            writeMs, samples, codes, verify(), expected.size, delayMs)
    }

    fun partition(): Trial {
        val old = baseline()
        val minority = setOf(old.id) + (cluster.members - old.id).take(size / 2 - 1)
        val majority = cluster.members - minority
        val start = now()
        cluster.partition(minority, majority)
        val codes = mutableListOf<Int>()
        val (leader, leaderMs, writeMs) = Executors.newFixedThreadPool(2).use { pool ->
            val write = pool.submit<Result> { cluster.call(old.id, "PUT", "/kv/isolated", "stale") }
            val read = pool.submit<Result> { cluster.call(old.id, "GET", "/kv/before") }
            val next = cluster.leader(majority)
            val leaderMs = now() - start
            put(next.id, "before", "majority")
            val writeMs = now() - start
            codes.add(write.get().code)
            codes.add(read.get().code)
            check(codes.all { it == 503 || it == 409 })
            Triple(next, leaderMs, writeMs)
        }
        val samples = observe(majority, leader)
        check(minority.none { cluster.status(it).role == Role.LEADER })
        cluster.partition(cluster.members)
        return Trial("partition", size, 1, minority.toList(), old, leader, leaderMs, writeMs,
            samples, codes, verify(), expected.size)
    }

    fun restartAll(): Trial {
        val old = baseline()
        put(old.id, "last", "acknowledged")
        cluster.kill(cluster.members)
        val restart = now()
        cluster.start()
        val elected = cluster.leader()
        val leaderMs = now() - restart
        check(cluster.call(elected.id, "GET", "/kv/last") == Result(200, "acknowledged"))
        put(elected.id, "restart", "ok")
        val writeMs = now() - restart
        return Trial("restart-all", size, 1, cluster.members.toList(), old, elected, leaderMs,
            writeMs, observe(cluster.live, elected), emptyList(), verify(), expected.size)
    }
}

fun main(args: Array<String>) {
    val repeats = args.firstOrNull()?.toInt() ?: 3
    require(repeats > 0)
    val file = Path.of(args.getOrNull(1) ?: "results/trials.json")
    val trials = mutableListOf<Trial>()
    val started = Instant.now()
    fun save(trial: Trial) {
        trials.add(trial)
        println("${trial.size} ${trial.scenario} stopped=${trial.unavailable} leader=${trial.leaderMs}ms write=${trial.writeMs}ms")
    }
    for (size in listOf(3, 5)) {
        Cluster(size).use { cluster ->
            cluster.start()
            val cases = Scenarios(cluster)
            save(cases.failover(1, 1, false))
            for (count in 1..size / 2) {
                for (round in 1..repeats) save(cases.failover(count, round))
            }
            save(cases.loseQuorum())
            save(cases.failover(1, 1, delayMs = 120))
            save(cases.loseQuorum(delayMs = 1200))
            save(cases.partition())
            save(cases.restartAll())
        }
    }
    val output = mapOf(
        "started" to started.toString(), "finished" to Instant.now().toString(),
        "java" to System.getProperty("java.version"), "kotlin" to KotlinVersion.CURRENT.toString(),
        "os" to System.getProperty("os.name"), "timingMs" to Timing(),
        "rpcTimeoutMs" to RPC_TIMEOUT_MS, "observationMs" to OBSERVATION_MS, "trials" to trials
    )
    Files.createDirectories(file.toAbsolutePath().parent)
    Files.writeString(file, GsonBuilder().setPrettyPrinting().create().toJson(output) + "\n")
}
