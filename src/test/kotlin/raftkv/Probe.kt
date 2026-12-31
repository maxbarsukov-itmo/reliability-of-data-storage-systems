package raftkv

import com.google.gson.GsonBuilder
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant

private data class Sample(val ms: Long, val readyId: Int?, val term: Long)
private data class Measurement(
    val size: Int, val repeat: Int, val fault: String, val delayMs: Long,
    val before: Status, val samples: List<Sample>, val stable: Boolean,
    val writeCode: Int, val restored: Status, val value: String
)

private fun Cluster.sample(start: Long, ids: Set<Int>): Sample {
    val states = ids.map { status(it) }
    val ready = states.singleOrNull { it.ready }
    val agreed = ready != null && states.all { it.term == ready.term && it.leader == ready.id }
    return Sample(now() - start, if (agreed) ready?.id else null, states.maxOf { it.term })
}

private fun processControl(pid: Long, suspend: Boolean) {
    val command = if (System.getProperty("os.name").startsWith("Windows")) {
        val action = if (suspend) "suspend" else "resume"
        listOf("python", "-c", "import psutil; psutil.Process($pid).$action()")
    } else {
        listOf("kill", if (suspend) "-STOP" else "-CONT", pid.toString())
    }
    check(ProcessBuilder(command).inheritIO().start().waitFor() == 0)
}

private fun Cluster.measure(round: Int, delay: Long, pause: Boolean): Measurement {
    val old = leader()
    check(call(old.id, "PUT", "/kv/marker", "before").code == 200)
    converged(mapOf("marker" to "before"))
    val remaining = members - old.id
    val pid = processId(old.id)
    if (!pause) remaining.forEach { fault(it, Fault(delayMs = delay)) }
    val start = now()
    if (pause) processControl(pid, true) else kill(setOf(old.id))
    val samples = mutableListOf<Sample>()
    val write: Result
    val stable: Boolean
    try {
        do {
            samples.add(sample(start, remaining))
            Thread.sleep(100)
        } while (now() - start < 5000)
        samples.add(sample(start, remaining))
        val last = samples.last()
        val window = samples.filter { it.ms >= 3000 }
        stable = last.readyId != null && window.size >= 10 &&
            window.all { it.readyId == last.readyId && it.term == last.term }
        write = call(last.readyId ?: remaining.first(), "PUT", "/kv/marker", "after")
    } finally {
        if (pause) processControl(pid, false) else {
            remaining.forEach { fault(it, Fault()) }
            start(setOf(old.id))
        }
    }
    val restored = leader()
    val result = call(restored.id, "GET", "/kv/marker")
    check(result.code == 200 && result.text in setOf("before", "after"))
    if (write.code == 200) check(result.text == "after")
    if (write.code == 409) check(result.text == "before")
    if (pause) check(stable && write.code == 200 && processId(old.id) == pid)
    converged(mapOf("marker" to result.text))
    return Measurement(members.size, round, if (pause) "pause" else "delay", delay, old,
        samples, stable, write.code, status(restored.id), result.text)
}

fun main(args: Array<String>) {
    val path = Path.of(args.firstOrNull() ?: "results/probe.json")
    Files.createDirectories(path.toAbsolutePath().parent)
    val measurements = mutableListOf<Measurement>()
    val started = Instant.now()
    val writer = GsonBuilder().serializeNulls().create()
    fun save(item: Measurement) {
        measurements.add(item)
        println("n=${item.size} ${item.fault} d=${item.delayMs} run=${item.repeat} stable=${item.stable} write=${item.writeCode}")
        val data = mapOf("started" to started.toString(), "finished" to Instant.now().toString(),
            "java" to System.getProperty("java.version"), "kotlin" to KotlinVersion.CURRENT.toString(),
            "os" to System.getProperty("os.name"), "measurements" to measurements)
        Files.writeString(path, writer.toJson(data) + "\n")
    }
    for (size in listOf(3, 5)) {
        Cluster(size).use { cluster ->
            cluster.start()
            save(cluster.measure(1, 0, true))
            if (size == 5) {
                for (round in 1..5) {
                    for (delay in listOf(0L, 60L, 120L, 180L, 240L, 300L, 420L, 480L)) {
                        save(cluster.measure(round, delay, false))
                    }
                }
            }
        }
    }
}
