package raftkv

import java.net.InetSocketAddress
import java.nio.file.Path
import kotlin.concurrent.thread

fun main(args: Array<String>) {
    require(args.size in 3..4) { "Expected: id host:port,... directory [--experiments]" }
    val id = args[0].toInt()
    val members = args[1].split(',')
    require(id in members.indices && members.distinct().size == members.size)
    require(args.size == 3 || args[3] == "--experiments")
    val port = members[id].substringAfterLast(':').toInt()
    val host = System.getenv("RAFT_BIND") ?: "127.0.0.1"
    val disk = Journal(Path.of(args[2]), id, members.size)
    val transport = PeerTransport(members)
    val raft = Raft(id, members.size, disk)
    HttpApi(raft, transport, args.size == 4).start(InetSocketAddress(host, port))
    Thread.setDefaultUncaughtExceptionHandler { _, error ->
        error.printStackTrace()
        Runtime.getRuntime().halt(1)
    }
    for (peer in members.indices.filter { it != id }) {
        thread(name = "peer-$peer") {
            raft.replicate(peer) { transport.send(peer, it) }
        }
    }
    println("node=$id listening=$host:$port members=$members")
    while (true) {
        raft.tick()
        Thread.sleep(10)
    }
}
