package raftkv

import java.io.Closeable
import java.io.IOException
import java.io.RandomAccessFile
import java.nio.file.Files
import java.nio.file.Path
import java.util.zip.CRC32

internal data class Change(
    val term: Long, val vote: Int, val commit: Int,
    val start: Int, val entries: List<Entry>, val identity: String? = null
)

internal class Wal(dir: Path, id: Int, size: Int) : Closeable {
    private val file = RandomAccessFile(Files.createDirectories(dir).resolve("raft.wal").toFile(), "rw")
    private val identity = "raftkv-v1/$id/$size"

    fun restore(replay: (Change) -> Unit) {
        try {
            check(file.channel.tryLock() != null) { "Data directory already locked" }
            recover(replay)
        } catch (e: Exception) {
            file.close()
            throw e
        }
    }

    private fun crc(bytes: ByteArray) = CRC32().run { update(bytes); value.toInt() }

    private fun recover(replay: (Change) -> Unit) {
        var offset = 0L
        while (file.length() - offset >= 12) {
            val length = file.readInt()
            check(length in 1..MAX_FRAME && file.readInt() == length.inv()) { "Bad WAL header at $offset" }
            val checksum = file.readInt()
            if (file.length() - file.filePointer < length) break
            val bytes = ByteArray(length)
            file.readFully(bytes)
            check(crc(bytes) == checksum) { "Bad WAL checksum at $offset" }
            val record = json.fromJson(bytes.decodeToString(), Change::class.java)
            if (offset == 0L) check(record.identity == identity) { "Node ID or cluster size changed" }
            replay(record)
            offset = file.filePointer
        }
        if (offset != file.length()) {
            file.setLength(offset)
            file.fd.sync()
        }
        file.seek(offset)
        if (offset == 0L) append(Change(0, -1, 0, 1, emptyList(), identity))
    }

    fun append(change: Change) {
        try {
            writeFrame(json.toJson(change).encodeToByteArray())
        } catch (e: IOException) {
            e.printStackTrace()
            Runtime.getRuntime().halt(1)
        }
    }

    private fun writeFrame(bytes: ByteArray) {
        check(bytes.size <= MAX_FRAME)
        file.writeInt(bytes.size)
        file.writeInt(bytes.size.inv())
        file.writeInt(crc(bytes))
        file.write(bytes)
        file.fd.sync()
    }

    override fun close() = file.close()

    private companion object {
        const val MAX_FRAME = 8 * 1024 * 1024
    }
}
