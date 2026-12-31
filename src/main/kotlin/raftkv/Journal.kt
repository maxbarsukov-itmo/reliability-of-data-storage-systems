package raftkv

import java.io.Closeable
import java.nio.file.Path

enum class Operation { NOOP, PUT, DELETE }

data class Entry(val term: Long, val op: Operation, val key: String = "", val value: String = "")

class Journal(dir: Path, id: Int, size: Int) : Closeable {
    private val wal = Wal(dir, id, size)
    private val log = mutableListOf(Entry(0, Operation.NOOP))
    private val values = mutableMapOf<String, String>()
    var term = 0L
        private set
    var vote = -1
        private set
    var commit = 0
        private set
    val last get() = log.lastIndex
    operator fun get(i: Int) = log[i]
    fun batch(from: Int) = log.subList(from, minOf(from + BATCH_SIZE, log.size)).toList()
    fun read(key: String) = values[key]
    fun snapshot() = values.toMap()

    init {
        wal.restore(::applyChange)
    }

    fun termAndVote(newTerm: Long, newVote: Int) {
        require(newTerm > term || (newTerm == term && (vote == -1 || vote == newVote)))
        persist(Change(newTerm, newVote, commit, last + 1, emptyList()))
    }

    fun append(entry: Entry) = update(last + 1, listOf(entry), commit)

    fun update(start: Int, suffix: List<Entry>, newCommit: Int) {
        require(start in (commit + 1)..(last + 1))
        require(newCommit in commit until (start + suffix.size))
        if (suffix.isNotEmpty() || newCommit != commit) {
            persist(Change(term, vote, newCommit, start, suffix))
        }
    }

    private fun persist(change: Change) {
        wal.append(change)
        applyChange(change)
    }

    private fun applyChange(change: Change) {
        term = change.term
        vote = change.vote
        log.subList(change.start, log.size).clear()
        log.addAll(change.entries)
        while (commit < change.commit) {
            val entry = log[++commit]
            when (entry.op) {
                Operation.PUT -> values[entry.key] = entry.value
                Operation.DELETE -> values.remove(entry.key)
                Operation.NOOP -> Unit
            }
        }
    }

    override fun close() = wal.close()
}
