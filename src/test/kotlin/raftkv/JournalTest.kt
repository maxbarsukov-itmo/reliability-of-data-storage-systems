package raftkv

import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.Files
import java.nio.file.StandardOpenOption.APPEND

class JournalTest {
    @get:Rule val folder = TemporaryFolder()

    @Test fun replaysOnlyCommittedPrefixAfterTornWrite() {
        val dir = folder.newFolder().toPath()
        Journal(dir, 0, 3).use {
            it.termAndVote(3, 1)
            it.update(1, listOf(Entry(3, Operation.PUT, "a", "1")), 1)
            it.append(Entry(3, Operation.DELETE, "a"))
        }
        val wal = dir.resolve("raft.wal")
        val length = Files.size(wal)
        Files.write(wal, byteArrayOf(1, 2, 3), APPEND)
        Journal(dir, 0, 3).use {
            assertEquals(length, Files.size(wal))
            assertEquals(3L, it.term)
            assertEquals(1, it.vote)
            assertEquals(2, it.last)
            assertEquals("1", it.read("a"))
            assertThrows(IllegalArgumentException::class.java) { it.termAndVote(3, 2) }
            assertThrows(IllegalArgumentException::class.java) { it.update(1, emptyList(), 1) }
        }
    }

    @Test fun refusesCorruptionAndWrongIdentity() {
        val dir = folder.newFolder().toPath()
        Journal(dir, 1, 3).use { it.termAndVote(1, 1) }
        assertThrows(IllegalStateException::class.java) { Journal(dir, 0, 3) }
        val wal = dir.resolve("raft.wal")
        val bytes = Files.readAllBytes(wal)
        bytes[bytes.lastIndex] = 0
        Files.write(wal, bytes)
        assertThrows(IllegalStateException::class.java) { Journal(dir, 1, 3) }
    }

    @Test fun rejectsStaleVotesAndResolvesConflicts() {
        val dir = folder.newFolder().toPath()
        Journal(dir, 0, 3).use {
            val node = Raft(0, 3, it)
            val entries = listOf(Entry(2, Operation.PUT, "k", "v"), Entry(2, Operation.DELETE, "k"))
            assertTrue(node.receive(Rpc(Method.APPEND, 1, 2, 0, 0, 1, entries)).success)
            assertFalse(node.receive(Rpc(Method.VOTE, 2, 3, 1, 2)).success)
            assertTrue(node.receive(Rpc(Method.VOTE, 1, 3, 2, 2)).success)
            assertFalse(node.receive(Rpc(Method.VOTE, 2, 3, 2, 2)).success)
            assertFalse(node.receive(Rpc(Method.APPEND, 1, 2, 2, 2)).success)
            assertFalse(node.receive(Rpc(Method.APPEND, 1, 3, 2, 3)).success)
            node.receive(Rpc(Method.APPEND, 1, 3, 1, 2, 2))
            assertEquals(1, it.commit)
            node.receive(Rpc(Method.APPEND, 1, 3, 1, 2, 2, listOf(Entry(3, Operation.NOOP))))
            assertEquals(2, it.commit)
            assertEquals("v", it.read("k"))
        }
    }
}
