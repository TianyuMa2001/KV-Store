package com.kv.node;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.web.client.RestClient;
import java.nio.file.*;
import static org.junit.jupiter.api.Assertions.*;

/** A restart is modelled as closing a node and opening another one on the same data directory. */
class KvDurabilityTests {
    @TempDir Path dir;

    KvController open(String role) throws Exception {
        Config c=KvCorrectnessTests.config(role,1,1,"");
        c.writeDelayMs=0;c.readDelayMs=0;c.replicationDelayMs=0;c.dataDir=dir.toString();
        return new KvController(c,RestClient.create());
    }
    static void assertStored(KvController c, String value, long version) {
        VersionedValue v=c.localRead("key").getBody();
        assertNotNull(v,"value missing after restart");
        assertEquals(value,v.value);assertEquals(version,v.version);
    }

    @Test void restartedLeaderKeepsValuesAndContinuesVersions() throws Exception {
        try(KvController c=open("leader")) { c.put(KvCorrectnessTests.put("a"));c.put(KvCorrectnessTests.put("line1\nline2 é 中文")); }
        try(KvController c=open("leader")) {
            assertStored(c,"line1\nline2 é 中文",2);
            assertEquals(3L,c.put(KvCorrectnessTests.put("")).getBody().get("version"));
        }
        try(KvController c=open("leader")) { assertStored(c,"",3); }
    }
    @Test void restartedFollowerKeepsReplicatedValue() throws Exception {
        try(KvController c=open("follower")) { c.replicate(KvCorrectnessTests.replica(3,"old3")); }
        try(KvController c=open("follower")) {
            assertStored(c,"old3",3);
            assertEquals(409,c.replicate(KvCorrectnessTests.replica(1,"NEW")).getStatusCode().value());
        }
    }
    @Test void halfWrittenLastRecordIsDroppedAndLaterWritesSurvive() throws Exception {
        try(KvController c=open("leader")) { c.put(KvCorrectnessTests.put("a")); }
        Files.writeString(dir.resolve("journal.log"),"0badc0de 2 a2V5",StandardOpenOption.APPEND);
        try(KvController c=open("leader")) { assertStored(c,"a",1);c.put(KvCorrectnessTests.put("b")); }
        try(KvController c=open("leader")) { assertStored(c,"b",2); }
    }
    @Test void damagedRecordInTheMiddleStopsStartup() throws Exception {
        try(KvController c=open("leader")) { c.put(KvCorrectnessTests.put("a"));c.put(KvCorrectnessTests.put("b")); }
        Path file=dir.resolve("journal.log");
        byte[] bytes=Files.readAllBytes(file);bytes[9]='7';Files.write(file,bytes); // first record's version: 1 -> 7
        assertThrows(java.io.UncheckedIOException.class,()->open("leader").close());
        assertArrayEquals(bytes,Files.readAllBytes(file),"a damaged journal must be left as it is");
    }
    @Test void secondNodeCannotOpenTheSameDirectory() throws Exception {
        try(KvController c=open("leader")) { assertThrows(java.io.UncheckedIOException.class,()->open("leader").close()); }
    }
    @Test void writeThatCannotBeStoredIsNotAcknowledged() throws Exception {
        KvController leader=open("leader");leader.close(); // closing the journal makes every append fail
        var response=leader.put(KvCorrectnessTests.put("lost"));
        assertEquals(503,response.getStatusCode().value());
        assertEquals("indeterminate",response.getBody().get("status"));
        assertEquals(404,leader.localRead("key").getStatusCode().value());
        KvController follower=open("follower");follower.close();
        assertEquals(503,follower.replicate(KvCorrectnessTests.replica(1,"lost")).getStatusCode().value());
    }
    @Test void damagedFinalLineBreakStopsStartup() throws Exception {
        try(KvController c=open("leader")) { c.put(KvCorrectnessTests.put("a"));c.put(KvCorrectnessTests.put("b")); }
        Path file=dir.resolve("journal.log");
        byte[] bytes=Files.readAllBytes(file);bytes[bytes.length-1]='\n'^1;Files.write(file,bytes);
        assertThrows(java.io.UncheckedIOException.class,()->open("leader").close());
        assertArrayEquals(bytes,Files.readAllBytes(file));
    }
    @Test void healthReportsJournalState() throws Exception {
        try(KvController c=new KvController(KvCorrectnessTests.config("leader",1,1,""),RestClient.create())) {
            assertEquals("off",c.health().get("journal"));
        }
        KvController c=open("leader");
        assertEquals("ok",c.health().get("journal"));
        c.close();c.put(KvCorrectnessTests.put("lost"));
        assertEquals("failed",c.health().get("journal"));
    }
}
