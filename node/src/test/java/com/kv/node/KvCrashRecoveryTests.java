package com.kv.node;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import java.net.*;
import java.net.http.*;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

/** Runs real node processes and kills the leader without a clean shutdown. */
@Timeout(90)
class KvCrashRecoveryTests {
    @TempDir Path dir;
    final HttpClient http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    final int[] ports=new int[3];
    final Process[] nodes=new Process[3];

    @BeforeEach void startCluster() throws Exception {
        List<ServerSocket> reserved=new ArrayList<>();
        for(int i=0;i<3;i++) { ServerSocket s=new ServerSocket(0);reserved.add(s);ports[i]=s.getLocalPort(); }
        for(ServerSocket s:reserved) s.close();
        for(int i=0;i<3;i++) start(i);
        for(int i=0;i<3;i++) awaitUp(i);
    }
    @AfterEach void stopCluster() throws Exception { for(Process p:nodes) if(p!=null) p.destroyForcibly().waitFor(); }

    void start(int i) throws Exception {
        List<String> peers=new ArrayList<>();
        for(int j=0;j<3;j++) if(j!=i) peers.add(url(j));
        ProcessBuilder pb=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-Xmx128m","com.kv.node.NodeApplication","--server.port="+ports[i],"--server.address=127.0.0.1");
        pb.environment().putAll(Map.of("CLASSPATH",System.getProperty("java.class.path"),"ROLE",i==0 ? "leader":"follower",
                "FOLLOWER_URLS",String.join(",",peers),"WRITE_QUORUM_SIZE","2","READ_QUORUM_SIZE","2","QUORUM_TIMEOUT_MS","3000",
                "WRITE_DELAY_MS","0","REPLICATION_DELAY_MS","0","READ_DELAY_MS","0","DATA_DIR",dir.resolve("node"+i).toString()));
        nodes[i]=pb.redirectErrorStream(true).redirectOutput(dir.resolve("node"+i+".log").toFile()).start();
    }
    String url(int i) { return "http://127.0.0.1:"+ports[i]; }
    HttpResponse<String> send(HttpRequest.Builder r) throws Exception {
        return http.send(r.timeout(Duration.ofSeconds(10)).build(),HttpResponse.BodyHandlers.ofString());
    }
    void awaitUp(int i) throws Exception {
        long deadline=System.nanoTime()+Duration.ofSeconds(60).toNanos();
        while(System.nanoTime()<deadline) {
            try { if(send(HttpRequest.newBuilder(URI.create(url(i)+"/health"))).statusCode()==200) return; }
            catch(java.io.IOException notYet) { assertTrue(nodes[i].isAlive(),"node "+i+" exited"); }
            Thread.sleep(100);
        }
        fail("node "+i+" did not start");
    }
    HttpResponse<String> write(String value) throws Exception {
        return send(HttpRequest.newBuilder(URI.create(url(0)+"/kv")).header("Content-Type","application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"key\":\"k\",\"value\":\""+value+"\"}")));
    }

    @Test void acknowledgedWritesSurviveKillingTheLeader() throws Exception {
        for(String v:List.of("old1","old2","old3")) assertEquals(201,write(v).statusCode());
        nodes[0].destroyForcibly().waitFor();
        start(0);awaitUp(0);

        assertEquals("{\"value\":\"old3\",\"version\":3}",send(HttpRequest.newBuilder(URI.create(url(0)+"/local_read/k"))).body());
        assertEquals(201,write("NEW").statusCode());
        for(int i=0;i<3;i++)
            assertEquals("{\"value\":\"NEW\",\"version\":4}",send(HttpRequest.newBuilder(URI.create(url(i)+"/kv/k"))).body());
    }
}
