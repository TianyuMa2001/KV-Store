package com.kv.node;

import jakarta.annotation.PreDestroy;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.HttpClientErrorException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/** Single-leader, version-ordered quorum prototype with an optional write-ahead journal; not consensus. */
@RestController
public class KvController implements AutoCloseable {
    private final ConcurrentHashMap<String, VersionedValue> store = new ConcurrentHashMap<>();
    private final Config config;
    private final RestClient restClient;
    private final ThreadPoolExecutor fanout;
    private final AtomicLong failedReplications = new AtomicLong();
    private final Journal journal; // null when DATA_DIR is blank: memory only

    public KvController(Config config, RestClient restClient) {
        this.config=config; this.restClient=restClient;
        int n=1+config.followerUrls().size();
        if (config.writeQuorum<1 || config.writeQuorum>n || config.readQuorum<1 || config.readQuorum>n
                || config.timeoutMs<=0 || config.fanoutThreads<1 || config.replicationDelayMs<0
                || config.writeDelayMs<0 || config.readDelayMs<0)
            throw new IllegalArgumentException("Invalid quorum, timeout, delay, or executor configuration");
        try { journal=config.dataDir.isBlank() ? null : new Journal(Path.of(config.dataDir),store); }
        catch(IOException ex) { throw new UncheckedIOException("Cannot open journal in "+config.dataDir,ex); }
        fanout=new ThreadPoolExecutor(config.fanoutThreads,config.fanoutThreads,0,TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(1024), r->{Thread t=new Thread(r,"kv-fanout");t.setDaemon(true);return t;},
                new ThreadPoolExecutor.AbortPolicy());
    }

    /** Makes a version durable before it becomes visible. Runs inside store.compute, so versions stay ordered. */
    private VersionedValue persist(String key, VersionedValue v) {
        if(journal!=null) try { journal.append(key,v); } catch(IOException ex) { throw new UncheckedIOException(ex); }
        return v;
    }

    /** Indeterminate because the record may still have reached the disk and reappear after a restart. */
    private static ResponseEntity<Map<String,Object>> storageFailed() {
        return ResponseEntity.status(503).body(Map.of("error","local journal write failed","status","indeterminate"));
    }

    /** Unpaired surrogates have no UTF-8 form, so they could not be stored or replicated unchanged. */
    private static boolean storable(String s) { return StandardCharsets.UTF_8.newEncoder().canEncode(s); }
    private boolean valid(String key, String value) {
        return key!=null && !key.isBlank() && value!=null && storable(key) && storable(value);
    }

    @PutMapping("/kv")
    public ResponseEntity<Map<String,Object>> put(@RequestBody PutRequest req) throws InterruptedException {
        if (!config.isLeader()) return ResponseEntity.status(400).body(Map.of("error","writes must go to leader"));
        if (req==null || !valid(req.key,req.value)) return ResponseEntity.badRequest().body(Map.of("error","key and value required, as valid Unicode text"));
        long deadline=System.nanoTime()+TimeUnit.MILLISECONDS.toNanos(config.timeoutMs);
        // Atomic allocation + installation prevents duplicate versions and local rollback.
        VersionedValue current;
        try {
            current=store.compute(req.key,(key,old)->persist(key,new VersionedValue(req.value,
                    old==null ? 1 : Math.addExact(old.version,1))));
        } catch(UncheckedIOException ex) { return storageFailed(); }
        CompletionService<Boolean> completion=new ExecutorCompletionService<>(fanout);
        int submitted=0;
        for (String peer:config.followerUrls()) {
            try {
                completion.submit(()->{
                    boolean held=replicateTo(peer,req.key,current);
                    if (!held) failedReplications.incrementAndGet();
                    return held;
                }); submitted++;
            } catch (RejectedExecutionException ex) { failedReplications.incrementAndGet(); }
        }
        int acks=1,completed=0;
        while(acks<config.writeQuorum && completed<submitted) {
            Future<Boolean> result=completion.poll(Math.max(0,deadline-System.nanoTime()),TimeUnit.NANOSECONDS);
            if(result==null) break;
            completed++;
            try { if(result.get()) acks++; } catch(ExecutionException ex) { /* counts as failed */ }
        }
        // Work already submitted continues after the quorum response. No retry queue.
        Thread.sleep(config.writeDelayMs);
        Map<String,Object> response=new LinkedHashMap<>();
        response.put("key",req.key);response.put("version",current.version);response.put("acks",acks);
        response.put("required",config.writeQuorum);
        if(acks>=config.writeQuorum) { response.put("status","quorum_acknowledged");return ResponseEntity.status(201).body(response); }
        response.put("error","write quorum not reached");response.put("status","indeterminate");
        response.put("localApplied",true);
        return ResponseEntity.status(503).body(response);
    }

    /** Returns true only once the peer holds this write or a newer one from this leader. A peer that kept a
     *  newer version is sent the leader's latest value, because a version number alone cannot show who issued
     *  it: after losing its data, a leader reuses versions its followers already hold. */
    private boolean replicateTo(String peer, String key, VersionedValue sent) {
        for(VersionedValue next=sent;;) {
            try {
                ReplicateRequest rr=new ReplicateRequest();rr.key=key;rr.value=next.value;rr.version=next.version;
                restClient.put().uri(peer+"/replicate").body(rr).retrieve().toBodilessEntity();
                return true;
            } catch(HttpClientErrorException.Conflict ex) {
                VersionedValue kept, latest=store.get(key);
                try { kept=ex.getResponseBodyAs(VersionedValue.class); } catch(RuntimeException unreadable) { return false; }
                if(kept==null) return false;
                if(kept.version==latest.version && Objects.equals(kept.value,latest.value)) return true;
                if(kept.version>=latest.version || next.version==latest.version) return false;
                next=latest;
            } catch(Exception ex) { return false; }
        }
    }

    private record ReplicaRead(boolean reachable, VersionedValue value) {}

    @GetMapping("/kv/{key}")
    public ResponseEntity<VersionedValue> get(@PathVariable String key) throws InterruptedException {
        Thread.sleep(config.readDelayMs);
        VersionedValue best=store.get(key);
        if(config.readQuorum==1) return best==null ? ResponseEntity.notFound().build() : ResponseEntity.ok(best);
        long deadline=System.nanoTime()+TimeUnit.MILLISECONDS.toNanos(config.timeoutMs);
        CompletionService<ReplicaRead> completion=new ExecutorCompletionService<>(fanout);
        int submitted=0;
        for(String peer:config.followerUrls()) {
            try {
                completion.submit(()->{
                    try {
                        VersionedValue value=restClient.get().uri(peer+"/local_read/{key}",key).retrieve().body(VersionedValue.class);
                        return new ReplicaRead(true,value);
                    } catch(HttpClientErrorException.NotFound ex) { return new ReplicaRead(true,null); }
                    catch(Exception ex) { return new ReplicaRead(false,null); }
                }); submitted++;
            } catch(RejectedExecutionException ex) { /* unavailable capacity */ }
        }
        int collected=1,completed=0;
        while(collected<config.readQuorum && completed<submitted) {
            Future<ReplicaRead> result=completion.poll(Math.max(0,deadline-System.nanoTime()),TimeUnit.NANOSECONDS);
            if(result==null) break;
            completed++;
            try {
                ReplicaRead read=result.get();
                if(read.reachable()) {
                    collected++;
                    if(read.value()!=null && (best==null || read.value().version>best.version)) best=read.value();
                }
            } catch(ExecutionException ex) { /* counts as unavailable */ }
        }
        if(collected<config.readQuorum) return ResponseEntity.status(503).build();
        return best==null ? ResponseEntity.notFound().build() : ResponseEntity.ok(best);
    }

    @GetMapping("/local_read/{key}")
    public ResponseEntity<VersionedValue> localRead(@PathVariable String key) {
        VersionedValue value=store.get(key);
        return value==null ? ResponseEntity.notFound().build() : ResponseEntity.ok(value);
    }

    @PutMapping("/replicate")
    public ResponseEntity<Map<String,Object>> replicate(@RequestBody ReplicateRequest req) throws InterruptedException {
        if(config.isLeader()) return ResponseEntity.status(403).build();
        if(req==null || !valid(req.key,req.value) || req.version<1) return ResponseEntity.badRequest().build();
        Thread.sleep(config.replicationDelayMs);
        VersionedValue kept;
        try {
            kept=store.compute(req.key,(key,old)->old==null || req.version>old.version
                    ? persist(key,new VersionedValue(req.value,req.version)) : old);
        } catch(UncheckedIOException ex) { return storageFailed(); }
        // Confirm only what this node actually holds, and tell the leader what that is.
        if(kept.version!=req.version || !Objects.equals(kept.value,req.value))
            return ResponseEntity.status(409).body(Map.of("value",kept.value,"version",kept.version));
        return ResponseEntity.status(201).build();
    }

    @GetMapping("/health")
    public Map<String,Object> health() {
        Map<String,Object> health=new LinkedHashMap<>(Map.of("status","up","role",config.role,"pid",ProcessHandle.current().pid(),
                "writeQuorum",config.writeQuorum,"readQuorum",config.readQuorum,
                "timeoutMs",config.timeoutMs,"replicationDelayMs",config.replicationDelayMs,
                "failedReplications",failedReplications.get(),
                "queuedTasks",fanout.getQueue().size(),"activeTasks",fanout.getActiveCount()));
        health.put("journal",journal==null ? "off" : journal.isHealthy() ? "ok" : "failed");
        return health;
    }

    @PreDestroy public void close() {
        fanout.shutdownNow();
        if(journal!=null) try { journal.close(); } catch(IOException ex) { throw new UncheckedIOException(ex); }
    }
}
