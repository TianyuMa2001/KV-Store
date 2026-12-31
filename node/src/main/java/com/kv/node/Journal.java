package com.kv.node;

import java.io.*;
import java.nio.channels.*;
import java.nio.file.*;
import java.util.Base64;
import java.util.Map;
import java.util.zip.CRC32;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Append-only write-ahead journal. {@link #append} returns only after the record has been forced to disk.
 * One record per line: {@code crc32 version base64(key) base64(value)}.
 *
 * <p>A crash can leave only an unfinished last line. That write was never acknowledged, so recovery drops it.
 * A complete line that fails its checksum, or a complete last record whose line break was changed, is damage
 * to acknowledged data, so the node refuses to start.
 */
class Journal implements AutoCloseable {
    private final FileChannel lock;
    private final FileOutputStream out;
    private boolean failed;

    /** Opens the journal in {@code dir} and replays its records into {@code store}. */
    Journal(Path dir, Map<String,VersionedValue> store) throws IOException {
        Files.createDirectories(dir);
        lock=FileChannel.open(dir.resolve("journal.lock"),StandardOpenOption.CREATE,StandardOpenOption.WRITE);
        try {
            if(!acquire(lock)) throw new IOException(dir+" is in use by another node");
            File file=dir.resolve("journal.log").toFile();
            if(file.exists()) recover(file,store);
            out=new FileOutputStream(file,true);
            syncDirectory(dir);
        } catch(IOException | RuntimeException ex) { lock.close(); throw ex; }
    }

    synchronized void append(String key, VersionedValue v) throws IOException {
        // After a failed write or sync the end of the file is unknown, so nothing may follow it until a restart.
        if(failed) throw new IOException("journal failed earlier; restart the node to recover");
        String body=v.version+" "+encode(key)+" "+encode(v.value);
        try {
            out.write((crc(body)+" "+body+"\n").getBytes(UTF_8));
            out.getFD().sync();
        } catch(IOException ex) { failed=true; throw ex; }
    }

    synchronized boolean isHealthy() { return !failed; }

    private static boolean acquire(FileChannel channel) throws IOException {
        try { return channel.tryLock()!=null; }
        catch(OverlappingFileLockException heldByThisProcess) { return false; }
    }

    private static void recover(File file, Map<String,VersionedValue> store) throws IOException {
        long complete=0;
        ByteArrayOutputStream line=new ByteArrayOutputStream();
        try(InputStream in=new BufferedInputStream(new FileInputStream(file))) {
            for(int b; (b=in.read())!=-1; ) {
                if(b!='\n') { line.write(b); continue; }
                replay(line.toString(UTF_8),complete,store);
                complete+=line.size()+1;
                line.reset();
            }
        }
        if(line.size()>0 && isIntact(new String(line.toByteArray(),0,line.size()-1,UTF_8))) throw damaged(complete);
        if(complete<file.length()) try(RandomAccessFile f=new RandomAccessFile(file,"rw")) {
            f.setLength(complete);f.getFD().sync();
        }
    }

    private static void replay(String line, long offset, Map<String,VersionedValue> store) throws IOException {
        if(!isIntact(line)) throw damaged(offset);
        String[] f=line.split(" ",-1);
        store.put(decode(f[2]),new VersionedValue(decode(f[3]),Long.parseLong(f[1])));
    }
    private static boolean isIntact(String line) {
        int space=line.indexOf(' ');
        return space>0 && line.substring(0,space).equals(crc(line.substring(space+1)));
    }
    private static IOException damaged(long offset) {
        return new IOException("journal record at byte "+offset+" is damaged; restore the file or empty this node's directory");
    }

    /** Makes a newly created journal file itself survive power loss. Windows cannot open directories, so skip it there. */
    private static void syncDirectory(Path dir) {
        try(FileChannel d=FileChannel.open(dir,StandardOpenOption.READ)) { d.force(true); }
        catch(IOException unsupported) { /* best effort */ }
    }

    private static String crc(String body) {
        CRC32 crc=new CRC32();crc.update(body.getBytes(UTF_8));
        return String.format("%08x",crc.getValue());
    }
    private static String encode(String s) { return Base64.getEncoder().encodeToString(s.getBytes(UTF_8)); }
    private static String decode(String s) { return new String(Base64.getDecoder().decode(s),UTF_8); }

    @Override public synchronized void close() throws IOException { try(lock) { out.close(); } }
}
