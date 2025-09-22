import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPubSub;

public class Heartbeat_Lis_Thread extends Thread {
    private ConcurrentHashMap<String, Map<String, String>> processMap;
    private String redisHost;
    private int redisPort;

    // ปรับ constructor ให้รับ processMap จาก process1
    public Heartbeat_Lis_Thread(String redisHost, int redisPort, ConcurrentHashMap<String, Map<String, String>> processMap) {
    this.redisHost = redisHost;
    this.redisPort = redisPort;
    this.processMap = processMap;
}


    @Override
    public void run() {
        try (Jedis jedis = new Jedis(redisHost, redisPort)) {
            jedis.subscribe(new JedisPubSub() {
                @Override
                public void onMessage(String channel, String message) {
                    String[] parts = message.split(",");
                    String pid = parts[0].split(":")[1];

                    Map<String, String> info = new ConcurrentHashMap<>();
                    info.put("alive", parts[1].split(":")[1]);
                    info.put("status", parts[2].split(":")[1]);

                    processMap.put(pid, info);
                    processMap.computeIfAbsent(pid, k -> new ConcurrentHashMap<>())
                              .put("lastHeartbeat", String.valueOf(System.currentTimeMillis()));
                }
            }, "heartbeat");
        } catch (Exception e) {
             e.printStackTrace(); }
    }

    public ConcurrentHashMap<String, Map<String, String>> getProcessMap() { // Method เพื่อดึงข้อมูล processMap
        return processMap;
}


    public void removeProcess(String pid) { // Method เพื่อลบ Process ออกจาก processMap
        processMap.remove(pid);
    }
}
