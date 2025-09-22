import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import redis.clients.jedis.Jedis;

public class Heartbeat_Send_Thread extends Thread {
    private int PID;
    private ConcurrentHashMap<String, Map<String, String>> processMap;
    private String redisHost;
    private int redisPort;

public Heartbeat_Send_Thread(int PID, ConcurrentHashMap<String, Map<String, String>> processMap,
                             String redisHost, int redisPort) {
    this.PID = PID;
    this.processMap = processMap;
    this.redisHost = redisHost;
    this.redisPort = redisPort;
}

@Override
public void run() {
    try (Jedis jedis = new Jedis(redisHost, redisPort)) {
        while (true) {
            String status = processMap.getOrDefault(String.valueOf(PID), new ConcurrentHashMap<>())
                    .getOrDefault("status", "slave");

            String message = "PID:" + PID + ",alive:true,status:" + status;
            jedis.publish("heartbeat", message);

            // อัปเดต lastHeartbeat ของตัวเองใน local map ด้วย
            processMap.computeIfAbsent(String.valueOf(PID), k -> new ConcurrentHashMap<>())
                      .put("lastHeartbeat", String.valueOf(System.currentTimeMillis()));

            System.out.println("[Publisher] Sent: " + message);
            Thread.sleep(1000);
        }
    } catch (Exception e) {
        e.printStackTrace();
    }
}
}