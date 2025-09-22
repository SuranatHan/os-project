import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class ProcessMapViewer_Thread extends Thread {
    private ConcurrentHashMap<String, Map<String, String>> processMap;

public ProcessMapViewer_Thread(ConcurrentHashMap<String, Map<String, String>> processMap) {
    this.processMap = processMap;
}

    @Override
    public void run() {
        while (true) {
            System.out.println("===== Process Map =====");
            if (processMap.isEmpty()) {
                System.out.println("No processes");
            } else {
                for (String pid : processMap.keySet()) {
                    Map<String, String> info = processMap.get(pid);
                    String status = info.getOrDefault("status", "unknown");
                    String lastHb = info.getOrDefault("lastHeartbeat", "N/A");
                    String alive = info.getOrDefault("alive", "N/A");
                    System.out.println("PID: " + pid + ", Status: " + status + ", Alive: " + alive + ", LastHeartbeat: " + lastHb);
                }
            }
            System.out.println("======================");
            try {
                Thread.sleep(5000);
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }
    }
}
