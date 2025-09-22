import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class Failure_Detector_Thread extends Thread {
    private ConcurrentHashMap<String, Map<String, String>> processMap;

    public Failure_Detector_Thread(ConcurrentHashMap<String, Map<String, String>> processMap) {
    this.processMap = processMap;
}

    @Override
    public void run() {
        while (true) {
            long now = System.currentTimeMillis();

            for (String pid : processMap.keySet()) {
                Map<String, String> info = processMap.get(pid);
                if (info != null) {
                    String lastHbStr = info.get("lastHeartbeat");
                    if (lastHbStr == null) continue;
                    try {
                        long lastHb = Long.parseLong(lastHbStr);
                        if (now - lastHb > 20000) { // 20 วินาที
                            System.out.println("Process " + pid + " ไม่ตอบสนอง ลบออกจาก processMap");
                            processMap.remove(pid);
                        }
                    } catch (NumberFormatException ignored) {
                    }
                }
            }

            try {
                Thread.sleep(5000); // ตรวจสอบทุก 5 วินาที
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }
    }
}
